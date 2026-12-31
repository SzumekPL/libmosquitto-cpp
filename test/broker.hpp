#pragma once
// A fake MQTT broker for the test: it listens on 127.0.0.1, on a port the system chooses, and answers every
// connection with a script, so it can also break the protocol.
#ifdef _WIN32
#include <winsock2.h>
#include <ws2tcpip.h>
#else
#include <netinet/in.h>
#include <sys/socket.h>
#include <sys/time.h>
#include <unistd.h>
#endif

#include <atomic>
#include <cassert>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <string>
#include <thread>
#include <utility>
#include <vector>

#ifdef _WIN32
using Socket = SOCKET;
inline void closeSocket(Socket s) { ::closesocket(s); }
constexpr int sendOnly = SD_SEND, noSignal = 0;
#else
using Socket = int;
constexpr Socket INVALID_SOCKET = -1;
inline void closeSocket(Socket s) { ::close(s); }
constexpr int sendOnly = SHUT_WR, noSignal = MSG_NOSIGNAL;
#endif

inline std::string u8(int v) { return std::string(1, static_cast<char>(v)); }
inline std::string u16(std::size_t v) { return u8(static_cast<int>(v >> 8 & 255)) + u8(static_cast<int>(v & 255)); }
inline std::string text(const std::string& s) { return u16(s.size()) + s; }
inline std::string packetOf(int header, const std::string& body)
{
    std::string p = u8(header);
    std::size_t n = body.size();
    do {
        p += u8(static_cast<int>(n % 128 | (n >= 128 ? 128 : 0)));
        n /= 128;
    } while (n);
    return p + body;
}
// CONNACK and PUBLISH; `v5` adds an empty list of properties.
inline std::string connack(bool v5, int code = 0, int flags = 0)
{
    return packetOf(0x20, u8(flags) + u8(code) + (v5 ? u8(0) : ""));
}
inline std::string message(bool v5, const std::string& topic, const std::string& payload, int qos = 0,
                           bool retain = false, int mid = 1)
{
    return packetOf(0x30 | qos << 1 | (retain ? 1 : 0),
                    text(topic) + (qos ? u16(static_cast<std::size_t>(mid)) : "") + (v5 ? u8(0) : "") + payload);
}

// One accepted connection.
struct Peer {
    Socket socket;
    std::string got; // everything received

    bool send(const std::string& bytes)
    {
        for (std::size_t done = 0; done < bytes.size();) {
            const auto n = ::send(socket, bytes.data() + done, static_cast<int>(bytes.size() - done), noSignal);
            if (n <= 0)
                return false;
            done += static_cast<std::size_t>(n);
        }
        return true;
    }
    // Exactly n bytes; empty at the end of the connection.
    std::string read(std::size_t n)
    {
        std::string s(n, '\0');
        for (std::size_t done = 0; done < n;) {
            const auto r = ::recv(socket, &s[done], static_cast<int>(n - done), 0);
            if (r <= 0)
                return {};
            done += static_cast<std::size_t>(r);
        }
        got += s;
        return s;
    }
    struct Packet {
        int header = 0; // 0: the connection has ended
        std::string body;
    };
    Packet packet()
    {
        Packet p;
        const std::string first = read(1);
        if (first.empty())
            return p;
        std::size_t length = 0;
        for (int shift = 0;; shift += 7) {
            const std::string b = read(1);
            if (b.empty())
                return p;
            length |= static_cast<std::size_t>(b[0] & 127) << shift;
            if (!(b[0] & 128))
                break;
        }
        if (length && (p.body = read(length)).empty())
            return p;
        p.header = static_cast<unsigned char>(first[0]);
        return p;
    }
    // Answers like a good broker, except that `code` replaces the reason in SUBACK and (MQTT 5) PUBACK and PUBREC.
    // Returns after `packets` packets, or when the client has gone.
    void serve(bool v5, int packets = -1, int code = 0)
    {
        while (packets-- != 0) {
            const Packet p = packet();
            const std::string reason = v5 && code ? u8(code) : "";
            switch (p.header >> 4) {
            case 0:
            case 14: return;
            case 3: {
                const int qos = p.header >> 1 & 3;
                const std::size_t topic = static_cast<std::size_t>(static_cast<unsigned char>(p.body[0]) << 8
                                                                   | static_cast<unsigned char>(p.body[1]));
                if (qos)
                    send(packetOf(qos == 1 ? 0x40 : 0x50, p.body.substr(topic + 2, 2) + reason));
                break;
            }
            case 6: send(packetOf(0x70, p.body.substr(0, 2))); break;
            case 8: send(packetOf(0x90, p.body.substr(0, 2) + (v5 ? u8(0) : "") + u8(code))); break;
            case 10: send(packetOf(0xb0, p.body.substr(0, 2) + (v5 ? u8(0) + u8(0) : ""))); break;
            case 12: send(packetOf(0xd0, "")); break;
            }
        }
    }
    // Ends the connection so that the client surely gets what was sent before: a plain close can cut it off.
    void finish()
    {
        ::shutdown(socket, sendOnly);
        char buffer[4096];
        for (;;) {
            const auto n = ::recv(socket, buffer, sizeof buffer, 0);
            if (n <= 0)
                return;
            got.append(buffer, static_cast<std::size_t>(n));
        }
    }
};

class Broker {
public:
    using Script = std::function<void(Peer&, int connection)>;

    explicit Broker(Script script) : script_(std::move(script))
    {
        listener_ = ::socket(AF_INET, SOCK_STREAM, 0);
        sockaddr_in a = loopback(0);
        socklen_t n = sizeof a;
        int rc = ::bind(listener_, reinterpret_cast<sockaddr*>(&a), n);
        assert(rc == 0);
        rc = ::listen(listener_, 16);
        assert(rc == 0);
        rc = ::getsockname(listener_, reinterpret_cast<sockaddr*>(&a), &n);
        assert(rc == 0);
        port = ntohs(a.sin_port);
        thread_ = std::thread([this] { run(); });
    }
    ~Broker() { join(); }
    Broker(const Broker&) = delete;
    Broker& operator=(const Broker&) = delete;

    // Waits for the script of the last connection, then `got` may be read.
    void join()
    {
        if (!thread_.joinable())
            return;
        stop_ = true;
        const Socket s = ::socket(AF_INET, SOCK_STREAM, 0); // wakes accept()
        const sockaddr_in a = loopback(port);
        (void)::connect(s, reinterpret_cast<const sockaddr*>(&a), sizeof a);
        thread_.join();
        closeSocket(s);
        closeSocket(listener_);
    }

    std::uint16_t port = 0;
    std::vector<std::string> got; // what each connection has sent

private:
    static sockaddr_in loopback(std::uint16_t port)
    {
        sockaddr_in a{};
        a.sin_family = AF_INET;
        a.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
        a.sin_port = htons(port);
        return a;
    }
    void run()
    {
        for (int i = 0;; ++i) {
            Peer p{::accept(listener_, nullptr, nullptr), {}};
            if (p.socket == INVALID_SOCKET)
                return;
            if (stop_) {
                closeSocket(p.socket);
                return;
            }
#ifdef _WIN32
            const DWORD limit = 20000;
#else
            const timeval limit{20, 0};
#endif
            // So that a client that says nothing makes the test fail, not hang.
            ::setsockopt(p.socket, SOL_SOCKET, SO_RCVTIMEO, reinterpret_cast<const char*>(&limit), sizeof limit);
            script_(p, i);
            closeSocket(p.socket);
            got.push_back(std::move(p.got));
        }
    }

    Script script_;
    Socket listener_;
    std::atomic<bool> stop_{false};
    std::thread thread_;
};
