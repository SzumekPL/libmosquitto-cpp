#pragma once
// C++17/C++23 RAII wrapper for libmosquitto 2.1.4, the MQTT client library of Eclipse Mosquitto: a Client with
// C++ callables as handlers. Errors carry MOSQ_ERR_* (mosq::errc), the broker's own answer (mosq::reason) or the
// system's error as std::error_code.
// The namespace is mosq because C already has a struct called mosquitto.

#include <mosquitto/libmosquitto.h>

#include <mosquitto/libcommon.h>

#include <algorithm>
#include <atomic>
#include <cerrno>
#include <chrono>
#include <climits>
#include <condition_variable>
#include <cstddef>
#include <cstdint>
#include <ctime>
#include <exception>
#include <functional>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <string_view>
#include <system_error>
#include <type_traits>
#include <utility>

// src/libmosquitto_cpp.c
extern "C" void libmosquitto_cpp_forget_connection(struct mosquitto* mosq, bool forget_id);
extern "C" void libmosquitto_cpp_forget_session(struct mosquitto* mosq);
extern "C" void libmosquitto_cpp_take_newest(struct mosquitto* mosq, struct mosquitto_message* handed);
extern "C" bool libmosquitto_cpp_too_big(struct mosquitto* mosq, std::size_t topic, std::size_t payload);
extern "C" struct mosquitto_message_all* libmosquitto_cpp_take_too_big(struct mosquitto* mosq);
extern "C" int libmosquitto_cpp_free_first(struct mosquitto_message_all** list);
extern "C" void libmosquitto_cpp_drop(struct mosquitto* mosq, int mid, int qos);
extern "C" void libmosquitto_cpp_keep_alive(struct mosquitto* mosq, int seconds);
extern "C" int libmosquitto_cpp_loop(struct mosquitto* mosq, int timeout, int packets);
extern "C" int libmosquitto_cpp_say_goodbye(struct mosquitto* mosq);
extern "C" int libmosquitto_cpp_limit_goodbye(struct mosquitto* mosq, std::time_t* deadline, int seconds);
extern "C" void libmosquitto_cpp_wake(struct mosquitto* mosq);

namespace mosq {

// Everything up to shared::init is shared by the C++17 and C++23 variants below: one object per category, so
// error codes compare equal in a program that mixes both standards.

// What goes wrong on this side: the MOSQ_ERR_* codes that Client can return. MOSQ_ERR_ERRNO is not here: such
// an error has the system's own code (std::system_category() for sockets on Windows, else std::generic_category()).
enum class errc {
    nomem = MOSQ_ERR_NOMEM,
    protocol = MOSQ_ERR_PROTOCOL,
    inval = MOSQ_ERR_INVAL,
    no_conn = MOSQ_ERR_NO_CONN,
    conn_lost = MOSQ_ERR_CONN_LOST,
    payload_size = MOSQ_ERR_PAYLOAD_SIZE,
    not_supported = MOSQ_ERR_NOT_SUPPORTED,
    auth = MOSQ_ERR_AUTH,
    unknown = MOSQ_ERR_UNKNOWN,
    eai = MOSQ_ERR_EAI,
    malformed_utf8 = MOSQ_ERR_MALFORMED_UTF8,
    keepalive = MOSQ_ERR_KEEPALIVE,
    malformed_packet = MOSQ_ERR_MALFORMED_PACKET,
    duplicate_property = MOSQ_ERR_DUPLICATE_PROPERTY,
    qos_not_supported = MOSQ_ERR_QOS_NOT_SUPPORTED,
    oversize_packet = MOSQ_ERR_OVERSIZE_PACKET,
    topic_alias_invalid = MOSQ_ERR_TOPIC_ALIAS_INVALID,
};

// What the broker answered: the MQTT 5 reason codes that mean a failure. The five CONNACK codes of MQTT 3.1.1
// are translated to the same ones.
enum class reason {
    unspecified = MQTT_RC_UNSPECIFIED,
    malformed_packet = MQTT_RC_MALFORMED_PACKET,
    protocol_error = MQTT_RC_PROTOCOL_ERROR,
    implementation_specific = MQTT_RC_IMPLEMENTATION_SPECIFIC,
    unsupported_protocol_version = MQTT_RC_UNSUPPORTED_PROTOCOL_VERSION,
    clientid_not_valid = MQTT_RC_CLIENTID_NOT_VALID,
    bad_username_or_password = MQTT_RC_BAD_USERNAME_OR_PASSWORD,
    not_authorized = MQTT_RC_NOT_AUTHORIZED,
    server_unavailable = MQTT_RC_SERVER_UNAVAILABLE,
    server_busy = MQTT_RC_SERVER_BUSY,
    banned = MQTT_RC_BANNED,
    server_shutting_down = MQTT_RC_SERVER_SHUTTING_DOWN,
    bad_authentication_method = MQTT_RC_BAD_AUTHENTICATION_METHOD,
    keep_alive_timeout = MQTT_RC_KEEP_ALIVE_TIMEOUT,
    session_taken_over = MQTT_RC_SESSION_TAKEN_OVER,
    topic_filter_invalid = MQTT_RC_TOPIC_FILTER_INVALID,
    topic_name_invalid = MQTT_RC_TOPIC_NAME_INVALID,
    packet_id_in_use = MQTT_RC_PACKET_ID_IN_USE,
    packet_id_not_found = MQTT_RC_PACKET_ID_NOT_FOUND,
    receive_maximum_exceeded = MQTT_RC_RECEIVE_MAXIMUM_EXCEEDED,
    topic_alias_invalid = MQTT_RC_TOPIC_ALIAS_INVALID,
    packet_too_large = MQTT_RC_PACKET_TOO_LARGE,
    message_rate_too_high = MQTT_RC_MESSAGE_RATE_TOO_HIGH,
    quota_exceeded = MQTT_RC_QUOTA_EXCEEDED,
    administrative_action = MQTT_RC_ADMINISTRATIVE_ACTION,
    payload_format_invalid = MQTT_RC_PAYLOAD_FORMAT_INVALID,
    retain_not_supported = MQTT_RC_RETAIN_NOT_SUPPORTED,
    qos_not_supported = MQTT_RC_QOS_NOT_SUPPORTED,
    use_another_server = MQTT_RC_USE_ANOTHER_SERVER,
    server_moved = MQTT_RC_SERVER_MOVED,
    shared_subs_not_supported = MQTT_RC_SHARED_SUBS_NOT_SUPPORTED,
    connection_rate_exceeded = MQTT_RC_CONNECTION_RATE_EXCEEDED,
    maximum_connect_time = MQTT_RC_MAXIMUM_CONNECT_TIME,
    subscription_ids_not_supported = MQTT_RC_SUBSCRIPTION_IDS_NOT_SUPPORTED,
    wildcard_subs_not_supported = MQTT_RC_WILDCARD_SUBS_NOT_SUPPORTED,
};

} // namespace mosq

template <>
struct std::is_error_code_enum<mosq::errc> : std::true_type {};
template <>
struct std::is_error_code_enum<mosq::reason> : std::true_type {};

namespace mosq {

// name() "mosquitto"; message() is mosquitto_strerror()'s text.
inline const std::error_category& category() noexcept
{
    struct Category : std::error_category {
        const char* name() const noexcept override { return "mosquitto"; }
        std::string message(int c) const override { return mosquitto_strerror(c); }
    };
    static const Category c;
    return c;
}

// name() "mqtt"; message() is mosquitto_reason_string()'s text.
inline const std::error_category& reasonCategory() noexcept
{
    struct Category : std::error_category {
        const char* name() const noexcept override { return "mqtt"; }
        std::string message(int c) const override { return mosquitto_reason_string(c); }
    };
    static const Category c;
    return c;
}

inline std::error_code make_error_code(errc e) noexcept { return {static_cast<int>(e), category()}; }
inline std::error_code make_error_code(reason r) noexcept { return {static_cast<int>(r), reasonCategory()}; }

struct Error {
    std::error_code code; // compare: e.code == mosq::errc::conn_lost, e.code == mosq::reason::not_authorized
    std::string message;  // code.message()
};

enum class QoS { AtMostOnce = 0, AtLeastOnce = 1, ExactlyOnce = 2 };
enum class Protocol { Mqtt311 = MQTT_PROTOCOL_V311, Mqtt5 = MQTT_PROTOCOL_V5 };

// Published by the broker when the client goes away without disconnect().
struct Will {
    std::string topic;
    std::string payload; // any bytes, at most 65535
    QoS qos = QoS::AtMostOnce;
    bool retain = false;
};

struct Options {
    std::string id;           // empty: the broker chooses one; then cleanSession must be true
    // false: the broker keeps subscriptions and messages for this id between connections. Only in MQTT 3.1.1: in MQTT 5
    // the session ends with the connection, because the wrapper cannot ask for a longer one yet.
    bool cleanSession = true;
    std::optional<std::string> username;
    std::optional<std::string> password; // MQTT 3.1.1 allows it only together with a username
    std::optional<Will> will;
    // 2 to 65535 s. After this time without traffic the client checks that the broker still answers, so a dead
    // connection is noticed within twice as long. It is also the longest wait for the answer in connect().
    // An MQTT 5 broker can choose another value for the connection.
    std::chrono::seconds keepAlive{60};
    Protocol protocol = Protocol::Mqtt311;
};

namespace shared {

// Once per program: mosquitto_lib_init() itself is not safe between threads. No mosquitto_lib_cleanup() on
// purpose: it only calls WSACleanup(), which Windows does at exit, and it would break a Client with static storage.
inline int init()
{
    static const int rc = mosquitto_lib_init();
    return rc;
}

} // namespace shared
} // namespace mosq

// C++23: std::expected and std::span. Older: the header-only tl::expected and span-lite (which
// itself uses std::span in C++20), fetched by CMake and installed next to this header.
// Each variant opens its own inline namespace, so a program mixing C++17 and C++23 targets gets
// distinct symbols instead of one inline function name with two different return types.
#if __has_include(<version>)
#include <version>
#endif
#if defined(__cpp_lib_expected) && __cpp_lib_expected >= 202202L
#include <expected>
#include <span>
namespace mosq { inline namespace cxx23 {
using std::expected;
using std::span;
using std::unexpected;
#else
#include <nonstd/span.hpp>
#include <tl/expected.hpp>
namespace mosq { inline namespace cxx17 {
using nonstd::span;
using tl::expected;
using tl::unexpected;
#endif

template <class T>
using Result = expected<T, Error>;

// The exception API for every function: throws std::system_error, whose what() is Error::message.
template <class T>
T orThrow(Result<T> r)
{
    if (!r)
        throw std::system_error(r.error().code);
    if constexpr (!std::is_void_v<T>)
        return std::move(*r);
}

namespace detail {

// Call it right after the C function: MOSQ_ERR_ERRNO means "see errno".
inline std::error_code codeOf(int rc)
{
    const int e = errno;
    if (rc != MOSQ_ERR_ERRNO)
        return {rc, category()};
    if (e == 0) // the connection was closed inside a packet: C reports a system error, but there is none
        return errc::conn_lost;
#ifdef _WIN32
    if (e >= 10000) // C copies WSAGetLastError() to errno
        return {e, std::system_category()};
#endif
    return {e, std::generic_category()};
}

inline unexpected<Error> fail(std::error_code code) { return unexpected<Error>(Error{code, code.message()}); }
inline unexpected<Error> fail(int rc) { return fail(codeOf(rc)); }

// MQTT stores the length of a text in 16 bits, and C stops at a NUL. C does not check the password, nor an id of
// 65536 bytes: it would send a wrong length and part of its own memory.
inline bool fits(std::string_view text) { return text.size() <= 65535 && text.find('\0') == text.npos; }

} // namespace detail

struct Message {
    std::string_view topic;
    span<const std::uint8_t> payload;
    QoS qos;
    bool retain; // stored by the broker earlier, not published just now

    std::string_view text() const { return {reinterpret_cast<const char*>(payload.data()), payload.size()}; }
};

// The part of a Client that any thread may use at any time, and that every handler gets.
class Control {
public:
    Control(const Control&) = delete;
    Control& operator=(const Control&) = delete;

    // Queues a message and returns its id for Handlers::published. The loop sends it.
    // QoS 1 and 2: once accepted here, it is sent again after a reconnect until the broker confirms it. If the broker
    // has not kept the session, even a QoS 2 message can then reach the others twice. An MQTT 5 broker can by then have
    // a lower limit: a message too big for it is dropped, and `published` gets oversize_packet.
    // Errors: no_conn (always before `connected` and after `disconnected`), inval (topic empty, too long or with
    // a wildcard), malformed_utf8, payload_size, qos_not_supported and oversize_packet (the broker's limits).
    Result<int> publish(std::string_view topic, span<const std::uint8_t> payload, QoS qos = QoS::AtMostOnce,
                        bool retain = false)
    {
        // The rest of the packet takes up to 5 bytes. C checks too late: it keeps such a QoS 1 or 2 message.
        if (payload.size() > MQTT_MAX_PAYLOAD - 5 - std::min<std::size_t>(topic.size(), 65535))
            return detail::fail(MOSQ_ERR_PAYLOAD_SIZE);
        return send(topic, [&](const char* t, int* mid) {
            int rc = mosquitto_publish(mosq_, mid, t, static_cast<int>(payload.size()), payload.data(),
                                       static_cast<int>(qos), retain);
            // The connection has broken just now. C says so, but it has queued a QoS 1 or 2 message.
            if (rc == MOSQ_ERR_NO_CONN && qos != QoS::AtMostOnce)
                rc = MOSQ_ERR_SUCCESS;
            if (!rc && qos != QoS::AtMostOnce && libmosquitto_cpp_too_big(mosq_, topic.size(), payload.size()))
                rc = MOSQ_ERR_OVERSIZE_PACKET;
            if (rc && *mid) // C can keep it also after another error, such as oversize_packet
                libmosquitto_cpp_drop(mosq_, *mid, static_cast<int>(qos));
            return rc;
        });
    }
    Result<int> publish(std::string_view topic, std::string_view payload, QoS qos = QoS::AtMostOnce,
                        bool retain = false)
    {
        return publish(topic,
                       span<const std::uint8_t>(reinterpret_cast<const std::uint8_t*>(payload.data()), payload.size()),
                       qos, retain);
    }

    // Queues the request and returns its id for Handlers::subscribed: only that handler tells whether the broker
    // agreed. Errors: no_conn, inval (filter empty, too long, with '+' or '#' in a wrong place), malformed_utf8,
    // oversize_packet.
    Result<int> subscribe(std::string_view filter, QoS qos = QoS::AtMostOnce)
    {
        return send(filter, [&](const char* f, int* mid) {
            return mosquitto_subscribe(mosq_, mid, f, static_cast<int>(qos));
        });
    }

    // Errors: as subscribe().
    Result<int> unsubscribe(std::string_view filter)
    {
        return send(filter, [&](const char* f, int* mid) { return mosquitto_unsubscribe(mosq_, mid, f); });
    }

    // Asks for a clean end; the loop does it: sends what is queued, tells the broker (which then drops the last
    // will) and calls `disconnected`. run() returns then, also when it was waiting to reconnect.
    // Messages may still come until the broker closes the connection, at most keepAlive after the last packet has been
    // sent. It does not wait for the broker to confirm QoS 1 and 2 messages: those are sent again after the next
    // connect(). Wait for `published` if they must arrive now.
    void disconnect()
    {
        {
            const std::lock_guard<std::mutex> lock(mutex_);
            leaving_ = true;
            online_ = false;
        }
        left_.notify_all();
        libmosquitto_cpp_wake(mosq_);
    }

protected:
    explicit Control(struct mosquitto* mosq) noexcept : mosq_(mosq) {}
    ~Control()
    {
        if (mosq_)
            libmosquitto_cpp_forget_connection(mosq_, false); // C does not free the topic aliases
        mosquitto_destroy(mosq_);
    }

    template <class F>
    Result<int> send(std::string_view text, F f)
    {
        if (!detail::fits(text))
            return detail::fail(MOSQ_ERR_INVAL);
        const std::string s(text);
        int mid = 0;
        // Held during the C call, so that nothing is queued while the loop reconnects: C would send it before
        // CONNECT, and the broker would hang up.
        const std::lock_guard<std::mutex> lock(mutex_);
        if (!online_)
            return detail::fail(MOSQ_ERR_NO_CONN);
        if (const int rc = f(s.c_str(), &mid))
            return detail::fail(rc);
        return mid;
    }

    struct mosquitto* mosq_;
    std::mutex mutex_; // guards the two flags
    std::condition_variable left_;
    bool online_ = false;  // between the broker's consent and the end of the connection
    bool leaving_ = false; // disconnect() was called after the last connect()
};

// Any of them may stay empty. They run in the thread that is in connect(), loop() or run(), one at a time, never
// in publish() and the like. A handler may use its Control, move the Client or destroy it (then the connection
// is closed at once and no handler is called any more).
// A handler may throw: connect(), loop() or run() throws the same exception once C has returned, after the
// handlers of the events that came with it (of several exceptions, the first). The connection stays open.
struct Handlers {
    // The broker has accepted the connection, also after a reconnect in run(): the place to subscribe.
    // `sessionPresent`: it still has the subscriptions of the previous connection (cleanSession = false).
    std::function<void(Control&, bool sessionPresent)> connected;
    // The connection has ended, or the broker has refused it. `why` is empty after disconnect(), else an errc,
    // the system's error, or the broker's reason.
    std::function<void(Control&, std::error_code why)> disconnected;
    // The views are valid only during the call. A QoS 1 message is confirmed to the broker only after it, by the loop.
    std::function<void(Control&, const Message&)> message;
    // The message is on its way (QoS 0) or the broker has confirmed it (QoS 1 and 2); `rejected` is the reason if
    // it did not take it (MQTT 5 only), or errc::oversize_packet: after a reconnect the message is too big for the
    // broker and will not be sent again. With another thread in run() this can come before publish() returns `mid`.
    std::function<void(Control&, int mid, std::error_code rejected)> published;
    // The broker's answer to subscribe(): the QoS it grants, or its reason for refusing.
    std::function<void(Control&, int mid, const Result<QoS>& granted)> subscribed;
};

namespace detail {

enum class Phase { Idle, Running, Abandoned }; // Running: in connect(), loop() or run(). Abandoned: no Client any more

// The object C holds as user data. On the heap, so it stays put when the Client moves.
struct State : Control {
    State(Handlers h, const Options& o)
        : Control(mosquitto_new(o.id.empty() ? nullptr : o.id.c_str(), o.cleanSession, this)), handlers(std::move(h)),
          keepAlive(static_cast<int>(o.keepAlive.count())), idFromBroker(o.id.empty())
    {
    }

    int configure(const Options& o)
    {
        // Queued packets are sent by the loop only, so publish() never calls a handler, and it is safe to call it
        // from any thread.
        mosquitto_threaded_set(mosq_, true);
        mosquitto_connect_with_flags_callback_set(mosq_, onConnect);
        mosquitto_disconnect_callback_set(mosq_, onDisconnect);
        mosquitto_message_callback_set(mosq_, onMessage);
        mosquitto_publish_v5_callback_set(mosq_, onPublish);
        mosquitto_subscribe_callback_set(mosq_, onSubscribe);
        int rc = mosquitto_int_option(mosq_, MOSQ_OPT_PROTOCOL_VERSION, static_cast<int>(o.protocol));
        if (!rc)
            rc = mosquitto_username_pw_set(mosq_, o.username ? o.username->c_str() : nullptr,
                                           o.password ? o.password->c_str() : nullptr);
        if (!rc && o.will)
            rc = mosquitto_will_set(mosq_, o.will->topic.c_str(),
                                    static_cast<int>(std::min<std::size_t>(o.will->payload.size(), INT_MAX)),
                                    o.will->payload.data(), static_cast<int>(o.will->qos), o.will->retain);
        return rc;
    }

    // Opens the TCP connection. Closes the previous one if it is still open.
    Result<void> open()
    {
        {
            const std::lock_guard<std::mutex> lock(mutex_);
            online_ = false;
        }
        accepted = saidGoodbye = false;
        goodbyeEnd = 0;
        libmosquitto_cpp_forget_connection(mosq_, idFromBroker);
        if (const int rc = mosquitto_connect(mosq_, host.c_str(), port, keepAlive))
            return fail(rc);
        return {};
    }

    // One loop of C. An error: there is no connection, or it has ended other than by disconnect().
    Result<void> step(std::chrono::milliseconds timeout)
    {
        if (mosquitto_socket(mosq_) == -1)
            return fail(MOSQ_ERR_NO_CONN);
        ended.reset();
        refused.clear();
        int rc = MOSQ_ERR_SUCCESS;
        if (leaving() && !std::exchange(saidGoodbye, true))
            rc = libmosquitto_cpp_say_goodbye(mosq_);
        if (!rc && saidGoodbye)
            rc = libmosquitto_cpp_limit_goodbye(mosq_, &goodbyeEnd, keepAlive);
        // connect() ends with CONNACK. Later not one packet at a time: when the broker sends DISCONNECT and closes the
        // connection, an answer to an earlier packet could destroy the reason before it is read.
        if (!rc)
            rc = libmosquitto_cpp_loop(mosq_, static_cast<int>(std::clamp<long long>(timeout.count(), 0, INT_MAX)),
                                       accepted ? 20 : 1);
        std::error_code why = codeOf(rc);
        if (ended) {
            bool asked;
            {
                const std::lock_guard<std::mutex> lock(mutex_);
                online_ = false;
                asked = leaving_;
            }
            if (asked)
                why.clear();
            else if (refused) // C: MOSQ_ERR_CONN_REFUSED or, in MQTT 5, MOSQ_ERR_PROTOCOL
                why = refused;
            else if (!rc) // the broker's DISCONNECT packet; without a reason it still was not our wish
                why = *ended ? std::error_code(*ended, reasonCategory()) : errc::conn_lost;
            call(handlers.disconnected, why);
        }
        if (exception)
            std::rethrow_exception(std::exchange(exception, nullptr));
        if (phase == Phase::Abandoned)
            return fail(MOSQ_ERR_NO_CONN);
        if (why)
            return fail(why);
        return {};
    }

    // Not leavingWithin() for no time: with MinGW that still takes a tick of the Windows clock, 15 ms in every step.
    bool leaving()
    {
        const std::lock_guard<std::mutex> lock(mutex_);
        return leaving_;
    }

    // Waits until disconnect() is called, at most `time`; true if it was.
    bool leavingWithin(std::chrono::milliseconds time)
    {
        std::unique_lock<std::mutex> lock(mutex_);
        return left_.wait_for(lock, time, [this] { return leaving_; });
    }

    // No exception may cross the C frames: it is kept here and rethrown when C has returned.
    template <class Handler, class... Args>
    void call(const Handler& handler, const Args&... args) noexcept
    {
        if (!handler || phase == Phase::Abandoned)
            return;
        try {
            handler(*this, args...);
        } catch (...) {
            if (!exception)
                exception = std::current_exception();
        }
    }

    static void onConnect(struct mosquitto*, void* self, int code, int flags)
    {
        State& s = *static_cast<State*>(self);
        if (code != 0) {
            s.refused = refusal(code);
            return;
        }
        const bool sessionPresent = (flags & 1) != 0;
        if (!sessionPresent)
            libmosquitto_cpp_forget_session(s.mosq_);
        libmosquitto_cpp_keep_alive(s.mosq_, s.keepAlive);
        struct mosquitto_message_all* tooBig;
        {
            const std::lock_guard<std::mutex> lock(s.mutex_);
            if (s.leaving_)
                return; // connect() goes on until the broker hangs up
            tooBig = libmosquitto_cpp_take_too_big(s.mosq_);
            s.online_ = true;
        }
        s.accepted = true;
        s.call(s.handlers.connected, sessionPresent);
        while (const int mid = libmosquitto_cpp_free_first(&tooBig))
            s.call(s.handlers.published, mid, std::error_code(errc::oversize_packet));
    }
    // Only notes it: C can call this twice for one connection, and step() knows more about the reason.
    static void onDisconnect(struct mosquitto*, void* self, int code)
    {
        State& s = *static_cast<State*>(self);
        if (!s.ended)
            s.ended = code;
    }
    static void onMessage(struct mosquitto*, void* self, const struct mosquitto_message* m)
    {
        State& s = *static_cast<State*>(self);
        if (m->qos == 2)
            libmosquitto_cpp_take_newest(s.mosq_, const_cast<struct mosquitto_message*>(m)); // C frees it after this
        s.call(s.handlers.message,
               Message{m->topic,
                       {static_cast<const std::uint8_t*>(m->payload), static_cast<std::size_t>(m->payloadlen)},
                       static_cast<QoS>(m->qos),
                       m->retain});
    }
    static void onPublish(struct mosquitto*, void* self, int mid, int code, const mosquitto_property*)
    {
        State& s = *static_cast<State*>(self);
        s.call(s.handlers.published, mid, code >= 0x80 ? std::error_code(code, reasonCategory()) : std::error_code());
    }
    static void onSubscribe(struct mosquitto*, void* self, int mid, int, const int* codes) // at least one code
    {
        State& s = *static_cast<State*>(self);
        if (*codes <= 2)
            s.call(s.handlers.subscribed, mid, Result<QoS>(static_cast<QoS>(*codes)));
        else
            s.call(s.handlers.subscribed, mid, Result<QoS>(fail(std::error_code(*codes, reasonCategory()))));
    }

    static std::error_code refusal(int connack)
    {
        switch (connack) {
        case 1: return reason::unsupported_protocol_version;
        case 2: return reason::clientid_not_valid;
        case 3: return reason::server_unavailable;
        case 4: return reason::bad_username_or_password;
        case 5: return reason::not_authorized;
        }
        return connack >= 0x80 ? std::error_code(connack, reasonCategory()) : reason::unspecified;
    }

    using Control::leaving_;
    using Control::mosq_;
    using Control::mutex_;
    Handlers handlers;
    std::string host;
    std::uint16_t port = 0;
    int keepAlive;
    bool idFromBroker; // Options::id is empty
    std::atomic<Phase> phase{Phase::Idle};
    // The rest is used only by the thread in the loop.
    bool accepted = false;     // the broker's consent has come
    bool saidGoodbye = false;  // DISCONNECT is in the queue
    std::time_t goodbyeEnd = 0; // how long to wait for the broker after it, on the clock of C; 0: not sent yet
    std::optional<int> ended;  // the code of the first on_disconnect in this step
    std::error_code refused;   // the broker's reason in CONNACK in this step
    std::exception_ptr exception;
};

// One thread at a time in connect(), loop() or run(), and none from inside a handler.
class Running {
public:
    explicit Running(State* s) noexcept : state_(s)
    {
        Phase idle = Phase::Idle;
        if (s && !s->phase.compare_exchange_strong(idle, Phase::Running))
            state_ = nullptr;
    }
    ~Running()
    {
        if (state_ && state_->phase.exchange(Phase::Idle) == Phase::Abandoned)
            delete state_;
    }
    Running(const Running&) = delete;
    Running& operator=(const Running&) = delete;

    explicit operator bool() const noexcept { return state_ != nullptr; }
    State* operator->() const noexcept { return state_; }

private:
    State* state_;
};

// While C is on the stack it still needs the State, so then ~Running deletes it.
struct Close {
    void operator()(State* s) const
    {
        s->disconnect(); // so that run() ends; without a loop nothing is sent
        if (s->phase.exchange(Phase::Abandoned) == Phase::Idle)
            delete s;
    }
};

} // namespace detail

// An MQTT client. Move-only. The destructor closes the connection at once, without telling the broker, which then
// publishes the last will: for a clean end call disconnect() and let the loop finish.
// publish(), subscribe(), unsubscribe() and disconnect() may be called from any thread, also while another one is
// in run(). The rest, moving and destroying included, needs a Client that no other thread is using.
// Every function gives errc::inval on a moved-from object; connect(), loop() and run() also when called from
// inside a handler or while another thread is in one of them.
class Client {
public:
    // Opens no connection yet. Errors: inval (a text over 65535 bytes or with a NUL inside; keepAlive out of
    // range; no id with cleanSession = false; password without username in MQTT 3.1.1; a wrong topic or QoS in
    // the last will), malformed_utf8, payload_size (last will over 65535 bytes), nomem.
    static Result<Client> create(Handlers handlers, const Options& options = {})
    {
        using detail::fail;
        using detail::fits;
        const Will* will = options.will ? &*options.will : nullptr;
        if (const int rc = shared::init())
            return fail(rc);
        if (!fits(options.id) || (options.username && !fits(*options.username))
            || (options.password && !fits(*options.password)) || (will && !fits(will->topic))
            || (options.id.empty() && !options.cleanSession)
            || options.keepAlive.count() < 2 || options.keepAlive.count() > 65535 // C takes 0, but then never waits
            || (will && (will->qos < QoS::AtMostOnce || will->qos > QoS::ExactlyOnce))) // C sends a broken CONNECT
            return fail(MOSQ_ERR_INVAL);
        if (mosquitto_validate_utf8(options.id.c_str(), static_cast<int>(options.id.size())))
            return fail(MOSQ_ERR_MALFORMED_UTF8); // mosquitto_new() would fail without a reason
        Client client(new detail::State(std::move(handlers), options));
        if (!client.state_->mosq_)
            return fail(MOSQ_ERR_NOMEM);
        if (const int rc = client.state_->configure(options))
            return fail(rc);
        return client;
    }

    // Opens the connection and waits until the broker accepts it. Handlers can already run here.
    // Blocks for as long as the system looks up the name and tries to connect, then at most keepAlive for the
    // broker's answer. Drops the previous connection if there still is one, without calling `disconnected`.
    // QoS 1 and 2 messages that no broker has confirmed yet go to this one, also if it is another one: for a fresh
    // start create a new Client.
    // Errors: the broker's mosq::reason, eai (unknown host), the system's error, no_conn (disconnect() was called
    // meanwhile), inval (empty host), not_supported (port 0), and those of loop().
    Result<void> connect(std::string_view host, std::uint16_t port = 1883)
    {
        const detail::Running state(state_.get());
        if (!state || host.empty() || !detail::fits(host))
            return detail::fail(MOSQ_ERR_INVAL);
        {
            const std::lock_guard<std::mutex> lock(state->mutex_);
            state->leaving_ = false;
        }
        if (state->host != host || state->port != port)
            libmosquitto_cpp_forget_session(state->mosq_);
        state->host = host;
        state->port = port;
        Result<void> r = state->open();
        while (r && !state->accepted)
            r = state->step(std::chrono::seconds(1));
        return r;
    }

    // Sends what is waiting, and receives about 20 packets at most. If there is nothing, waits for it, at most
    // `timeout` (less when something was published since, or to keep the connection alive; not at all if it is below
    // 0). Call it all the time.
    // An error means that the connection has ended, with the same code as `disconnected` gets: errc::conn_lost,
    // keepalive, protocol, malformed_packet, ..., the system's error or the broker's mosq::reason. Without a
    // connection, also after disconnect() has been completed: no_conn.
    Result<void> loop(std::chrono::milliseconds timeout = std::chrono::seconds(1))
    {
        const detail::Running state(state_.get());
        if (!state)
            return detail::fail(MOSQ_ERR_INVAL);
        return state->step(timeout);
    }

    // Calls loop() until disconnect(), and connects again 1 s after the connection ends or cannot be opened (which
    // calls no handler), also when the broker refuses it (to give up, call disconnect() in `disconnected`).
    // It needs a connect() before, which may have failed. For work in the background, call it in your own std::thread.
    // Success after disconnect(). Errors that a new connection does not cure: protocol, auth, inval, nomem,
    // not_supported, unknown; no_conn without a connect() before.
    Result<void> run()
    {
        const detail::Running state(state_.get());
        if (!state)
            return detail::fail(MOSQ_ERR_INVAL);
        if (state->host.empty())
            return detail::fail(MOSQ_ERR_NO_CONN);
        for (;;) {
            Result<void> r = state->step(std::chrono::seconds(1));
            while (!r) {
                const std::error_code e = r.error().code;
                if (e == errc::protocol || e == errc::auth || e == errc::inval || e == errc::nomem
                    || e == errc::not_supported || e == errc::unknown)
                    return r;
                if (state->leavingWithin(std::chrono::seconds(1)))
                    return {};
                r = state->open();
            }
        }
    }

    // As in Control.
    Result<int> publish(std::string_view topic, span<const std::uint8_t> payload, QoS qos = QoS::AtMostOnce,
                        bool retain = false)
    {
        return state_ ? state_->publish(topic, payload, qos, retain) : detail::fail(MOSQ_ERR_INVAL);
    }
    Result<int> publish(std::string_view topic, std::string_view payload, QoS qos = QoS::AtMostOnce,
                        bool retain = false)
    {
        return state_ ? state_->publish(topic, payload, qos, retain) : detail::fail(MOSQ_ERR_INVAL);
    }
    Result<int> subscribe(std::string_view filter, QoS qos = QoS::AtMostOnce)
    {
        return state_ ? state_->subscribe(filter, qos) : detail::fail(MOSQ_ERR_INVAL);
    }
    Result<int> unsubscribe(std::string_view filter)
    {
        return state_ ? state_->unsubscribe(filter) : detail::fail(MOSQ_ERR_INVAL);
    }
    void disconnect()
    {
        if (state_)
            state_->disconnect();
    }

private:
    explicit Client(detail::State* state) noexcept : state_(state) {}
    std::unique_ptr<detail::State, detail::Close> state_;
};

}} // namespace mosq::cxx23 or mosq::cxx17
