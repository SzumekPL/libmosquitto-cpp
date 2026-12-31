#undef NDEBUG // asserts run in Release too
#include "broker.hpp"

#include <mosquitto.hpp>

#include <algorithm>
#include <array>
#include <cassert>
#include <cstdio>
#include <cstdlib>
#include <mutex>
#include <random>
#include <set>
#include <thread>
#ifdef _MSC_VER
#include <crtdbg.h>
#endif

// Every scenario runs twice against the same fake broker, through the raw C API and through the wrapper, and must
// give the same events, error codes and bytes on the wire. The wrapper differs from C on purpose in these places;
// each one is asserted in the function named after it:
//  1. offline: publish() without a connection keeps nothing. C returns MOSQ_ERR_NO_CONN, but sends a QoS 1 or 2
//     message after the next connect.
//  2. options, badTexts: a text with a NUL inside or over 65535 bytes, a keep-alive of 0 (C then never waits) and
//     a last will with QoS 3 give errc::inval. C cuts the text or sends a broken packet.
//  3. options: an id that is not UTF-8 gives errc::malformed_utf8. mosquitto_new() returns NULL without a reason.
//  4. disconnectFromHandlers: disconnect() really sends DISCONNECT, also when messages are waiting, and is reported
//     as a clean end. C hangs up without it, and reports MOSQ_ERR_CONN_LOST.
//  5. newConnection, leftovers: what the previous broker has sent is forgotten. C reads old bytes as a part of the
//     new connection, and keeps the old broker's limits, topic aliases, unfinished QoS 2 messages (it hands them out
//     in place of the new broker's) and the client id it chose.
//  6. brokerDisconnects: one `disconnected` for one connection. C can call it twice.
//  7. longQueue: disconnect() first sends all that is queued. C hangs up on a packet that comes in meanwhile.
//  8. oneByteTooBig, lowerLimit: a message too big for the broker is refused at once and not kept, or reported to
//     `published` if the limit got lower after a reconnect. C can send it after a reconnect, or accept it and never
//     send it nor the ones after it.
//  9. compared() translates: an end inside a packet is errc::conn_lost, where C says "see errno" with errno 0;
//     a refusal is the broker's reason also in the return code, where C has MOSQ_ERR_CONN_REFUSED or, in MQTT 5,
//     MOSQ_ERR_PROTOCOL; the codes 1 to 5 of MQTT 3.1.1 become the matching codes of MQTT 5.
// 10. unfinishedPublish: a broker without our session gets an unconfirmed QoS 2 message again. C sends only the end
//     of the handshake, so the message is lost, and yet C calls it published.
// 11. repeatedMessage: a QoS 2 message that the broker repeats is handed out once. C hands it out again in place of
//     the next one with the same id.
// 12. running, silentBroker: loop() with a time below 0 does not wait, where C waits for a second. A long one ends in
//     time for the keep-alive that an MQTT 5 broker has chosen; C sticks to its own until it has sent something. While
//     the broker sends without a pause, C can stay in one call and not notice disconnect().

namespace {

using namespace std::chrono_literals;
using namespace std::string_literals;
using mosq::Client;
using mosq::Control;
using mosq::errc;
using mosq::Handlers;
using mosq::Message;
using mosq::Options;
using mosq::QoS;
using mosq::reason;
using Log = std::vector<std::string>;

const std::string host = "127.0.0.1";
const std::error_code ok;

std::string show(std::error_code c) { return c ? std::string(c.category().name()) + ":" + std::to_string(c.value()) : "ok"; }
template <class T>
std::error_code codeOf(const mosq::Result<T>& r) { return r ? ok : r.error().code; }

// Loops until the connection ends, and says why.
std::error_code end(Client& c)
{
    mosq::Result<void> r;
    while (r)
        r = c.loop();
    return r.error().code;
}

// What a client does in its `connected` handler.
struct Step {
    char what; // p: publish, s: subscribe, u: unsubscribe
    std::string topic;
    std::string payload = "";
    int qos = 0;
    bool retain = false;
};

Options optionsFor(bool v5)
{
    Options o;
    o.id = "x";
    o.protocol = v5 ? mosq::Protocol::Mqtt5 : mosq::Protocol::Mqtt311;
    return o;
}

// The same log of events from C...
struct Raw {
    Raw(const Options& o, std::vector<Step> s) : steps(std::move(s))
    {
        m = mosquitto_new(o.id.c_str(), o.cleanSession, this);
        assert(m);
        mosquitto_threaded_set(m, true); // as the wrapper; without it C also tells an MQTT 5 broker about its errors
        mosquitto_int_option(m, MOSQ_OPT_PROTOCOL_VERSION, static_cast<int>(o.protocol));
        mosquitto_connect_with_flags_callback_set(m, [](mosquitto*, void* p, int rc, int flags) {
            Raw& r = *static_cast<Raw*>(p);
            if (rc) {
                r.refused = rc;
                return;
            }
            r.log.push_back("connected " + std::to_string(flags & 1));
            for (const Step& a : r.steps) {
                int mid = 0;
                const int e = a.what == 'p'   ? mosquitto_publish(r.m, &mid, a.topic.c_str(), static_cast<int>(a.payload.size()),
                                                                  a.payload.data(), a.qos, a.retain)
                              : a.what == 's' ? mosquitto_subscribe(r.m, &mid, a.topic.c_str(), a.qos)
                                              : mosquitto_unsubscribe(r.m, &mid, a.topic.c_str());
                r.log.push_back(a.what + " "s + (e ? "mosquitto:" + std::to_string(e) : std::to_string(mid)));
            }
        });
        mosquitto_disconnect_callback_set(m, [](mosquitto*, void* p, int rc) {
            Raw& r = *static_cast<Raw*>(p);
            if (!r.ended)
                r.ended = rc;
        });
        mosquitto_message_callback_set(m, [](mosquitto*, void* p, const mosquitto_message* g) {
            static_cast<Raw*>(p)->log.push_back("message " + std::string(g->topic) + " "
                                                + std::string(static_cast<const char*>(g->payload), static_cast<std::size_t>(g->payloadlen))
                                                + " " + std::to_string(g->qos) + (g->retain ? " retain" : ""));
        });
        mosquitto_publish_v5_callback_set(m, [](mosquitto*, void* p, int mid, int rc, const mosquitto_property*) {
            static_cast<Raw*>(p)->log.push_back("published " + std::to_string(mid) + " " + (rc >= 128 ? "mqtt:" + std::to_string(rc) : "ok"));
        });
        mosquitto_subscribe_callback_set(m, [](mosquitto*, void* p, int mid, int, const int* codes) {
            static_cast<Raw*>(p)->log.push_back("subscribed " + std::to_string(mid) + " "
                                                + (codes[0] > 2 ? "mqtt:" + std::to_string(codes[0]) : std::to_string(codes[0])));
        });
    }
    ~Raw() { mosquitto_destroy(m); }

    void run(std::uint16_t port, int keepAlive)
    {
        int rc = mosquitto_connect(m, host.c_str(), port, keepAlive);
        assert(rc == 0);
        while (!ended && !rc)
            rc = mosquitto_loop(m, 1000, 1);
        const int e = errno;
        std::string why = "mosquitto:" + std::to_string(rc);
        if (refused) { // see 9. above
            const int v311[] = {0, 0x84, 0x85, 0x88, 0x86, 0x87};
            why = "mqtt:" + std::to_string(*refused <= 5 ? v311[*refused] : *refused < 128 ? 0x80 : *refused);
        } else if (rc == MOSQ_ERR_ERRNO) {
            why = e == 0 ? "mosquitto:7" : "errno:" + std::to_string(e);
        } else if (rc == 0) {
            why = *ended ? "mqtt:" + std::to_string(*ended) : "mosquitto:7";
        }
        log.push_back("disconnected " + why);
        log.push_back("end " + why);
    }

    mosquitto* m;
    std::vector<Step> steps;
    std::optional<int> ended, refused;
    Log log;
};

// ... and from the wrapper.
Handlers logging(Log& log, std::vector<Step> steps = {})
{
    Handlers h;
    h.connected = [&log, steps = std::move(steps)](Control& c, bool present) {
        log.push_back("connected " + std::to_string(present));
        for (const Step& a : steps) {
            const auto r = a.what == 'p'   ? c.publish(a.topic, a.payload, static_cast<QoS>(a.qos), a.retain)
                           : a.what == 's' ? c.subscribe(a.topic, static_cast<QoS>(a.qos))
                                           : c.unsubscribe(a.topic);
            log.push_back(a.what + " "s + (r ? std::to_string(*r) : show(r.error().code)));
        }
    };
    h.disconnected = [&log](Control&, std::error_code why) { log.push_back("disconnected " + show(why)); };
    h.message = [&log](Control&, const Message& m) {
        assert(m.payload.size() == m.text().size());
        log.push_back("message " + std::string(m.topic) + " " + std::string(m.text()) + " "
                      + std::to_string(static_cast<int>(m.qos)) + (m.retain ? " retain" : ""));
    };
    h.published = [&log](Control&, int mid, std::error_code rejected) {
        log.push_back("published " + std::to_string(mid) + " " + show(rejected));
    };
    h.subscribed = [&log](Control&, int mid, const mosq::Result<QoS>& granted) {
        log.push_back("subscribed " + std::to_string(mid) + " "
                      + (granted ? std::to_string(static_cast<int>(*granted)) : show(granted.error().code)));
    };
    return h;
}

// Until the connection ends. The error of connect() or loop() is the last entry.
Log runWrapper(const Options& o, std::uint16_t port, std::vector<Step> steps = {})
{
    Log log;
    Client c = mosq::orThrow(Client::create(logging(log, std::move(steps)), o));
    mosq::Result<void> r = c.connect(host, port);
    while (r)
        r = c.loop();
    log.push_back("end " + show(r.error().code));
    assert(r.error().message == r.error().code.message());
    assert(c.loop().error().code == errc::no_conn);
    return log;
}

void print(const Log& log)
{
    for (const std::string& s : log)
        std::fprintf(stderr, "    %.200s\n", s.c_str());
}

// Runs the script for C and for the wrapper, and gives the common log. The bytes must be the same if the broker ends
// the connection: when the client does, it depends on timing how many of its packets have left before.
Log compared(const Options& o, const std::function<void(Peer&)>& script, const std::vector<Step>& steps = {},
             bool compareBytes = true)
{
    Broker broker([&](Peer& p, int) { script(p); });
    Raw raw(o, steps);
    raw.run(broker.port, static_cast<int>(o.keepAlive.count()));
    const Log log = runWrapper(o, broker.port, steps);
    broker.join();
    const bool sameBytes = !compareBytes || broker.got[0] == broker.got[1] || log.back() != "end mosquitto:7";
    if (log != raw.log || !sameBytes) {
        std::fprintf(stderr, "C:\n");
        print(raw.log);
        std::fprintf(stderr, "wrapper:\n");
        print(log);
        std::fprintf(stderr, "bytes received by the broker: %zu and %zu\n", broker.got[0].size(), broker.got[1].size());
    }
    assert(log == raw.log);
    assert(sameBytes);
    return log;
}

void codes()
{
    // Every value C has is either in errc or cannot come out of a Client.
    assert(static_cast<int>(errc::conn_lost) == 7 && errc::conn_lost == std::error_code(7, mosq::category()));
    for (int c = 0; c < 40; ++c)
        assert(std::error_code(c, mosq::category()).message() == mosquitto_strerror(c));
    for (int c = 0x80; c < 0xA3; ++c)
        assert(std::error_code(c, mosq::reasonCategory()).message() == mosquitto_reason_string(c));
    assert(std::error_code(reason::not_authorized).message() == "Not authorized");
    // The same number in two categories is two different errors.
    assert(std::error_code(135, mosq::category()) != reason::not_authorized);

    assert(mosq::orThrow(mosq::Result<int>(5)) == 5);
    try {
        mosq::orThrow(mosq::Result<void>(mosq::detail::fail(reason::banned)));
        assert(false);
    } catch (const std::system_error& e) {
        assert(e.code() == reason::banned && e.what() == std::error_code(reason::banned).message());
    }
}

void goodTraffic()
{
    const std::string topic = "zażółć/\xf0\x9f\x98\x80";
    for (const bool v5 : {false, true}) {
        const Options o = optionsFor(v5);
        const std::string big(300000, 'b');
        const Log log = compared(o, [&](Peer& p) {
            p.packet();
            p.send(connack(v5) + message(v5, "a", "") + message(v5, topic, "one"s + '\0' + "two", 0, true)
                   + message(v5, "q1", "x", 1, false, 7));
            assert(p.packet().body.substr(0, 2) == u16(7)); // PUBACK
            p.send(message(v5, "q2", big, 2, false, 8));
            assert(p.packet().header == 0x50);
            p.send(packetOf(0x62, u16(8)));
            assert(p.packet().header == 0x70);
            p.finish();
        });
        assert((log == Log{"connected 0", "message a  0", "message " + topic + " one"s + '\0' + "two 0 retain",
                           "message q1 x 1", "message q2 " + big + " 2", "disconnected mosquitto:7", "end mosquitto:7"}));

        for (const int code : {0, 1, 2, 3, 0x7f, 0x80, 0x87, 0xff}) {
            const std::vector<Step> steps = {{'p', "a", "0"}, {'p', "b", "1", 1, true}, {'p', topic, "", 2},
                                             {'s', "a/+/#", "", 1}, {'u', "a"}, {'p', "c", big, 1}};
            const Log all = compared(o, [&](Peer& p) {
                p.packet();
                p.send(connack(v5));
                // The two parts of QoS 2 need one more packet, except when MQTT 5 rejects the message.
                p.serve(v5, v5 && code >= 0x80 ? 6 : 7, code);
                p.finish();
            }, steps);
            // MQTT 5 has only some of these codes, and C hangs up on the rest.
            if (!v5 || code == 0 || code == 0x80 || code == 0x87)
                assert(all.size() == 1 + 6 + 5 + 2);
            else
                assert(all.back() == "end mosquitto:2");
        }
    }
    // Codes from 1 to 127 are not a refusal: here "no matching subscribers".
    const std::vector<Step> steps = {{'p', "a", "1", 1}, {'p', "b", "2", 2}};
    const Log nobody = compared(optionsFor(true), [](Peer& p) {
        p.packet();
        p.send(connack(true));
        p.serve(true, 3, 0x10);
        p.finish();
    }, steps);
    assert((nobody == Log{"connected 0", "p 1", "p 2", "published 1 ok", "published 2 ok", "disconnected mosquitto:7",
                          "end mosquitto:7"}));
    // The session is present only if the client asked for it.
    for (const bool v5 : {false, true})
        for (const bool clean : {false, true}) {
            Options o = optionsFor(v5);
            o.cleanSession = clean;
            const Log log = compared(o, [&](Peer& p) {
                p.packet();
                p.send(connack(v5, 0, 1));
                p.finish();
            });
            assert(log[0] == (clean ? "disconnected mosquitto:2" : "connected 1"));
        }
}

void refusals()
{
    for (const bool v5 : {false, true})
        for (int code = 1; code < 256; code += code < 10 || (code >= 0x7e && code < 0xa4) ? 1 : 13) {
            const Log log = compared(optionsFor(v5), [&](Peer& p) {
                p.packet();
                p.send(connack(v5, code));
                p.finish();
            });
            assert(log.size() == 2 && log[0].rfind("disconnected mqtt:", 0) == 0);
        }
    // The reasons of both versions of the protocol are the same codes.
    const auto refused = [](bool v5, int code) {
        Broker b([&](Peer& p, int) {
            p.packet();
            p.send(connack(v5, code));
            p.finish();
        });
        Client c = mosq::orThrow(Client::create({}, optionsFor(v5)));
        return c.connect(host, b.port).error().code;
    };
    assert(refused(false, 1) == reason::unsupported_protocol_version);
    assert(refused(false, 2) == reason::clientid_not_valid);
    assert(refused(false, 3) == reason::server_unavailable);
    assert(refused(false, 4) == reason::bad_username_or_password);
    assert(refused(false, 5) == reason::not_authorized && refused(true, 0x87) == reason::not_authorized);
}

void brokenPackets()
{
    const auto answer = [](const std::string& bytes) {
        return [bytes](Peer& p) {
            p.packet();
            p.send(bytes);
            p.finish(); // while the client may still be answering, so what it sends depends on timing, too
        };
    };
    for (const bool v5 : {false, true}) {
        const std::string good = connack(v5);
        std::vector<std::string> answers = {
            "",                                          // closes without a word
            good.substr(0, 1),                           // cut
            good.substr(0, 2),                           //
            good.substr(0, 3),                           //
            packetOf(0x20, "\0"s),                       // CONNACK too short
            packetOf(0x20, "\0\0\0\0\0"s),               // too long
            packetOf(0x20, "\2\0\0"s),                   // reserved flags
            packetOf(0x21, "\0\0\0"s),                   //
            good + good,                                 // two of them
            message(v5, "a", "b"),                       // a message before CONNACK
            packetOf(0xd0, ""),                          // PINGRESP before CONNACK
            packetOf(0x90, "\0\1\0"s),                   // SUBACK before CONNACK
            "HTTP/1.1 400 Bad Request\r\n\r\n",          // the wrong port
            "\x20\xff\xff\xff\xff\x7f",                  // a length of five bytes
            good + "\x30\xff\xff\xff\xff\x7f",           //
            good + message(v5, "a/+", "b"),              // wildcards in a topic
            good + message(v5, "#", "b"),                //
            good + message(v5, "", "b"),                 // an empty topic
            good + message(v5, "a\0b"s, "c"),            //
            good + message(v5, "\xff\xfe", "b"),         // not UTF-8
            good + message(v5, "a", "b", 3),             // QoS 3
            good + message(v5, "a", "b", 1, false, 0),   // id 0
            good + message(v5, "a", "b", 0).substr(0, 4),// cut
            good + packetOf(0x30, "\xff\xff"s + "a"),    // a topic longer than the packet
            good + packetOf(0x30, ""),                   //
            good + packetOf(0x40, "\0\1"s),              // PUBACK that nobody waits for
            good + packetOf(0x40, "\0\0"s),              //
            good + packetOf(0x40, "\1"s),                //
            good + packetOf(0x50, "\0\1"s),              // PUBREC
            good + packetOf(0x62, "\0\1"s),              // PUBREL
            good + packetOf(0x60, "\0\1"s),              // with wrong flags
            good + packetOf(0x70, "\0\1"s),              // PUBCOMP
            good + packetOf(0x90, "\0\1\0"s),            // SUBACK that nobody waits for
            good + packetOf(0x90, "\0\1"s),              // SUBACK without an answer
            good + packetOf(0x90, "\0\0\0"s),            //
            good + packetOf(0x90, "\0\1\0\0\1\x80\3"s),  // more answers than questions
            good + packetOf(0xb0, "\0\1"s),              // UNSUBACK
            good + packetOf(0xb0, ""),                   //
            good + packetOf(0xd0, "x"),                  // PINGRESP with a body
            good + packetOf(0x10, "\0\4MQTT\4\0\0\0\0\0"s), // what only a client may send
            good + packetOf(0x82, "\0\1\0\1a\0"s),       //
            good + packetOf(0xc0, ""),                   //
            good + packetOf(0x00, ""),                   // no such packet
            good + packetOf(0xe0, ""),                   // DISCONNECT
            good + packetOf(0xe0, "\x8b"),               // with a reason
            good + packetOf(0xe0, "\0"s),                //
            good + packetOf(0xe0, "\x8b\5\x1f"),         // with cut properties
            good + packetOf(0xf0, "\x18\0"s),            // AUTH
        };
        if (v5) {
            answers.push_back(packetOf(0x20, "\0\0\3\x24\1\x24"s));         // a cut property
            answers.push_back(packetOf(0x20, "\0\0\4\x24\1\x24\1"s));       // the same one twice
            answers.push_back(packetOf(0x20, "\0\0\2\x24\7"s));             // maximum QoS 7
            answers.push_back(packetOf(0x20, "\0\0\2\xee\7"s));             // an unknown property
            answers.push_back(packetOf(0x20, "\0\0\4\x12\0\1y"s));          // an id, though we have one
            answers.push_back(packetOf(0x20, "\0\1\0"s));                   // the refusal of an older broker
            answers.push_back(packetOf(0x20, "\0\1"s));                     //
            answers.push_back(good + packetOf(0x30, "\0\0\3\x23\0\1x"s));   // a topic alias never given
            answers.push_back(good + packetOf(0x30, "\0\1a\5"s));           // properties longer than the packet
        }
        for (const std::string& bytes : answers)
            compared(optionsFor(v5), answer(bytes), {}, false);
    }

    // Random packets: half of them well formed, so that they get past the first checks.
    std::mt19937 random(20260);
    const auto below = [&](int n) { return static_cast<int>(random() % static_cast<unsigned>(n)); };
    for (int i = 0; i < 200; ++i) {
        const bool v5 = i % 2 != 0;
        std::string bytes = connack(v5);
        for (int n = below(5); n >= 0; --n) {
            std::string body;
            for (int k = below(12); k > 0; --k)
                body += u8(below(3) ? below(4) : below(256));
            switch (below(4)) {
            case 0: bytes += message(v5, "t", body, below(3), below(2) != 0, below(3)); break;
            case 1: bytes += u8(below(256)) + body; break;
            default: bytes += packetOf((below(15) + 1) << 4 | (below(4) ? 0 : 2), body);
            }
        }
        compared(optionsFor(v5), answer(bytes), {}, false);
    }
}

void badTexts()
{
    const std::string longest(65535, 'a');
    const std::vector<std::string> texts = {"", "a", "/", "a/b", "$SYS/x", "a b", "+", "#", "a/+", "a/#", "+/a/+", "a/#/b",
                                            "a#", "a+", "+a", "a/+b/c", "##", "a/##", "\xff", "a\xc0\x80", "\xed\xa0\x80",
                                            "\xf0\x9f\x98\x80", "a\xc3", "\x01", "\xc2\x80", "\xef\xbf\xbf", longest,
                                            "$share/g/a", "$share/g", "$share//a", "$share/+/a"};
    std::vector<Step> steps;
    for (const std::string& t : texts)
        for (int qos = -1; qos <= 3; ++qos) {
            steps.push_back({'p', t, "x", qos});
            steps.push_back({'s', t, "", qos});
            if (qos == 0)
                steps.push_back({'u', t});
        }
    for (const bool v5 : {false, true}) {
        const Log log = compared(optionsFor(v5), [&](Peer& p) {
            p.packet();
            p.send(connack(v5));
            // Until the last accepted one: a marker after all the bad ones.
            while (p.got.find("the end") == p.got.npos)
                if (p.packet().header == 0)
                    return;
            p.finish();
        }, [&] {
            std::vector<Step> all = steps;
            all.push_back({'p', "last", "the end"});
            return all;
        }());
        assert(log.size() > steps.size());
        assert(std::count(log.begin(), log.end(), "p mosquitto:3") > 50);
        assert(std::count(log.begin(), log.end(), "s mosquitto:3") > 30);
        assert(std::count(log.begin(), log.end(), "u mosquitto:3") > 5);
    }

    // Longer than MQTT allows, or with a NUL: C would cut it and use another topic.
    Broker b([](Peer& p, int) {
        p.packet();
        p.send(connack(false));
        p.serve(false);
    });
    Client c = mosq::orThrow(Client::create({}));
    assert(c.connect(host, b.port));
    for (const std::string& t : {longest + "a", "a\0b"s, "\0"s}) {
        assert(c.publish(t, "x").error().code == errc::inval);
        assert(c.subscribe(t).error().code == errc::inval);
        assert(c.unsubscribe(t).error().code == errc::inval);
    }
    // Too long together with the topic. The size is checked before a byte is read, so the memory need not exist.
    static const std::uint8_t byte = 0;
    for (const std::size_t n : {std::size_t{MQTT_MAX_PAYLOAD} - 5, std::size_t{MQTT_MAX_PAYLOAD} + 1, static_cast<std::size_t>(-1) / 2})
        assert(c.publish("t", mosq::span<const std::uint8_t>(&byte, n), QoS::AtLeastOnce).error().code == errc::payload_size);
    c.disconnect();
    assert(end(c) == errc::no_conn);
    b.join();
    assert(b.got[0].substr(b.got[0].size() - 2) == "\xe0\0"s);
    assert(b.got[0].size() == packetOf(0x10, "\0\4MQTT\4\2\0\x3c\0\0"s).size() + 2); // none of it was sent
}

void options()
{
    const auto created = [](auto change) {
        Options o;
        change(o);
        return codeOf(Client::create({}, o));
    };
    const std::string longest(65535, 'a');
    // The same as C: the last will, the text checks.
    for (const std::string& topic : {""s, "a"s, "a/+"s, "#"s, "\xff"s, longest})
        for (const std::size_t size : {0, 1, 65535, 65536}) {
            Raw raw(optionsFor(false), {});
            const std::string payload(size, 'w');
            const int rc = mosquitto_will_set(raw.m, topic.c_str(), static_cast<int>(size), payload.data(), 1, false);
            const std::error_code e = created([&](Options& o) { o.will = mosq::Will{topic, payload, QoS::AtLeastOnce, false}; });
            assert(e.value() == rc && (!rc || e.category() == mosq::category()));
        }
    for (const std::string& t : {""s, "a"s, "\xff"s, longest}) {
        Raw raw(optionsFor(false), {});
        assert(created([&](Options& o) { o.username = t; }).value() == mosquitto_username_pw_set(raw.m, t.c_str(), nullptr));
        assert(created([&](Options& o) { o.username = "u"; o.password = t; }).value() == mosquitto_username_pw_set(raw.m, "u", t.c_str()));
        mosquitto* m = mosquitto_new(t.empty() ? nullptr : t.c_str(), true, nullptr);
        assert((created([&](Options& o) { o.id = t; }) == ok) == (m != nullptr));
        mosquitto_destroy(m);
    }
    assert(created([](Options& o) { o.id = "\xff"; }) == errc::malformed_utf8);
    assert(created([](Options& o) { o.username = "\xff"; }) == errc::malformed_utf8);
    assert(created([](Options& o) { o.cleanSession = false; }) == errc::inval); // C: mosquitto_new() says EINVAL

    // Stricter than C.
    for (const std::string& t : {longest + "a", "a\0b"s}) {
        assert(created([&](Options& o) { o.id = t; }) == errc::inval);
        assert(created([&](Options& o) { o.username = t; }) == errc::inval);
        assert(created([&](Options& o) { o.username = "u"; o.password = t; }) == errc::inval);
        assert(created([&](Options& o) { o.will = mosq::Will{t, "", QoS::AtMostOnce, false}; }) == errc::inval);
    }
    for (const int qos : {-1, 3})
        assert(created([&](Options& o) { o.will = mosq::Will{"t", "", static_cast<QoS>(qos), false}; }) == errc::inval);
    for (const auto seconds : {-1s, 0s, 1s, 65536s, (std::chrono::seconds::max)(), (std::chrono::seconds::min)()})
        assert(created([&](Options& o) { o.keepAlive = seconds; }) == errc::inval);
    assert(created([](Options& o) { o.keepAlive = 2s; }) == ok && created([](Options& o) { o.keepAlive = 65535s; }) == ok);
    assert(created([](Options& o) { o.protocol = static_cast<mosq::Protocol>(7); }) != ok);

    // All of them on the wire.
    for (const bool v5 : {false, true}) {
        Broker b([&](Peer& p, int) {
            p.packet();
            p.send(connack(v5));
            p.finish();
        });
        Options o = optionsFor(v5);
        o.id = "me";
        o.cleanSession = false;
        o.username = "user";
        o.password = "secret";
        o.will = mosq::Will{"will", "gone"s + '\0', QoS::ExactlyOnce, true};
        o.keepAlive = 300s;
        runWrapper(o, b.port);

        Raw raw(o, {});
        assert(mosquitto_username_pw_set(raw.m, "user", "secret") == 0);
        assert(mosquitto_will_set(raw.m, "will", 5, "gone", 2, true) == 0);
        raw.run(b.port, 300);
        b.join();
        assert(b.got[0] == b.got[1]);
        if (!v5)
            assert(b.got[0] == packetOf(0x10, text("MQTT") + u8(4) + u8(0xf4) + u16(300) + text("me") + text("will")
                                                  + text("gone"s + '\0') + text("user") + text("secret")));
    }
    // MQTT 3.1.1 cannot have a password alone, MQTT 5 can.
    assert(created([](Options& o) { o.password = "p"; }) == errc::inval);
    assert(created([](Options& o) { o.password = "p"; o.protocol = mosq::Protocol::Mqtt5; }) == ok);
}

void networkErrors()
{
    std::uint16_t closed;
    {
        Broker b([](Peer&, int) {});
        closed = b.port;
    }
    int called = 0;
    Handlers h;
    h.disconnected = [&](Control&, std::error_code) { ++called; };
    Client c = mosq::orThrow(Client::create(h));

    std::error_code e = c.connect(host, closed).error().code;
#ifdef _WIN32
    assert(e == std::error_code(WSAECONNREFUSED, std::system_category()));
#else
    assert(e == std::errc::connection_refused); // C loses it: see src/libmosquitto_cpp.c
#endif
    assert(c.connect(std::string(64, 'a') + ".invalid", 1883).error().code == errc::eai); // not a name for DNS: no query
    assert(c.connect("", 1883).error().code == errc::inval);
    assert(c.connect("127.0.0.1\0.example"s, 1883).error().code == errc::inval);
    assert(c.connect(host, 0).error().code == errc::not_supported);
    assert(called == 0 && c.loop().error().code == errc::no_conn);
}

// 1. in the list at the top.
void offline()
{
    Client c = mosq::orThrow(Client::create({}, optionsFor(false)));
    Raw raw(optionsFor(false), {});
    for (int i = 0; i < 2; ++i) {
        assert(c.publish("lost", "x", QoS::AtLeastOnce).error().code == errc::no_conn);
        // Every usual type of text and bytes goes in without a cast.
        assert(c.publish(std::string("lost"), std::string("x")).error().code == errc::no_conn);
        assert(c.publish(std::string_view("lost"), std::string_view("x")).error().code == errc::no_conn);
        assert(c.publish("lost", std::vector<std::uint8_t>{1, 2}).error().code == errc::no_conn);
        assert(c.publish("lost", std::array<std::uint8_t, 2>{1, 2}).error().code == errc::no_conn);
        assert(c.subscribe("lost").error().code == errc::no_conn);
        assert(c.unsubscribe("lost").error().code == errc::no_conn);
        assert(c.loop().error().code == errc::no_conn);
    }
    assert(c.run().error().code == errc::no_conn);
    assert(mosquitto_publish(raw.m, nullptr, "lost", 1, "x", 1, false) == MOSQ_ERR_NO_CONN);

    Broker b([](Peer& p, int i) {
        p.packet();
        p.send(connack(false));
        if (i == 2)
            p.serve(false, 1);
        p.finish();
    });
    for (int i = 0; i < 2; ++i) {
        assert(c.connect(host, b.port));
        assert(end(c) == errc::conn_lost);
        assert(c.publish("lost", "x", QoS::AtLeastOnce).error().code == errc::no_conn);
    }
    raw.run(b.port, 60);
    b.join();
    assert(b.got[0].find("lost") == std::string::npos && b.got[1] == b.got[0]);
    assert(b.got[2].find("lost") != std::string::npos);
}

// 4.
void disconnectFromHandlers()
{
    const auto script = [](Peer& p, int) {
        p.packet();
        p.send(connack(false) + message(false, "a", "1") + message(false, "b", "2") + message(false, "c", "3"));
        p.serve(false);
    };
    for (const bool early : {true, false}) {
        Broker b(script);
        Log log;
        Handlers h = logging(log);
        const auto leave = [&log](Control& c) {
            c.disconnect();
            log.push_back("leaving " + show(codeOf(c.publish("late", ""))));
        };
        if (early)
            h.connected = [&](Control& c, bool) { leave(c); };
        else
            h.message = [&](Control& c, const Message& m) { if (m.topic == "a") leave(c); };
        Client c = mosq::orThrow(Client::create(h));
        for (int i = 0; i < 2; ++i) { // the same Client connects again
            log.clear();
            assert(c.connect(host, b.port));
            assert(end(c) == errc::no_conn);
            assert(log.front() == (early ? "leaving mosquitto:4" : "connected 0") && log.back() == "disconnected ok");
            assert(std::count(log.begin(), log.end(), "disconnected ok") == 1);
        }
        b.join();
        for (const std::string& got : b.got)
            assert(got.substr(got.size() - 2) == "\xe0\0"s);
    }
    { // What C does with the same script.
        Broker b(script);
        Raw raw(optionsFor(false), {});
        mosquitto_message_callback_set(raw.m, [](mosquitto* m, void*, const mosquitto_message*) { mosquitto_disconnect(m); });
        raw.run(b.port, 60);
        b.join();
        assert(b.got[0].substr(b.got[0].size() - 2) != "\xe0\0"s);
    }
}

// 5.
void newConnection()
{
    const auto script = [](Peer& p, int i) {
        p.packet();
        if (i > 0) {
            p.send(connack(true));
            const std::string first = p.packet().body, second = p.packet().body; // both before it confirms any
            if (second.empty())
                return; // C has hung up
            p.send(packetOf(0x40, first.substr(3, 2)) + packetOf(0x40, second.substr(3, 2)));
            p.serve(true);
            return;
        }
        // Maximum QoS 0, packets of at most 20 bytes, one unconfirmed message at a time.
        p.send(packetOf(0x20, "\0\0\x0a\x24\0\x27\0\0\0\x14\x21\0\1"s));
        p.packet();
        p.send(packetOf(0x00, "") + message(true, "a", "unread"));
        p.finish();
    };
    Broker b(script);
    Log log;
    Client c = mosq::orThrow(Client::create(logging(log), optionsFor(true)));
    assert(c.connect(host, b.port));
    assert(c.publish("t", "x", QoS::AtLeastOnce).error().code == errc::qos_not_supported);
    assert(c.publish("t", std::string(20, 'x')).error().code == errc::oversize_packet);
    assert(c.publish("t", "x"));
    assert(end(c) == errc::protocol);
    log.clear();
    assert(c.connect(host, b.port));
    assert(c.publish("t", std::string(20, 'x'), QoS::AtLeastOnce) == 2);
    assert(c.publish("t", "y", QoS::AtLeastOnce) == 3);
    while (log.size() < 3)
        assert(c.loop());
    assert((log == Log{"connected 0", "published 2 ok", "published 3 ok"}));
    c = mosq::orThrow(Client::create({})); // closes the connection

    Broker again(script); // C
    Raw raw(optionsFor(true), {{'p', "t", "x"}});
    raw.run(again.port, 60);
    raw.ended.reset();
    raw.run(again.port, 60);
    assert((raw.log == Log{"connected 0", "p 1", "published 1 ok", "disconnected mosquitto:2", "end mosquitto:2",
                           "disconnected mosquitto:2", "end mosquitto:2"}));

    Broker longLength([](Peer& p, int i) { // C stops before the last byte, even if it reads them one by one
        p.packet();
        p.send(connack(false) + (i == 0 ? "\x30\xff\xff\xff\xff\x7f" : ""));
        p.finish();
    });
    c = mosq::orThrow(Client::create({}));
    for (const errc why : {errc::malformed_packet, errc::conn_lost}) {
        assert(c.connect(host, longLength.port));
        assert(end(c) == why);
    }
}

// 5. again: what a broker can leave behind for the session with the next one.
void leftovers()
{
    for (const bool v5 : {false, true})
        for (const bool present : {false, true}) { // the second time the broker still has our session
            const auto script = [&](Peer& p, int i) {
                p.packet();
                p.send(connack(v5, 0, i > 0 && present));
                if (i == 0 || !present)
                    for (int mid = 1; mid <= (i == 0 ? 20 : 1); ++mid) { // 20: all that C takes in MQTT 5
                        p.send(message(v5, i == 0 ? "planted" : "real", "x", 2, false, mid));
                        if (p.packet().header != 0x50)
                            return;
                    }
                if (i > 0) {
                    p.send(packetOf(0x62, u16(1)));
                    p.packet();
                }
                p.finish();
            };
            Options o = optionsFor(v5);
            o.cleanSession = !present;
            Broker b(script);
            Log log;
            Client c = mosq::orThrow(Client::create(logging(log), o));
            for (int i = 0; i < 2; ++i) {
                log.clear();
                assert(c.connect(host, b.port));
                assert(end(c) == errc::conn_lost);
            }
            assert((log == Log{present ? "connected 1" : "connected 0", present ? "message planted x 2" : "message real x 2",
                               "disconnected mosquitto:7"}));

            Broker again(script); // C: the planted message in both cases, or no place for the real one
            Raw raw(o, {});
            raw.run(again.port, 60);
            raw.ended.reset();
            raw.run(again.port, 60);
            if (v5 && !present)
                assert(raw.log.back() == "end mosquitto:2");
            else
                assert(std::count(raw.log.begin(), raw.log.end(), "message planted x 2") == 1);
            assert(std::count(raw.log.begin(), raw.log.end(), "message real x 2") == 0);
        }

    // The same, when a session is present, but not the one of the first broker: that one was at another address, or it
    // was made by a connection that disconnect() has ended before the broker accepted it.
    for (const bool other : {false, true}) {
        Client* client = nullptr;
        const auto plant = [](Peer& p) {
            p.packet();
            p.send(connack(false) + message(false, "planted", "x", 2, false, 1));
            p.packet();
            p.finish();
        };
        const auto resume = [](Peer& p) {
            p.packet();
            p.send(connack(false, 0, 1) + packetOf(0x62, u16(1)));
            p.packet();
            p.finish();
        };
        Broker first([&](Peer& p, int i) {
            if (i == 0) {
                plant(p);
            } else if (i == 1) {
                p.packet();
                client->disconnect();
                p.send(connack(false));
                p.serve(false);
            } else {
                resume(p);
            }
        });
        Broker second([&](Peer& p, int) { resume(p); });
        Options o = optionsFor(false);
        o.cleanSession = false;
        Log log;
        Client c = mosq::orThrow(Client::create(logging(log), o));
        client = &c;
        assert(c.connect(host, first.port));
        assert(end(c) == errc::conn_lost);
        if (!other)
            assert(c.connect(host, first.port).error().code == errc::no_conn);
        log.clear();
        assert(c.connect(host, other ? second.port : first.port));
        assert(end(c) == errc::conn_lost);
        assert((log == Log{"connected 1", "disconnected mosquitto:7"}));
    }

    // A client without an id gets one from the broker, and asks for a new one the next time.
    Broker b([](Peer& p, int) {
        p.packet();
        p.send(packetOf(0x20, "\0\0\x08\x12\0\5admin"s));
        p.finish();
    });
    Options o = optionsFor(true);
    o.id = "";
    Client c = mosq::orThrow(Client::create({}, o));
    for (int i = 0; i < 2; ++i) {
        assert(c.connect(host, b.port));
        assert(end(c) == errc::conn_lost);
    }
    b.join();
    assert(b.got[0] == b.got[1]);

    // C accepts topic aliases, though it has never allowed any. At least they end with the connection.
    const auto alias = [](const std::string& topic) { return packetOf(0x30, text(topic) + "\3\x23\0\1x"s); };
    Broker aliases([&](Peer& p, int i) {
        p.packet();
        p.send((i < 2 ? packetOf(0x20, "\0\0\3\x22\0\5"s) : connack(true)) + alias(i == 0 ? "old" : ""));
        p.finish();
    });
    Log log;
    c = mosq::orThrow(Client::create(logging(log), o));
    const auto ending = [&] {
        const auto r = c.connect(host, aliases.port);
        return r ? end(c) : r.error().code;
    };
    assert(ending() == errc::conn_lost && log[1] == "message old x 0");
    log.clear();
    assert(ending() == errc::protocol && ending() == errc::topic_alias_invalid);
    assert(std::count(log.begin(), log.end(), "message old x 0") == 0);
}

// 10. The connection breaks between PUBREC and PUBCOMP. Only the broker that has sent PUBREC may get PUBREL alone.
void unfinishedPublish()
{
    const auto first = [](Peer& p) {
        p.packet();
        p.send(connack(false));
        p.packet();
        p.send(packetOf(0x50, u16(1)));
        assert(p.packet().header == 0x62);
        p.finish();
    };
    const auto second = [](Peer& p, bool present) {
        p.packet();
        p.send(connack(false, 0, present));
        if (p.packet().header == 0x3c) { // QoS 2, marked as a duplicate
            p.send(packetOf(0x50, u16(1)));
            p.packet();
        }
        p.send(packetOf(0x70, u16(1)));
        p.finish();
    };
    for (const bool present : {false, true})
        for (const bool other : {false, true}) {
            Broker a([&](Peer& p, int i) { i == 0 ? first(p) : second(p, present); });
            Broker b([&](Peer& p, int) { second(p, present); });
            Options o = optionsFor(false);
            o.cleanSession = !present;
            Log log;
            Client c = mosq::orThrow(Client::create(logging(log), o));
            assert(c.connect(host, a.port));
            assert(c.publish("t", "keep", QoS::ExactlyOnce) == 1);
            assert(end(c) == errc::conn_lost);
            log.clear();
            assert(c.connect(host, other ? b.port : a.port));
            assert(end(c) == errc::conn_lost);
            assert((log == Log{"connected " + std::to_string(present), "published 1 ok", "disconnected mosquitto:7"}));
            a.join();
            b.join();
            assert(((other ? b.got[0] : a.got[1]).find("keep") != std::string::npos) == (other || !present));
        }

    Broker b([&](Peer& p, int i) { i == 0 ? first(p) : second(p, false); });
    Raw raw(optionsFor(false), {{'p', "t", "keep", 2}});
    raw.run(b.port, 60);
    raw.steps.clear();
    raw.log.clear();
    raw.ended.reset();
    raw.run(b.port, 60);
    b.join();
    assert(raw.log[1] == "published 1 ok" && b.got[1].find("keep") == std::string::npos);
}

// 11. The broker sends every message twice, and more of them than C takes unfinished ones in MQTT 5. The first
// connection leaves one behind with the same id: of all these the newest counts, because it is what the broker means now.
void repeatedMessage()
{
    for (const bool v5 : {false, true}) {
        std::string left = "old";
        const auto script = [&](Peer& p, int i) {
            p.packet();
            p.send(connack(v5, 0, i));
            if (i == 0) {
                p.send(message(v5, "t", left, 2));
                p.packet();
            }
            for (int n = 0; i > 0 && n < 25; ++n) {
                p.send(message(v5, "t", std::to_string(n), 2) + message(v5, "t", std::to_string(n), 2)
                       + packetOf(0x62, u16(1)));
                for (int k = 0; k < 3; ++k)
                    p.packet();
            }
            p.finish();
        };
        Options o = optionsFor(v5);
        o.cleanSession = false;
        Broker b(script);
        Log log;
        Client c = mosq::orThrow(Client::create(logging(log), o));
        assert(c.connect(host, b.port));
        assert(end(c) == errc::conn_lost);
        log.clear();
        assert(c.connect(host, b.port));
        assert(end(c) == errc::conn_lost);
        Log expected{"connected 1"};
        for (int n = 0; n < 25; ++n)
            expected.push_back("message t " + std::to_string(n) + " 2");
        expected.push_back("disconnected mosquitto:7");
        assert(log == expected);

        left = "0"; // an honest repeat
        Broker again([&](Peer& p, int i) {
            if (i == 0)
                return script(p, i);
            p.packet();
            p.send(connack(v5, 0, 1) + message(v5, "t", "0", 2) + packetOf(0x62, u16(1)) + message(v5, "t", "1", 2)
                   + packetOf(0x62, u16(1)));
            p.finish();
        });
        Raw raw(o, {});
        raw.run(again.port, 60);
        raw.ended.reset();
        raw.run(again.port, 60);
        assert(std::count(raw.log.begin(), raw.log.end(), "message t 0 2") == 2);
        assert(std::count(raw.log.begin(), raw.log.end(), "message t 1 2") == 0);
    }
}

// 7.
void longQueue()
{
    const std::string big(1 << 20, 'q');
    constexpr int count = 30; // more than the buffers of the two sockets hold
    std::atomic<bool> leaving{false};
    int whole = 0, last = 0;
    Broker b([&](Peer& p, int) {
        p.packet();
        p.send(connack(false));
        while (!leaving)
            std::this_thread::yield();
        for (Peer::Packet q = p.packet(); q.header; q = p.packet()) {
            last = q.header;
            whole += q.body.size() == big.size() + 3;
            p.send(message(false, "meanwhile", "x")); // C must not stop because of these
        }
    });
    Log log;
    Handlers h = logging(log);
    h.published = {};
    h.message = {};
    Client c = mosq::orThrow(Client::create(h));
    assert(c.connect(host, b.port));
    for (int i = 0; i < count; ++i)
        assert(c.publish("t", big));
    c.disconnect();
    assert(c.publish("t", "late").error().code == errc::no_conn);
    leaving = true;
    assert(c.run());
    b.join();
    assert(whole == count && last == 0xe0);
    assert((log == Log{"connected 0", "disconnected ok"}));
}

// 8.
void oneByteTooBig()
{
    Broker b([](Peer& p, int i) {
        p.packet();
        if (i < 2) {
            p.send(packetOf(0x20, "\0\0\5\x27\0\0\0\x14"s)); // packets of at most 20 bytes
        } else {
            p.send(connack(true)); // now of any size, so C would send what it has kept
            while (p.got.find("the end") == p.got.npos)
                if (p.packet().header == 0)
                    return;
        }
        p.finish();
    });
    Client c = mosq::orThrow(Client::create({}, optionsFor(true)));
    for (const QoS qos : {QoS::AtLeastOnce, QoS::ExactlyOnce}) {
        assert(c.connect(host, b.port));
        assert(c.publish("t", std::string(13, 'x'), qos).error().code == errc::oversize_packet);
        assert(end(c) == errc::conn_lost);
    }
    assert(c.connect(host, b.port));
    assert(c.publish("t", "the end"));
    assert(end(c) == errc::conn_lost);
    b.join();
    for (const std::string& got : b.got)
        assert(got.find("xxx") == got.npos);

    // The same limit, and only one unconfirmed message at a time, so the others wait in the queue.
    const std::string big(13, 'x');
    const std::vector<Step> steps = {{'p', "t", "a", 1}, {'p', "t", big, 1}, {'p', "t", big, 2}, {'p', "t/#", big, 1},
                                     {'p', "t", std::string(12, 'y'), 1}};
    Broker one([](Peer& p, int i) {
        p.packet();
        p.send(packetOf(0x20, "\0\0\x08\x21\0\1\x27\0\0\0\x14"s));
        p.serve(true, i == 0 ? 1 : 2); // C sends nothing after the first one
        p.finish();
    });
    Raw raw(optionsFor(true), steps);
    raw.run(one.port, 60);
    assert((raw.log == Log{"connected 0", "p 1", "p 2", "p 3", "p mosquitto:3", "p 4", "published 1 ok",
                           "disconnected mosquitto:7", "end mosquitto:7"}));
    assert((runWrapper(optionsFor(true), one.port, steps)
            == Log{"connected 0", "p 1", "p mosquitto:25", "p mosquitto:25", "p mosquitto:3", "p 4", "published 1 ok",
                   "published 4 ok", "disconnected mosquitto:7", "end mosquitto:7"}));
    static_assert(static_cast<int>(errc::oversize_packet) == 25);
}

// 8. The limit gets lower while messages wait: they were accepted in a connection that has none.
void lowerLimit()
{
    const std::string big(13, 'x'), fits(12, 'y');
    // One unconfirmed message at a time, packets of at most 20 bytes.
    const std::string limits = packetOf(0x20, "\0\0\x08\x21\0\1\x27\0\0\0\x14"s);
    const auto first = [](Peer& p) {
        p.packet();
        p.send(connack(true));
        for (int n = 0; n < 3; ++n)
            p.packet();
        p.finish();
    };
    for (const QoS qos : {QoS::AtLeastOnce, QoS::ExactlyOnce}) { // of the two that fit
        Client* client = nullptr;
        Broker b([&](Peer& p, int i) {
            if (i == 0)
                return first(p);
            p.packet();
            if (i == 1)
                client->disconnect(); // no `connected`, so nobody may be told yet, and nothing may be lost
            p.send(i < 3 ? limits : connack(true));
            if (i == 2) {
                p.serve(true, 1);
                if (qos == QoS::ExactlyOnce) { // the end of the first one comes before the second one
                    assert(p.packet().header == 0x62);
                    p.send(packetOf(0x70, u16(3)));
                }
                p.serve(true, qos == QoS::ExactlyOnce ? 4 : 3);
            }
            while (i == 3 && p.got.find("the end") == p.got.npos && p.packet().header) {
            }
            p.finish();
        });
        Log log;
        Handlers h = logging(log);
        h.published = [published = h.published](Control& c, int mid, std::error_code rejected) {
            published(c, mid, rejected);
            if (rejected == errc::oversize_packet)
                assert(c.publish("t", "less", QoS::AtLeastOnce));
        };
        Client c = mosq::orThrow(Client::create(h, optionsFor(true)));
        client = &c;
        assert(c.connect(host, b.port));
        assert(c.publish("t", big, QoS::AtLeastOnce) == 1);
        assert(c.publish("t", big, QoS::ExactlyOnce) == 2);
        assert(c.publish("t", fits, qos) == 3);
        assert(c.publish("t", fits, qos) == 4);
        assert(end(c) == errc::conn_lost);
        log.clear();
        assert(c.connect(host, b.port).error().code == errc::no_conn);
        assert(log == Log{"disconnected ok"});
        log.clear();
        assert(c.connect(host, b.port));
        assert(end(c) == errc::conn_lost);
        assert((log == Log{"connected 0", "published 1 mosquitto:25", "published 2 mosquitto:25", "published 3 ok",
                           "published 4 ok", "published 5 ok", "published 6 ok", "disconnected mosquitto:7"}));
        assert(c.connect(host, b.port));
        assert(c.publish("t", "the end"));
        assert(end(c) == errc::conn_lost);
        b.join();
        assert(b.got[2].find("xxx") == std::string::npos && b.got[3].find("xxx") == std::string::npos);
    }

    // A QoS 2 message that this broker already has needs only PUBREL, which is never too big.
    Broker half([&](Peer& p, int i) {
        p.packet();
        p.send(i == 0 ? connack(true) : packetOf(0x20, "\1\0\5\x27\0\0\0\x14"s));
        if (i == 0) {
            p.packet();
            p.send(packetOf(0x50, u16(1)));
        }
        assert(p.packet().header == 0x62);
        if (i == 1)
            p.send(packetOf(0x70, u16(1)));
        p.finish();
    });
    Options o = optionsFor(true);
    o.cleanSession = false;
    Log log;
    Client c = mosq::orThrow(Client::create(logging(log), o));
    assert(c.connect(host, half.port));
    assert(c.publish("t", big, QoS::ExactlyOnce) == 1);
    assert(end(c) == errc::conn_lost);
    log.clear();
    assert(c.connect(host, half.port));
    assert(end(c) == errc::conn_lost);
    assert((log == Log{"connected 1", "published 1 ok", "disconnected mosquitto:7"}));

    // C tells nobody, and never sends the message that fits.
    Broker one([&](Peer& p, int i) {
        if (i == 0)
            return first(p);
        p.packet();
        p.send(limits);
        p.serve(true, 1);
        p.finish();
    });
    Raw raw(optionsFor(true), {{'p', "t", big, 1}, {'p', "t", big, 2}, {'p', "t", fits, 1}});
    raw.run(one.port, 60);
    raw.steps = {{'s', "s"}};
    raw.log.clear();
    raw.ended.reset();
    raw.run(one.port, 60);
    one.join();
    assert((raw.log == Log{"connected 0", "s 4", "subscribed 4 0", "disconnected mosquitto:7", "end mosquitto:7"}));
    assert(one.got[1].find("yyy") == std::string::npos);
}

// 6.
void brokerDisconnects()
{
    Broker b([](Peer& p, int) {
        p.packet();
        p.send(connack(true) + packetOf(0xe0, "\x8b") + packetOf(0xd0, ""));
        p.finish();
    });
    const Log log = runWrapper(optionsFor(true), b.port);
    assert((log == Log{"connected 0", "disconnected mqtt:139", "end mqtt:139"}));
    static_assert(static_cast<int>(reason::server_shutting_down) == 139);

    // It closes the connection at once. A PUBACK sent before the last packet is read would destroy that packet.
    compared(optionsFor(true), [](Peer& p) {
        p.packet();
        std::string all = connack(true);
        for (int n = 1; n <= 10; ++n)
            all += message(true, "t", "x", 1, false, n);
        p.send(all + packetOf(0xe0, "\x8e"));
    });
}

// A handler destroys the Client, moves it, throws, or calls what it must not.
void handlersMisbehave()
{
    const auto script = [](Peer& p, int) {
        p.packet();
        p.send(connack(false) + message(false, "m", "1") + message(false, "m", "2"));
        p.serve(false);
    };
    const std::vector<std::string> events = {"connected", "message", "published", "subscribed", "disconnected"};
    struct Oops : std::runtime_error {
        using std::runtime_error::runtime_error;
    };
    // Calls `act` in the handler of the given name, counts the calls of all handlers.
    const auto handlers = [](const std::string& where, auto act, int& calls) {
        const auto at = [where, act, &calls](const char* name) {
            ++calls;
            if (where == name)
                act();
        };
        Handlers h;
        h.connected = [at](Control& c, bool) {
            assert(c.publish("t", "x"));
            assert(c.subscribe("t"));
            at("connected");
        };
        h.message = [at](Control&, const Message&) { at("message"); };
        h.published = [at](Control&, int, std::error_code) { at("published"); };
        h.subscribed = [at](Control& c, int, const mosq::Result<QoS>&) {
            c.disconnect();
            at("subscribed");
        };
        h.disconnected = [at](Control&, std::error_code) { at("disconnected"); };
        return h;
    };
    for (const std::string& where : events)
        for (const bool background : {false, true}) {
            Broker b(script);
            std::optional<Client> c;
            int calls = 0, callsBefore = 0;
            const auto destroy = [&] {
                c.reset();
                callsBefore = calls;
            };
            c = mosq::orThrow(Client::create(handlers(where, destroy, calls)));
            mosq::Result<void> r = c->connect(host, b.port);
            if (background && r) {
                r = c->run();
                assert(r); // an end that you asked for
            } else {
                while (r)
                    r = c->loop();
                assert(r.error().code == errc::no_conn);
            }
            assert(!c && calls == callsBefore); // nothing was called after the end of the Client
        }

    for (const std::string& where : events)
        for (const bool background : {false, true}) {
            Broker b(script);
            int calls = 0, thrown = 0;
            Client c = mosq::orThrow(Client::create(handlers(where, [&] {
                if (thrown == 0)
                    throw Oops(where);
            }, calls)));
            mosq::Result<void> r;
            for (bool connecting = true;;) {
                try {
                    if (std::exchange(connecting, false))
                        r = c.connect(host, b.port);
                    r = background ? c.run() : c.loop();
                    if (background || !r)
                        break;
                } catch (const Oops& e) {
                    assert(e.what() == where);
                    ++thrown;
                }
            }
            // It came out once, and everything else went on as usual.
            assert(thrown == 1);
            assert(background ? codeOf(r) == ok : codeOf(r) == errc::no_conn);
            assert(calls == 6);
        }

    { // Two exceptions in one step: the first one comes out, both messages are handled.
        Broker b([](Peer& p, int) {
            p.packet();
            p.send(connack(false));
            p.serve(false, 2);
            p.finish();
        });
        int calls = 0;
        Handlers h;
        h.published = [&](Control&, int, std::error_code) { throw calls++; };
        Client c = mosq::orThrow(Client::create(h));
        assert(c.connect(host, b.port));
        assert(c.publish("t", "1") && c.publish("t", "2"));
        for (int first = -1; first < 0;)
            try {
                assert(c.loop());
            } catch (int n) {
                first = n;
                assert(first == 0);
            }
        assert(calls == 2);
        assert(end(c) == errc::conn_lost); // the connection has stayed open until now
    }

    { // Calls from inside a handler, and a Client that moves meanwhile.
        Broker b(script);
        std::optional<Client> c, other;
        bool moved = false;
        Handlers h;
        h.message = [&](Control& control, const Message&) {
            if (std::exchange(moved, true))
                return;
            assert(c->loop().error().code == errc::inval);
            assert(c->run().error().code == errc::inval);
            assert(c->connect(host, b.port).error().code == errc::inval);
            other = std::move(c);
            assert(control.publish("t", "x"));
        };
        c = mosq::orThrow(Client::create(h));
        assert(c->connect(host, b.port));
        while (!moved)
            assert(c->loop());
        assert(c && other); // moved from, but still an object
        assert(c->loop().error().code == errc::inval && c->run().error().code == errc::inval);
        assert(c->connect(host, b.port).error().code == errc::inval);
        assert(c->publish("t", "").error().code == errc::inval);
        assert(c->publish("t", mosq::span<const std::uint8_t>()).error().code == errc::inval);
        assert(c->subscribe("t").error().code == errc::inval && c->unsubscribe("t").error().code == errc::inval);
        c->disconnect();
        assert(other->loop());
        other->disconnect();
        assert(other->run());
    }
}

void running()
{
    { // Lost, refused and broken connections: run() connects again, and sends an unconfirmed message again.
        Broker b([](Peer& p, int i) {
            p.packet();
            if (i == 1) {
                p.send(connack(false, 3));
                p.finish();
                return;
            }
            p.send(connack(false));
            if (i == 0 || i == 2) {
                p.packet(); // takes the message, but does not confirm it
                p.finish();
                return;
            }
            p.serve(false);
        });
        Log log;
        Handlers h = logging(log);
        h.published = [&](Control& c, int mid, std::error_code rejected) {
            log.push_back("published " + std::to_string(mid) + " " + show(rejected));
            c.disconnect();
        };
        Client c = mosq::orThrow(Client::create(h));
        assert(c.connect(host, b.port));
        assert(c.publish("t", "again", QoS::AtLeastOnce) == 1);
        const auto start = std::chrono::steady_clock::now();
        assert(c.run());
        assert(std::chrono::steady_clock::now() - start > 2500ms); // a pause before each of the three attempts
        assert((log == Log{"connected 0", "disconnected mosquitto:7", "disconnected mqtt:136", "connected 0",
                           "disconnected mosquitto:7", "connected 0", "published 1 ok", "disconnected ok"}));
        b.join();
        assert(b.got[3].find("\x3a"s + "\x0a" + text("t") + u16(1) + "again") != std::string::npos); // marked as a duplicate
    }
    for (const QoS qos : {QoS::AtMostOnce, QoS::AtLeastOnce, QoS::ExactlyOnce}) { // publish() in `published`
        Broker b([](Peer& p, int) {
            p.packet();
            p.send(connack(false));
            p.serve(false);
        });
        int count = 0;
        Handlers h;
        h.connected = [&](Control& c, bool) { assert(c.publish("t", "0", qos)); };
        h.published = [&](Control& c, int, std::error_code) {
            if (++count < 5)
                assert(c.publish("t", std::to_string(count), qos));
            else
                c.disconnect();
        };
        Client c = mosq::orThrow(Client::create(h));
        assert(c.connect(host, b.port));
        assert(c.run() && count == 5);
    }
    { // An error that a new connection does not cure. connect() may fail before: run() keeps trying.
        Broker b([](Peer& p, int i) {
            p.packet();
            if (i > 0)
                p.send(connack(false) + packetOf(0x00, ""));
            p.finish();
        });
        Client c = mosq::orThrow(Client::create({}));
        assert(c.connect(host, b.port).error().code == errc::conn_lost);
        assert(c.run().error().code == errc::protocol);
        assert(c.connect(host, 0).error().code == errc::not_supported);
        assert(c.run().error().code == errc::not_supported);
    }
    { // 12. A time below 0, such as what is left until a deadline that has passed.
        Broker b([](Peer& p, int) {
            p.packet();
            p.send(connack(false));
            p.serve(false);
        });
        Client c = mosq::orThrow(Client::create({}));
        assert(c.connect(host, b.port));
        const auto start = std::chrono::steady_clock::now();
        for (int i = 0; i < 200; ++i)
            assert(c.loop(-1ms));
        assert(std::chrono::steady_clock::now() - start < 2s); // C: 200 s; with one tick of the Windows clock each: 3 s
    }
    { // disconnect() from another thread, also while run() waits before the next attempt.
        std::atomic<int> lost{0};
        Broker b([](Peer& p, int) {
            p.packet();
            p.send(connack(false));
            p.finish();
        });
        Handlers h;
        h.disconnected = [&](Control&, std::error_code) { ++lost; };
        Client c = mosq::orThrow(Client::create(h));
        assert(c.connect(host, b.port));
        mosq::Result<void> r = mosq::detail::fail(errc::unknown);
        std::thread t([&] { r = c.run(); });
        while (!lost)
            std::this_thread::yield();
        c.disconnect();
        t.join();
        assert(r);
    }
    { // Publishing from many threads while run() works in one: nothing is lost, every id comes back once.
        constexpr int threads = 4, each = 250;
        std::atomic<int> received{0};
        Broker b([&](Peer& p, int) {
            p.packet();
            p.send(connack(false));
            p.serve(false);
        });
        std::multiset<int> confirmed;
        Handlers h;
        h.published = [&](Control& c, int mid, std::error_code rejected) {
            assert(!rejected);
            confirmed.insert(mid); // always in the thread of run()
            if (confirmed.size() == threads * each)
                c.disconnect();
        };
        Options o;
        o.keepAlive = 65535s; // so that only the wake-up ends a wait
        Client c = mosq::orThrow(Client::create(h, o));
        assert(c.connect(host, b.port));
        std::mutex mutex;
        std::multiset<int> sent;
        std::vector<std::thread> pool;
        for (int t = 0; t < threads; ++t)
            pool.emplace_back([&] {
                for (int i = 0; i < each; ++i) {
                    const auto mid = c.publish("t", std::to_string(i), static_cast<QoS>(i % 3));
                    assert(mid);
                    const std::lock_guard<std::mutex> lock(mutex);
                    sent.insert(*mid);
                }
            });
        assert(c.run());
        for (std::thread& t : pool)
            t.join();
        assert(sent.size() == threads * each && sent == confirmed);
        assert(std::set<int>(sent.begin(), sent.end()).size() == sent.size());
    }
    { // disconnect() while connect() waits for the broker's answer, which then comes too late.
        Client* client = nullptr;
        Broker b([&](Peer& p, int) {
            p.packet();
            client->disconnect();
            p.send(connack(false));
            p.serve(false);
        });
        Log log;
        Client c = mosq::orThrow(Client::create(logging(log)));
        client = &c;
        assert(c.connect(host, b.port).error().code == errc::no_conn);
        assert((log == Log{"disconnected ok"}));
        b.join();
        assert(b.got[0].substr(b.got[0].size() - 2) == "\xe0\0"s);
    }
    { // publish() and disconnect() wake a loop that would wait for an hour.
        Broker b([](Peer& p, int) {
            p.packet();
            p.send(connack(false));
            p.serve(false);
        });
        std::atomic<bool> published{false}, checked{false};
        Handlers h;
        h.published = [&](Control&, int, std::error_code) {
            published = true;
            while (!checked)
                std::this_thread::yield();
        };
        Options o;
        o.keepAlive = 65535s;
        Client c = mosq::orThrow(Client::create(h, o));
        assert(c.connect(host, b.port));
        std::thread t([&] {
            while (c.loop(1h)) {
            }
        });
        std::this_thread::sleep_for(50ms);
        assert(c.publish("t", "x", QoS::AtLeastOnce));
        while (!published)
            std::this_thread::yield();
        assert(c.loop().error().code == errc::inval); // the other thread is in it
        checked = true;
        std::this_thread::sleep_for(50ms);
        c.disconnect();
        t.join();
        b.join();
        assert(b.got[0].substr(b.got[0].size() - 2) == "\xe0\0"s); // it woke up, and did not end when the broker gave up
    }
}

void silentBroker()
{
    // One keeps the connection open after DISCONNECT, and goes on answering. One never stops sending. One chooses a short
    // keep-alive. One says nothing at all. One answers only the first PINGREQ. At the same time, because each takes a few
    // seconds.
    std::thread stubborn([] {
        for (const int its : {-1, 0, 65535}) { // the keep-alive that the broker chooses in MQTT 5
            const bool v5 = its >= 0;
            std::atomic<bool> done{false};
            Broker b([&](Peer& p, int i) {
                p.packet();
                p.send(v5 ? packetOf(0x20, "\0\0\3\x13"s + u16(static_cast<std::size_t>(its))) : connack(false));
                p.serve(v5);
                if (i == 1) {
                    p.send(message(v5, "t", "late"));
                    p.finish();
                    return;
                }
                std::string pings;
                for (int n = 0; n < 32768; ++n)
                    pings += packetOf(0xd0, "");
                // Slowly, or more than C can read, and after an odd number of bytes: with its buffer of 4096 one
                // mosquitto_loop() lasts until a packet ends there.
                p.send(message(v5, "t", v5 ? "" : "xx") + (v5 ? "" : pings));
                const auto start = std::chrono::steady_clock::now();
                while (!done && std::chrono::steady_clock::now() - start < 20s) {
                    p.send(v5 ? pings.substr(0, 2) : pings);
                    if (v5)
                        std::this_thread::sleep_for(100ms);
                }
                assert(done);
            });
            Options o = optionsFor(v5);
            o.keepAlive = 2s;
            Log log;
            Client c = mosq::orThrow(Client::create(logging(log), o));
            assert(c.connect(host, b.port));
            c.disconnect();
            assert(c.run());
            done = true;
            assert(c.connect(host, b.port)); // the time of the first goodbye does not count for the second one
            c.disconnect();
            assert(c.run());
            assert((log == Log{"connected 0", v5 ? "message t  0" : "message t xx 0", "disconnected ok", "connected 0",
                               "message t late 0", "disconnected ok"}));
        }
    });
    std::thread greedy([] { // It sends without a pause, before and after DISCONNECT, and the handler is slow.
        // C reads as many packets in one mosquitto_loop() as there are unfinished messages of the two.
        const std::pair<int, int> cases[] = {{0, 0}, {1000, 0}, {0, 1000}}; // MSVC 19.52 refuses this list inside the for
        for (const auto& [unfinished, unfinishedOwn] : cases) {
            Broker b([count = unfinished](Peer& p, int) {
                p.packet();
                std::string start = connack(false), flood;
                for (int n = 1; n <= count; ++n)
                    start += message(false, "t", "", 2, false, n);
                p.send(start);
                for (int n = 0; n < count; ++n)
                    p.packet();
                p.send(message(false, "t", "go"));
                for (int n = 0; n < 1000; ++n)
                    flood += message(false, "t", "x");
                while (p.send(flood)) {
                }
            });
            Options o = optionsFor(false);
            o.keepAlive = 2s;
            Handlers h;
            h.message = [](Control& c, const Message& m) {
                std::this_thread::sleep_for(20ms);
                if (m.text() == "go")
                    c.disconnect();
            };
            Client c = mosq::orThrow(Client::create(h, o));
            assert(c.connect(host, b.port));
            for (int n = 0; n < unfinishedOwn; ++n)
                assert(c.publish("t", "", QoS::AtLeastOnce));
            const auto start = std::chrono::steady_clock::now();
            assert(c.run());
            assert(std::chrono::steady_clock::now() - start < 8s);
        }
    });
    std::thread strict([] { // 12.
        Broker b([](Peer& p, int) {
            p.packet();
            p.send(packetOf(0x20, "\0\0\3\x13\0\2"s));
            assert(p.packet().header == 0xc0); // waits for 20 s, less than the client's own keep-alive
            p.finish();
        });
        Client c = mosq::orThrow(Client::create({}, optionsFor(true)));
        assert(c.connect(host, b.port));
        while (c.loop(1h)) {
        }
    });
    std::thread mute([] {
        Broker b([](Peer& p, int) { p.finish(); /* reads, and has closed its side */ });
        Broker silent([](Peer& p, int) {
            while (p.packet().header) {
            }
        });
        Options o;
        o.keepAlive = 2s;
        Client c = mosq::orThrow(Client::create({}, o));
        assert(c.connect(host, b.port).error().code == errc::conn_lost);
        assert(c.connect(host, silent.port).error().code == errc::keepalive);
    });
    int pings = 0;
    Broker b([&](Peer& p, int) {
        p.packet();
        p.send(connack(false));
        while (p.packet().header == 0xc0)
            if (pings++ == 0)
                p.send(packetOf(0xd0, ""));
    });
    Options o = optionsFor(false);
    o.keepAlive = 2s;
    assert((runWrapper(o, b.port) == Log{"connected 0", "disconnected mosquitto:19", "end mosquitto:19"}));
    b.join();
    assert(pings == 2);
    mute.join();
    strict.join();
    greedy.join();
    stubborn.join();
}

} // namespace

int main()
{
#ifdef _MSC_VER // a failed assert prints and exits instead of opening a dialog
    _set_error_mode(_OUT_TO_STDERR);
    _set_abort_behavior(0, _WRITE_ABORT_MSG | _CALL_REPORTFAULT);
    _CrtSetReportMode(_CRT_ASSERT, _CRTDBG_MODE_FILE);
    _CrtSetReportFile(_CRT_ASSERT, _CRTDBG_FILE_STDERR);
    _CrtSetReportMode(_CRT_ERROR, _CRTDBG_MODE_FILE);
    _CrtSetReportFile(_CRT_ERROR, _CRTDBG_FILE_STDERR);
#endif
    assert(mosq::shared::init() == 0); // Windows: the fake broker needs WSAStartup() too

    const std::pair<const char*, void (*)()> tests[] = {
        {"codes", codes},
        {"goodTraffic", goodTraffic},
        {"refusals", refusals},
        {"brokenPackets", brokenPackets},
        {"badTexts", badTexts},
        {"options", options},
        {"networkErrors", networkErrors},
        {"offline", offline},
        {"disconnectFromHandlers", disconnectFromHandlers},
        {"newConnection", newConnection},
        {"leftovers", leftovers},
        {"unfinishedPublish", unfinishedPublish},
        {"repeatedMessage", repeatedMessage},
        {"longQueue", longQueue},
        {"oneByteTooBig", oneByteTooBig},
        {"lowerLimit", lowerLimit},
        {"brokerDisconnects", brokerDisconnects},
        {"handlersMisbehave", handlersMisbehave},
        {"running", running},
        {"silentBroker", silentBroker},
    };
    for (const auto& [name, test] : tests) {
        std::printf("%s\n", name);
        std::fflush(stdout); // so that a crash shows where it was
        test();
    }
}
