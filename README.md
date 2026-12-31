<p align="center">
  <img width="700" src="docs/logo.svg" alt="libmosquitto-cpp: mqtt for modern C++">
</p>

<p align="center">
  <img src="https://img.shields.io/badge/C%2B%2B-17%20%7C%2023-8b5cf6?style=flat-square" alt="C++17 and C++23">
  <img src="https://img.shields.io/badge/libmosquitto-2.1.4-22d3ee?style=flat-square" alt="libmosquitto 2.1.4">
  <img src="https://img.shields.io/badge/wrapper-one%20header-0ea5e9?style=flat-square" alt="the wrapper is one header">
  <a href="LICENSE"><img src="https://img.shields.io/badge/license-MIT-3fb950?style=flat-square" alt="MIT license"></a>
</p>

<p align="center">
  <a href="#-quick-start">Quick start</a> ·
  <a href="#-api">API</a> ·
  <a href="#-errors">Errors</a> ·
  <a href="#-differences-from-the-c-api">Differences from C</a>
</p>

<h1></h1>

<img align="right" width="50%" src="docs/typed.svg" alt="The same job: 28 lines in C, 10 with libmosquitto-cpp">

**The libmosquitto you know, without the pain of C.**

A small C++17/C++23 wrapper for [libmosquitto](https://mosquitto.org/) 2.1.4, the MQTT client library in C from the Eclipse Mosquitto project. It works on Windows and Linux without any other libraries. There is no TLS yet (see [Limits](#-limits)).

- **Easy:** events go to normal lambdas, topics and messages are `std::string_view`.
- **Safe:** `struct mosquitto` frees itself, and a handler can throw or destroy the client.
- **Clear:** errors are values (`std::expected`) with the real reason, or exceptions with `mosq::orThrow`.
- **Small:** one header, C++17 or C++23.

<br clear="right">

## 🚀 Quick start

### Step 1. Add it to your project

<details>
<summary><b>As a subfolder</b></summary>
<br>

```cmake
add_subdirectory(libmosquitto-cpp)
target_link_libraries(my_app PRIVATE libmosquitto_cpp::libmosquitto_cpp)
```

</details>

<details>
<summary><b>As an installed package</b></summary>
<br>

First `cmake --install build --prefix <folder>`, then:

```cmake
find_package(libmosquitto_cpp CONFIG REQUIRED) # with -DCMAKE_PREFIX_PATH=<folder>
target_link_libraries(my_app PRIVATE libmosquitto_cpp::libmosquitto_cpp)
```

The install puts the C headers, the library and the two C++17 headers in `libmosquitto_cpp` subfolders, so it does not overwrite the files of a system libmosquitto.

</details>

### Step 2. Use it

```cpp
#include <mosquitto.hpp>
#include <cstdio>
#include <string>

int main()
{
    mosq::Handlers h;
    h.connected = [](mosq::Control& c, bool) {
        mosq::orThrow(c.subscribe("home/+/temperature", mosq::QoS::AtLeastOnce)); // an exception would come out of connect()
    };
    h.message = [](mosq::Control& c, const mosq::Message& m) {
        std::printf("%s: %s\n", std::string(m.topic).c_str(), std::string(m.text()).c_str());
        if (m.text() == "end")
            c.disconnect(); // run() will return success
    };

    auto client = mosq::Client::create(h);
    if (!client) {
        std::fprintf(stderr, "create: %s\n", client.error().message.c_str());
        return 1;
    }
    if (auto r = client->connect("localhost"); !r) { // port 1883; waits for the broker to accept
        std::fprintf(stderr, "connect: %s\n", r.error().message.c_str());
        return 1;
    }
    if (auto r = client->run(); !r) { // receives and sends, connects again after a break
        std::fprintf(stderr, "run: %s\n", r.error().message.c_str());
        return 1;
    }
}
```

In the background, in your own thread, here with exceptions (`mosq::orThrow` throws `std::system_error`):

```cpp
mosq::Options o;
o.id = "sensor-1";
o.username = "john";
o.password = "secret";
o.will = mosq::Will{"sensor-1/state", "offline", mosq::QoS::AtLeastOnce, true}; // the broker sends this when the client disappears

auto client = mosq::orThrow(mosq::Client::create({}, o));
mosq::orThrow(client.connect("broker.example"));
std::thread loop([&] {
    if (auto r = client.run(); !r)
        std::fprintf(stderr, "run: %s\n", r.error().message.c_str());
});

mosq::orThrow(client.publish("sensor-1/temperature", "21.5", mosq::QoS::AtLeastOnce)); // from any thread

client.disconnect(); // sends what waits, and says goodbye to the broker
loop.join();
```

## 📖 API

The namespace is `mosq`, because `mosquitto` is the name of a structure in C.

| Call | What it does |
|---|---|
| `mosq::Client::create(handlers, options)` | Creates a client (`mosquitto_new` and the settings). It does not connect yet. |
| `client.connect(host, port = 1883)` | Connects and waits for the answer of the broker. A refusal of the broker is an error with its reason. |
| `client.loop(timeout = 1s)` | One step: sends and receives what waits (`mosquitto_loop`). You must call it all the time. |
| `client.run()` | Calls `loop()` until `disconnect()`, and after a break or a refusal connects again every 1 s. |
| `client.publish(topic, payload, qos, retain)` | Puts a message in the queue and returns its number. `payload` is a `std::string_view` or a `mosq::span<const std::uint8_t>`. |
| `client.subscribe(filter, qos)`, `client.unsubscribe(filter)` | Puts a request in the queue and returns its number. The answer of the broker comes to `subscribed`. |
| `client.disconnect()` | Asks for a calm end: the loop sends what waits, then DISCONNECT. |
| `mosq::Options` | `id`, `cleanSession`, `username`, `password`, `will`, `keepAlive` (60 s), `protocol` (`Mqtt311` or `Mqtt5`). |
| `mosq::QoS` | `AtMostOnce` (0), `AtLeastOnce` (1), `ExactlyOnce` (2) |
| `mosq::Result<T>` | `mosq::expected<T, mosq::Error>` |
| `mosq::expected`, `mosq::span` | `std::expected` and `std::span` when the standard library has them (C++23, C++20); in C++17 `tl::expected` and `nonstd::span` (span-lite) with almost the same interface. |
| `mosq::orThrow(result)` | Returns the value or throws `std::system_error` with the same code. |

| Handler (`mosq::Handlers`, each one can stay empty) | When |
|---|---|
| `connected(Control&, bool sessionPresent)` | The broker accepted the connection, also after connecting again in `run()`. Subscribe here. |
| `disconnected(Control&, std::error_code why)` | The end of a connection, or a refusal of the broker. `why` is empty after `disconnect()`. |
| `message(Control&, const Message&)` | A message came. The views `topic` and `payload` are valid only during the call. The QoS 1 confirmation goes to the broker only after the handler returns. |
| `published(Control&, int mid, std::error_code rejected)` | The message was sent (QoS 0) or confirmed (QoS 1 and 2). In MQTT 5 the broker can reject it. `errc::oversize_packet` means that after connecting again it is too big for the broker and will not go out. |
| `subscribed(Control&, int mid, const Result<QoS>& granted)` | The granted QoS or the reason of a refusal. |

<details>
<summary><b>Good to know: threads, handlers, lost connections</b></summary>
<br>

- **Threads.** Handlers run only in the thread that is in `connect()`, `loop()` or `run()`, one at a time. You can call `publish`, `subscribe`, `unsubscribe` and `disconnect` from every thread, the rest only from one at a time. The wrapper itself creates no threads: `mosquitto_loop_start` does not work on Windows without pthreads4w, and when stopping it can break a thread in the middle of C++ code (`pthread_cancel`).
- **In a handler you can** publish, subscribe and disconnect (with `Control`), and also move or destroy the `Client`. After destroying it no handler is called any more, but C can still confirm a few next messages to the broker. `connect`, `loop` and `run` from inside a handler are `inval`.
- **An exception from a handler** comes out of `connect()`, `loop()` or `run()` when C returns, after the handlers of the other events of this step (the first one of several exceptions). The connection stays open.
- **Without a connection** (before `connected` and after `disconnected`) `publish`, `subscribe` and `unsubscribe` return `no_conn` and remember nothing. A QoS 1 or 2 message that was accepted earlier but not confirmed is sent once more after connecting again, also when `connect()` gets the address of another broker. If the broker did not keep the session, even a QoS 2 message can then reach the receivers twice.
- **`disconnect()`** does not wait for QoS 1 and 2 confirmations. If a message must arrive now, wait for `published`.
- **The destructor** closes the connection at once, without a goodbye, so the broker publishes the last will (`will`).
- An object after a move returns `inval`.

</details>

## 🚨 Errors

`result.error()` is `mosq::Error { std::error_code code; std::string message; }`. The category says who reported the error:

| Who | Comparison | `category().name()` |
|---|---|---|
| libmosquitto on our side | `e.code == mosq::errc::conn_lost` | `"mosquitto"`, the text from `mosquitto_strerror` |
| the broker | `e.code == mosq::reason::not_authorized` | `"mqtt"`, the text from `mosquitto_reason_string` |
| the system (in C `MOSQ_ERR_ERRNO`, "see `errno`") | `e.code == std::errc::connection_refused` | `"generic"`, and for sockets on Windows `"system"` with a `WSA*` code |

On Windows comparing with `std::errc` works in MSVC. MinGW does not translate `WSA*` codes: compare the value there (`e.code.value() == WSAECONNREFUSED`).

| `mosq::errc` | When |
|---|---|
| `no_conn` | there is no connection; `loop()` after a finished `disconnect()` |
| `conn_lost` | the connection was broken or closed by the broker |
| `keepalive` | the broker stopped answering |
| `eai` | an unknown host name |
| `inval` | a wrong argument: a topic that is empty, too long, with `+`/`#` in a wrong place, with a NUL byte; a wrong QoS; an object after a move; `loop()` from a handler |
| `malformed_utf8` | the text is not correct UTF-8 |
| `payload_size`, `oversize_packet`, `qos_not_supported` | a message bigger than MQTT allows; bigger or with a higher QoS than the broker allows |
| `protocol`, `malformed_packet`, `duplicate_property`, `topic_alias_invalid`, `auth` | the broker broke the protocol |
| `not_supported`, `nomem`, `unknown` | port 0; no memory; another C error |

`run()` ends with an error only where a new connection does not help: `protocol`, `auth`, `inval`, `nomem`, `not_supported`, `unknown`. After a refusal of the broker it keeps trying: to stop, call `disconnect()` in `disconnected`.

## 🔍 Differences from the C API

The test runs each scenario twice on the same fake broker (a socket on 127.0.0.1): through the raw C API and through the wrapper, and compares events, error codes and the bytes sent. Most of them are bad data: refusals with different codes, packets that are cut, too long, unknown, in a wrong order, 200 random sequences of packets, wrong topics with every QoS, wrong options. The differences below are there on purpose. They are fixes:

<details>
<summary><b>Show all 12 differences</b></summary>
<br>

1. **Publishing without a connection** remembers nothing. C returns `MOSQ_ERR_NO_CONN`, but it sends a QoS 1 or 2 message after the next connection.
2. **Texts with a NUL byte or longer than 65535 bytes** are `inval`. C cuts the text at the NUL, and sends a wrong length for a too long password.
3. **`keepAlive` 0 and a will with QoS 3** are `inval`. With 0 the C loop never waits and takes the whole processor; when an MQTT 5 broker orders 0, the value from `Options` stays.
4. **An id that is not UTF-8** is `malformed_utf8`. `mosquitto_new` returns `NULL` without a reason.
5. **`disconnect()` really sends the whole queue and DISCONNECT** and gives a clean end. After `mosquitto_disconnect` C breaks the connection when anything more comes, so the rest of the queue and the goodbye are lost, and when called from a handler it reports `MOSQ_ERR_CONN_LOST`.
6. **A new connection does not remember the previous broker.** C reads unprocessed bytes of the old connection as the start of the new one, and keeps the limits of the old broker, its topic aliases and the client id that it gave. It also keeps its unfinished QoS 2 messages and gives them in place of messages of the new broker with the same number.
7. **One `disconnected` for each connection.** C can report it twice.
8. **A message too big for the broker is an error at once, and nothing more.** In MQTT 5 a QoS 1 or 2 message that is one byte too big gives an error in C, but stays in the queue and can go out after connecting again. When others wait for a confirmation, C does not report an error at all: it never sends the message and stops the next ones on it. In C a message accepted earlier is lost in the same way when the limit is lower after connecting again; here `published` gets it with `oversize_packet`, and the next ones go on.
9. **The real reason.** A refusal of the broker comes out of `connect()` as its reason, and not as `MOSQ_ERR_CONN_REFUSED` or `MOSQ_ERR_PROTOCOL`; five MQTT 3.1.1 codes are the same `mosq::reason` as in MQTT 5. A connection closed in the middle of a packet is `conn_lost`, and not "see `errno`" with `errno` equal to 0. On Linux a failed connection keeps the reason (e.g. `connection_refused`), which C changes to `EBADF`.
10. **A QoS 2 message is not lost together with the session.** When the connection breaks after PUBREC and the broker did not keep the session, C sends only PUBREL: the broker confirms it, C reports success, and nobody got the message. Here all of it goes once more.
11. **A repeated QoS 2 message comes once.** When the broker repeats it after connecting again, C keeps both copies and gives the second one in place of the next message with the same number. Here the newest one counts.
12. **The time in `loop()`.** A negative one means "do not wait", in C it is a whole second. A long one ends in time also when an MQTT 5 broker chose a shorter keep-alive; C uses its own until the first packet it sends. When the broker sends without a break, C can stay in one call for a long time, sends nothing then and does not see `disconnect()`. Here one call reads at most about 20 packets. The cost is a separate read for each packet.

</details>

## 🔧 For developers

<details>
<summary><b>Build and test</b></summary>
<br>

You need CMake 3.24 or newer and a compiler with C++17 or newer. CMake downloads Mosquitto with FetchContent (git, the release tag from the first `GIT_TAG` in `CMakeLists.txt`) and builds only the client library from it, statically. It does not use the CMake files of Mosquitto, because they need cJSON, and on Windows also pthreads4w; the folder `compat/` replaces these headers. It also downloads two headers that replace missing types in C++17: [tl::expected](https://github.com/TartanLlama/expected) v1.3.1 and [span-lite](https://github.com/martinmoene/span-lite) v0.11.0. C++23 does not use them.

```powershell
cmake -S . -B build -G "Visual Studio 17 2022" -A x64
```

```powershell
cmake --build build --config Release
```

```powershell
ctest --test-dir build -C Release --output-on-failure
```

The test does not need a broker or a network.

</details>

<details>
<summary><b>CI</b></summary>
<br>

- **CI** (`.github/workflows/ci.yml`) builds the project and runs the tests on every push to `main` and every PR: GCC and Clang on Ubuntu, MSVC on Windows, in Debug and Release (C++23), GCC in C++17, and GCC with ASan and UBSan (leaks, double free, access outside a buffer, undefined behavior). After the tests it installs the package and builds `test/consumer` with `find_package`, like another project would.
- **Upstream** (`.github/workflows/upstream.yml`) checks every Monday if there is a newer Mosquitto release tag. If yes, it updates the first `GIT_TAG`, builds, runs the tests and opens an issue `Upstream <tag>: tests passed/failed` with the result and a ready change for `CMakeLists.txt` (one issue for each release). You can also start it by hand (Actions → Upstream → Run workflow).

</details>

## 🚧 Limits

- **The wrapper depends on the inside of libmosquitto 2.1.4.** A few bugs cannot be worked around through the public API, so `src/libmosquitto_cpp.c` uses internal headers and fields of the library. It does not change the library itself, but this file must be checked again with every new version of libmosquitto.
- **There is no TLS or PSK yet**, so the password and messages go through the network as open text, and somebody in this network can pretend to be the broker. Use it in a network that you trust or through a tunnel (e.g. `stunnel`, a VPN).
- Not supported: MQTT 5 properties (e.g. the lifetime of a session, so in MQTT 5 a session with `cleanSession = false` lives as long as the connection), SOCKS, websockets, Unix sockets, connecting without waiting, your own sockets and external event loops, subscribing to several filters at once, a handler `unsubscribed`, and setting the break before connecting again.
- `connect()` blocks while it looks up the name and connects, as long as the system does, and then at most `keepAlive` for the answer.
- There is no limit for the size of an incoming packet: a broker can make C take up to 256 MB. The send queue has no limit either: when you publish faster than the network takes it, it grows in memory.
- After `disconnect()` the loop sends what waits, and then waits until the broker closes the connection, at most `keepAlive`. During this time it uses the processor. Sending a long queue itself has no time limit: a broker that stopped receiving but still sends something can stretch it without end.
- When an MQTT 5 broker has a lower QoS limit after connecting again than a waiting message, C sends it anyway. The broker then breaks every next connection, and `disconnected` gets its reason (`qos_not_supported`).
- When an MQTT 5 broker does not support `retain`, C silently sends the message without this flag.
- On Linux the descriptor of the socket must be smaller than 1024 (`select`); if not, `inval`.
- macOS was not checked.

## 📄 License

libmosquitto has a double license: EPL-2.0 or EDL-1.0 (which is BSD-3-Clause), and it is linked statically here. The wrapper itself uses the MIT license (file `LICENSE`). The two C++17 headers installed with the package have their own licenses: tl::expected CC0, span-lite Boost Software License 1.0.

---

🤖 AI model used: Claude Opus 5.6 eXtra
