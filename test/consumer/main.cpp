#ifdef _WIN32
#include <windows.h> // without NOMINMAX on purpose: its min/max macros must not break mosquitto.hpp
#endif
#include <mosquitto.hpp>

int main()
{
    auto client = mosq::Client::create({});
    if (!client)
        return 1;
    const auto offline = client->publish("room/temperature", "21.5", mosq::QoS::AtLeastOnce);
    const auto noPort = client->connect("127.0.0.1", 0);
    return !offline && offline.error().code == mosq::errc::no_conn && !noPort
                   && noPort.error().code == mosq::errc::not_supported
               ? 0
               : 1;
}
