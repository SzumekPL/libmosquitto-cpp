/* Replaces mosquitto's header of the same name, which cannot be used in a static build: on Windows it marks
 * every function dllimport, and it needs cJSON for one function that no client uses. */
#ifndef MOSQUITTO_LIBCOMMON_H
#define MOSQUITTO_LIBCOMMON_H

#define libmosqcommon_EXPORT

#ifdef __cplusplus
extern "C" {
#endif

#include <mosquitto/libcommon_base64.h>
#include <mosquitto/libcommon_file.h>
#include <mosquitto/libcommon_memory.h>
#include <mosquitto/libcommon_password.h>
#include <mosquitto/libcommon_properties.h>
#include <mosquitto/libcommon_random.h>
#include <mosquitto/libcommon_string.h>
#include <mosquitto/libcommon_time.h>
#include <mosquitto/libcommon_topic.h>
#include <mosquitto/libcommon_utf8.h>

#ifdef __cplusplus
}
#endif

#endif
