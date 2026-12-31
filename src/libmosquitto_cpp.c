/* What the wrapper needs from inside the client library, which has no API for them. */
#include "config.h"

#include <errno.h>
#include <string.h>
#include <utlist.h>

#include "alias_mosq.h"
#include "messages_mosq.h"
#include "mosquitto_internal.h"
#include "net_mosq.h"
#include "packet_mosq.h"
#include "send_mosq.h"
#include "util_mosq.h"

/* Before every connect and before mosquitto_destroy(). libmosquitto 2.1.4 keeps what the previous (MQTT 5) broker has
 * set: its limits, its topic aliases, and the client id it chose for a client without one. It also keeps bytes it has
 * received but not handled yet, and reads them as the start of the next connection.
 * It reads 4096 bytes at a time, and a mosquitto_loop() lasts until a packet ends there: while a broker sends without
 * a pause, it sends nothing and nobody sees disconnect(). With 1 byte it stops after every packet. */
void libmosquitto_cpp_forget_connection(struct mosquitto *mosq, bool forget_id)
{
	mosq->in_packet.packet_buffer_to_process = 0;
	mosq->in_packet.packet_buffer_size = 1;
	mosq->max_qos = 2;
	mosq->maximum_packet_size = 0;
	mosq->msgs_out.inflight_maximum = 20; /* as mosquitto_new() */
	mosq->alias_max_l2r = 0;
	alias__free_all(mosq);
	if(forget_id){
		mosquitto_FREE(mosq->id);
	}
}

/* When the broker has no session of this client, or may be another one. libmosquitto 2.1.4 keeps QoS 2 messages that
 * the previous broker has not finished, and hands them out when the new one finishes its own message with the same
 * id. Of its own QoS 2 messages it sends only PUBREL if the previous broker has answered with PUBREC: the new one
 * confirms that too, though it has never seen the message. So such a message starts again with PUBLISH. */
void libmosquitto_cpp_forget_session(struct mosquitto *mosq)
{
	struct mosquitto_message_all *message, *next;

	COMPAT_pthread_mutex_lock(&mosq->msgs_out.mutex);
	DL_FOREACH(mosq->msgs_out.inflight, message){
		if(message->state == mosq_ms_wait_for_pubcomp || message->state == mosq_ms_resend_pubrel){
			message->state = mosq_ms_publish_qos2;
		}
	}
	COMPAT_pthread_mutex_unlock(&mosq->msgs_out.mutex);

	COMPAT_pthread_mutex_lock(&mosq->msgs_in.mutex);
	DL_FOREACH_SAFE(mosq->msgs_in.inflight, message, next){
		DL_DELETE(mosq->msgs_in.inflight, message);
		message__cleanup(&message);
	}
	mosq->msgs_in.queue_len = 0;
	mosq->msgs_in.inflight_quota = mosq->msgs_in.inflight_maximum;
	COMPAT_pthread_mutex_unlock(&mosq->msgs_in.mutex);
}

/* When a QoS 2 message is handed out: replaces it with the newest one with this id, and drops the others. The broker
 * repeats a message that it has not finished before a reconnect; libmosquitto 2.1.4 keeps both, and would hand out the
 * second one in place of the next message with this id. */
void libmosquitto_cpp_take_newest(struct mosquitto *mosq, struct mosquitto_message *handed)
{
	struct mosquitto_message_all *message, *next;
	struct mosquitto_message older;

	COMPAT_pthread_mutex_lock(&mosq->msgs_in.mutex);
	DL_FOREACH_SAFE(mosq->msgs_in.inflight, message, next){
		if(message->msg.mid == handed->mid){
			DL_DELETE(mosq->msgs_in.inflight, message);
			older = *handed;
			*handed = message->msg;
			message->msg = older;
			message__cleanup(&message);
			mosq->msgs_in.queue_len--;
			util__increment_receive_quota(mosq);
		}
	}
	COMPAT_pthread_mutex_unlock(&mosq->msgs_in.mutex);
}

/* After a QoS 1 or 2 publish that has succeeded: libmosquitto 2.1.4 counts one byte too few for the limit of an
 * MQTT 5 broker, and finds out only when it sends the message, which can be later, and then tells nobody.
 * The packet: length of the topic, topic, id, empty list of properties, payload. */
bool libmosquitto_cpp_too_big(struct mosquitto *mosq, size_t topic, size_t payload)
{
	return packet__check_oversize(mosq, (uint32_t)(2 + topic + 2 + 1 + payload)) != MOSQ_ERR_SUCCESS;
}

/* When the broker has accepted the connection: takes out the messages of earlier connections that are too big for this
 * one, as a list. libmosquitto 2.1.4 never sends them and tells nobody, but waits for the broker to confirm them, and
 * the ones behind them wait too. The broker already has a message that needs only PUBREL: that one stays. */
struct mosquitto_message_all *libmosquitto_cpp_take_too_big(struct mosquitto *mosq)
{
	struct mosquitto_message_all *message, *next, *taken = NULL;

	COMPAT_pthread_mutex_lock(&mosq->msgs_out.mutex);
	DL_FOREACH_SAFE(mosq->msgs_out.inflight, message, next){
		if(message->state != mosq_ms_resend_pubrel
				&& libmosquitto_cpp_too_big(mosq, strlen(message->msg.topic), (size_t)message->msg.payloadlen)){

			DL_DELETE(mosq->msgs_out.inflight, message);
			DL_APPEND(taken, message);
		}
	}
	if(taken){
		DL_FOREACH(mosq->msgs_out.inflight, message){
			if(message->state == mosq_ms_invalid){
				message->state = mosq_ms_publish_qos2; /* the function below sets the state only for QoS 1 */
			}
		}
	}
	COMPAT_pthread_mutex_unlock(&mosq->msgs_out.mutex);
	if(taken){
		message__reconnect_reset(mosq, false); /* the next ones get their places */
	}
	return taken;
}

/* Frees the first message of that list and returns its id; 0: the list is empty. */
int libmosquitto_cpp_free_first(struct mosquitto_message_all **list)
{
	struct mosquitto_message_all *first = *list;
	int mid = 0;

	if(first){
		mid = first->msg.mid;
		DL_DELETE(*list, first);
		message__cleanup(&first);
	}
	return mid;
}

/* After a publish that has failed: libmosquitto 2.1.4 can keep the message and send it after a reconnect. It is
 * then the last one; an older message can have the same id, because ids start again after 65535. */
void libmosquitto_cpp_drop(struct mosquitto *mosq, int mid, int qos)
{
	struct mosquitto_message_all *last;

	COMPAT_pthread_mutex_lock(&mosq->msgs_out.mutex);
	last = mosq->msgs_out.inflight ? mosq->msgs_out.inflight->prev : NULL;
	if(last && last->msg.mid == mid && last->msg.qos == qos){
		DL_DELETE(mosq->msgs_out.inflight, last);
		message__cleanup(&last);
		mosq->msgs_out.queue_len--;
	}
	COMPAT_pthread_mutex_unlock(&mosq->msgs_out.mutex);
}

/* When the broker has accepted the connection. An MQTT 5 broker can switch keep-alive off; then libmosquitto 2.1.4
 * never waits in mosquitto_loop(), and does not notice a dead connection. It can also choose a shorter one, but until
 * the next packet mosquitto_loop() would still wait for as long as the old one allows. */
void libmosquitto_cpp_keep_alive(struct mosquitto *mosq, int seconds)
{
	if(mosq->keepalive == 0){
		mosq->keepalive = (uint16_t)seconds;
	}
	COMPAT_pthread_mutex_lock(&mosq->msgtime_mutex);
	mosq->next_msg_out = mosq->last_msg_in + mosq->keepalive;
	COMPAT_pthread_mutex_unlock(&mosq->msgtime_mutex);
}

/* mosquitto_loop() that reads at most so many packets. C reads as many as there are unfinished QoS 1 and 2 messages,
 * and the broker decides how many that is; it uses queue_len for nothing else. */
int libmosquitto_cpp_loop(struct mosquitto *mosq, int timeout, int packets)
{
	COMPAT_pthread_mutex_lock(&mosq->msgs_out.mutex);
	mosq->msgs_out.queue_len = 0;
	COMPAT_pthread_mutex_unlock(&mosq->msgs_out.mutex);
	COMPAT_pthread_mutex_lock(&mosq->msgs_in.mutex);
	mosq->msgs_in.queue_len = packets;
	COMPAT_pthread_mutex_unlock(&mosq->msgs_in.mutex);
	return mosquitto_loop(mosq, timeout, 1);
}

/* Puts DISCONNECT at the end of the queue. mosquitto_disconnect() also changes the state of the client, and then
 * libmosquitto 2.1.4 hangs up on the next packet that comes in, even if it has not sent the queue yet. This way it
 * goes on reading until the broker closes the connection, and sends nothing after DISCONNECT. */
int libmosquitto_cpp_say_goodbye(struct mosquitto *mosq)
{
	return send__disconnect(mosq, 0, NULL);
}

/* Before every mosquitto_loop() after that. Once DISCONNECT has been sent, the broker has so many seconds to close the
 * connection; then it is closed here, as if a PINGREQ had got no answer. `deadline` starts as 0. C's own timers would
 * not do: a broker that goes on sending PINGRESP can move them. */
int libmosquitto_cpp_limit_goodbye(struct mosquitto *mosq, time_t *deadline, int seconds)
{
	if(!mosq->out_packet || mosq->out_packet->command != CMD_DISCONNECT || mosq->out_packet->to_process != 0){
		return MOSQ_ERR_SUCCESS;
	}
	if(*deadline == 0){
		*deadline = mosquitto_time() + seconds;
	}
	if(mosquitto_time() < *deadline){
		return MOSQ_ERR_SUCCESS;
	}
	mosq->ping_t = 1;
	mosq->next_msg_out = 0;
	return mosquitto_loop_misc(mosq);
}

/* Ends the wait inside a mosquitto_loop() that runs in another thread, as a publish does. */
void libmosquitto_cpp_wake(struct mosquitto *mosq)
{
	if(mosq && mosq->sockpairW != INVALID_SOCKET){
		(void)!send(mosq->sockpairW, "", 1, MSG_NOSIGNAL);
	}
}

#ifndef WIN32
/* connect.c is compiled to call this one: libmosquitto 2.1.4 calls getpeername() on the socket that has just
 * failed to connect, which replaces the reason in errno with EBADF. */
int libmosquitto_cpp_getpeername(int sock, struct sockaddr *address, socklen_t *length)
{
	const int reason = errno;
	const int rc = getpeername(sock, address, length);
	errno = reason;
	return rc;
}
#endif
