/* 200 records to partition 0 of "events", ten in a batch, all there before the
 * first is sent. librdkafka is patched to begin at START_SEQ. */
#include <librdkafka/rdkafka.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

static void told(rd_kafka_t *rk, const rd_kafka_message_t *m, void *opaque) {
  char number[16] = {0};
  memcpy(number, m->payload, m->len < 15 ? m->len : 15);
  int n = atoi(number);
  if (m->err)
    printf("fail %d %s\n", n, rd_kafka_err2name(m->err));
  else
    printf("ack %d %lld\n", n, (long long)m->offset);
}

static void set(rd_kafka_conf_t *conf, const char *name, const char *value) {
  char why[512];
  if (rd_kafka_conf_set(conf, name, value, why, sizeof(why)) != RD_KAFKA_CONF_OK) {
    fprintf(stderr, "%s\n", why);
    exit(2);
  }
}

int main(void) {
  char why[512], value[16];
  rd_kafka_conf_t *conf = rd_kafka_conf_new();
  set(conf, "bootstrap.servers", getenv("BOOTSTRAP"));
  set(conf, "enable.idempotence", "true");
  // It sends a batch behind another one only while fewer than five records are under way.
  set(conf, "batch.num.messages", getenv("SEVERAL") ? "1" : "10");
  set(conf, "linger.ms", "20");
  set(conf, "message.timeout.ms", "15000");
  if (getenv("RD_DEBUG")) set(conf, "debug", getenv("RD_DEBUG"));
  rd_kafka_conf_set_dr_msg_cb(conf, told);
  rd_kafka_t *rk = rd_kafka_new(RD_KAFKA_PRODUCER, conf, why, sizeof(why));
  if (!rk) { fprintf(stderr, "%s\n", why); return 2; }
  fprintf(stderr, "librdkafka %s\n", rd_kafka_version_str());
  for (int n = 0; n < 200; n++) {
    int len = snprintf(value, sizeof(value), "%d", n) + 1;
    rd_kafka_resp_err_t err = rd_kafka_producev(rk, RD_KAFKA_V_TOPIC("events"), RD_KAFKA_V_PARTITION(0),
        RD_KAFKA_V_VALUE(value, len - 1), RD_KAFKA_V_MSGFLAGS(RD_KAFKA_MSG_F_COPY), RD_KAFKA_V_END);
    if (err) { fprintf(stderr, "%s\n", rd_kafka_err2str(err)); return 2; }
  }
  rd_kafka_flush(rk, 40000);
  if (rd_kafka_fatal_error(rk, why, sizeof(why)))
    printf("fatal %s\n", why);
  rd_kafka_purge(rk, RD_KAFKA_PURGE_F_QUEUE | RD_KAFKA_PURGE_F_INFLIGHT);
  rd_kafka_flush(rk, 5000);
  rd_kafka_destroy(rk);
  return 0;
}
