/*
 * librdkafka - Apache Kafka C library
 *
 * Copyright (c) 2026, XiiTang.
 * All rights reserved.
 *
 * Redistribution and use in source and binary forms, with or without
 * modification, are permitted provided that the following conditions are met:
 *
 * 1. Redistributions of source code must retain the above copyright notice,
 *    this list of conditions and the following disclaimer.
 * 2. Redistributions in binary form must reproduce the above copyright notice,
 *    this list of conditions and the following disclaimer in the documentation
 *    and/or other materials provided with the distribution.
 *
 * THIS SOFTWARE IS PROVIDED BY THE COPYRIGHT HOLDERS AND CONTRIBUTORS "AS IS"
 * AND ANY EXPRESS OR IMPLIED WARRANTIES, INCLUDING, BUT NOT LIMITED TO, THE
 * IMPLIED WARRANTIES OF MERCHANTABILITY AND FITNESS FOR A PARTICULAR PURPOSE
 * ARE DISCLAIMED. IN NO EVENT SHALL THE COPYRIGHT OWNER OR CONTRIBUTORS BE
 * LIABLE FOR ANY DIRECT, INDIRECT, INCIDENTAL, SPECIAL, EXEMPLARY, OR
 * CONSEQUENTIAL DAMAGES (INCLUDING, BUT NOT LIMITED TO, PROCUREMENT OF
 * SUBSTITUTE GOODS OR SERVICES; LOSS OF USE, DATA, OR PROFITS; OR BUSINESS
 * INTERRUPTION) HOWEVER CAUSED AND ON ANY THEORY OF LIABILITY, WHETHER IN
 * CONTRACT, STRICT LIABILITY, OR TORT (INCLUDING NEGLIGENCE OR OTHERWISE)
 * ARISING IN ANY WAY OUT OF THE USE OF THIS SOFTWARE, EVEN IF ADVISED OF THE
 * POSSIBILITY OF SUCH DAMAGE.
 */

#include "test.h"
#include "../src/rdkafka_int.h"

struct fetch_gate {
        mtx_t lock;
        cnd_t changed;
        rd_bool_t held;
        rd_bool_t released;
        rd_bool_t stopped;
        rd_bool_t restarted;
};

static void fetch_log(const rd_kafka_t *rk,
                      int level,
                      const char *facility,
                      const char *message) {
        struct fetch_gate *gate = rd_kafka_opaque(rk);

        if (!strcmp(facility, "PARTSTATE") &&
            strstr(message, "Partition late-fetch [0] changed fetch state") &&
            strstr(message, " -> stopped")) {
                mtx_lock(&gate->lock);
                gate->stopped = rd_true;
                cnd_broadcast(&gate->changed);
                mtx_unlock(&gate->lock);
                return;
        }

        if (strcmp(facility, "FETCH"))
                return;

        if (strstr(message, "late-fetch [0] MessageSet size") &&
            !strstr(message, "MessageSet size 0,")) {
                mtx_lock(&gate->lock);
                gate->held = rd_true;
                cnd_broadcast(&gate->changed);
                while (!gate->released) {
                        if (cnd_timedwait_ms(&gate->changed, &gate->lock,
                                             10000) != thrd_success)
                                break;
                }
                mtx_unlock(&gate->lock);
        } else if (strstr(message,
                          "Partition late-fetch [0] start fetching at offset 1")) {
                mtx_lock(&gate->lock);
                gate->restarted = rd_true;
                cnd_broadcast(&gate->changed);
                mtx_unlock(&gate->lock);
        }
}

static void wait_for_gate(struct fetch_gate *gate, rd_bool_t *observed) {
        mtx_lock(&gate->lock);
        while (!*observed) {
                if (cnd_timedwait_ms(&gate->changed, &gate->lock, 8000) !=
                    thrd_success)
                        break;
        }
        TEST_ASSERT(*observed, "Expected Fetch transition");
        mtx_unlock(&gate->lock);
}

static void wait_for_record_count(rd_kafka_queue_t *control,
                                  rd_kafka_queue_t *records,
                                  size_t count) {
        int64_t deadline = test_clock() + 8000 * 1000;
        while (rd_kafka_queue_length(records) < count &&
               test_clock() < deadline) {
                rd_kafka_event_t *event = rd_kafka_queue_poll(control, 20);
                if (event) {
                        TEST_ASSERT(rd_kafka_event_type(event) !=
                                        RD_KAFKA_EVENT_FETCH,
                                    "Fetch reached the control queue");
                        rd_kafka_event_destroy(event);
                }
        }
        TEST_ASSERT(rd_kafka_queue_length(records) == count,
                    "Expected %" PRIusz " record ops, found %" PRIusz, count,
                    rd_kafka_queue_length(records));
}

static void test_late_publication(rd_bool_t readd_before_reply) {
        const char *bootstrap;
        const char *topic = "late-fetch";
        rd_kafka_mock_cluster_t *cluster = test_mock_cluster_new(1, &bootstrap);
        rd_kafka_topic_partition_list_t *assignment;
        rd_kafka_queue_t *control, *records;
        rd_kafka_conf_t *conf;
        rd_kafka_t *consumer;
        rd_kafka_event_t *event;
        const rd_kafka_message_t *message;
        struct fetch_gate gate = {0};
        rd_kafka_toppar_t *stopped = NULL;
        int64_t stopped_offset = RD_KAFKA_OFFSET_INVALID;

        SUB_TEST("release %s re-add", readd_before_reply ? "after" : "before");
        TEST_ASSERT(mtx_init(&gate.lock, mtx_plain) == thrd_success);
        TEST_ASSERT(cnd_init(&gate.changed) == thrd_success);

        TEST_CALL_ERR__(rd_kafka_mock_topic_create(cluster, topic, 1, 1));
        test_produce_msgs_easy_v(topic, test_id_generate(), 0, 0, 2, 1024,
                                 "bootstrap.servers", bootstrap, NULL);

        test_conf_init(&conf, NULL, 20);
        test_conf_set(conf, "bootstrap.servers", bootstrap);
        test_conf_set(conf, "debug", "msg,topic");
        test_conf_set(conf, "log.queue", "false");
        test_conf_set(conf, "enable.consumer.record.queue", "true");
        test_conf_set(conf, "enable.auto.offset.store", "false");
        test_conf_set(conf, "enable.auto.commit", "false");
        rd_kafka_conf_set_opaque(conf, &gate);
        rd_kafka_conf_set_log_cb(conf, fetch_log);
        consumer = test_create_consumer("late-fetch", NULL, conf, NULL);
        control = rd_kafka_queue_get_consumer(consumer);
        records = rd_kafka_queue_get_consumer_records(consumer);
        assignment = rd_kafka_topic_partition_list_new(1);
        rd_kafka_topic_partition_list_add(assignment, topic, 0)->offset = 0;
        TEST_CALL_ERR__(rd_kafka_assign(consumer, assignment));
        wait_for_gate(&gate, &gate.held);

        /* The broker thread still holds the validated reply. */
        assignment->elems[0].offset = 1;
        if (readd_before_reply) {
                TEST_CALL_ERR__(rd_kafka_assign(consumer, assignment));
                wait_for_gate(&gate, &gate.restarted);
        } else {
                TEST_CALL_ERR__(rd_kafka_assign(consumer, NULL));
                wait_for_gate(&gate, &gate.stopped);
                stopped = rd_kafka_toppar_get2(consumer, topic, 0, rd_false,
                                               rd_false);
                TEST_ASSERT(stopped, "The stopped partition is still known");
                rd_kafka_toppar_lock(stopped);
                stopped_offset = stopped->rktp_offsets.fetch_pos.offset;
                rd_kafka_toppar_unlock(stopped);
        }

        mtx_lock(&gate.lock);
        gate.released = rd_true;
        cnd_broadcast(&gate.changed);
        mtx_unlock(&gate.lock);

        if (stopped) {
                const struct rd_kafka_metadata *metadata;
                int64_t offset;

                /* The only broker must finish handling the held Fetch before
                 * it can serve this Metadata request on the same client. */
                TEST_CALL_ERR__(rd_kafka_metadata(consumer, 1, NULL, &metadata,
                                                  tmout_multip(5000)));
                rd_kafka_metadata_destroy(metadata);
                /* Drive the same singleton publisher as a Metadata notice. */
                rd_kafka_toppar_enq_error(
                    stopped, RD_KAFKA_RESP_ERR_UNKNOWN_TOPIC_OR_PART,
                    "late Metadata notice");
                TEST_ASSERT(rd_kafka_q_len(stopped->rktp_fetchq) == 0,
                            "Stopped source retained a reply or notice");
                rd_kafka_toppar_lock(stopped);
                offset = stopped->rktp_offsets.fetch_pos.offset;
                rd_kafka_toppar_unlock(stopped);
                TEST_ASSERT(offset == stopped_offset,
                            "Stopped partition cursor changed after old Fetch");
                TEST_ASSERT(rd_kafka_queue_length(records) == 0,
                            "Stopped partition published on the record queue");
                rd_kafka_toppar_destroy(stopped);
                TEST_CALL_ERR__(rd_kafka_assign(consumer, assignment));
        }

        wait_for_record_count(control, records, 1);
        event = rd_kafka_queue_poll(records, 1000);
        TEST_ASSERT(event && rd_kafka_event_type(event) == RD_KAFKA_EVENT_FETCH,
                    "Expected the replacement assignment's record");
        message = rd_kafka_event_message_next(event);
        TEST_ASSERT(message && message->offset == 1,
                    "The old reply must not publish or move the new cursor");
        rd_kafka_event_destroy(event);

        rd_kafka_topic_partition_list_destroy(assignment);
        rd_kafka_queue_destroy(records);
        rd_kafka_queue_destroy(control);
        rd_kafka_destroy_flags(consumer, RD_KAFKA_DESTROY_F_NO_CONSUMER_CLOSE);
        cnd_destroy(&gate.changed);
        mtx_destroy(&gate.lock);
        test_mock_cluster_destroy(cluster);
        SUB_TEST_PASS();
}

static void test_routing_and_pause(void) {
        const char *bootstrap;
        const char *topic = test_mk_topic_name("consumer_record_queue", 1);
        rd_kafka_mock_cluster_t *cluster = test_mock_cluster_new(1, &bootstrap);
        rd_kafka_conf_t *conf;
        rd_kafka_t *consumer;
        rd_kafka_queue_t *control, *records;
        rd_kafka_topic_partition_list_t *assignment, *paused;
        int next_offset[2] = {0, 0};
        int i;

        SUB_TEST();
        TEST_CALL_ERR__(rd_kafka_mock_topic_create(cluster, topic, 2, 1));
        for (i = 0; i < 2; i++)
                test_produce_msgs_easy_v(topic, test_id_generate(), i, 0, 2,
                                         1024, "bootstrap.servers", bootstrap,
                                         NULL);

        test_conf_init(&conf, NULL, 20);
        test_conf_set(conf, "bootstrap.servers", bootstrap);
        test_conf_set(conf, "enable.consumer.record.queue", "true");
        test_conf_set(conf, "enable.auto.offset.store", "false");
        test_conf_set(conf, "enable.auto.commit", "false");
        consumer = test_create_consumer("record-queue", NULL, conf, NULL);
        control = rd_kafka_queue_get_consumer(consumer);
        records = rd_kafka_queue_get_consumer_records(consumer);
        TEST_ASSERT(control && records, "Both queues must exist before Assign");

        assignment = rd_kafka_topic_partition_list_new(2);
        for (i = 0; i < 2; i++)
                rd_kafka_topic_partition_list_add(assignment, topic, i)->offset =
                    0;
        TEST_CALL_ERR__(rd_kafka_assign(consumer, assignment));
        TEST_ASSERT(!rd_kafka_queue_get_partition(consumer, topic, 0),
                    "Application cannot split an opted-in record queue");
        wait_for_record_count(control, records, 4);

        paused = rd_kafka_topic_partition_list_new(1);
        rd_kafka_topic_partition_list_add(paused, topic, 1);
        for (i = 0; i < 32; i++) {
                TEST_CALL_ERR__(rd_kafka_pause_partitions(consumer, paused));
                TEST_CALL_ERR__(paused->elems[0].err);
                TEST_ASSERT(rd_kafka_queue_length(records) == 2,
                            "Pause must reclaim only the target partition");
        }
        TEST_CALL_ERR__(rd_kafka_resume_partitions(consumer, paused));
        TEST_CALL_ERR__(paused->elems[0].err);
        wait_for_record_count(control, records, 4);

        for (i = 0; i < 4; i++) {
                rd_kafka_event_t *event = rd_kafka_queue_poll(records, 1000);
                const rd_kafka_message_t *message;
                TEST_ASSERT(event && rd_kafka_event_type(event) ==
                                         RD_KAFKA_EVENT_FETCH,
                            "Expected a record event");
                message = rd_kafka_event_message_next(event);
                TEST_ASSERT(message && message->partition >= 0 &&
                                message->partition < 2,
                            "Expected an assigned partition");
                TEST_ASSERT(message->offset == next_offset[message->partition]++,
                            "Expected consecutive offsets on each partition");
                rd_kafka_event_destroy(event);
        }
        TEST_ASSERT(next_offset[0] == 2 && next_offset[1] == 2,
                    "Both partitions must deliver exactly two records");

        /* Destruction owns unread responses even without a group close. */
        TEST_CALL_ERR__(rd_kafka_assign(consumer, assignment));
        wait_for_record_count(control, records, 4);
        rd_kafka_topic_partition_list_destroy(paused);
        rd_kafka_topic_partition_list_destroy(assignment);
        rd_kafka_queue_destroy(records);
        rd_kafka_queue_destroy(control);
        rd_kafka_destroy_flags(consumer, RD_KAFKA_DESTROY_F_NO_CONSUMER_CLOSE);
        test_mock_cluster_destroy(cluster);
        SUB_TEST_PASS();
}

int main_0160_consumer_record_queue(int argc, char **argv) {
        test_routing_and_pause();
        test_late_publication(rd_false);
        test_late_publication(rd_true);
        return 0;
}
