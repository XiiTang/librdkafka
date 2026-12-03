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
#include "../src/rdkafka_partition.h"
#include "../src/rdkafka_topic.h"
#include "../src/rdkafka_metadata.h"
#include "../src/rdkafka_protocol.h"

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


/**
 * @name consumer.partition.conditions
 *
 * The fixtures have no records, so every operation on the consumer and
 * record queues is a notice.
 * @{
 */

#define COND_ANY ((rd_kafka_resp_err_t)-12345)

struct conditions {
        int64_t offset;
        rd_kafka_resp_err_t err;
        rd_kafka_resp_err_t metadata;
        rd_kafka_resp_err_t start;
};

static struct conditions
read_conditions(rd_kafka_t *rk, const char *topic, int32_t partition) {
        rd_kafka_topic_partition_list_t *list =
            rd_kafka_topic_partition_list_new(1);
        struct conditions c;
        rd_kafka_topic_partition_list_add(list, topic, partition);
        TEST_CALL_ERR__(
            rd_kafka_position_conditions(rk, list, &c.metadata, &c.start));
        c.offset = list->elems[0].offset;
        c.err    = list->elems[0].err;
        rd_kafka_topic_partition_list_destroy(list);
        return c;
}

static struct conditions wait_conditions(rd_kafka_t *rk,
                                         const char *topic,
                                         int32_t partition,
                                         rd_kafka_resp_err_t metadata,
                                         rd_kafka_resp_err_t start,
                                         const char *what) {
        int64_t deadline = test_clock() + 20 * 1000 * 1000;
        struct conditions c;
        do {
                c = read_conditions(rk, topic, partition);
                if ((metadata == COND_ANY || c.metadata == metadata) &&
                    (start == COND_ANY || c.start == start))
                        return c;
                rd_usleep(10 * 1000, NULL);
        } while (test_clock() < deadline);
        TEST_FAIL("%s: %s [%" PRId32 "] metadata %s start %s", what, topic,
                  partition, rd_kafka_err2name(c.metadata),
                  rd_kafka_err2name(c.start));
        return c;
}

/** @brief Drain both queues and return the number of notices. */
static int drain_notices(rd_kafka_queue_t *control,
                         rd_kafka_queue_t *records,
                         rd_kafka_resp_err_t *codes,
                         int max_codes) {
        rd_kafka_queue_t *queues[2] = {control, records};
        int cnt = 0, i;
        for (i = 0; i < 2; i++) {
                rd_kafka_event_t *event;
                while ((event = rd_kafka_queue_poll(queues[i], 0))) {
                        TEST_SAY("notice %s: %s\n",
                                 rd_kafka_event_name(event),
                                 rd_kafka_event_error_string(event)
                                     ? rd_kafka_event_error_string(event)
                                     : "");
                        if (cnt < max_codes)
                                codes[cnt] = rd_kafka_event_error(event);
                        cnt++;
                        rd_kafka_event_destroy(event);
                }
        }
        return cnt;
}

static void assert_no_notices(rd_kafka_queue_t *control,
                              rd_kafka_queue_t *records,
                              const char *what) {
        rd_kafka_resp_err_t codes[1];
        int cnt = drain_notices(control, records, codes, 1);
        TEST_ASSERT(cnt == 0, "%s: %d notice(s) queued, first %s", what, cnt,
                    rd_kafka_err2name(codes[0]));
}

static rd_kafka_t *conditions_consumer(const char *bootstrap,
                                       const char *reset,
                                       const char *population_max,
                                       rd_kafka_queue_t **control,
                                       rd_kafka_queue_t **records) {
        rd_kafka_conf_t *conf;
        rd_kafka_t *rk;
        test_conf_init(&conf, NULL, 60);
        test_conf_set(conf, "bootstrap.servers", bootstrap);
        test_conf_set(conf, "enable.consumer.record.queue", "true");
        test_conf_set(conf, "consumer.partition.conditions", "true");
        test_conf_set(conf, "enable.auto.commit", "false");
        test_conf_set(conf, "auto.offset.reset", reset);
        test_conf_set(conf, "topic.metadata.refresh.interval.ms", "500");
        if (population_max)
                test_conf_set(conf, "partition.population.max",
                              population_max);
        rk       = test_create_consumer("conditions", NULL, conf, NULL);
        *control = rd_kafka_queue_get_consumer(rk);
        *records = rd_kafka_queue_get_consumer_records(rk);
        return rk;
}

static void assign_partitions(rd_kafka_t *rk,
                              const char *topic,
                              int64_t offset,
                              int cnt,
                              const int32_t *partitions) {
        rd_kafka_topic_partition_list_t *list =
            rd_kafka_topic_partition_list_new(cnt);
        int i;
        for (i = 0; i < cnt; i++)
                rd_kafka_topic_partition_list_add(list, topic, partitions[i])
                    ->offset = offset;
        TEST_CALL_ERR__(rd_kafka_assign(rk, list));
        rd_kafka_topic_partition_list_destroy(list);
}

static void seek_partition(rd_kafka_t *rk,
                           const char *topic,
                           int32_t partition,
                           int64_t offset) {
        rd_kafka_topic_partition_list_t *list =
            rd_kafka_topic_partition_list_new(1);
        rd_kafka_error_t *error;
        rd_kafka_topic_partition_list_add(list, topic, partition)->offset =
            offset;
        error = rd_kafka_seek_partitions(rk, list, 5000);
        TEST_ASSERT(!error, "seek: %s",
                    error ? rd_kafka_error_string(error) : "");
        TEST_CALL_ERR__(list->elems[0].err);
        rd_kafka_topic_partition_list_destroy(list);
}

static void pause_resume(rd_kafka_t *rk,
                         const char *topic,
                         int32_t partition,
                         rd_bool_t pause) {
        rd_kafka_topic_partition_list_t *list =
            rd_kafka_topic_partition_list_new(1);
        rd_kafka_topic_partition_list_add(list, topic, partition);
        TEST_CALL_ERR__(pause ? rd_kafka_pause_partitions(rk, list)
                              : rd_kafka_resume_partitions(rk, list));
        rd_kafka_topic_partition_list_destroy(list);
}

static int fetch_state(rd_kafka_t *rk, const char *topic, int32_t partition) {
        rd_kafka_toppar_t *rktp =
            rd_kafka_toppar_get2(rk, topic, partition, 0, 0);
        int state;
        TEST_ASSERT(rktp, "%s [%" PRId32 "] has no handle", topic, partition);
        rd_kafka_toppar_lock(rktp);
        state = rktp->rktp_fetch_state;
        rd_kafka_toppar_unlock(rktp);
        rd_kafka_toppar_destroy(rktp);
        return state;
}

static void wait_fetch_state(rd_kafka_t *rk,
                             const char *topic,
                             int32_t partition,
                             int state) {
        int64_t deadline = test_clock() + 20 * 1000 * 1000;
        while (fetch_state(rk, topic, partition) != state &&
               test_clock() < deadline)
                rd_usleep(10 * 1000, NULL);
        TEST_ASSERT(fetch_state(rk, topic, partition) == state,
                    "%s [%" PRId32 "] fetch state %s, expected %s", topic,
                    partition,
                    rd_kafka_fetch_states[fetch_state(rk, topic, partition)],
                    rd_kafka_fetch_states[state]);
}

static rd_bool_t is_list_offsets(rd_kafka_mock_request_t *request,
                                 void *opaque) {
        return rd_kafka_mock_request_api_key(request) == RD_KAFKAP_ListOffsets;
}

static size_t list_offsets_cnt(rd_kafka_mock_cluster_t *cluster) {
        return test_mock_get_matching_request_cnt(cluster, is_list_offsets,
                                                  NULL);
}

/** @brief Set the state the 1 s scan sets when metadata expires. */
static void expire_topic(rd_kafka_t *rk, const char *topic) {
        rd_kafka_topic_t *rkt = rd_kafka_topic_new(rk, topic, NULL);
        rd_kafka_topic_wrlock(rkt);
        rkt->rkt_state = RD_KAFKA_TOPIC_S_UNKNOWN;
        rd_kafka_topic_wrunlock(rkt);
        rd_kafka_topic_destroy(rkt);
}

/* (a) A missing topic's reason follows each accepted reply. */
static void test_conditions_missing_topic(void) {
        const char *bootstrap;
        const char *topic = "cond-missing";
        rd_kafka_mock_cluster_t *cluster = test_mock_cluster_new(1, &bootstrap);
        rd_kafka_queue_t *control, *records;
        rd_kafka_t *rk;
        const int32_t p0 = 0;
        struct conditions c;

        SUB_TEST();
        rd_kafka_mock_topic_set_error(cluster, topic,
                                      RD_KAFKA_RESP_ERR_TOPIC_EXCEPTION);
        rk = conditions_consumer(bootstrap, "earliest", NULL, &control,
                                 &records);
        assign_partitions(rk, topic, RD_KAFKA_OFFSET_BEGINNING, 1, &p0);

        wait_conditions(rk, topic, 0, RD_KAFKA_RESP_ERR_TOPIC_EXCEPTION,
                        RD_KAFKA_RESP_ERR_NO_ERROR, "invalid topic");
        rd_kafka_mock_topic_set_error(cluster, topic,
                                      RD_KAFKA_RESP_ERR_UNKNOWN_TOPIC_OR_PART);
        wait_conditions(rk, topic, 0, RD_KAFKA_RESP_ERR_UNKNOWN_TOPIC_OR_PART,
                        RD_KAFKA_RESP_ERR_NO_ERROR,
                        "changed reason while NOTEXISTS");
        rd_kafka_mock_topic_set_error(cluster, topic,
                                      RD_KAFKA_RESP_ERR_NO_ERROR);
        c = wait_conditions(rk, topic, 0, RD_KAFKA_RESP_ERR_NO_ERROR,
                            RD_KAFKA_RESP_ERR_NO_ERROR, "created topic");
        TEST_ASSERT(c.err == RD_KAFKA_RESP_ERR_NO_ERROR, "row error %s",
                    rd_kafka_err2name(c.err));

        expire_topic(rk, topic);
        c = read_conditions(rk, topic, 0);
        TEST_ASSERT(c.metadata == RD_KAFKA_RESP_ERR__UNKNOWN_TOPIC ||
                        c.metadata == RD_KAFKA_RESP_ERR_NO_ERROR,
                    "expired metadata gives %s", rd_kafka_err2name(c.metadata));
        if (c.metadata == RD_KAFKA_RESP_ERR_NO_ERROR)
                TEST_SAY("metadata was refreshed before the read\n");

        assert_no_notices(control, records, "missing topic");
        rd_kafka_queue_destroy(records);
        rd_kafka_queue_destroy(control);
        rd_kafka_destroy_flags(rk, RD_KAFKA_DESTROY_F_NO_CONSUMER_CLOSE);
        test_mock_cluster_destroy(cluster);
        SUB_TEST_PASS();
}

/* (b) A permanent start error under offset_reset=latest. */
static void test_conditions_permanent_start(void) {
        const char *bootstrap;
        const char *topic = "cond-permanent";
        rd_kafka_mock_cluster_t *cluster = test_mock_cluster_new(1, &bootstrap);
        rd_kafka_queue_t *control, *records;
        rd_kafka_t *rk;
        const int32_t p0 = 0;
        struct conditions c;
        rd_bool_t expired = rd_false;

        SUB_TEST();
        TEST_CALL_ERR__(rd_kafka_mock_topic_create(cluster, topic, 1, 1));
        rk = conditions_consumer(bootstrap, "latest", NULL, &control,
                                 &records);
        rd_kafka_mock_start_request_tracking(cluster);
        rd_kafka_mock_push_request_errors(
            cluster, RD_KAFKAP_ListOffsets, 4,
            RD_KAFKA_RESP_ERR_UNKNOWN_TOPIC_OR_PART,
            RD_KAFKA_RESP_ERR_UNKNOWN_TOPIC_OR_PART,
            RD_KAFKA_RESP_ERR_UNKNOWN_TOPIC_OR_PART,
            RD_KAFKA_RESP_ERR_UNKNOWN_TOPIC_OR_PART);
        assign_partitions(rk, topic, RD_KAFKA_OFFSET_END, 1, &p0);

        wait_conditions(rk, topic, 0, COND_ANY,
                        RD_KAFKA_RESP_ERR_UNKNOWN_TOPIC_OR_PART,
                        "permanent start error");
        /* Every retry the mock log shows keeps the value, independent of a
         * Metadata condition on the same partition. */
        while (list_offsets_cnt(cluster) < 4) {
                c = read_conditions(rk, topic, 0);
                TEST_ASSERT(c.start == RD_KAFKA_RESP_ERR_UNKNOWN_TOPIC_OR_PART,
                            "start %s after %" PRIusz " ListOffsets",
                            rd_kafka_err2name(c.start),
                            list_offsets_cnt(cluster));
                if (!expired) {
                        expire_topic(rk, topic);
                        c = read_conditions(rk, topic, 0);
                        TEST_ASSERT(c.start ==
                                        RD_KAFKA_RESP_ERR_UNKNOWN_TOPIC_OR_PART,
                                    "Metadata condition changed start to %s",
                                    rd_kafka_err2name(c.start));
                        expired = rd_true;
                }
                rd_usleep(10 * 1000, NULL);
        }
        wait_conditions(rk, topic, 0, RD_KAFKA_RESP_ERR_NO_ERROR,
                        RD_KAFKA_RESP_ERR_NO_ERROR, "resolved start");
        wait_fetch_state(rk, topic, 0, RD_KAFKA_TOPPAR_FETCH_ACTIVE);
        c = read_conditions(rk, topic, 0);
        TEST_ASSERT(c.start == RD_KAFKA_RESP_ERR_NO_ERROR,
                    "ACTIVE keeps start %s", rd_kafka_err2name(c.start));

        /* An absolute seek replaces an unresolved start. */
        rd_kafka_mock_push_request_errors(
            cluster, RD_KAFKAP_ListOffsets, 4,
            RD_KAFKA_RESP_ERR_UNKNOWN_TOPIC_OR_PART,
            RD_KAFKA_RESP_ERR_UNKNOWN_TOPIC_OR_PART,
            RD_KAFKA_RESP_ERR_UNKNOWN_TOPIC_OR_PART,
            RD_KAFKA_RESP_ERR_UNKNOWN_TOPIC_OR_PART);
        seek_partition(rk, topic, 0, RD_KAFKA_OFFSET_END);
        wait_conditions(rk, topic, 0, COND_ANY,
                        RD_KAFKA_RESP_ERR_UNKNOWN_TOPIC_OR_PART,
                        "start error after logical seek");
        seek_partition(rk, topic, 0, 0);
        c = read_conditions(rk, topic, 0);
        TEST_ASSERT(c.start == RD_KAFKA_RESP_ERR_NO_ERROR,
                    "absolute seek kept start %s", rd_kafka_err2name(c.start));
        rd_kafka_mock_clear_request_errors(cluster, RD_KAFKAP_ListOffsets);

        assert_no_notices(control, records, "permanent start error");
        rd_kafka_queue_destroy(records);
        rd_kafka_queue_destroy(control);
        rd_kafka_destroy_flags(rk, RD_KAFKA_DESTROY_F_NO_CONSUMER_CLOSE);
        test_mock_cluster_destroy(cluster);
        SUB_TEST_PASS();
}

/* (c) offset_reset=error keeps its two events and gives no start value. */
static void test_conditions_reset_error(void) {
        const char *bootstrap;
        const char *topic = "cond-reset-error";
        rd_kafka_mock_cluster_t *cluster = test_mock_cluster_new(1, &bootstrap);
        rd_kafka_queue_t *control, *records;
        rd_kafka_resp_err_t codes[4];
        rd_kafka_t *rk;
        const int32_t p0 = 0;
        int64_t deadline;
        int cnt = 0;
        struct conditions c;

        SUB_TEST();
        TEST_CALL_ERR__(rd_kafka_mock_topic_create(cluster, topic, 1, 1));
        rk = conditions_consumer(bootstrap, "error", NULL, &control, &records);
        rd_kafka_mock_push_request_errors(
            cluster, RD_KAFKAP_ListOffsets, 1,
            RD_KAFKA_RESP_ERR_UNKNOWN_TOPIC_OR_PART);
        assign_partitions(rk, topic, RD_KAFKA_OFFSET_END, 1, &p0);

        deadline = test_clock() + 20 * 1000 * 1000;
        while (cnt < 2 && test_clock() < deadline) {
                cnt += drain_notices(control, records, codes + cnt, 4 - cnt);
                rd_usleep(10 * 1000, NULL);
        }
        TEST_ASSERT(cnt == 2, "expected two events, got %d", cnt);
        TEST_ASSERT(codes[0] == RD_KAFKA_RESP_ERR__AUTO_OFFSET_RESET &&
                        codes[1] == RD_KAFKA_RESP_ERR_UNKNOWN_TOPIC_OR_PART,
                    "events %s, %s", rd_kafka_err2name(codes[0]),
                    rd_kafka_err2name(codes[1]));
        /* A terminal reset stops the fetcher in its own recoverable state. */
        wait_fetch_state(rk, topic, 0, RD_KAFKA_TOPPAR_FETCH_RESET_ERROR);
        c = read_conditions(rk, topic, 0);
        TEST_ASSERT(c.start == RD_KAFKA_RESP_ERR_NO_ERROR,
                    "stopped start kept %s", rd_kafka_err2name(c.start));
        rd_usleep(1000 * 1000, NULL);
        assert_no_notices(control, records, "after the reset events");

        rd_kafka_queue_destroy(records);
        rd_kafka_queue_destroy(control);
        rd_kafka_destroy_flags(rk, RD_KAFKA_DESTROY_F_NO_CONSUMER_CLOSE);
        test_mock_cluster_destroy(cluster);
        SUB_TEST_PASS();
}

/* (d) A reset to the cached log start resolves without a value or event. */
static void test_conditions_cached_start(void) {
        const char *bootstrap;
        const char *topic = "cond-cached";
        rd_kafka_mock_cluster_t *cluster = test_mock_cluster_new(1, &bootstrap);
        rd_kafka_queue_t *control, *records;
        rd_kafka_toppar_t *rktp;
        rd_kafka_t *rk;
        const int32_t p0 = 0;
        int64_t deadline, lo = -1;
        struct conditions c;

        SUB_TEST();
        TEST_CALL_ERR__(rd_kafka_mock_topic_create(cluster, topic, 1, 1));
        rk = conditions_consumer(bootstrap, "earliest", NULL, &control,
                                 &records);
        assign_partitions(rk, topic, 0, 1, &p0);

        /* One Fetch seeds the cached log start. */
        rktp     = rd_kafka_toppar_get2(rk, topic, 0, 0, 0);
        deadline = test_clock() + 20 * 1000 * 1000;
        while (lo < 0 && test_clock() < deadline) {
                rd_kafka_toppar_lock(rktp);
                lo = rktp->rktp_lo_offset;
                rd_kafka_toppar_unlock(rktp);
                rd_usleep(10 * 1000, NULL);
        }
        rd_kafka_toppar_destroy(rktp);
        TEST_ASSERT(lo >= 0, "no cached log start");

        rd_kafka_mock_start_request_tracking(cluster);
        rd_kafka_mock_push_request_errors(
            cluster, RD_KAFKAP_ListOffsets, 1,
            RD_KAFKA_RESP_ERR_UNKNOWN_TOPIC_OR_PART);
        seek_partition(rk, topic, 0, RD_KAFKA_OFFSET_END);
        test_mock_wait_matching_requests(cluster, 1, 0, is_list_offsets, NULL);
        wait_fetch_state(rk, topic, 0, RD_KAFKA_TOPPAR_FETCH_ACTIVE);
        c = read_conditions(rk, topic, 0);
        TEST_ASSERT(c.start == RD_KAFKA_RESP_ERR_NO_ERROR,
                    "cached start gave %s", rd_kafka_err2name(c.start));
        assert_no_notices(control, records, "cached start");

        rd_kafka_queue_destroy(records);
        rd_kafka_queue_destroy(control);
        rd_kafka_destroy_flags(rk, RD_KAFKA_DESTROY_F_NO_CONSUMER_CLOSE);
        test_mock_cluster_destroy(cluster);
        SUB_TEST_PASS();
}

/* (e) A temporary error while its native retry is pending. */
static void test_conditions_temporary_start(void) {
        const char *bootstrap;
        const char *topic = "cond-temporary";
        rd_kafka_mock_cluster_t *cluster = test_mock_cluster_new(1, &bootstrap);
        rd_kafka_queue_t *control, *records;
        rd_kafka_t *rk;
        const int32_t p0 = 0;

        SUB_TEST();
        TEST_CALL_ERR__(rd_kafka_mock_topic_create(cluster, topic, 1, 1));
        rk = conditions_consumer(bootstrap, "latest", NULL, &control,
                                 &records);
        rd_kafka_mock_push_request_errors(
            cluster, RD_KAFKAP_ListOffsets, 3,
            RD_KAFKA_RESP_ERR_NOT_LEADER_FOR_PARTITION,
            RD_KAFKA_RESP_ERR_NOT_LEADER_FOR_PARTITION,
            RD_KAFKA_RESP_ERR_NOT_LEADER_FOR_PARTITION);
        assign_partitions(rk, topic, RD_KAFKA_OFFSET_END, 1, &p0);
        wait_conditions(rk, topic, 0, COND_ANY,
                        RD_KAFKA_RESP_ERR_NOT_LEADER_FOR_PARTITION,
                        "temporary start error");
        wait_conditions(rk, topic, 0, COND_ANY, RD_KAFKA_RESP_ERR_NO_ERROR,
                        "resolved temporary start");
        wait_fetch_state(rk, topic, 0, RD_KAFKA_TOPPAR_FETCH_ACTIVE);
        assert_no_notices(control, records, "temporary start error");

        rd_kafka_queue_destroy(records);
        rd_kafka_queue_destroy(control);
        rd_kafka_destroy_flags(rk, RD_KAFKA_DESTROY_F_NO_CONSUMER_CLOSE);
        test_mock_cluster_destroy(cluster);
        SUB_TEST_PASS();
}

/* (f) Pause and resume keep an unresolved start; a logical seek clears
 *     it. */
static void test_conditions_pause_resume(void) {
        const char *bootstrap;
        const char *topic = "cond-pause";
        rd_kafka_mock_cluster_t *cluster = test_mock_cluster_new(1, &bootstrap);
        rd_kafka_queue_t *control, *records;
        rd_kafka_t *rk;
        const int32_t p0 = 0;
        struct conditions c;

        SUB_TEST();
        TEST_CALL_ERR__(rd_kafka_mock_topic_create(cluster, topic, 1, 1));
        rk = conditions_consumer(bootstrap, "latest", NULL, &control,
                                 &records);
        rd_kafka_mock_start_request_tracking(cluster);
        /* The lookup after the error is held 5 s by the mock. */
        TEST_CALL_ERR__(rd_kafka_mock_broker_push_request_error_rtts(
            cluster, 1, RD_KAFKAP_ListOffsets, 2,
            RD_KAFKA_RESP_ERR_NOT_LEADER_FOR_PARTITION, 0,
            RD_KAFKA_RESP_ERR_NO_ERROR, 5000));
        assign_partitions(rk, topic, RD_KAFKA_OFFSET_END, 1, &p0);
        wait_conditions(rk, topic, 0, COND_ANY,
                        RD_KAFKA_RESP_ERR_NOT_LEADER_FOR_PARTITION,
                        "start error before pause");
        test_mock_wait_matching_requests(cluster, 2, 0, is_list_offsets, NULL);

        pause_resume(rk, topic, 0, rd_true);
        rd_usleep(100 * 1000, NULL);
        c = read_conditions(rk, topic, 0);
        TEST_ASSERT(c.start == RD_KAFKA_RESP_ERR_NOT_LEADER_FOR_PARTITION,
                    "pause changed start to %s", rd_kafka_err2name(c.start));
        pause_resume(rk, topic, 0, rd_false);
        rd_usleep(100 * 1000, NULL);
        c = read_conditions(rk, topic, 0);
        TEST_ASSERT(c.start == RD_KAFKA_RESP_ERR_NOT_LEADER_FOR_PARTITION,
                    "resume changed start to %s", rd_kafka_err2name(c.start));

        seek_partition(rk, topic, 0, RD_KAFKA_OFFSET_END);
        c = read_conditions(rk, topic, 0);
        TEST_ASSERT(c.start == RD_KAFKA_RESP_ERR_NO_ERROR,
                    "logical seek kept start %s", rd_kafka_err2name(c.start));
        assert_no_notices(control, records, "pause and resume");

        rd_kafka_queue_destroy(records);
        rd_kafka_queue_destroy(control);
        rd_kafka_destroy_flags(rk, RD_KAFKA_DESTROY_F_NO_CONSUMER_CLOSE);
        test_mock_cluster_destroy(cluster);
        SUB_TEST_PASS();
}

static void wait_population(rd_kafka_t *rk, int32_t cnt) {
        int64_t deadline = test_clock() + 20 * 1000 * 1000;
        while (rd_atomic32_get(&rk->rk_partition_cnt) != cnt &&
               test_clock() < deadline)
                rd_usleep(10 * 1000, NULL);
        TEST_ASSERT(rd_atomic32_get(&rk->rk_partition_cnt) == cnt,
                    "population %" PRId32 ", expected %" PRId32,
                    rd_atomic32_get(&rk->rk_partition_cnt), cnt);
}

/* (g) A desired-only partition unassigned between the assignment snapshot
 *     and the reader, at the partition population maximum. */
static void test_conditions_gone_partition(void) {
        const char *bootstrap;
        const char *topic = "cond-gone";
        rd_kafka_mock_cluster_t *cluster = test_mock_cluster_new(1, &bootstrap);
        rd_kafka_queue_t *control, *records;
        rd_kafka_topic_partition_list_t *snapshot;
        rd_kafka_resp_err_t metadata[2], start[2];
        rd_kafka_t *rk;
        const int32_t first[]  = {0, 1};
        const int32_t second[] = {0, 2};
        char reason[256];

        SUB_TEST();
        TEST_CALL_ERR__(rd_kafka_mock_topic_create(cluster, topic, 1, 1));
        /* UA, partition 0 and one desired partition. */
        rk = conditions_consumer(bootstrap, "earliest", "3", &control,
                                 &records);
        assign_partitions(rk, topic, RD_KAFKA_OFFSET_BEGINNING, 2, first);
        wait_conditions(rk, topic, 1, RD_KAFKA_RESP_ERR__UNKNOWN_PARTITION,
                        COND_ANY, "desired partition");
        wait_population(rk, 3);
        /* The rows of the assignment, without the partition references
         * rd_kafka_assignment() keeps in its list. */
        {
                rd_kafka_topic_partition_list_t *assigned;
                int i;
                TEST_CALL_ERR__(rd_kafka_assignment(rk, &assigned));
                TEST_ASSERT(assigned->cnt == 2, "assignment has %d rows",
                            assigned->cnt);
                snapshot = rd_kafka_topic_partition_list_new(assigned->cnt);
                for (i = 0; i < assigned->cnt; i++)
                        rd_kafka_topic_partition_list_add(
                            snapshot, assigned->elems[i].topic,
                            assigned->elems[i].partition);
                rd_kafka_topic_partition_list_destroy(assigned);
        }

        /* Partition 1 leaves both lookup tables; partition 2 takes its
         * place, so the population is at its maximum. */
        assign_partitions(rk, topic, RD_KAFKA_OFFSET_BEGINNING, 1, first);
        wait_population(rk, 2);
        assign_partitions(rk, topic, RD_KAFKA_OFFSET_BEGINNING, 2, second);
        wait_population(rk, 3);

        TEST_CALL_ERR__(
            rd_kafka_position_conditions(rk, snapshot, metadata, start));
        TEST_ASSERT(!strcmp(snapshot->elems[1].topic, topic) &&
                        snapshot->elems[1].partition == 1,
                    "snapshot order changed");
        TEST_ASSERT(snapshot->elems[1].offset == RD_KAFKA_OFFSET_INVALID &&
                        snapshot->elems[1].err ==
                            RD_KAFKA_RESP_ERR__UNKNOWN_PARTITION,
                    "gone row %" PRId64 " %s", snapshot->elems[1].offset,
                    rd_kafka_err2name(snapshot->elems[1].err));
        TEST_ASSERT(metadata[1] == RD_KAFKA_RESP_ERR_NO_ERROR &&
                        start[1] == RD_KAFKA_RESP_ERR_NO_ERROR,
                    "gone row carries conditions %s %s",
                    rd_kafka_err2name(metadata[1]), rd_kafka_err2name(start[1]));
        TEST_ASSERT(snapshot->elems[0].err == RD_KAFKA_RESP_ERR_NO_ERROR,
                    "live row %s", rd_kafka_err2name(snapshot->elems[0].err));
        TEST_ASSERT(rd_atomic32_get(&rk->rk_partition_cnt) == 3,
                    "the reader changed the population to %" PRId32,
                    rd_atomic32_get(&rk->rk_partition_cnt));
        TEST_ASSERT(!rd_kafka_fatal_error(rk, reason, sizeof(reason)),
                    "reader raised a fatal error: %s", reason);
        wait_conditions(rk, topic, 2, RD_KAFKA_RESP_ERR__UNKNOWN_PARTITION,
                        COND_ANY, "live client");
        assert_no_notices(control, records, "gone partition");

        rd_kafka_topic_partition_list_destroy(snapshot);
        rd_kafka_queue_destroy(records);
        rd_kafka_queue_destroy(control);
        rd_kafka_destroy_flags(rk, RD_KAFKA_DESTROY_F_NO_CONSUMER_CLOSE);
        test_mock_cluster_destroy(cluster);
        SUB_TEST_PASS();
}

/* (h) The unknown flag of an assigned partition of an EXISTS topic, read
 *     while a pause is applied to the same partition. */
static void test_conditions_unknown_partition(void) {
        const char *bootstrap;
        const char *topic = "cond-unknown";
        rd_kafka_mock_cluster_t *cluster = test_mock_cluster_new(1, &bootstrap);
        rd_kafka_queue_t *control, *records;
        rd_kafka_t *rk;
        const int32_t partitions[] = {0, 3};
        int i;

        SUB_TEST();
        TEST_CALL_ERR__(rd_kafka_mock_topic_create(cluster, topic, 1, 1));
        rk = conditions_consumer(bootstrap, "earliest", NULL, &control,
                                 &records);
        assign_partitions(rk, topic, RD_KAFKA_OFFSET_BEGINNING, 2, partitions);
        wait_conditions(rk, topic, 0, RD_KAFKA_RESP_ERR_NO_ERROR, COND_ANY,
                        "existing partition");
        wait_conditions(rk, topic, 3, RD_KAFKA_RESP_ERR__UNKNOWN_PARTITION,
                        COND_ANY, "unknown partition");
        for (i = 0; i < 64; i++) {
                struct conditions c;
                pause_resume(rk, topic, 3, i % 2 == 0);
                c = read_conditions(rk, topic, 3);
                TEST_ASSERT(c.metadata == RD_KAFKA_RESP_ERR__UNKNOWN_PARTITION,
                            "round %d: %s", i, rd_kafka_err2name(c.metadata));
        }
        assert_no_notices(control, records, "unknown partition");

        rd_kafka_queue_destroy(records);
        rd_kafka_queue_destroy(control);
        rd_kafka_destroy_flags(rk, RD_KAFKA_DESTROY_F_NO_CONSUMER_CLOSE);
        test_mock_cluster_destroy(cluster);
        SUB_TEST_PASS();
}

/**@}*/


/**
 * @name metadata.cache.interest
 * @{
 */

static rd_bool_t cache_has(rd_kafka_t *rk, const char *topic) {
        rd_bool_t found;
        rd_kafka_rdlock(rk);
        found = rd_kafka_metadata_cache_find(rk, topic, 1 /*valid*/) != NULL;
        rd_kafka_rdunlock(rk);
        return found;
}

static rd_kafka_t *interest_consumer(const char *bootstrap,
                                     const char *group) {
        rd_kafka_conf_t *conf;
        test_conf_init(&conf, NULL, 60);
        test_conf_set(conf, "bootstrap.servers", bootstrap);
        test_conf_set(conf, "metadata.cache.interest", "true");
        /* Ordinary expiry cannot remove an entry during the test. Kept
         * below 2,147,483 ms: librdkafka multiplies it by 1000 in an int. */
        test_conf_set(conf, "metadata.max.age.ms", "1800000");
        test_conf_set(conf, "enable.auto.commit", "false");
        test_conf_set(conf, "auto.offset.reset", "earliest");
        return test_create_consumer(group, NULL, conf, NULL);
}

/* A lookup across two topics answered in separate replies completes, and
 * completion and timeout each release its topics at once. */
static void test_cache_lookups(void) {
        const char *bootstrap;
        rd_kafka_mock_cluster_t *cluster = test_mock_cluster_new(1, &bootstrap);
        rd_kafka_topic_partition_list_t *lookup;
        rd_kafka_t *rk;
        const int32_t p0 = 0;
        rd_kafka_resp_err_t err;

        SUB_TEST();
        rk = interest_consumer(bootstrap, "cache-lookups");
        /* Created after the consumer opened. */
        TEST_CALL_ERR__(rd_kafka_mock_topic_create(cluster, "seeded", 64, 1));
        TEST_CALL_ERR__(rd_kafka_mock_topic_create(cluster, "looked-up", 64, 1));
        TEST_CALL_ERR__(rd_kafka_mock_topic_create(cluster, "leaderless", 1, 1));
        TEST_CALL_ERR__(rd_kafka_mock_partition_set_leader(cluster,
                                                           "leaderless", 0, -1));

        /* The assignment's handle holds the first topic, so the resolver
         * asks only for the second. */
        assign_partitions(rk, "seeded", RD_KAFKA_OFFSET_BEGINNING, 1, &p0);
        /* An unknown topic has no condition yet, so wait for the cache. */
        {
                int waited;
                for (waited = 0; waited < 5000 && !cache_has(rk, "seeded");
                     waited += 10)
                        rd_usleep(10 * 1000, 0);
        }
        TEST_ASSERT(cache_has(rk, "seeded"), "handle topic not cached");
        TEST_ASSERT(!cache_has(rk, "looked-up"), "unrequested topic cached");

        lookup = rd_kafka_topic_partition_list_new(2);
        rd_kafka_topic_partition_list_add(lookup, "seeded", 0)->offset = 0;
        rd_kafka_topic_partition_list_add(lookup, "looked-up", 0)->offset = 0;
        err = rd_kafka_offsets_for_times(rk, lookup, 10000);
        TEST_ASSERT(!err && !lookup->elems[0].err && !lookup->elems[1].err,
                    "lookup across topics: %s, %s, %s", rd_kafka_err2name(err),
                    rd_kafka_err2name(lookup->elems[0].err),
                    rd_kafka_err2name(lookup->elems[1].err));
        rd_kafka_topic_partition_list_destroy(lookup);
        TEST_ASSERT(!cache_has(rk, "looked-up"),
                    "completed lookup kept its topic");
        TEST_ASSERT(cache_has(rk, "seeded"), "lookup released a handle topic");

        lookup = rd_kafka_topic_partition_list_new(1);
        rd_kafka_topic_partition_list_add(lookup, "leaderless", 0)->offset = 0;
        err = rd_kafka_offsets_for_times(rk, lookup, 1500);
        TEST_ASSERT(err, "leaderless lookup answered");
        rd_kafka_topic_partition_list_destroy(lookup);
        TEST_ASSERT(!cache_has(rk, "leaderless"),
                    "timed-out lookup kept its topic");

        rd_kafka_destroy_flags(rk, RD_KAFKA_DESTROY_F_NO_CONSUMER_CLOSE);
        test_mock_cluster_destroy(cluster);
        SUB_TEST_PASS();
}

/* A regex subscription caches its matches and no unrelated topic of the
 * same full reply. Assigned partitions keep handles until the client is
 * destroyed, so the subscription release points are covered by the
 * metadata_cache unit test. */
static void test_cache_regex_subscription(void) {
        const char *bootstrap;
        rd_kafka_mock_cluster_t *cluster = test_mock_cluster_new(1, &bootstrap);
        rd_kafka_topic_partition_list_t *assignment;
        const struct rd_kafka_metadata *md;
        rd_kafka_t *rk;
        int i;

        SUB_TEST();
        TEST_CALL_ERR__(rd_kafka_mock_topic_create(cluster, "rx-1", 2, 1));
        TEST_CALL_ERR__(rd_kafka_mock_topic_create(cluster, "rx-2", 2, 1));
        TEST_CALL_ERR__(rd_kafka_mock_topic_create(cluster, "other-1", 2, 1));
        TEST_CALL_ERR__(rd_kafka_mock_topic_create(cluster, "other-2", 2, 1));
        rk = interest_consumer(bootstrap, "cache-regex");
        /* A full reply accepted before the subscription caches no match;
         * the group still requests one of its own. */
        TEST_CALL_ERR__(rd_kafka_metadata(rk, 1, NULL, &md, 5000));
        rd_kafka_metadata_destroy(md);
        TEST_ASSERT(!cache_has(rk, "rx-1"), "unsubscribed regex match cached");
        test_consumer_subscribe(rk, "^rx-.*");
        test_consumer_wait_assignment(rk, rd_true);

        TEST_CALL_ERR__(rd_kafka_assignment(rk, &assignment));
        TEST_ASSERT(assignment->cnt == 4, "assignment has %d partitions",
                    assignment->cnt);
        for (i = 0; i < assignment->cnt; i++)
                TEST_ASSERT(!strncmp(assignment->elems[i].topic, "rx-", 3),
                            "assigned %s", assignment->elems[i].topic);
        rd_kafka_topic_partition_list_destroy(assignment);
        TEST_ASSERT(cache_has(rk, "rx-1") && cache_has(rk, "rx-2"),
                    "regex matches not cached");
        TEST_ASSERT(!cache_has(rk, "other-1") && !cache_has(rk, "other-2"),
                    "unrelated topics of the group refresh cached");

        /* An application full refresh caches no unrelated topic either. */
        TEST_CALL_ERR__(rd_kafka_metadata(rk, 1, NULL, &md, 5000));
        TEST_ASSERT(md->topic_cnt == 4, "full reply lists %d topics",
                    md->topic_cnt);
        rd_kafka_metadata_destroy(md);
        TEST_ASSERT(cache_has(rk, "rx-1") && cache_has(rk, "rx-2"),
                    "full refresh dropped regex matches");
        TEST_ASSERT(!cache_has(rk, "other-1") && !cache_has(rk, "other-2"),
                    "full refresh cached unrelated topics");

        rd_kafka_consumer_close(rk);
        rd_kafka_destroy(rk);
        test_mock_cluster_destroy(cluster);
        SUB_TEST_PASS();
}

/**@}*/

int main_0160_consumer_record_queue(int argc, char **argv) {
        test_routing_and_pause();
        test_late_publication(rd_false);
        test_late_publication(rd_true);
        test_conditions_missing_topic();
        test_conditions_permanent_start();
        test_conditions_reset_error();
        test_conditions_cached_start();
        test_conditions_temporary_start();
        test_conditions_pause_resume();
        test_conditions_gone_partition();
        test_conditions_unknown_partition();
        test_cache_lookups();
        test_cache_regex_subscription();
        return 0;
}
