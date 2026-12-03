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

/**
 * Boundless position currency: replies and refusals act only on the
 * partition position they belong to.
 */

#include "test.h"
#include "../src/rdkafka_int.h"
#include "../src/rdkafka_partition.h"
#include "../src/rdkafka_protocol.h"

static rd_kafka_t *record_consumer(const char *bootstrap,
                                   const char *group,
                                   const char *reset,
                                   rd_kafka_queue_t **records) {
        rd_kafka_conf_t *conf;
        rd_kafka_t *rk;
        test_conf_init(&conf, NULL, 60);
        test_conf_set(conf, "bootstrap.servers", bootstrap);
        test_conf_set(conf, "enable.consumer.record.queue", "true");
        test_conf_set(conf, "enable.auto.commit", "false");
        test_conf_set(conf, "enable.auto.offset.store", "false");
        test_conf_set(conf, "auto.offset.reset", reset);
        if (!strcmp(group, "fatal-assign"))
                test_conf_set(conf, "group.instance.id", "fatal-assign-1");
        rk       = test_create_consumer(group, NULL, conf, NULL);
        *records = rd_kafka_queue_get_consumer_records(rk);
        return rk;
}

static void assign_at(rd_kafka_t *rk,
                      const char *topic,
                      int32_t partition,
                      int64_t offset) {
        rd_kafka_topic_partition_list_t *list =
            rd_kafka_topic_partition_list_new(1);
        rd_kafka_topic_partition_list_add(list, topic, partition)->offset =
            offset;
        TEST_CALL_ERR__(rd_kafka_assign(rk, list));
        rd_kafka_topic_partition_list_destroy(list);
}

static void pause_resume(rd_kafka_t *rk, const char *topic, rd_bool_t pause) {
        rd_kafka_topic_partition_list_t *list =
            rd_kafka_topic_partition_list_new(1);
        rd_kafka_topic_partition_list_add(list, topic, 0);
        TEST_CALL_ERR__(pause ? rd_kafka_pause_partitions(rk, list)
                              : rd_kafka_resume_partitions(rk, list));
        rd_kafka_topic_partition_list_destroy(list);
}

static int fetch_state(rd_kafka_t *rk, const char *topic) {
        rd_kafka_toppar_t *rktp = rd_kafka_toppar_get2(rk, topic, 0, 0, 0);
        int state;
        TEST_ASSERT(rktp, "%s [0] has no handle", topic);
        rd_kafka_toppar_lock(rktp);
        state = rktp->rktp_fetch_state;
        rd_kafka_toppar_unlock(rktp);
        rd_kafka_toppar_destroy(rktp);
        return state;
}

static void wait_fetch_state(rd_kafka_t *rk, const char *topic, int state) {
        int64_t deadline = test_clock() + 20 * 1000 * 1000;
        while (fetch_state(rk, topic) != state && test_clock() < deadline)
                rd_usleep(10 * 1000, NULL);
        TEST_ASSERT(fetch_state(rk, topic) == state,
                    "%s [0] fetch state %s, expected %s", topic,
                    rd_kafka_fetch_states[fetch_state(rk, topic)],
                    rd_kafka_fetch_states[state]);
}

static void wait_queued(rd_kafka_queue_t *records, size_t cnt) {
        int64_t deadline = test_clock() + 20 * 1000 * 1000;
        while (rd_kafka_queue_length(records) < cnt && test_clock() < deadline)
                rd_usleep(10 * 1000, NULL);
        TEST_ASSERT(rd_kafka_queue_length(records) >= cnt,
                    "%" PRIusz " of %" PRIusz " events queued",
                    rd_kafka_queue_length(records), cnt);
}

/** @returns the next event's record offset, or -(error code) - 1. */
static int64_t next_event(rd_kafka_queue_t *records) {
        rd_kafka_event_t *event = rd_kafka_queue_poll(records, 10000);
        const rd_kafka_message_t *message;
        int64_t result;

        TEST_ASSERT(event, "no event");
        TEST_ASSERT(rd_kafka_event_type(event) == RD_KAFKA_EVENT_FETCH ||
                        rd_kafka_event_type(event) == RD_KAFKA_EVENT_ERROR,
                    "unexpected event %s", rd_kafka_event_name(event));
        if (rd_kafka_event_type(event) == RD_KAFKA_EVENT_ERROR) {
                result = -(int64_t)rd_kafka_event_error(event) - 1;
        } else {
                message = rd_kafka_event_message_next(event);
                TEST_ASSERT(message, "fetch event without a message");
                result = message->err ? -(int64_t)message->err - 1
                                      : message->offset;
        }
        rd_kafka_event_destroy(event);
        return result;
}

#define NOTICE(err) (-(int64_t)(err) - 1)

/**
 * A Stored Seek is refused at submission: no version is issued, so the
 * queued record of the unchanged position stays deliverable, the legacy
 * API answers the same refusal and a sibling row is still applied.
 */
static void test_stored_seek_refused(void) {
        const char *bootstrap;
        const char *topic = "stored-seek";
        rd_kafka_mock_cluster_t *cluster = test_mock_cluster_new(1, &bootstrap);
        rd_kafka_topic_partition_list_t *list;
        rd_kafka_queue_t *records;
        rd_kafka_topic_t *rkt;
        rd_kafka_error_t *error;
        rd_kafka_t *rk;

        SUB_TEST_QUICK();
        TEST_CALL_ERR__(rd_kafka_mock_topic_create(cluster, topic, 2, 1));
        test_produce_msgs_easy_v(topic, test_id_generate(), 0, 0, 2, 16,
                                 "bootstrap.servers", bootstrap, NULL);
        test_produce_msgs_easy_v(topic, test_id_generate(), 1, 0, 2, 16,
                                 "bootstrap.servers", bootstrap, NULL);
        rk = record_consumer(bootstrap, "stored-seek", "error", &records);
        list = rd_kafka_topic_partition_list_new(2);
        rd_kafka_topic_partition_list_add(list, topic, 0)->offset = 0;
        TEST_CALL_ERR__(rd_kafka_assign(rk, list));
        wait_queued(records, 1);

        /* Timed list Seek: the row is refused, the queued record stays. */
        list->elems[0].offset = RD_KAFKA_OFFSET_STORED;
        error = rd_kafka_seek_partitions(rk, list, 5000);
        TEST_ASSERT(!error, "seek_partitions: %s",
                    error ? rd_kafka_error_string(error) : "");
        TEST_ASSERT(list->elems[0].err == RD_KAFKA_RESP_ERR__INVALID_ARG,
                    "Stored row answered %s",
                    rd_kafka_err2name(list->elems[0].err));

        /* The legacy single Seek takes the same submission check. */
        rkt = rd_kafka_topic_new(rk, topic, NULL);
        TEST_ASSERT(rd_kafka_seek(rkt, 0, RD_KAFKA_OFFSET_STORED, 5000) ==
                        RD_KAFKA_RESP_ERR__INVALID_ARG,
                    "legacy Stored Seek was not refused");
        rd_kafka_topic_destroy(rkt);

        TEST_ASSERT(next_event(records) == 0,
                    "the refusal discarded the queued record");
        TEST_ASSERT(next_event(records) == 1,
                    "the refusal moved the applied position");

        /* Mixed rows: the refused row does not hold back its sibling. */
        rd_kafka_topic_partition_list_destroy(list);
        list = rd_kafka_topic_partition_list_new(2);
        rd_kafka_topic_partition_list_add(list, topic, 0)->offset = 0;
        rd_kafka_topic_partition_list_add(list, topic, 1)->offset = 1;
        TEST_CALL_ERR__(rd_kafka_assign(rk, list));
        list->elems[0].offset = RD_KAFKA_OFFSET_STORED;
        list->elems[1].offset = 0;
        error = rd_kafka_seek_partitions(rk, list, 5000);
        TEST_ASSERT(!error, "mixed seek: %s",
                    error ? rd_kafka_error_string(error) : "");
        TEST_ASSERT(list->elems[0].err == RD_KAFKA_RESP_ERR__INVALID_ARG &&
                        list->elems[1].err == RD_KAFKA_RESP_ERR_NO_ERROR,
                    "mixed rows answered %s and %s",
                    rd_kafka_err2name(list->elems[0].err),
                    rd_kafka_err2name(list->elems[1].err));

        rd_kafka_topic_partition_list_destroy(list);
        rd_kafka_queue_destroy(records);
        rd_kafka_destroy_flags(rk, RD_KAFKA_DESTROY_F_NO_CONSUMER_CLOSE);
        test_mock_cluster_destroy(cluster);
        SUB_TEST_PASS();
}

/**
 * auto.offset.reset=error ends a started fetcher in the terminal reset
 * state. Its notice survives Pause and Resume; a valid Seek is accepted,
 * retires a still-queued notice and delivers from the new position.
 */
static void test_terminal_reset_recovery(rd_bool_t pause_first) {
        const char *bootstrap;
        const char *topic = "terminal-reset";
        rd_kafka_mock_cluster_t *cluster = test_mock_cluster_new(1, &bootstrap);
        rd_kafka_topic_partition_list_t *list;
        rd_kafka_queue_t *records;
        rd_kafka_error_t *error;
        rd_kafka_t *rk;

        SUB_TEST_QUICK("%s", pause_first ? "pause/resume, then seek"
                                         : "seek with the notice queued");
        TEST_CALL_ERR__(rd_kafka_mock_topic_create(cluster, topic, 1, 1));
        test_produce_msgs_easy_v(topic, test_id_generate(), 0, 0, 3, 16,
                                 "bootstrap.servers", bootstrap, NULL);
        rk = record_consumer(bootstrap, "terminal-reset", "error", &records);
        assign_at(rk, topic, 0, 100);
        wait_fetch_state(rk, topic, RD_KAFKA_TOPPAR_FETCH_RESET_ERROR);
        wait_queued(records, 1);

        if (pause_first) {
                pause_resume(rk, topic, rd_true);
                pause_resume(rk, topic, rd_false);
                TEST_ASSERT(next_event(records) ==
                                NOTICE(RD_KAFKA_RESP_ERR__AUTO_OFFSET_RESET),
                            "the terminal notice did not survive Pause and "
                            "Resume");
                wait_fetch_state(rk, topic, RD_KAFKA_TOPPAR_FETCH_RESET_ERROR);
        }

        list = rd_kafka_topic_partition_list_new(1);
        rd_kafka_topic_partition_list_add(list, topic, 0)->offset = 1;
        error = rd_kafka_seek_partitions(rk, list, 5000);
        TEST_ASSERT(!error, "seek: %s",
                    error ? rd_kafka_error_string(error) : "");
        TEST_ASSERT(list->elems[0].err == RD_KAFKA_RESP_ERR_NO_ERROR,
                    "recovery Seek answered %s",
                    rd_kafka_err2name(list->elems[0].err));
        rd_kafka_topic_partition_list_destroy(list);

        TEST_ASSERT(next_event(records) == 1,
                    "expected the record at the recovery position first");

        rd_kafka_queue_destroy(records);
        rd_kafka_destroy_flags(rk, RD_KAFKA_DESTROY_F_NO_CONSUMER_CLOSE);
        test_mock_cluster_destroy(cluster);
        SUB_TEST_PASS();
}

/**
 * A reset to the beginning queries the current leader instead of reusing
 * the log start cached from an earlier Fetch.
 */
static void test_beginning_queries_leader(void) {
        const char *bootstrap;
        const char *topic = "beginning-leader";
        rd_kafka_mock_cluster_t *cluster = test_mock_cluster_new(1, &bootstrap);
        rd_kafka_queue_t *records;
        rd_kafka_t *rk;
        size_t cnt;
        rd_kafka_mock_request_t **requests;
        size_t i, list_offsets = 0;

        SUB_TEST_QUICK();
        TEST_CALL_ERR__(rd_kafka_mock_topic_create(cluster, topic, 1, 1));
        test_produce_msgs_easy_v(topic, test_id_generate(), 0, 0, 2, 16,
                                 "bootstrap.servers", bootstrap, NULL);
        rk = record_consumer(bootstrap, "beginning-leader", "earliest",
                             &records);
        assign_at(rk, topic, 0, 1);
        TEST_ASSERT(next_event(records) == 1, "expected offset 1");

        rd_kafka_mock_start_request_tracking(cluster);
        assign_at(rk, topic, 0, RD_KAFKA_OFFSET_BEGINNING);
        TEST_ASSERT(next_event(records) == 0, "expected offset 0");
        requests = rd_kafka_mock_get_requests(cluster, &cnt);
        for (i = 0; i < cnt; i++)
                if (rd_kafka_mock_request_api_key(requests[i]) ==
                    RD_KAFKAP_ListOffsets)
                        list_offsets++;
        rd_kafka_mock_request_destroy_array(requests, cnt);
        rd_kafka_mock_stop_request_tracking(cluster);
        TEST_ASSERT(list_offsets >= 1,
                    "Beginning resolved without a ListOffsets request");

        rd_kafka_queue_destroy(records);
        rd_kafka_destroy_flags(rk, RD_KAFKA_DESTROY_F_NO_CONSUMER_CLOSE);
        test_mock_cluster_destroy(cluster);
        SUB_TEST_PASS();
}

/**
 * A fatal error replaces an assignment change by clearing the assignment.
 * An incremental_unassign() of exactly the current assignment is what the
 * clear does and keeps its success; a nonempty assign() and an
 * incremental_unassign() the clear does not match are refused with _FATAL;
 * a full unassign gets the clear's own result and an empty incremental call
 * is acknowledged.
 */
static void test_assign_substituted_by_fatal(void) {
        const char *bootstrap;
        const char *topic = "fatal-assign";
        rd_kafka_mock_cluster_t *cluster = test_mock_cluster_new(1, &bootstrap);
        rd_kafka_topic_partition_list_t *list, *empty, *assignment;
        rd_kafka_queue_t *records;
        rd_kafka_error_t *error;
        rd_kafka_resp_err_t err;
        rd_kafka_t *rk;

        SUB_TEST_QUICK();
        TEST_CALL_ERR__(rd_kafka_mock_topic_create(cluster, topic, 2, 1));
        rk   = record_consumer(bootstrap, "fatal-assign", "earliest", &records);
        /* librdkafka reads a fatal error only on clients that can raise
         * one: a static member is such a consumer. */
        list = rd_kafka_topic_partition_list_new(2);
        rd_kafka_topic_partition_list_add(list, topic, 0)->offset = 0;
        rd_kafka_topic_partition_list_add(list, topic, 1)->offset = 0;
        TEST_CALL_ERR__(rd_kafka_assign(rk, list));

        TEST_CALL_ERR__(rd_kafka_test_fatal_error(
            rk, RD_KAFKA_RESP_ERR__FENCED, "fenced before assignment"));

        /* The clear removes exactly the named partitions. */
        error = rd_kafka_incremental_unassign(rk, list);
        TEST_ASSERT(!error,
                    "a matching incremental_unassign() was refused: %s",
                    rd_kafka_error_string(error));
        TEST_CALL_ERR__(rd_kafka_assignment(rk, &assignment));
        TEST_ASSERT(assignment->cnt == 0,
                    "the forced clear left %d partitions", assignment->cnt);
        rd_kafka_topic_partition_list_destroy(assignment);

        err = rd_kafka_assign(rk, list);
        TEST_ASSERT(err == RD_KAFKA_RESP_ERR__FATAL,
                    "a substituted assign() answered %s",
                    rd_kafka_err2name(err));
        TEST_CALL_ERR__(rd_kafka_assignment(rk, &assignment));
        TEST_ASSERT(assignment->cnt == 0,
                    "the forced clear left %d partitions", assignment->cnt);
        rd_kafka_topic_partition_list_destroy(assignment);

        error = rd_kafka_incremental_unassign(rk, list);
        TEST_ASSERT(error && rd_kafka_error_code(error) ==
                                 RD_KAFKA_RESP_ERR__FATAL,
                    "an unmatched incremental_unassign() answered %s",
                    error ? rd_kafka_error_name(error) : "success");
        rd_kafka_error_destroy(error);

        empty = rd_kafka_topic_partition_list_new(0);
        error = rd_kafka_incremental_assign(rk, empty);
        TEST_ASSERT(!error, "an empty incremental call was refused: %s",
                    rd_kafka_error_string(error));
        rd_kafka_topic_partition_list_destroy(empty);

        TEST_ASSERT(rd_kafka_assign(rk, NULL) == RD_KAFKA_RESP_ERR_NO_ERROR,
                    "a full unassign did not get the clear's result");

        rd_kafka_topic_partition_list_destroy(list);
        rd_kafka_queue_destroy(records);
        rd_kafka_destroy_flags(rk, RD_KAFKA_DESTROY_F_NO_CONSUMER_CLOSE);
        test_mock_cluster_destroy(cluster);
        SUB_TEST_PASS();
}

/**
 * The Tail selector is resolved once by its ListOffsets reply: a later
 * absolute position (here a Seek to an absolute offset) is installed as
 * given, not counted back again.
 */
static void test_tail_resolved_once(void) {
        const char *bootstrap;
        const char *topic = "tail-once";
        rd_kafka_mock_cluster_t *cluster = test_mock_cluster_new(1, &bootstrap);
        rd_kafka_topic_partition_list_t *list;
        rd_kafka_queue_t *records;
        rd_kafka_error_t *error;
        rd_kafka_t *rk;

        SUB_TEST_QUICK();
        TEST_CALL_ERR__(rd_kafka_mock_topic_create(cluster, topic, 1, 1));
        test_produce_msgs_easy_v(topic, test_id_generate(), 0, 0, 5, 16,
                                 "bootstrap.servers", bootstrap, NULL);
        rk = record_consumer(bootstrap, "tail-once", "error", &records);
        assign_at(rk, topic, 0, RD_KAFKA_OFFSET_TAIL(2));
        TEST_ASSERT(next_event(records) == 3, "Tail(2) of 5 starts at 3");

        /* An absolute validated position after a Tail start. */
        list = rd_kafka_topic_partition_list_new(1);
        rd_kafka_topic_partition_list_add(list, topic, 0)->offset = 0;
        error = rd_kafka_seek_partitions(rk, list, 5000);
        TEST_ASSERT(!error && list->elems[0].err == RD_KAFKA_RESP_ERR_NO_ERROR,
                    "seek: %s", error ? rd_kafka_error_string(error) : "");
        rd_kafka_topic_partition_list_destroy(list);
        TEST_ASSERT(next_event(records) == 0,
                    "an absolute position was counted back from the end");

        rd_kafka_queue_destroy(records);
        rd_kafka_destroy_flags(rk, RD_KAFKA_DESTROY_F_NO_CONSUMER_CLOSE);
        test_mock_cluster_destroy(cluster);
        SUB_TEST_PASS();
}

int main_0161_position_currency(int argc, char **argv) {
        TEST_SKIP_MOCK_CLUSTER(0);

        test_stored_seek_refused();
        test_terminal_reset_recovery(rd_true);
        test_terminal_reset_recovery(rd_false);
        test_beginning_queries_leader();
        test_assign_substituted_by_fatal();
        test_tail_resolved_once();

        return 0;
}
