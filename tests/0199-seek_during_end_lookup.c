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
 * Reproduction for confluentinc/librdkafka#5698: a seek() that lands while
 * the ListOffsets lookup of assign(OFFSET_END) is in flight is undone when
 * the outdated reply re-arms the END query. Fetching stops until that query
 * returns, and the partition then jumps to the log end: a record produced
 * in between is never delivered.
 *
 * Expected: after seek(0), offsets 0..5 are consumed in order.
 */

#include "test.h"
#include "../src/rdkafka_protocol.h"

static int64_t next_offset(rd_kafka_t *rk, int timeout_ms) {
        int64_t deadline = test_clock() + (int64_t)timeout_ms * 1000;
        while (test_clock() < deadline) {
                rd_kafka_message_t *rkm = rd_kafka_consumer_poll(rk, 100);
                int64_t offset;
                if (!rkm)
                        continue;
                if (rkm->err) {
                        TEST_SAY("consumer error: %s\n",
                                 rd_kafka_message_errstr(rkm));
                        rd_kafka_message_destroy(rkm);
                        continue;
                }
                offset = rkm->offset;
                rd_kafka_message_destroy(rkm);
                return offset;
        }
        return -1;
}

int main_0199_seek_during_end_lookup(int argc, char **argv) {
        const char *bootstrap;
        const char *topic = "seek-during-end-lookup";
        rd_kafka_mock_cluster_t *cluster;
        rd_kafka_topic_partition_list_t *list;
        rd_kafka_error_t *error;
        rd_kafka_conf_t *conf;
        rd_kafka_t *rk;
        int64_t sent, offset, deadline;
        int i, seen = 0;

        TEST_SKIP_MOCK_CLUSTER(0);
        cluster = test_mock_cluster_new(1, &bootstrap);
        TEST_CALL_ERR__(rd_kafka_mock_topic_create(cluster, topic, 1, 1));
        test_produce_msgs_easy_v(topic, test_id_generate(), 0, 0, 5, 16,
                                 "bootstrap.servers", bootstrap, NULL);

        test_conf_init(&conf, NULL, 60);
        test_conf_set(conf, "bootstrap.servers", bootstrap);
        test_conf_set(conf, "enable.auto.commit", "false");
        rk = test_create_consumer("seek-during-end-lookup", NULL, conf, NULL);

        /* The ListOffsets(END) reply of the assignment takes 1s. */
        TEST_CALL_ERR__(rd_kafka_mock_broker_push_request_error_rtts(
            cluster, 1, RD_KAFKAP_ListOffsets, 1, RD_KAFKA_RESP_ERR_NO_ERROR,
            1000));

        list = rd_kafka_topic_partition_list_new(1);
        rd_kafka_topic_partition_list_add(list, topic, 0)->offset =
            RD_KAFKA_OFFSET_END;
        rd_kafka_mock_start_request_tracking(cluster);
        TEST_CALL_ERR__(rd_kafka_assign(rk, list));

        /* Seek once the broker has received ListOffsets(END). */
        deadline = test_clock() + 10 * 1000 * 1000;
        while (!seen && test_clock() < deadline) {
                rd_kafka_mock_request_t **requests;
                size_t cnt, j;
                rd_usleep(10 * 1000, NULL);
                requests = rd_kafka_mock_get_requests(cluster, &cnt);
                for (j = 0; j < cnt; j++)
                        if (rd_kafka_mock_request_api_key(requests[j]) ==
                            RD_KAFKAP_ListOffsets)
                                seen = 1;
                rd_kafka_mock_request_destroy_array(requests, cnt);
        }
        rd_kafka_mock_stop_request_tracking(cluster);
        TEST_ASSERT(seen, "no ListOffsets request");
        sent = test_clock();
        rd_usleep(100 * 1000, NULL);

        list->elems[0].offset = 0;
        error = rd_kafka_seek_partitions(rk, list, 5000);
        TEST_ASSERT(!error && list->elems[0].err == RD_KAFKA_RESP_ERR_NO_ERROR,
                    "seek: %s",
                    error ? rd_kafka_error_string(error)
                          : rd_kafka_err2str(list->elems[0].err));
        rd_kafka_topic_partition_list_destroy(list);
        TEST_SAY("seek(0) succeeded while ListOffsets(END) was in flight\n");

        for (i = 0; i < 5; i++) {
                offset = next_offset(rk, 5000);
                TEST_ASSERT(offset == i, "expected offset %d, got %" PRId64,
                            i, offset);
        }
        TEST_SAY("consumed offsets 0..4 after seek(0)\n");

        /* The outdated END reply arrives at ~1s and stops fetching until
         * the END query is repeated at ~1.5s. Produce offset 5 in that
         * window, and offset 6 later. */
        rd_usleep((int)(sent + 1250 * 1000 - test_clock()), NULL);
        test_produce_msgs_easy_v(topic, test_id_generate(), 0, 5, 1, 16,
                                 "bootstrap.servers", bootstrap, NULL);
        rd_usleep(1500 * 1000, NULL);
        test_produce_msgs_easy_v(topic, test_id_generate(), 0, 6, 1, 16,
                                 "bootstrap.servers", bootstrap, NULL);

        offset = next_offset(rk, 5000);
        TEST_SAY("next record after offset 4: offset %" PRId64 "\n", offset);
        TEST_ASSERT(offset == 5,
                    "seek(0) was undone by the outdated END lookup: offset "
                    "%" PRId64 " follows offset 4",
                    offset);

        rd_kafka_destroy(rk);
        test_mock_cluster_destroy(cluster);
        return 0;
}
