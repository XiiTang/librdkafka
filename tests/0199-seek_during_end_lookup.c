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
 * the outdated reply re-arms the END query.
 *
 * Expected: after seek(0) the first record consumed is offset 0.
 */

#include "test.h"
#include "../src/rdkafka_protocol.h"

int main_0199_seek_during_end_lookup(int argc, char **argv) {
        const char *bootstrap;
        const char *topic = "seek-during-end-lookup";
        rd_kafka_mock_cluster_t *cluster;
        rd_kafka_topic_partition_list_t *list;
        rd_kafka_error_t *error;
        rd_kafka_message_t *rkm;
        rd_kafka_conf_t *conf;
        rd_kafka_t *rk;
        int64_t first = -1, deadline;

        TEST_SKIP_MOCK_CLUSTER(0);
        cluster = test_mock_cluster_new(1, &bootstrap);
        TEST_CALL_ERR__(rd_kafka_mock_topic_create(cluster, topic, 1, 1));
        test_produce_msgs_easy_v(topic, test_id_generate(), 0, 0, 5, 16,
                                 "bootstrap.servers", bootstrap, NULL);

        test_conf_init(&conf, NULL, 60);
        test_conf_set(conf, "bootstrap.servers", bootstrap);
        test_conf_set(conf, "enable.auto.commit", "false");
        rk = test_create_consumer("seek-during-end-lookup", NULL, conf, NULL);

        /* The END lookup's reply takes 1s; the first Fetch after the seek
         * takes 2s, so it is still outstanding when the lookup is
         * repeated. */
        TEST_CALL_ERR__(rd_kafka_mock_broker_push_request_error_rtts(
            cluster, 1, RD_KAFKAP_ListOffsets, 1, RD_KAFKA_RESP_ERR_NO_ERROR,
            1000));
        TEST_CALL_ERR__(rd_kafka_mock_broker_push_request_error_rtts(
            cluster, 1, RD_KAFKAP_Fetch, 1, RD_KAFKA_RESP_ERR_NO_ERROR,
            2000));

        list = rd_kafka_topic_partition_list_new(1);
        rd_kafka_topic_partition_list_add(list, topic, 0)->offset =
            RD_KAFKA_OFFSET_END;
        TEST_CALL_ERR__(rd_kafka_assign(rk, list));
        rd_usleep(300 * 1000, NULL); /* ListOffsets(END) in flight */

        list->elems[0].offset = 0;
        error = rd_kafka_seek_partitions(rk, list, 5000);
        TEST_ASSERT(!error && list->elems[0].err == RD_KAFKA_RESP_ERR_NO_ERROR,
                    "seek: %s",
                    error ? rd_kafka_error_string(error)
                          : rd_kafka_err2str(list->elems[0].err));
        rd_kafka_topic_partition_list_destroy(list);
        TEST_SAY("seek(0) succeeded while ListOffsets(END) was in flight\n");

        /* A record produced after the lookup was repeated. */
        rd_usleep(3000 * 1000, NULL);
        test_produce_msgs_easy_v(topic, test_id_generate(), 0, 5, 1, 16,
                                 "bootstrap.servers", bootstrap, NULL);

        deadline = test_clock() + 10 * 1000 * 1000;
        while (first < 0 && test_clock() < deadline) {
                rkm = rd_kafka_consumer_poll(rk, 500);
                if (!rkm)
                        continue;
                if (!rkm->err)
                        first = rkm->offset;
                else
                        TEST_SAY("consumer error: %s\n",
                                 rd_kafka_message_errstr(rkm));
                rd_kafka_message_destroy(rkm);
        }
        TEST_SAY("first record after seek(0): offset %" PRId64 "\n", first);
        TEST_ASSERT(first == 0,
                    "seek(0) was undone: the first record consumed is offset "
                    "%" PRId64 ", records 0..%" PRId64 " were skipped",
                    first, first - 1);

        rd_kafka_destroy(rk);
        test_mock_cluster_destroy(cluster);
        return 0;
}
