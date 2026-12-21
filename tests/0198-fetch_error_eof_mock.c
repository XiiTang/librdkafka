/*
 * librdkafka - Apache Kafka C library
 *
 * Copyright (c) 2026, XiiTang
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

#include "../src/rdkafka_proto.h"

/* The mock broker returns the empty partition's end offset (0) even
 * when the Fetch fails. Only the successful response should yield EOF. */
static void do_test_fetch_error_eof(rd_kafka_resp_err_t err) {
        const char *topic = "fetch_error_eof";
        const char *bootstraps;
        rd_kafka_mock_cluster_t *mcluster;
        rd_kafka_conf_t *conf;
        rd_kafka_t *rk;
        rd_kafka_message_t *msg;
        rd_kafka_resp_err_t expected =
            err ? err : RD_KAFKA_RESP_ERR__PARTITION_EOF;

        SUB_TEST_QUICK("Fetch error: %s", rd_kafka_err2name(err));
        mcluster = test_mock_cluster_new(1, &bootstraps);
        TEST_CALL_ERR__(rd_kafka_mock_topic_create(mcluster, topic, 1, 1));
        if (err)
                TEST_CALL_ERR__(rd_kafka_mock_partition_push_request_errors(
                    mcluster, topic, 0, RD_KAFKAP_Fetch, 1, err));

        test_conf_init(&conf, NULL, 30);
        test_conf_set(conf, "bootstrap.servers", bootstraps);
        test_conf_set(conf, "enable.partition.eof", "true");
        rk = test_create_consumer("fetch_error_eof", NULL, conf, NULL);
        test_consumer_assign_partition("empty partition", rk, topic, 0, 0);

        msg = rd_kafka_consumer_poll(rk, 10000);
        TEST_ASSERT(msg, "Timed out waiting for Fetch result");
        TEST_ASSERT(msg->err == expected, "Expected %s, got %s",
                    rd_kafka_err2name(expected), rd_kafka_err2name(msg->err));
        rd_kafka_message_destroy(msg);

        test_consumer_close(rk);
        rd_kafka_destroy(rk);
        test_mock_cluster_destroy(mcluster);
        SUB_TEST_PASS();
}

int main_0198_fetch_error_eof_mock(int argc, char **argv) {
        TEST_SKIP_MOCK_CLUSTER(0);
        do_test_fetch_error_eof(RD_KAFKA_RESP_ERR_NO_ERROR);
        do_test_fetch_error_eof(RD_KAFKA_RESP_ERR_TOPIC_AUTHORIZATION_FAILED);
        return 0;
}
