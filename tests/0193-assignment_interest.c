/* Boundless #2823: exercise the real coordinator's topic-ID assignments. */
#include "test.h"
#include <time.h>

struct cache_sample {
        time_t after;
        int count;
};

static int stats(rd_kafka_t *rk, char *json, size_t len, void *opaque) {
        struct cache_sample *sample = opaque;
        const char *timestamp = strstr(json, "\"time\":");
        const char *field = strstr(json, "\"metadata_cache_cnt\":");
        TEST_ASSERT(timestamp && field);
        /* Ignore queued samples, including the second of the full reply. */
        if (strtoll(strchr(timestamp, ':') + 1, NULL, 10) > sample->after)
                sample->count = atoi(strchr(field, ':') + 1);
        return 0;
}

static void publish(rd_kafka_t *producer, const char *name) {
        test_create_topic(producer, name, 1, 1);
        test_produce_msgs_simple(producer, name, 0, 1);
        TEST_ASSERT(!rd_kafka_flush(producer, tmout_multip(30000)));
}

/* Start with existing records. Only create the late match after the first
 * assignment has fetched all its records. */
static void run_case(rd_kafka_t *producer, int interest, int literal, int regex) {
        rd_kafka_conf_t *conf;
        rd_kafka_t *consumer;
        rd_kafka_topic_partition_list_t *topics;
        const rd_kafka_metadata_t *md;
        char names[4][128], pattern[160];
        int i, seen = 0;
        struct cache_sample cache = {0, -1};
        int64_t deadline;
        int wanted = (literal ? 1 : 0) | (regex ? 6 : 0);
        const char *prefix = test_mk_topic_name("interest", 1);

        TEST_SAY("interest=%d literal=%d regex=%d\n", interest, literal, regex);
        for (i = 0; i < 4; i++)
                rd_snprintf(names[i], sizeof(names[i]), "%s-%d", prefix, i);
        rd_snprintf(pattern, sizeof(pattern), "^%s-[123]$", prefix);
        for (i = 0; i < 3; i++)
                publish(producer, names[i]);

        test_conf_init(&conf, NULL, 0);
        test_conf_set(conf, "metadata.cache.interest", interest ? "true" : "false");
        test_conf_set(conf, "auto.offset.reset", "earliest");
        test_conf_set(conf, "enable.auto.commit", "false");
        if (test_consumer_group_protocol_classic())
                test_conf_set(conf, "topic.metadata.refresh.interval.ms", "1000");
        test_conf_set(conf, "statistics.interval.ms", "250");
        rd_kafka_conf_set_opaque(conf, &cache);
        rd_kafka_conf_set_stats_cb(conf, stats);
        consumer = test_create_consumer(names[0], NULL, conf, NULL);
        topics = rd_kafka_topic_partition_list_new(2);
        if (regex)
                rd_kafka_topic_partition_list_add(topics, pattern, RD_KAFKA_PARTITION_UA);
        if (literal)
                rd_kafka_topic_partition_list_add(topics, names[0], RD_KAFKA_PARTITION_UA);
        TEST_ASSERT(!rd_kafka_subscribe(consumer, topics));
        rd_kafka_topic_partition_list_destroy(topics);

        deadline = test_clock() + (int64_t)tmout_multip(90000) * 1000;
        while (seen != wanted) {
                rd_kafka_message_t *msg = rd_kafka_consumer_poll(consumer, 1000);
                TEST_ASSERT(test_clock() < deadline, "seen %d wanted %d", seen, wanted);
                if (!msg)
                        continue;
                TEST_ASSERT(!msg->err, "%s", rd_kafka_message_errstr(msg));
                for (i = 0; i < 4; i++)
                        if (!strcmp(rd_kafka_topic_name(msg->rkt), names[i]))
                                break;
                TEST_ASSERT(i < 4 && (wanted & (1 << i)) &&
                            !(seen & (1 << i)) && msg->partition == 0 &&
                            msg->offset == 0,
                            "topic %s partition %d offset %" PRId64
                            " seen %d wanted %d",
                            rd_kafka_topic_name(msg->rkt), msg->partition,
                            msg->offset, seen, wanted);
                seen |= 1 << i;
                rd_kafka_message_destroy(msg);
                if (seen == wanted && regex && !(wanted & 8)) {
                        /* Classic revokes and reassigns the first matches.
                         * Resume them after their already checked records. */
                        TEST_CALL_ERR__(rd_kafka_commit(consumer, NULL, 0));
                        publish(producer, names[3]);
                        wanted |= 8;
                }
        }
        /* Force a full reply containing many unrelated topics. */
        TEST_ASSERT(!rd_kafka_metadata(consumer, 1, NULL, &md, tmout_multip(30000)));
        TEST_ASSERT(md->topic_cnt >= 32);
        rd_kafka_metadata_destroy(md);
        cache.after = time(NULL);
        cache.count = -1;
        deadline = test_clock() + (int64_t)tmout_multip(10000) * 1000;
        while (cache.count < 0) {
                rd_kafka_message_t *msg = rd_kafka_consumer_poll(consumer, 1000);
                TEST_ASSERT(test_clock() < deadline, "no fresh cache sample");
                TEST_ASSERT(!msg);
        }
        TEST_ASSERT(interest ? cache.count <= literal + regex * 3 : cache.count >= 32,
                    "cache count %d", cache.count);
        test_consumer_close(consumer);
        rd_kafka_destroy(consumer);
}

int main_0193_assignment_interest(int argc, char **argv) {
        int i;
        rd_kafka_t *producer = test_create_producer();
        test_timeout_set(300);
        for (i = 0; i < 32; i++)
                test_create_topic(producer, test_mk_topic_name("unrelated", 1), 1, 1);
        for (i = 0; i < 2; i++) {
                run_case(producer, i, 1, 0);
                run_case(producer, i, 0, 1);
                run_case(producer, i, 1, 1);
        }
        rd_kafka_destroy(producer);
        return 0;
}
