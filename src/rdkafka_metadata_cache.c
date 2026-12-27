/*
 * librdkafka - Apache Kafka C library
 *
 * Copyright (c) 2012-2022, Magnus Edenhill
 *               2023, Confluent Inc.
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


#include "rd.h"
#include "rdkafka_int.h"
#include "rdkafka_topic.h"
#include "rdkafka_broker.h"
#include "rdkafka_request.h"
#include "rdkafka_metadata.h"

#include <string.h>
/**
 * @{
 *
 * @brief Metadata cache
 *
 * The metadata cache consists of cached topic metadata as
 * retrieved from the cluster using MetadataRequest.
 *
 * The topic cache entries are made up \c struct rd_kafka_metadata_cache_entry
 * each containing the topic name, a copy of the topic's metadata
 * and a cache expiry time.
 *
 * On update any previous entry for the topic are removed and replaced
 * with a new entry.
 *
 * The cache is also populated when the topic metadata is being requested
 * for specific topics, this will not interfere with existing cache entries
 * for topics, but for any topics not currently in the cache a new
 * entry will be added with a flag (RD_KAFKA_METADATA_CACHE_VALID(rkmce))
 * indicating that the entry is waiting to be populated by the MetadataResponse.
 * Two special error codes are used for this purpose:
 *   RD_KAFKA_RESP_ERR__NOENT - to indicate that a topic needs to be queried,
 *   RD_KAFKA_RESP_ERR__WAIT_CACHE - to indicate that a topic is being queried
 *                                   and there is no need to re-query it prior
 *                                   to the current query finishing.
 *
 * The cache is locked in its entirety with rd_kafka_wr/rdlock() by the caller
 * and the returned cache entry must only be accessed during the duration
 * of the lock.
 *
 */



/**
 * @brief Remove and free cache entry.
 *
 * @remark The expiry timer is not updated, for simplicity.
 * @locks rd_kafka_wrlock()
 */
static RD_INLINE void
rd_kafka_metadata_cache_delete(rd_kafka_t *rk,
                               struct rd_kafka_metadata_cache_entry *rkmce,
                               int unlink_avl) {
        if (unlink_avl) {
                RD_AVL_REMOVE_ELM(&rk->rk_metadata_cache.rkmc_avl, rkmce);
                if (!RD_KAFKA_UUID_IS_ZERO(
                        rkmce->rkmce_metadata_internal_topic.topic_id)) {
                        RD_AVL_REMOVE_ELM(&rk->rk_metadata_cache.rkmc_avl_by_id,
                                          rkmce);
                }
        }
        TAILQ_REMOVE(&rk->rk_metadata_cache.rkmc_expiry, rkmce, rkmce_link);
        rd_kafka_assert(NULL, rk->rk_metadata_cache.rkmc_cnt > 0);
        rk->rk_metadata_cache.rkmc_cnt--;

        rd_free(rkmce);
}

/**
 * @brief Delete cache entry by topic name
 * @locks rd_kafka_wrlock()
 * @returns 1 if entry was found and removed, else 0.
 */
int rd_kafka_metadata_cache_delete_by_name(rd_kafka_t *rk, const char *topic) {
        struct rd_kafka_metadata_cache_entry *rkmce;

        rkmce = rd_kafka_metadata_cache_find(rk, topic, 1);
        if (rkmce)
                rd_kafka_metadata_cache_delete(rk, rkmce, 1);
        return rkmce ? 1 : 0;
}

/**
 * @brief Delete cache entry by topic id
 * @locks rd_kafka_wrlock()
 * @returns 1 if entry was found and removed, else 0.
 */
int rd_kafka_metadata_cache_delete_by_topic_id(rd_kafka_t *rk,
                                               const rd_kafka_Uuid_t topic_id) {
        struct rd_kafka_metadata_cache_entry *rkmce;

        rkmce = rd_kafka_metadata_cache_find_by_id(rk, topic_id, 1);
        if (rkmce)
                rd_kafka_metadata_cache_delete(rk, rkmce, 1);
        return rkmce ? 1 : 0;
}

static int rd_kafka_metadata_cache_evict(rd_kafka_t *rk);

/**
 * @brief Cache eviction timer callback.
 * @locality rdkafka main thread
 * @locks NOT rd_kafka_*lock()
 */
static void rd_kafka_metadata_cache_evict_tmr_cb(rd_kafka_timers_t *rkts,
                                                 void *arg) {
        rd_kafka_t *rk = arg;

        rd_kafka_wrlock(rk);
        rd_kafka_metadata_cache_evict(rk);
        rd_kafka_wrunlock(rk);
}


/**
 * @brief Evict timed out entries from cache and rearm timer for
 *        next expiry.
 *
 * @returns the number of entries evicted.
 *
 * @locks_required rd_kafka_wrlock()
 */
static int rd_kafka_metadata_cache_evict(rd_kafka_t *rk) {
        int cnt     = 0;
        rd_ts_t now = rd_clock();
        struct rd_kafka_metadata_cache_entry *rkmce;

        while ((rkmce = TAILQ_FIRST(&rk->rk_metadata_cache.rkmc_expiry)) &&
               rkmce->rkmce_ts_expires <= now) {
                rd_kafka_metadata_cache_delete(rk, rkmce, 1);
                cnt++;
        }

        if (rkmce)
                rd_kafka_timer_start(&rk->rk_timers,
                                     &rk->rk_metadata_cache.rkmc_expiry_tmr,
                                     rkmce->rkmce_ts_expires - now,
                                     rd_kafka_metadata_cache_evict_tmr_cb, rk);
        else
                rd_kafka_timer_stop(&rk->rk_timers,
                                    &rk->rk_metadata_cache.rkmc_expiry_tmr, 1);

        rd_kafka_dbg(rk, METADATA, "METADATA",
                     "Expired %d entries from metadata cache "
                     "(%d entries remain)",
                     cnt, rk->rk_metadata_cache.rkmc_cnt);

        if (cnt)
                rd_kafka_metadata_cache_propagate_changes(rk);

        return cnt;
}


/**
 * @brief Remove all cache hints,.
 *        This is done when the Metadata response has been parsed and
 *        replaced hints with existing topic information, thus this will
 *        only remove unmatched topics from the cache.
 *
 * @returns the number of purged hints
 *
 * @locks_required rd_kafka_wrlock()
 */
int rd_kafka_metadata_cache_purge_all_hints(rd_kafka_t *rk) {
        int cnt = 0;
        struct rd_kafka_metadata_cache_entry *rkmce, *tmp;

        TAILQ_FOREACH_SAFE(rkmce, &rk->rk_metadata_cache.rkmc_expiry,
                           rkmce_link, tmp) {
                if (!RD_KAFKA_METADATA_CACHE_VALID(rkmce)) {
                        rd_kafka_metadata_cache_delete(rk, rkmce, 1);
                        cnt++;
                }
        }

        return cnt;
}


/**
 * @brief Find cache entry by topic name
 *
 * @param valid: entry must be valid (not hint)
 *
 * @locks rd_kafka_*lock()
 */
struct rd_kafka_metadata_cache_entry *
rd_kafka_metadata_cache_find(rd_kafka_t *rk, const char *topic, int valid) {
        struct rd_kafka_metadata_cache_entry skel, *rkmce;
        skel.rkmce_mtopic.topic = (char *)topic;
        rkmce = RD_AVL_FIND(&rk->rk_metadata_cache.rkmc_avl, &skel);
        if (rkmce && (!valid || RD_KAFKA_METADATA_CACHE_VALID(rkmce)))
                return rkmce;
        return NULL;
}

/**
 * @brief Find cache entry by topic id
 *
 * @param valid: entry must be valid (not hint)
 *
 * @locks rd_kafka_*lock()
 */
struct rd_kafka_metadata_cache_entry *
rd_kafka_metadata_cache_find_by_id(rd_kafka_t *rk,
                                   const rd_kafka_Uuid_t topic_id,
                                   int valid) {
        struct rd_kafka_metadata_cache_entry skel, *rkmce;
        skel.rkmce_metadata_internal_topic.topic_id = topic_id;
        rkmce = RD_AVL_FIND(&rk->rk_metadata_cache.rkmc_avl_by_id, &skel);
        if (rkmce && (!valid || RD_KAFKA_METADATA_CACHE_VALID(rkmce)))
                return rkmce;
        return NULL;
}


/**
 * @brief Partition (id) comparator
 */
int rd_kafka_metadata_partition_id_cmp(const void *_a, const void *_b) {
        const rd_kafka_metadata_partition_t *a = _a, *b = _b;
        return RD_CMP(a->id, b->id);
}

/**
 * @brief Creates a new metadata cache entry.
 *
 * @param mdt Topic to insert in the cache entry.
 * @param mdti Topic to insert in the cache entry (internal structure).
 * @param include_racks Include partition racks.
 *
 * @return The new metadata cache entry, to free with `rd_free`.
 */
static struct rd_kafka_metadata_cache_entry *rd_kafka_metadata_cache_entry_new(
    const rd_kafka_metadata_topic_t *mtopic,
    const rd_kafka_metadata_topic_internal_t *metadata_internal_topic,
    rd_bool_t include_racks) {
        struct rd_kafka_metadata_cache_entry *rkmce;
        rd_tmpabuf_t tbuf;
        int i;

        /* Metadata is stored in one contigious buffer where structs and
         * and pointed-to fields are layed out in a memory aligned fashion.
         * rd_tmpabuf_t provides the infrastructure to do this.
         * Because of this we copy all the structs verbatim but
         * any pointer fields needs to be copied explicitly to update
         * the pointer address.
         * See also rd_kafka_metadata_cache_delete which frees this. */
        rd_tmpabuf_new(&tbuf, 0, rd_true /*assert on fail*/);

        rd_tmpabuf_add_alloc(&tbuf, sizeof(*rkmce));
        rd_tmpabuf_add_alloc(&tbuf, strlen(mtopic->topic) + 1);
        rd_tmpabuf_add_alloc(&tbuf, mtopic->partition_cnt *
                                        sizeof(*mtopic->partitions));
        rd_tmpabuf_add_alloc(&tbuf,
                             mtopic->partition_cnt *
                                 sizeof(*metadata_internal_topic->partitions));

        for (i = 0; include_racks && i < mtopic->partition_cnt; i++) {
                size_t j;
                rd_tmpabuf_add_alloc(
                    &tbuf, metadata_internal_topic->partitions[i].racks_cnt *
                               sizeof(char *));
                for (j = 0;
                     j < metadata_internal_topic->partitions[i].racks_cnt;
                     j++) {
                        rd_tmpabuf_add_alloc(
                            &tbuf, strlen(metadata_internal_topic->partitions[i]
                                              .racks[j]) +
                                       1);
                }
        }

        rd_tmpabuf_add_alloc(&tbuf, rd_kafka_broker_reply_size(metadata_internal_topic->reply));
        rd_tmpabuf_finalize(&tbuf);

        rkmce = rd_tmpabuf_alloc(&tbuf, sizeof(*rkmce));
        /* No full-reply generation until a full reply stamps the entry:
         * hints and partial replies are never regex-owned. */
        rkmce->rkmce_full_generation = 0;

        rkmce->rkmce_mtopic = *mtopic;

        rkmce->rkmce_metadata_internal_topic = *metadata_internal_topic;
        rkmce->rkmce_metadata_internal_topic.reply = rd_kafka_broker_reply_write(&tbuf, metadata_internal_topic->reply);

        /* Copy topic name and update pointer */
        rkmce->rkmce_mtopic.topic = rd_tmpabuf_write_str(&tbuf, mtopic->topic);

        /* Copy partition array and update pointer */
        rkmce->rkmce_mtopic.partitions = rd_tmpabuf_write(
            &tbuf, mtopic->partitions,
            mtopic->partition_cnt * sizeof(*mtopic->partitions));

        /* Copy partition array (internal) and update pointer */
        rkmce->rkmce_metadata_internal_topic.partitions =
            rd_tmpabuf_write(&tbuf, metadata_internal_topic->partitions,
                             mtopic->partition_cnt *
                                 sizeof(*metadata_internal_topic->partitions));


        /* Sort partitions for future bsearch() lookups. */
        qsort(rkmce->rkmce_mtopic.partitions, rkmce->rkmce_mtopic.partition_cnt,
              sizeof(*rkmce->rkmce_mtopic.partitions),
              rd_kafka_metadata_partition_id_cmp);

        /* partitions (internal) are already sorted. */

        if (include_racks) {
                for (i = 0; i < rkmce->rkmce_mtopic.partition_cnt; i++) {
                        size_t j;
                        rd_kafka_metadata_partition_t *mdp =
                            &rkmce->rkmce_mtopic.partitions[i];
                        rd_kafka_metadata_partition_internal_t *mdpi =
                            &rkmce->rkmce_metadata_internal_topic.partitions[i];
                        rd_kafka_metadata_partition_internal_t *mdpi_orig =
                            &metadata_internal_topic->partitions[i];

                        if (mdp->replica_cnt == 0 || mdpi->racks_cnt == 0)
                                continue;

                        mdpi->racks = rd_tmpabuf_alloc(
                            &tbuf, sizeof(char *) * mdpi->racks_cnt);
                        for (j = 0; j < mdpi_orig->racks_cnt; j++)
                                mdpi->racks[j] = rd_tmpabuf_write_str(
                                    &tbuf, mdpi_orig->racks[j]);
                }
        }

        /* Clear uncached fields. */
        for (i = 0; i < mtopic->partition_cnt; i++) {
                rkmce->rkmce_mtopic.partitions[i].replicas    = NULL;
                rkmce->rkmce_mtopic.partitions[i].replica_cnt = 0;
                rkmce->rkmce_mtopic.partitions[i].isrs        = NULL;
                rkmce->rkmce_mtopic.partitions[i].isr_cnt     = 0;
        }

        return rkmce;
}

/**
 * @brief Add (and replace) cache entry for topic.
 *
 * @locks_required rd_kafka_wrlock()
 */
static struct rd_kafka_metadata_cache_entry *
rd_kafka_metadata_cache_insert(rd_kafka_t *rk,
                               struct rd_kafka_metadata_cache_entry *rkmce,
                               rd_ts_t now,
                               rd_ts_t ts_expires) {
        struct rd_kafka_metadata_cache_entry *old, *old_by_id = NULL;
        TAILQ_INSERT_TAIL(&rk->rk_metadata_cache.rkmc_expiry, rkmce,
                          rkmce_link);
        rk->rk_metadata_cache.rkmc_cnt++;
        rkmce->rkmce_ts_expires = ts_expires;
        rkmce->rkmce_ts_insert  = now;

        /* Insert (and replace existing) entry. */
        old = RD_AVL_INSERT(&rk->rk_metadata_cache.rkmc_avl, rkmce,
                            rkmce_avlnode);
        /* Insert (and replace existing) entry into the AVL tree sorted
         * by topic id. */
        if (!RD_KAFKA_UUID_IS_ZERO(
                rkmce->rkmce_metadata_internal_topic.topic_id)) {
                /* If topic id isn't zero insert cache entry into this tree */
                old_by_id = RD_AVL_INSERT(&rk->rk_metadata_cache.rkmc_avl_by_id,
                                          rkmce, rkmce_avlnode_by_id);
        }
        if (old &&
            !RD_KAFKA_UUID_IS_ZERO(
                old->rkmce_metadata_internal_topic.topic_id) &&
            rd_kafka_Uuid_cmp(rkmce->rkmce_metadata_internal_topic.topic_id,
                              old->rkmce_metadata_internal_topic.topic_id) !=
                0) {
                /* If it had a different topic id, remove it from the tree */
                RD_AVL_REMOVE_ELM(&rk->rk_metadata_cache.rkmc_avl_by_id, old);
        }
        if (old) {
                /* Delete and free old cache entry */
                rd_kafka_metadata_cache_delete(rk, old, 0);
        }
        if (old_by_id && old_by_id != old) {
                rd_dassert(
                    !*"Different cache entries for topic name and topic id");
        }

        /* Explicitly not freeing the tmpabuf since rkmce points to its
         * memory. */
        return rkmce;
}

/**
 * @brief Add (and replace) cache entry for topic.
 *
 * This makes a copy of \p mtopic and \p metadata_internal_topic ,
 *
 * @locks_required rd_kafka_wrlock()
 */
static struct rd_kafka_metadata_cache_entry *rd_kafka_metadata_cache_insert_new(
    rd_kafka_t *rk,
    const rd_kafka_metadata_topic_t *mtopic,
    const rd_kafka_metadata_topic_internal_t *metadata_internal_topic,
    rd_ts_t now,
    rd_ts_t ts_expires,
    rd_bool_t include_racks) {
        /* Create entry */
        struct rd_kafka_metadata_cache_entry *rkmce =
            rd_kafka_metadata_cache_entry_new(mtopic, metadata_internal_topic,
                                              include_racks);
        /* Insert/replace entry */
        return rd_kafka_metadata_cache_insert(rk, rkmce, now, ts_expires);
}

/**
 * @brief Purge the metadata cache
 *
 * @locks_required rd_kafka_wrlock()
 */
void rd_kafka_metadata_cache_purge(rd_kafka_t *rk, rd_bool_t purge_observers) {
        struct rd_kafka_metadata_cache_entry *rkmce;
        int was_empty = TAILQ_EMPTY(&rk->rk_metadata_cache.rkmc_expiry);

        while ((rkmce = TAILQ_FIRST(&rk->rk_metadata_cache.rkmc_expiry)))
                rd_kafka_metadata_cache_delete(rk, rkmce, 1);

        rd_kafka_timer_stop(&rk->rk_timers,
                            &rk->rk_metadata_cache.rkmc_expiry_tmr, 1);

        if (!was_empty)
                rd_kafka_metadata_cache_propagate_changes(rk);

        if (purge_observers)
                rd_list_clear(&rk->rk_metadata_cache.rkmc_observers);
}


/**
 * @brief Start or update the cache expiry timer.
 *        Typically done after a series of cache_topic_update()
 *
 * @locks rd_kafka_wrlock()
 */
void rd_kafka_metadata_cache_expiry_start(rd_kafka_t *rk) {
        struct rd_kafka_metadata_cache_entry *rkmce;

        if ((rkmce = TAILQ_FIRST(&rk->rk_metadata_cache.rkmc_expiry)))
                rd_kafka_timer_start(&rk->rk_timers,
                                     &rk->rk_metadata_cache.rkmc_expiry_tmr,
                                     rkmce->rkmce_ts_expires - rd_clock(),
                                     rd_kafka_metadata_cache_evict_tmr_cb, rk);
}

/* Walk the two sorted snapshots in lockstep. A missing id has no
 * previous epoch, even if another partition occupies the same slot.
 * Use the same choice for rack sizing and for both arrays of the copy. */
static rd_bool_t rd_kafka_metadata_cache_keep_partition(
    const struct rd_kafka_metadata_cache_entry *current,
    int *pos,
    int32_t id,
    int32_t epoch) {
        const rd_kafka_metadata_topic_t *old = &current->rkmce_mtopic;

        while (*pos < old->partition_cnt && old->partitions[*pos].id < id)
                (*pos)++;

        return *pos < old->partition_cnt && old->partitions[*pos].id == id &&
               epoch != -1 &&
               current->rkmce_metadata_internal_topic.partitions[*pos]
                       .leader_epoch > epoch;
}


static struct rd_kafka_metadata_cache_entry *
rd_kafka_metadata_cache_topic_update_merge_partitions(
    rd_kafka_t *rk,
    struct rd_kafka_metadata_cache_entry *rkmce_current,
    const rd_kafka_metadata_topic_t *mdt,
    const rd_kafka_metadata_topic_internal_t *mdti,
    rd_bool_t include_racks,
    rd_bool_t has_reliable_epochs) {
        rd_tmpabuf_t tbuf;
        struct rd_kafka_metadata_cache_entry *rkmce;
        size_t i, partition_cnt;
        int pos = 0;

        if (!has_reliable_epochs || !rkmce_current ||
            /* Different topic ids */
            rd_kafka_Uuid_cmp(
                mdti->topic_id,
                rkmce_current->rkmce_metadata_internal_topic.topic_id) != 0) {
                return rd_kafka_metadata_cache_entry_new(mdt, mdti,
                                                         include_racks);
        }

        /* The cache exposes exactly the incoming snapshot's count.
         * Do not accumulate absent ids across incomplete responses. */
        partition_cnt = mdt->partition_cnt;

        rd_tmpabuf_new(&tbuf, sizeof(*rkmce), rd_true /*assert on fail*/);
        rd_tmpabuf_add_alloc(&tbuf, sizeof(*rkmce));
        rd_tmpabuf_add_alloc(&tbuf, strlen(mdt->topic) + 1);
        rd_tmpabuf_add_alloc(&tbuf, partition_cnt * sizeof(*mdt->partitions));
        rd_tmpabuf_add_alloc(&tbuf, partition_cnt * sizeof(*mdti->partitions));

        for (i = 0; include_racks && i < partition_cnt; i++) {
                size_t j;
                rd_kafka_metadata_partition_internal_t *partition_internal;
                if (rd_kafka_metadata_cache_keep_partition(
                        rkmce_current, &pos, mdt->partitions[i].id,
                        mdti->partitions[i].leader_epoch))
                        partition_internal =
                            &rkmce_current->rkmce_metadata_internal_topic
                                 .partitions[pos];
                else
                        partition_internal = &mdti->partitions[i];
                rd_tmpabuf_add_alloc(&tbuf, partition_internal->racks_cnt *
                                                sizeof(char *));
                for (j = 0; j < partition_internal->racks_cnt; j++) {
                        rd_tmpabuf_add_alloc(
                            &tbuf, strlen(partition_internal->racks[j]) + 1);
                }
        }

        rd_tmpabuf_add_alloc(&tbuf, rd_kafka_broker_reply_size(mdti->reply));
        rd_tmpabuf_finalize(&tbuf);

        rkmce = rd_tmpabuf_alloc(&tbuf, sizeof(*rkmce));
        rkmce->rkmce_full_generation = 0;

        rkmce->rkmce_mtopic = *mdt;

        rkmce->rkmce_metadata_internal_topic = *mdti;
        rkmce->rkmce_metadata_internal_topic.reply = rd_kafka_broker_reply_write(&tbuf, mdti->reply);

        /* Copy topic name */
        rkmce->rkmce_mtopic.topic = rd_tmpabuf_write_str(&tbuf, mdt->topic);

        /* Allocate partition array */
        rkmce->rkmce_mtopic.partitions =
            rd_tmpabuf_alloc(&tbuf, partition_cnt * sizeof(*mdt->partitions));

        /* Allocate partition array (internal) */
        rkmce->rkmce_metadata_internal_topic.partitions =
            rd_tmpabuf_alloc(&tbuf, partition_cnt * sizeof(*mdti->partitions));

        pos = 0;
        for (i = 0; i < partition_cnt; i++) {
                struct rd_kafka_metadata_partition *partition;
                rd_kafka_metadata_partition_internal_t *partition_internal;

                if (rd_kafka_metadata_cache_keep_partition(
                        rkmce_current, &pos, mdt->partitions[i].id,
                        mdti->partitions[i].leader_epoch)) {
                        partition = &rkmce_current->rkmce_mtopic.partitions[pos];
                        partition_internal =
                            &rkmce_current->rkmce_metadata_internal_topic
                                 .partitions[pos];
                } else {
                        partition          = &mdt->partitions[i];
                        partition_internal = &mdti->partitions[i];
                }

                rkmce->rkmce_mtopic.partitions[i] = *partition;
                rkmce->rkmce_metadata_internal_topic.partitions[i] =
                    *partition_internal;

                if (include_racks) {
                        size_t j;
                        rkmce->rkmce_metadata_internal_topic.partitions[i]
                            .racks = rd_tmpabuf_alloc(
                            &tbuf,
                            partition_internal->racks_cnt * sizeof(char *));
                        rkmce->rkmce_metadata_internal_topic.partitions[i]
                            .racks_cnt = partition_internal->racks_cnt;
                        for (j = 0; j < partition_internal->racks_cnt; j++) {
                                rkmce->rkmce_metadata_internal_topic
                                    .partitions[i]
                                    .racks[j] = rd_tmpabuf_write_str(
                                    &tbuf, partition_internal->racks[j]);
                        }
                } else {
                        rkmce->rkmce_metadata_internal_topic.partitions[i]
                            .racks = NULL;
                        rkmce->rkmce_metadata_internal_topic.partitions[i]
                            .racks_cnt = 0;
                }
        }
        return rkmce;
}

/**
 * @brief A topic of an in-progress leader lookup.
 */
typedef struct rd_kafka_metadata_cache_interest_s {
        int refcnt;
        char topic[1]; /* Topic name, allocated with the struct. */
} rd_kafka_metadata_cache_interest_t;


/* Heartbeats identify assigned topics before their names are known.
 * A name alone cannot distinguish a deleted topic from its replacement. */
static rd_bool_t rd_kafka_metadata_cache_assigned(rd_kafka_t *rk,
                                                  rd_kafka_Uuid_t id) {
        const rd_list_t *ids = rk->rk_metadata_cache.rkmc_assignment_ids;
        return ids && rd_list_find(ids, &id, rd_kafka_Uuid_ptr_cmp);
}

/**
 * @returns true if the client has an interest in \p topic:
 *          a topic handle, the group subscription (a literal name, or a
 *          regex match listed in the current full reply generation) or an
 *          in-progress leader lookup or pending assignment ID. Always true without
 *          metadata.cache.interest.
 *
 * @locks_required rd_kafka_*lock()
 */
static rd_bool_t
rd_kafka_metadata_cache_interested(rd_kafka_t *rk,
                                   const char *topic,
                                   rd_kafka_Uuid_t id,
                                   int full_generation) {
        const rd_kafka_topic_t *rkt;
        const rd_kafka_metadata_cache_interest_t *interest;
        const rd_kafka_topic_partition_list_t *subscription =
            rk->rk_metadata_cache.rkmc_interest_subscription;
        int i;

        if (!rk->rk_conf.metadata_cache_interest ||
            rd_kafka_metadata_cache_assigned(rk, id))
                return rd_true;

        TAILQ_FOREACH(rkt, &rk->rk_topics, rkt_link) {
                if (!rd_kafkap_str_cmp_str(rkt->rkt_topic, topic))
                        return rd_true;
        }

        RD_LIST_FOREACH(interest, &rk->rk_metadata_cache.rkmc_interest_lookups,
                        i) {
                if (!strcmp(interest->topic, topic))
                        return rd_true;
        }

        for (i = 0; subscription && i < subscription->cnt; i++) {
                const char *pattern = subscription->elems[i].topic;
                if (*pattern != '^') {
                        if (!strcmp(pattern, topic))
                                return rd_true;
                } else if (full_generation &&
                           full_generation ==
                               rk->rk_metadata_cache.rkmc_full_generation &&
                           rd_kafka_topic_match(rk, pattern, topic))
                        return rd_true;
        }

        return rd_false;
}


/**
 * @brief Remove the cache entry of \p topic, valid or a hint, if no
 *        interest in it remains. Called where an interest ends.
 *
 * @locks_required rd_kafka_wrlock()
 */
void rd_kafka_metadata_cache_interest_release(rd_kafka_t *rk,
                                              const char *topic) {
        struct rd_kafka_metadata_cache_entry *rkmce;

        /* At termination the cache is purged and destroyed as a whole. */
        if (!rk->rk_conf.metadata_cache_interest || rd_kafka_terminating(rk))
                return;
        rkmce = rd_kafka_metadata_cache_find(rk, topic, 0 /*any*/);
        if (rkmce && !rd_kafka_metadata_cache_interested(
                         rk, topic, rkmce->rkmce_metadata_internal_topic.topic_id,
                         rkmce->rkmce_full_generation)) {
                rd_kafka_metadata_cache_delete(rk, rkmce, 1);
                rd_kafka_metadata_cache_propagate_changes(rk);
        }
}


/**
 * @brief Remove every cache entry, valid or a hint, no interest holds any
 *        more.
 *        Called where a subscription changes or a full reply replaces the
 *        regex snapshot. The caller propagates the changes.
 *
 * @returns the number of entries removed.
 * @locks_required rd_kafka_wrlock()
 */
int rd_kafka_metadata_cache_interest_sweep(rd_kafka_t *rk) {
        struct rd_kafka_metadata_cache_entry *rkmce, *tmp;
        int cnt = 0;

        if (!rk->rk_conf.metadata_cache_interest || rd_kafka_terminating(rk))
                return 0;
        TAILQ_FOREACH_SAFE(rkmce, &rk->rk_metadata_cache.rkmc_expiry,
                           rkmce_link, tmp) {
                if (!rd_kafka_metadata_cache_interested(
                        rk, rkmce->rkmce_mtopic.topic,
                        rkmce->rkmce_metadata_internal_topic.topic_id,
                        rkmce->rkmce_full_generation)) {
                        rd_kafka_metadata_cache_delete(rk, rkmce, 1);
                        cnt++;
                }
        }
        return cnt;
}


/**
 * @brief Start the regex-interest generation of an accepted full reply.
 *
 * Generations run 1..INT_MAX; 0 means "no full reply" and is never current.
 * At the rollover every entry's generation is cleared first, so no entry
 * stamped before it can match a later current generation; the reply being
 * accepted stamps the topics it lists again.
 *
 * @returns the new generation, or 0 without metadata.cache.interest.
 * @locks_required rd_kafka_wrlock()
 */
int rd_kafka_metadata_cache_full_generation_next(rd_kafka_t *rk) {
        struct rd_kafka_metadata_cache_entry *rkmce;

        if (!rk->rk_conf.metadata_cache_interest)
                return 0;
        if (rk->rk_metadata_cache.rkmc_full_generation == INT_MAX) {
                TAILQ_FOREACH(rkmce, &rk->rk_metadata_cache.rkmc_expiry,
                              rkmce_link) {
                        rkmce->rkmce_full_generation = 0;
                }
                rk->rk_metadata_cache.rkmc_full_generation = 0;
        }
        return ++rk->rk_metadata_cache.rkmc_full_generation;
}


/**
 * Replace the pending assignment as a unit. Install the new IDs before
 * sweeping, so a retained topic cannot disappear between epochs. The
 * caller owns the partition list on the main thread. Cache readers only
 * access the independent, sorted set under rk_lock.
 */
void rd_kafka_metadata_cache_interest_assignment_set(
    rd_kafka_t *rk,
    const rd_kafka_topic_partition_list_t *assignment) {
        rd_list_t *ids = NULL, *old;
        int i;

        if (!rk->rk_conf.metadata_cache_interest || rd_kafka_terminating(rk))
                return;

        for (i = 0; assignment && i < assignment->cnt; i++) {
                rd_kafka_Uuid_t id = rd_kafka_topic_partition_get_topic_id(
                    &assignment->elems[i]);
                if (RD_KAFKA_UUID_IS_ZERO(id))
                        continue;
                if (!ids)
                        ids = rd_list_new(1, rd_list_Uuid_destroy);
                if (!rd_list_cnt(ids) ||
                    rd_kafka_Uuid_ptr_cmp(rd_list_last(ids), &id))
                        rd_list_add(ids, rd_kafka_Uuid_copy(&id));
        }
        if (ids)
                rd_list_deduplicate(&ids, rd_kafka_Uuid_ptr_cmp);

        rd_kafka_wrlock(rk);
        old = rk->rk_metadata_cache.rkmc_assignment_ids;
        rk->rk_metadata_cache.rkmc_assignment_ids = ids;
        if (old && rd_kafka_metadata_cache_interest_sweep(rk))
                rd_kafka_metadata_cache_propagate_changes(rk);
        rd_kafka_wrunlock(rk);
        RD_IF_FREE(old, rd_list_destroy);
}

/**
 * @brief Replace the subscription interest and release what the previous
 *        subscription held.
 *
 * @locks_acquired rd_kafka_wrlock()
 */
void rd_kafka_metadata_cache_interest_subscription_set(
    rd_kafka_t *rk,
    const rd_kafka_topic_partition_list_t *subscription) {
        /* At termination the cache is purged and destroyed as a whole. */
        if (!rk->rk_conf.metadata_cache_interest || rd_kafka_terminating(rk))
                return;
        rd_kafka_wrlock(rk);
        RD_IF_FREE(rk->rk_metadata_cache.rkmc_interest_subscription,
                   rd_kafka_topic_partition_list_destroy);
        rk->rk_metadata_cache.rkmc_interest_subscription =
            subscription ? rd_kafka_topic_partition_list_copy(subscription)
                         : NULL;
        /* A full reply accepted before this subscription cached none of its
         * regex matches, so the consumer group must not treat it as current
         * full metadata: the next join requests a new one, as Java requests
         * a metadata update on a pattern subscription. */
        if (subscription) {
                int i;
                for (i = 0; i < subscription->cnt; i++) {
                        if (*subscription->elems[i].topic == '^') {
                                rk->rk_ts_full_metadata = 0;
                                break;
                        }
                }
        }
        if (rd_kafka_metadata_cache_interest_sweep(rk))
                rd_kafka_metadata_cache_propagate_changes(rk);
        rd_kafka_wrunlock(rk);
}


/**
 * @brief Hold an interest in each topic of \p partitions for the duration
 *        of a leader lookup.
 *
 * @locks_acquired rd_kafka_wrlock()
 */
void rd_kafka_metadata_cache_interest_lookup_add(
    rd_kafka_t *rk,
    const rd_kafka_topic_partition_list_t *partitions) {
        int i, j;

        /* At termination the cache is purged and destroyed as a whole. */
        if (!rk->rk_conf.metadata_cache_interest || rd_kafka_terminating(rk))
                return;
        rd_kafka_wrlock(rk);
        for (i = 0; i < partitions->cnt; i++) {
                const char *topic = partitions->elems[i].topic;
                rd_kafka_metadata_cache_interest_t *interest = NULL;
                RD_LIST_FOREACH(interest,
                                &rk->rk_metadata_cache.rkmc_interest_lookups,
                                j) {
                        if (!strcmp(interest->topic, topic))
                                break;
                }
                if (j < rd_list_cnt(
                            &rk->rk_metadata_cache.rkmc_interest_lookups)) {
                        interest->refcnt++;
                        continue;
                }
                interest = rd_malloc(sizeof(*interest) + strlen(topic));
                interest->refcnt = 1;
                memcpy(interest->topic, topic, strlen(topic) + 1);
                rd_list_add(&rk->rk_metadata_cache.rkmc_interest_lookups,
                            interest);
        }
        rd_kafka_wrunlock(rk);
}


/**
 * @brief Release the lookup interests rd_kafka_metadata_cache_interest_lookup_add()
 *        took for \p partitions, and the cache entries no interest holds.
 *
 * @locks_acquired rd_kafka_wrlock()
 */
void rd_kafka_metadata_cache_interest_lookup_remove(
    rd_kafka_t *rk,
    const rd_kafka_topic_partition_list_t *partitions) {
        int i, j;

        /* At termination the cache is purged and destroyed as a whole. */
        if (!rk->rk_conf.metadata_cache_interest || rd_kafka_terminating(rk))
                return;
        rd_kafka_wrlock(rk);
        for (i = 0; i < partitions->cnt; i++) {
                const char *topic = partitions->elems[i].topic;
                rd_kafka_metadata_cache_interest_t *interest;
                RD_LIST_FOREACH(interest,
                                &rk->rk_metadata_cache.rkmc_interest_lookups,
                                j) {
                        if (strcmp(interest->topic, topic))
                                continue;
                        if (--interest->refcnt == 0) {
                                rd_list_remove_elem(
                                    &rk->rk_metadata_cache
                                         .rkmc_interest_lookups,
                                    j);
                                rd_kafka_metadata_cache_interest_release(
                                    rk, topic);
                                rd_free(interest);
                        }
                        break;
                }
        }
        rd_kafka_wrunlock(rk);
}


/**
 * @brief Update the metadata cache for a single topic
 *        with the provided metadata.
 *
 * If the topic has a temporary error the existing entry is removed
 * and no new entry is added, which avoids the topic to be
 * suppressed in upcoming metadata requests because being in the cache.
 * In other words: we want to re-query errored topics.
 * If the broker reports ERR_UNKNOWN_TOPIC_OR_PART we add a negative cache
 * entry with an low expiry time, this is so that client code (cgrp) knows
 * the topic has been queried but did not exist, otherwise it would wait
 * forever for the unknown topic to surface.
 *
 * For permanent errors (authorization failures), we keep
 * the entry cached for metadata.max.age.ms.
 *
 * @param mdt Topic to insert in the cache entry.
 * @param mdti Topic to insert in the cache entry (internal structure).
 * @param propagate Propagate metadata cache changes now.
 * @param include_racks Include partition racks.
 * @param has_reliable_leader_epochs Comes from a broker with reliable leader
 * epochs.
 *
 * @return 1 on metadata change, 0 when no change was applied
 *
 * @remark The cache expiry timer will not be updated/started,
 *         call rd_kafka_metadata_cache_expiry_start() instead.
 *
 * @locks rd_kafka_wrlock()
 */
int rd_kafka_metadata_cache_topic_update(
    rd_kafka_t *rk,
    const rd_kafka_metadata_topic_t *mdt,
    const rd_kafka_metadata_topic_internal_t *mdti,
    rd_bool_t propagate,
    rd_bool_t include_racks,
    rd_bool_t has_reliable_leader_epochs) {
        return rd_kafka_metadata_cache_topic_update_full(
            rk, mdt, mdti, propagate, include_racks, has_reliable_leader_epochs,
            0);
}

/**
 * @brief rd_kafka_metadata_cache_topic_update() for a topic listed by the
 *        accepted full reply \p full_generation, or 0 for a partial reply.
 *
 * With metadata.cache.interest a topic no interest holds is not cached and
 * an existing entry for it is removed.
 *
 * @locks rd_kafka_wrlock()
 */
int rd_kafka_metadata_cache_topic_update_full(
    rd_kafka_t *rk,
    const rd_kafka_metadata_topic_t *mdt,
    const rd_kafka_metadata_topic_internal_t *mdti,
    rd_bool_t propagate,
    rd_bool_t include_racks,
    rd_bool_t has_reliable_leader_epochs,
    int full_generation) {
        rd_ts_t now        = rd_clock();
        rd_ts_t ts_expires = now + (rk->rk_conf.metadata_max_age_ms * 1000);
        int changed        = 0;
        int i;

        /* Metadata parsing sorts both arrays by id. Duplicate ids have
         * no unique pairing. Leave the previous cache entry intact. */
        for (i = 1; i < mdt->partition_cnt; i++)
                if (mdt->partitions[i - 1].id >= mdt->partitions[i].id)
                        return 0;

        if (likely(mdt->topic != NULL)) {
                struct rd_kafka_metadata_cache_entry *rkmce,
                    *rkmce_current                           = NULL;
                rd_kafka_metadata_topic_internal_t mdti_copy = *mdti;
                switch (mdt->err) {
                case RD_KAFKA_RESP_ERR_UNKNOWN_TOPIC_OR_PART:
                        /* Cache unknown topics for metadata.propagation.max.ms
                         * to allow the cgrp logic to find negative cache hits.
                         * and to avoid false reappearances of the topic
                         * after deletion. */
                        ts_expires = RD_MIN(ts_expires, now + (100 * 1000));

                        /* Continue */
                case RD_KAFKA_RESP_ERR_NO_ERROR:
                        rkmce_current =
                            rd_kafka_metadata_cache_find(rk, mdt->topic, 1);
                        if (mdt->err ==
                                RD_KAFKA_RESP_ERR_UNKNOWN_TOPIC_OR_PART &&
                            rkmce_current &&
                            RD_KAFKA_UUID_IS_ZERO(mdti->topic_id) &&
                            !RD_KAFKA_UUID_IS_ZERO(
                                rkmce_current->rkmce_metadata_internal_topic
                                    .topic_id)) {
                                /* Keep the existing topic id to detect
                                 * if the same id is received again
                                 * as existing */
                                mdti_copy.topic_id =
                                    rkmce_current->rkmce_metadata_internal_topic
                                        .topic_id;
                        }

                        /* Continue */
                case RD_KAFKA_RESP_ERR_TOPIC_AUTHORIZATION_FAILED: {
                        int generation;
                        struct rd_kafka_metadata_cache_entry *existing =
                            rkmce_current ? rkmce_current
                                          : rd_kafka_metadata_cache_find(
                                                rk, mdt->topic, 1);
                        generation =
                            full_generation
                                ? full_generation
                                : (existing ? existing->rkmce_full_generation
                                            : 0);
                        /* A late reply for a replaced ID must not drop the
                         * binding needed by the new assignment. */
                        if (existing &&
                            rd_kafka_metadata_cache_assigned(
                                rk, existing->rkmce_metadata_internal_topic
                                        .topic_id) &&
                            !rd_kafka_metadata_cache_assigned(
                                rk, mdti_copy.topic_id))
                                break;
                        if (!rd_kafka_metadata_cache_interested(
                                rk, mdt->topic, mdti_copy.topic_id, generation)) {
                                /* No interest: do not cache it. */
                                if (existing) {
                                        rd_kafka_metadata_cache_delete(
                                            rk, existing, 1);
                                        changed = 1;
                                }
                                break;
                        }
                        rkmce =
                            rd_kafka_metadata_cache_topic_update_merge_partitions(
                                rk, rkmce_current, mdt, &mdti_copy,
                                include_racks, has_reliable_leader_epochs);
                        rkmce->rkmce_full_generation = generation;
                        /* Insert/replace entry */
                        rd_kafka_metadata_cache_insert(rk, rkmce, now,
                                                       ts_expires);
                        changed = 1;
                        break;
                }
                default:
                        break;
                }
        } else {
                /* Cache entry found but no topic name:
                 * delete it. */
                changed = rd_kafka_metadata_cache_delete_by_topic_id(
                    rk, mdti->topic_id);
        }

        if (changed && propagate)
                rd_kafka_metadata_cache_propagate_changes(rk);

        return changed;
}


/**
 * @brief Remove cache hints for topics in \p topics
 *        This is done when the Metadata response has been parsed and
 *        replaced hints with existing topic information, thus this will
 *        only remove unmatched topics from the cache.
 *
 * @locks rd_kafka_wrlock()
 */
void rd_kafka_metadata_cache_purge_hints(rd_kafka_t *rk,
                                         const rd_list_t *topics) {
        const char *topic;
        int i;
        int cnt = 0;

        RD_LIST_FOREACH(topic, topics, i) {
                struct rd_kafka_metadata_cache_entry *rkmce;

                if (!(rkmce =
                          rd_kafka_metadata_cache_find(rk, topic, 0 /*any*/)) ||
                    RD_KAFKA_METADATA_CACHE_VALID(rkmce))
                        continue;

                rd_kafka_metadata_cache_delete(rk, rkmce, 1 /*unlink avl*/);
                cnt++;
        }

        if (cnt > 0) {
                rd_kafka_dbg(rk, METADATA, "METADATA",
                             "Purged %d/%d cached topic hint(s)", cnt,
                             rd_list_cnt(topics));
                rd_kafka_metadata_cache_propagate_changes(rk);
        }
}

/**
 * @brief Remove cache hints for topic ids in \p topic_ids
 *        This is done when the Metadata response has been parsed and
 *        replaced hints with existing topic information, thus this will
 *        only remove unmatched topics from the cache.
 *
 * @locks rd_kafka_wrlock()
 */
void rd_kafka_metadata_cache_purge_hints_by_id(rd_kafka_t *rk,
                                               const rd_list_t *topic_ids) {
        const rd_kafka_Uuid_t *topic_id;
        int i;
        int cnt = 0;

        RD_LIST_FOREACH(topic_id, topic_ids, i) {
                struct rd_kafka_metadata_cache_entry *rkmce;

                if (!(rkmce = rd_kafka_metadata_cache_find_by_id(rk, *topic_id,
                                                                 0 /*any*/)) ||
                    RD_KAFKA_METADATA_CACHE_VALID(rkmce))
                        continue;

                rd_kafka_metadata_cache_delete(rk, rkmce, 1 /*unlink avl*/);
                cnt++;
        }

        if (cnt > 0) {
                rd_kafka_dbg(rk, METADATA, "METADATA",
                             "Purged %d/%d cached topic hint(s)", cnt,
                             rd_list_cnt(topic_ids));
                rd_kafka_metadata_cache_propagate_changes(rk);
        }
}


/**
 * @brief Inserts a non-valid entry for topics in \p topics indicating
 *        that a MetadataRequest is in progress.
 *        This avoids sending multiple MetadataRequests for the same topics
 *        if there are already outstanding requests, see
 *        \c rd_kafka_metadata_refresh_topics().
 *
 * @remark These non-valid cache entries' expire time is set to the
 *         MetadataRequest timeout.
 *
 * @param dst rd_list_t(char *topicname): if not NULL: populated with
 *        topics that were added as hints to cache, e.q., topics to query.
 * @param dst rd_list_t(char *topicname)
 * @param err is the error to set on hint cache entries,
 *            typically ERR__WAIT_CACHE.
 *
 * @returns the number of topic hints inserted.
 *
 * @locks_required rd_kafka_wrlock()
 */
int rd_kafka_metadata_cache_hint(rd_kafka_t *rk,
                                 const rd_list_t *topics,
                                 rd_list_t *dst,
                                 rd_kafka_resp_err_t err) {
        const char *topic;
        rd_ts_t now        = rd_clock();
        rd_ts_t ts_expires = now + (rk->rk_conf.socket_timeout_ms * 1000);
        int i;
        int cnt = 0;

        RD_LIST_FOREACH(topic, topics, i) {
                rd_kafka_metadata_topic_t mtopic = {.topic = (char *)topic,
                                                    .err   = err};
                rd_kafka_metadata_topic_internal_t metadata_internal_topic =
                    RD_ZERO_INIT;
                /*const*/ struct rd_kafka_metadata_cache_entry *rkmce;

                /* Under metadata.cache.interest a hint needs a current
                 * interest like any entry; the topic is still queried. */
                if (!rd_kafka_metadata_cache_interested(
                        rk, topic, RD_KAFKA_UUID_ZERO, 0)) {
                        if (dst)
                                rd_list_add(dst, rd_strdup(topic));
                        continue;
                }

                if ((rkmce =
                         rd_kafka_metadata_cache_find(rk, topic, 0 /*any*/))) {
                        if (RD_KAFKA_METADATA_CACHE_VALID(rkmce) ||
                            (dst && rkmce->rkmce_mtopic.err !=
                                        RD_KAFKA_RESP_ERR__NOENT))
                                continue;
                        rkmce->rkmce_mtopic.err = err;
                        /* FALLTHRU */
                }

                rd_kafka_metadata_cache_insert_new(rk, &mtopic,
                                                   &metadata_internal_topic,
                                                   now, ts_expires, rd_false);
                cnt++;

                if (dst)
                        rd_list_add(dst, rd_strdup(topic));
        }

        if (cnt > 0)
                rd_kafka_dbg(rk, METADATA, "METADATA",
                             "Hinted cache of %d/%d topic(s) being queried",
                             cnt, rd_list_cnt(topics));

        return cnt;
}


/**
 * @brief Same as rd_kafka_metadata_cache_hint() but takes
 *        a topic+partition list as input instead.
 *
 * @locks_acquired rd_kafka_wrlock()
 */
int rd_kafka_metadata_cache_hint_rktparlist(
    rd_kafka_t *rk,
    const rd_kafka_topic_partition_list_t *rktparlist,
    rd_list_t *dst) {
        rd_list_t topics;
        int r;

        rd_list_init(&topics, rktparlist->cnt, rd_free);
        rd_kafka_topic_partition_list_get_topic_names(rktparlist, &topics,
                                                      0 /*dont include regex*/);
        rd_kafka_wrlock(rk);
        r = rd_kafka_metadata_cache_hint(rk, &topics, dst,
                                         RD_KAFKA_RESP_ERR__WAIT_CACHE);
        rd_kafka_wrunlock(rk);

        rd_list_destroy(&topics);
        return r;
}


/**
 * @brief Cache entry comparator (on topic name)
 */
static int rd_kafka_metadata_cache_entry_cmp(const void *_a, const void *_b) {
        const struct rd_kafka_metadata_cache_entry *a = _a, *b = _b;
        return strcmp(a->rkmce_mtopic.topic, b->rkmce_mtopic.topic);
}

/**
 * @brief Cache entry comparator (on topic id)
 */
static int rd_kafka_metadata_cache_entry_by_id_cmp(const void *_a,
                                                   const void *_b) {
        const struct rd_kafka_metadata_cache_entry *a = _a, *b = _b;
        return rd_kafka_Uuid_cmp(a->rkmce_metadata_internal_topic.topic_id,
                                 b->rkmce_metadata_internal_topic.topic_id);
}


/**
 * @brief Initialize the metadata cache
 *
 * @locks rd_kafka_wrlock()
 */
void rd_kafka_metadata_cache_init(rd_kafka_t *rk) {
        rd_avl_init(&rk->rk_metadata_cache.rkmc_avl,
                    rd_kafka_metadata_cache_entry_cmp, 0);
        rd_avl_init(&rk->rk_metadata_cache.rkmc_avl_by_id,
                    rd_kafka_metadata_cache_entry_by_id_cmp, 0);
        TAILQ_INIT(&rk->rk_metadata_cache.rkmc_expiry);
        mtx_init(&rk->rk_metadata_cache.rkmc_full_lock, mtx_plain);
        mtx_init(&rk->rk_metadata_cache.rkmc_cnd_lock, mtx_plain);
        cnd_init(&rk->rk_metadata_cache.rkmc_cnd);
        rd_list_init(&rk->rk_metadata_cache.rkmc_observers, 8,
                     rd_kafka_enq_once_trigger_destroy);
        rd_list_init(&rk->rk_metadata_cache.rkmc_interest_lookups, 0, rd_free);
}

/**
 * @brief Purge and destroy metadata cache.
 *
 * @locks_required rd_kafka_wrlock()
 */
void rd_kafka_metadata_cache_destroy(rd_kafka_t *rk) {
        rd_list_destroy(&rk->rk_metadata_cache.rkmc_observers);
        rd_kafka_timer_stop(&rk->rk_timers,
                            &rk->rk_metadata_cache.rkmc_query_tmr, 1 /*lock*/);
        rd_kafka_metadata_cache_purge(rk, rd_true /*observers too*/);
        mtx_destroy(&rk->rk_metadata_cache.rkmc_full_lock);
        mtx_destroy(&rk->rk_metadata_cache.rkmc_cnd_lock);
        cnd_destroy(&rk->rk_metadata_cache.rkmc_cnd);
        rd_avl_destroy(&rk->rk_metadata_cache.rkmc_avl);
        rd_avl_destroy(&rk->rk_metadata_cache.rkmc_avl_by_id);
        RD_IF_FREE(rk->rk_metadata_cache.rkmc_assignment_ids, rd_list_destroy);
        rd_list_destroy(&rk->rk_metadata_cache.rkmc_interest_lookups);
        RD_IF_FREE(rk->rk_metadata_cache.rkmc_interest_subscription,
                   rd_kafka_topic_partition_list_destroy);
}



/**
 * @brief Add eonce to list of async cache observers.
 *
 * @locks_required rd_kafka_wrlock()
 */
void rd_kafka_metadata_cache_wait_state_change_async(
    rd_kafka_t *rk,
    rd_kafka_enq_once_t *eonce) {
        rd_kafka_enq_once_add_source(eonce, "wait metadata cache change");
        rd_list_add(&rk->rk_metadata_cache.rkmc_observers, eonce);
}


/**
 * @brief Register a call that may wait with
 *        rd_kafka_metadata_cache_wait_change().
 *        rd_kafka_destroy() waits for it to call
 *        rd_kafka_metadata_cache_wait_end() before destroying \p rk.
 *
 * @locks none
 * @locks_acquired rkmc_cnd_lock
 * @locality application thread
 */
void rd_kafka_metadata_cache_wait_begin(rd_kafka_t *rk) {
        mtx_lock(&rk->rk_metadata_cache.rkmc_cnd_lock);
        rk->rk_metadata_cache.rkmc_waiters++;
        mtx_unlock(&rk->rk_metadata_cache.rkmc_cnd_lock);
}


/**
 * @brief Unregister a call registered with
 *        rd_kafka_metadata_cache_wait_begin().
 *
 * @warning This must be the caller's last access to \p rk,
 *          as it may be destroyed right after.
 *
 * @locks none
 * @locks_acquired rkmc_cnd_lock
 * @locality application thread
 */
void rd_kafka_metadata_cache_wait_end(rd_kafka_t *rk) {
        mtx_lock(&rk->rk_metadata_cache.rkmc_cnd_lock);
        rd_assert(rk->rk_metadata_cache.rkmc_waiters > 0);
        if (--rk->rk_metadata_cache.rkmc_waiters == 0 &&
            rd_kafka_terminating(rk))
                cnd_broadcast(&rk->rk_metadata_cache.rkmc_cnd);
        mtx_unlock(&rk->rk_metadata_cache.rkmc_cnd_lock);
}


/**
 * @brief Wake up calls waiting in rd_kafka_metadata_cache_wait_change()
 *        and wait for all registered calls to return.
 *
 * @remark Must be called after the terminate flag is set.
 *
 * @locks none
 * @locks_acquired rkmc_cnd_lock
 * @locality application thread calling rd_kafka_destroy()
 */
void rd_kafka_metadata_cache_wait_terminate(rd_kafka_t *rk) {
        rd_assert(rd_kafka_terminating(rk));

        mtx_lock(&rk->rk_metadata_cache.rkmc_cnd_lock);
        cnd_broadcast(&rk->rk_metadata_cache.rkmc_cnd);
        while (rk->rk_metadata_cache.rkmc_waiters > 0)
                cnd_wait(&rk->rk_metadata_cache.rkmc_cnd,
                         &rk->rk_metadata_cache.rkmc_cnd_lock);
        mtx_unlock(&rk->rk_metadata_cache.rkmc_cnd_lock);
}


/**
 * @brief Wait for cache update, termination or timeout.
 *
 * Must be called between rd_kafka_metadata_cache_wait_begin() and
 * rd_kafka_metadata_cache_wait_end(). Callers must check
 * rd_kafka_terminating() after it returns.
 *
 * @returns 1 on cache update notification or 0 on timeout or ongoing client
 * termination.
 * @locks none
 * @locality application thread
 */
int rd_kafka_metadata_cache_wait_change(rd_kafka_t *rk, int timeout_ms) {
        int r = thrd_timedout;
#if ENABLE_DEVEL
        rd_ts_t ts_start = rd_clock();
#endif
        mtx_lock(&rk->rk_metadata_cache.rkmc_cnd_lock);
        rd_dassert(rk->rk_metadata_cache.rkmc_waiters > 0);
        /* The terminate flag is set before the broadcast in
         * rd_kafka_metadata_cache_wait_terminate(), checking it
         * under the lock ensures the wakeup isn't missed. */
        if (!rd_kafka_terminating(rk))
                r = cnd_timedwait_ms(&rk->rk_metadata_cache.rkmc_cnd,
                                     &rk->rk_metadata_cache.rkmc_cnd_lock,
                                     timeout_ms);
        mtx_unlock(&rk->rk_metadata_cache.rkmc_cnd_lock);

#if ENABLE_DEVEL
        rd_kafka_dbg(rk, METADATA, "CACHEWAIT", "%s wait took %dms: %s",
                     __FUNCTION__, (int)((rd_clock() - ts_start) / 1000),
                     r == thrd_success ? "succeeded" : "timed out");
#endif
        return r == thrd_success;
}


/**
 * @brief eonce trigger callback for rd_list_apply() call in
 *        rd_kafka_metadata_cache_propagate_changes()
 */
static int
rd_kafka_metadata_cache_propagate_changes_trigger_eonce(void *elem,
                                                        void *opaque) {
        rd_kafka_enq_once_t *eonce = elem;
        rd_kafka_enq_once_trigger(eonce, RD_KAFKA_RESP_ERR_NO_ERROR,
                                  "wait metadata cache change");
        return 0; /* remove eonce from list */
}


/**
 * @brief Propagate that the cache changed (but not what changed) to
 *        any cnd listeners and eonce observers.
 * @locks_required rd_kafka_wrlock(rk)
 * @locks_acquired rkmc_cnd_lock
 * @locality any
 */
void rd_kafka_metadata_cache_propagate_changes(rd_kafka_t *rk) {
        mtx_lock(&rk->rk_metadata_cache.rkmc_cnd_lock);
        cnd_broadcast(&rk->rk_metadata_cache.rkmc_cnd);
        mtx_unlock(&rk->rk_metadata_cache.rkmc_cnd_lock);

        /* Trigger observers */
        rd_list_apply(&rk->rk_metadata_cache.rkmc_observers,
                      rd_kafka_metadata_cache_propagate_changes_trigger_eonce,
                      NULL);
}

/**
 * @param mdtip If non NULL, it's set to a pointer to internal topic metadata,
 *              or to NULL if not found in cache.
 * @returns the shared metadata for a topic, or NULL if not found in
 *          cache.
 *
 * @locks rd_kafka_*lock()
 */
const rd_kafka_metadata_topic_t *rd_kafka_metadata_cache_topic_get(
    rd_kafka_t *rk,
    const char *topic,
    const rd_kafka_metadata_topic_internal_t **mdtip,
    int valid) {
        struct rd_kafka_metadata_cache_entry *rkmce;

        if (!(rkmce = rd_kafka_metadata_cache_find(rk, topic, valid))) {
                if (mdtip)
                        *mdtip = NULL;
                return NULL;
        }
        if (mdtip)
                *mdtip = &rkmce->rkmce_metadata_internal_topic;
        return &rkmce->rkmce_mtopic;
}



/**
 * @brief Looks up the shared metadata for a partition along with its topic.
 *
 * Cache entries with errors (such as auth errors) will not be returned unless
 * \p valid is set to false.
 *
 * @param mtopicp: pointer to topic metadata
 * @param mpartp: pointer to partition metadata
 * @param mdpip: pointer to internal partition metadata
 * @param valid: only return valid entries (no hints)
 *
 * @returns -1 if topic was not found in cache, 0 if topic was found
 *          but not the partition, 1 if both topic and partition was found.
 *
 * @locks rd_kafka_*lock()
 */
int rd_kafka_metadata_cache_topic_partition_get(
    rd_kafka_t *rk,
    const rd_kafka_metadata_topic_t **mtopicp,
    const rd_kafka_metadata_partition_t **mpartp,
    const rd_kafka_metadata_partition_internal_t **mdpip,
    const char *topic,
    int32_t partition,
    int valid) {

        const rd_kafka_metadata_topic_t *mtopic;
        const rd_kafka_metadata_topic_internal_t *mdti;
        const rd_kafka_metadata_partition_t *mpart;
        rd_kafka_metadata_partition_t skel = {.id = partition};

        *mtopicp = NULL;
        *mpartp  = NULL;
        *mdpip   = NULL;

        if (!(mtopic =
                  rd_kafka_metadata_cache_topic_get(rk, topic, &mdti, valid)))
                return -1;

        *mtopicp = mtopic;

        if (mtopic->err)
                return -1;

        /* Partitions array may be sparse so use bsearch lookup. */
        mpart = bsearch(&skel, mtopic->partitions, mtopic->partition_cnt,
                        sizeof(*mtopic->partitions),
                        rd_kafka_metadata_partition_id_cmp);

        if (!mpart)
                return 0;

        *mpartp = mpart;
        if (mdpip)
                *mdpip = &mdti->partitions[mpart - mtopic->partitions];

        return 1;
}


/**
 * @returns the number of topics in \p topics that are in the cache.
 *
 * @param topics rd_list(const char *): topic names
 * @param metadata_agep: age of oldest entry will be returned.
 *
 * @locks rd_kafka_*lock()
 */
int rd_kafka_metadata_cache_topics_count_exists(rd_kafka_t *rk,
                                                const rd_list_t *topics,
                                                int *metadata_agep) {
        const char *topic;
        int i;
        int cnt     = 0;
        int max_age = -1;

        RD_LIST_FOREACH(topic, topics, i) {
                const struct rd_kafka_metadata_cache_entry *rkmce;
                int age;

                if (!(rkmce = rd_kafka_metadata_cache_find(rk, topic,
                                                           1 /*valid only*/)))
                        continue;

                age = (int)((rd_clock() - rkmce->rkmce_ts_insert) / 1000);
                if (age > max_age)
                        max_age = age;
                cnt++;
        }

        *metadata_agep = max_age;

        return cnt;
}


/**
 * @brief Add all topics in the metadata cache to \p topics, avoid duplicates.
 *
 * Element type is (char *topic_name).
 *
 * @param exclude_valid Exclude topics that have up to date metadata info.
 *
 * @returns the number of elements added to \p topics
 *
 * @locks_required rd_kafka_*lock()
 */
int rd_kafka_metadata_cache_topics_to_list(rd_kafka_t *rk,
                                           rd_list_t *topics,
                                           rd_bool_t exclude_valid) {
        const struct rd_kafka_metadata_cache_entry *rkmce;
        int precnt = rd_list_cnt(topics);

        TAILQ_FOREACH(rkmce, &rk->rk_metadata_cache.rkmc_expiry, rkmce_link) {
                /* Ignore topics that have up to date metadata info */
                if (exclude_valid && RD_KAFKA_METADATA_CACHE_VALID(rkmce))
                        continue;

                if (rd_list_find(topics, rkmce->rkmce_mtopic.topic,
                                 rd_list_cmp_str))
                        continue;

                rd_list_add(topics, rd_strdup(rkmce->rkmce_mtopic.topic));
        }

        return rd_list_cnt(topics) - precnt;
}


/**
 * @brief Dump cache to \p fp
 *
 * @locks rd_kafka_*lock()
 */
void rd_kafka_metadata_cache_dump(FILE *fp, rd_kafka_t *rk) {
        const struct rd_kafka_metadata_cache *rkmc = &rk->rk_metadata_cache;
        const struct rd_kafka_metadata_cache_entry *rkmce;
        rd_ts_t now = rd_clock();

        fprintf(fp, "Metadata cache with %d entries:\n", rkmc->rkmc_cnt);
        TAILQ_FOREACH(rkmce, &rkmc->rkmc_expiry, rkmce_link) {
                fprintf(fp,
                        "  %s (inserted %dms ago, expires in %dms, "
                        "%d partition(s), %s)%s%s\n",
                        rkmce->rkmce_mtopic.topic,
                        (int)((now - rkmce->rkmce_ts_insert) / 1000),
                        (int)((rkmce->rkmce_ts_expires - now) / 1000),
                        rkmce->rkmce_mtopic.partition_cnt,
                        RD_KAFKA_METADATA_CACHE_VALID(rkmce) ? "valid" : "hint",
                        rkmce->rkmce_mtopic.err ? " error: " : "",
                        rkmce->rkmce_mtopic.err
                            ? rd_kafka_err2str(rkmce->rkmce_mtopic.err)
                            : "");
        }
}

/**@}*/


/**
 * @name Unit tests for metadata.cache.interest
 * @{
 */
#include "rdunittest.h"

/** @brief Apply one reply topic, as rd_kafka_parse_Metadata0() does. */
static void ut_interest_reply(rd_kafka_t *rk,
                              const char *topic,
                              int full_generation) {
        rd_kafka_metadata_topic_t mdt = {.topic = (char *)topic};
        rd_kafka_metadata_topic_internal_t mdti = RD_ZERO_INIT;
        rd_kafka_metadata_cache_topic_update_full(
            rk, &mdt, &mdti, rd_false, rd_false, rd_false, full_generation);
}

/** @brief Accept a full reply listing \p topics. */
static void ut_interest_full_reply(rd_kafka_t *rk,
                                   const char **topics,
                                   int topic_cnt) {
        int i, generation;
        rd_kafka_wrlock(rk);
        generation = rd_kafka_metadata_cache_full_generation_next(rk);
        for (i = 0; i < topic_cnt; i++)
                ut_interest_reply(rk, topics[i], generation);
        rd_kafka_metadata_cache_interest_sweep(rk);
        rd_kafka_wrunlock(rk);
}

static void ut_interest_partial_reply(rd_kafka_t *rk, const char *topic) {
        rd_kafka_wrlock(rk);
        ut_interest_reply(rk, topic, 0);
        rd_kafka_wrunlock(rk);
}

static rd_bool_t ut_interest_cached(rd_kafka_t *rk, const char *topic) {
        rd_bool_t cached;
        rd_kafka_rdlock(rk);
        cached = rd_kafka_metadata_cache_find(rk, topic, 1 /*valid*/) != NULL;
        rd_kafka_rdunlock(rk);
        return cached;
}

static int ut_interest_valid_cnt(rd_kafka_t *rk) {
        struct rd_kafka_metadata_cache_entry *rkmce;
        int cnt = 0;
        rd_kafka_rdlock(rk);
        TAILQ_FOREACH(rkmce, &rk->rk_metadata_cache.rkmc_expiry, rkmce_link) {
                if (RD_KAFKA_METADATA_CACHE_VALID(rkmce))
                        cnt++;
        }
        rd_kafka_rdunlock(rk);
        return cnt;
}

/** @returns every cache entry, valid or a hint. */
static int ut_interest_entry_cnt(rd_kafka_t *rk) {
        int cnt;
        rd_kafka_rdlock(rk);
        cnt = rk->rk_metadata_cache.rkmc_cnt;
        rd_kafka_rdunlock(rk);
        return cnt;
}

static rd_bool_t ut_interest_hinted(rd_kafka_t *rk, const char *topic) {
        const struct rd_kafka_metadata_cache_entry *rkmce;
        rd_bool_t hinted;
        rd_kafka_rdlock(rk);
        rkmce  = rd_kafka_metadata_cache_find(rk, topic, 0 /*any*/);
        hinted = rkmce && !RD_KAFKA_METADATA_CACHE_VALID(rkmce);
        rd_kafka_rdunlock(rk);
        return hinted;
}

static rd_kafka_t *ut_interest_client(rd_bool_t interest) {
        rd_kafka_conf_t *conf = rd_kafka_conf_new();
        char errstr[256];
        rd_kafka_t *rk;
        /* Ordinary expiry cannot remove an entry during the test: each
         * removal below is the release where the interest ended. */
        rd_kafka_conf_res_t res;
        res = rd_kafka_conf_set(conf, "metadata.max.age.ms", "3600000", errstr,
                                sizeof(errstr));
        if (res == RD_KAFKA_CONF_OK)
                res = rd_kafka_conf_set(conf, "metadata.cache.interest",
                                        interest ? "true" : "false", errstr,
                                        sizeof(errstr));
        if (res != RD_KAFKA_CONF_OK) {
                RD_UT_SAY("configuration: %s", errstr);
                rd_kafka_conf_destroy(conf);
                return NULL;
        }
        rk = rd_kafka_new(RD_KAFKA_PRODUCER, conf, errstr, sizeof(errstr));
        if (!rk)
                RD_UT_SAY("client: %s", errstr);
        return rk;
}

static int unittest_metadata_cache_interest_disabled(void) {
        rd_kafka_t *rk = ut_interest_client(rd_false);
        RD_UT_BEGIN();
        RD_UT_ASSERT(rk, "client");
        ut_interest_partial_reply(rk, "unrequested");
        RD_UT_ASSERT(ut_interest_cached(rk, "unrequested"),
                     "without the property every reply topic is cached");
        rd_kafka_wrlock(rk);
        RD_UT_ASSERT(rd_kafka_metadata_cache_full_generation_next(rk) == 0 &&
                         rk->rk_metadata_cache.rkmc_full_generation == 0,
                     "without the property a full reply starts a generation");
        rd_kafka_wrunlock(rk);
        rd_kafka_destroy(rk);
        RD_UT_PASS();
}

static int unittest_metadata_cache_interest_retention(void) {
        rd_kafka_t *rk = ut_interest_client(rd_true);
        rd_kafka_topic_t *rkt;
        rd_kafka_topic_partition_list_t *subscription, *lookup, *other;
        rd_kafka_topic_partition_list_t *lookup_hint, *lookup_hint2, *rx;
        rd_kafka_topic_partition_list_t *literal, *regex;
        const char *lit_full[] = {"lit-other"};
        rd_list_t hint_topics, hinted;
        const char *gen1[] = {"gen-a"};
        const char *gen2[] = {"gen-b"};
        const char *full1[] = {"rx-a", "rx-b", "unrelated-1"};
        const char *full2[] = {"rx-b", "unrelated-2"};
        int i;

        RD_UT_BEGIN();
        RD_UT_ASSERT(rk, "client");

        /* A reply topic without an interest is not cached. */
        ut_interest_partial_reply(rk, "unrequested");
        RD_UT_ASSERT(!ut_interest_cached(rk, "unrequested"),
                     "unrequested topic cached");

        /* A topic handle holds its topic. */
        rkt = rd_kafka_topic_new(rk, "handle", NULL);
        ut_interest_partial_reply(rk, "handle");
        RD_UT_ASSERT(ut_interest_cached(rk, "handle"),
                     "handle topic not cached");

        /* The subscription: literal names, and regex matches listed by the
         * latest accepted full reply. */
        subscription = rd_kafka_topic_partition_list_new(2);
        rd_kafka_topic_partition_list_add(subscription, "subscribed",
                                          RD_KAFKA_PARTITION_UA);
        rd_kafka_topic_partition_list_add(subscription, "^rx-.*",
                                          RD_KAFKA_PARTITION_UA);
        rd_kafka_metadata_cache_interest_subscription_set(rk, subscription);
        ut_interest_partial_reply(rk, "subscribed");
        RD_UT_ASSERT(ut_interest_cached(rk, "subscribed"),
                     "literal subscription topic not cached");
        ut_interest_partial_reply(rk, "rx-a");
        RD_UT_ASSERT(!ut_interest_cached(rk, "rx-a"),
                     "partial reply grew the regex snapshot");
        ut_interest_full_reply(rk, full1, RD_ARRAYSIZE(full1));
        RD_UT_ASSERT(ut_interest_cached(rk, "rx-a") &&
                         ut_interest_cached(rk, "rx-b"),
                     "full reply regex matches not cached");
        RD_UT_ASSERT(!ut_interest_cached(rk, "unrelated-1"),
                     "full reply cached an unrelated topic");
        ut_interest_partial_reply(rk, "rx-a");
        RD_UT_ASSERT(ut_interest_cached(rk, "rx-a"),
                     "partial reply dropped a snapshot topic");

        /* A full reply that no longer lists a regex match releases it. */
        ut_interest_full_reply(rk, full2, RD_ARRAYSIZE(full2));
        RD_UT_ASSERT(!ut_interest_cached(rk, "rx-a"),
                     "replaced regex snapshot kept rx-a");
        RD_UT_ASSERT(ut_interest_cached(rk, "rx-b"), "relisted rx-b released");
        ut_interest_partial_reply(rk, "rx-c");
        RD_UT_ASSERT(!ut_interest_cached(rk, "rx-c"),
                     "partial reply outside the snapshot retained");

        /* A lookup holds its topics until it ends, also when they arrive in
         * separate replies, and its interests are counted. */
        lookup = rd_kafka_topic_partition_list_new(2);
        rd_kafka_topic_partition_list_add(lookup, "lookup-1", 0);
        rd_kafka_topic_partition_list_add(lookup, "lookup-2", 0);
        other = rd_kafka_topic_partition_list_new(1);
        rd_kafka_topic_partition_list_add(other, "lookup-1", 1);
        rd_kafka_metadata_cache_interest_lookup_add(rk, lookup);
        rd_kafka_metadata_cache_interest_lookup_add(rk, other);
        ut_interest_partial_reply(rk, "lookup-1");
        ut_interest_partial_reply(rk, "lookup-2");
        RD_UT_ASSERT(ut_interest_cached(rk, "lookup-1") &&
                         ut_interest_cached(rk, "lookup-2"),
                     "lookup topics in separate replies not both kept");
        rd_kafka_metadata_cache_interest_lookup_remove(rk, lookup);
        RD_UT_ASSERT(!ut_interest_cached(rk, "lookup-2"),
                     "completed lookup kept its topic");
        RD_UT_ASSERT(ut_interest_cached(rk, "lookup-1"),
                     "a running lookup lost its topic");
        rd_kafka_metadata_cache_interest_lookup_remove(rk, other);
        RD_UT_ASSERT(!ut_interest_cached(rk, "lookup-1"),
                     "last lookup kept its topic");

        /* Unsubscribing releases the subscription's entries. */
        rd_kafka_metadata_cache_interest_subscription_set(rk, NULL);
        RD_UT_ASSERT(!ut_interest_cached(rk, "subscribed") &&
                         !ut_interest_cached(rk, "rx-b"),
                     "unsubscribe kept subscription topics");
        RD_UT_ASSERT(ut_interest_cached(rk, "handle"),
                     "unsubscribe released a handle topic");

        /* Disjoint full refreshes and completed lookups never leave more
         * entries than live interests (the handle), while a lookup started
         * between them completes with its topic cached. */
        for (i = 0; i < 16; i++) {
                char names[3][32];
                const char *full[3];
                rd_kafka_topic_partition_list_t *running =
                    rd_kafka_topic_partition_list_new(1);
                int j;
                for (j = 0; j < 3; j++) {
                        rd_snprintf(names[j], sizeof(names[j]), "round-%d-%d",
                                    i, j);
                        full[j] = names[j];
                }
                rd_kafka_topic_partition_list_add(running, names[0], 0);
                rd_kafka_metadata_cache_interest_lookup_add(rk, running);
                ut_interest_full_reply(rk, full, 3);
                RD_UT_ASSERT(ut_interest_cached(rk, names[0]),
                             "running lookup topic missing");
                RD_UT_ASSERT(ut_interest_valid_cnt(rk) == 2,
                             "round %d: %d entries for 2 interests", i,
                             ut_interest_valid_cnt(rk));
                rd_kafka_metadata_cache_interest_lookup_remove(rk, running);
                RD_UT_ASSERT(ut_interest_valid_cnt(rk) == 1,
                             "round %d: %d entries for 1 interest", i,
                             ut_interest_valid_cnt(rk));
                rd_kafka_topic_partition_list_destroy(running);
        }

        /* A topic without an interest gets no hint but is still queried. */
        rd_list_init(&hint_topics, 1, NULL);
        rd_list_add(&hint_topics, (void *)"hinted");
        rd_list_init(&hinted, 1, rd_free);
        rd_kafka_wrlock(rk);
        RD_UT_ASSERT(rd_kafka_metadata_cache_hint(
                         rk, &hint_topics, &hinted,
                         RD_KAFKA_RESP_ERR__WAIT_CACHE) == 0,
                     "ownerless hint inserted");
        rd_kafka_wrunlock(rk);
        RD_UT_ASSERT(rd_list_cnt(&hinted) == 1 &&
                         !ut_interest_hinted(rk, "hinted"),
                     "ownerless topic not queried, or hinted");

        /* With an interest, hints coalesce, and the reply is kept until the
         * interest ends. */
        lookup_hint = rd_kafka_topic_partition_list_new(1);
        rd_kafka_topic_partition_list_add(lookup_hint, "hinted", 0);
        rd_kafka_metadata_cache_interest_lookup_add(rk, lookup_hint);
        rd_kafka_wrlock(rk);
        RD_UT_ASSERT(rd_kafka_metadata_cache_hint(
                         rk, &hint_topics, &hinted,
                         RD_KAFKA_RESP_ERR__WAIT_CACHE) == 1,
                     "first hint not inserted");
        RD_UT_ASSERT(rd_kafka_metadata_cache_hint(
                         rk, &hint_topics, &hinted,
                         RD_KAFKA_RESP_ERR__WAIT_CACHE) == 0 &&
                         rd_list_cnt(&hinted) == 2,
                     "hint not coalesced");
        rd_kafka_wrunlock(rk);
        RD_UT_ASSERT(ut_interest_hinted(rk, "hinted"), "hint missing");
        rd_kafka_metadata_cache_interest_lookup_remove(rk, lookup_hint);
        RD_UT_ASSERT(!ut_interest_hinted(rk, "hinted"),
                     "hint outlived its last interest");
        rd_list_destroy(&hinted);
        rd_list_destroy(&hint_topics);

        /* Subscription turnover while every reply is held: only the current
         * subscription's hint and the running lookup's hint remain, beside
         * the handle's entry, and the lookup still completes. */
        lookup_hint2 = rd_kafka_topic_partition_list_new(1);
        rd_kafka_topic_partition_list_add(lookup_hint2, "held-lookup", 0);
        rd_kafka_metadata_cache_interest_lookup_add(rk, lookup_hint2);
        rd_kafka_metadata_cache_hint_rktparlist(rk, lookup_hint2, NULL);
        for (i = 0; i < 16; i++) {
                char name[32];
                rd_kafka_topic_partition_list_t *turn =
                    rd_kafka_topic_partition_list_new(1);
                rd_list_t names;
                rd_snprintf(name, sizeof(name), "turn-%d", i);
                rd_kafka_topic_partition_list_add(turn, name,
                                                  RD_KAFKA_PARTITION_UA);
                rd_kafka_metadata_cache_interest_subscription_set(rk, turn);
                /* As rd_kafka_cgrp_metadata_refresh() hints, and as its
                 * no-broker path hints _NOENT. */
                rd_kafka_metadata_cache_hint_rktparlist(rk, turn, NULL);
                rd_list_init(&names, 1, NULL);
                rd_list_add(&names, name);
                rd_kafka_wrlock(rk);
                rd_kafka_metadata_cache_hint(rk, &names, NULL,
                                             RD_KAFKA_RESP_ERR__NOENT);
                rd_kafka_wrunlock(rk);
                rd_list_destroy(&names);
                RD_UT_ASSERT(ut_interest_hinted(rk, name),
                             "turn %d: current subscription not hinted", i);
                RD_UT_ASSERT(ut_interest_entry_cnt(rk) == 3,
                             "turn %d: %d entries for 3 interests", i,
                             ut_interest_entry_cnt(rk));
                rd_kafka_topic_partition_list_destroy(turn);
        }
        ut_interest_partial_reply(rk, "held-lookup");
        RD_UT_ASSERT(ut_interest_cached(rk, "held-lookup"),
                     "running lookup reply not cached");
        rd_kafka_metadata_cache_interest_lookup_remove(rk, lookup_hint2);
        rd_kafka_metadata_cache_interest_subscription_set(rk, NULL);
        RD_UT_ASSERT(ut_interest_entry_cnt(rk) == 1,
                     "%d entries for the handle alone",
                     ut_interest_entry_cnt(rk));

        /* A hint carries no full-reply generation. Replacing its literal
         * subscription with a regex that matches it, when the latest full
         * reply did not list it, leaves it without an interest. */
        literal = rd_kafka_topic_partition_list_new(1);
        rd_kafka_topic_partition_list_add(literal, "lit-x",
                                          RD_KAFKA_PARTITION_UA);
        rd_kafka_metadata_cache_interest_subscription_set(rk, literal);
        ut_interest_full_reply(rk, lit_full, RD_ARRAYSIZE(lit_full));
        rd_kafka_metadata_cache_hint_rktparlist(rk, literal, NULL);
        rd_kafka_rdlock(rk);
        {
                const struct rd_kafka_metadata_cache_entry *hint =
                    rd_kafka_metadata_cache_find(rk, "lit-x", 0 /*any*/);
                RD_UT_ASSERT(hint && !RD_KAFKA_METADATA_CACHE_VALID(hint) &&
                                 hint->rkmce_full_generation == 0,
                             "literal hint missing or stamped");
        }
        rd_kafka_rdunlock(rk);
        regex = rd_kafka_topic_partition_list_new(1);
        rd_kafka_topic_partition_list_add(regex, "^lit-.*",
                                          RD_KAFKA_PARTITION_UA);
        rd_kafka_metadata_cache_interest_subscription_set(rk, regex);
        RD_UT_ASSERT(!ut_interest_hinted(rk, "lit-x"),
                     "regex kept a hint the latest full reply did not list");
        rd_kafka_metadata_cache_interest_subscription_set(rk, NULL);
        rd_kafka_topic_partition_list_destroy(regex);
        rd_kafka_topic_partition_list_destroy(literal);

        /* Generation rollover keeps 0 reserved and makes no earlier snapshot
         * current. */
        rx = rd_kafka_topic_partition_list_new(1);
        rd_kafka_topic_partition_list_add(rx, "^gen-.*", RD_KAFKA_PARTITION_UA);
        rd_kafka_metadata_cache_interest_subscription_set(rk, rx);
        rd_kafka_wrlock(rk);
        rk->rk_metadata_cache.rkmc_full_generation = INT_MAX - 1;
        rd_kafka_wrunlock(rk);
        ut_interest_full_reply(rk, gen1, RD_ARRAYSIZE(gen1));
        RD_UT_ASSERT(ut_interest_cached(rk, "gen-a") &&
                         rk->rk_metadata_cache.rkmc_full_generation == INT_MAX,
                     "generation INT_MAX snapshot");
        ut_interest_full_reply(rk, gen2, RD_ARRAYSIZE(gen2));
        RD_UT_ASSERT(rk->rk_metadata_cache.rkmc_full_generation == 1,
                     "rollover did not restart at 1");
        RD_UT_ASSERT(!ut_interest_cached(rk, "gen-a") &&
                         ut_interest_cached(rk, "gen-b"),
                     "rollover kept the earlier snapshot");
        rd_kafka_metadata_cache_interest_subscription_set(rk, NULL);
        rd_kafka_topic_partition_list_destroy(rx);
        rd_kafka_topic_partition_list_destroy(lookup_hint2);
        rd_kafka_topic_partition_list_destroy(lookup_hint);

        rd_kafka_topic_partition_list_destroy(other);
        rd_kafka_topic_partition_list_destroy(lookup);
        rd_kafka_topic_partition_list_destroy(subscription);
        rd_kafka_topic_destroy(rkt);
        rd_kafka_destroy(rk);
        RD_UT_PASS();
}

static void ut_interest_id_reply(rd_kafka_t *rk,
                                 const char *topic,
                                 rd_kafka_Uuid_t id) {
        rd_kafka_metadata_topic_t mdt = {.topic = (char *)topic};
        rd_kafka_metadata_topic_internal_t mdti = RD_ZERO_INIT;
        mdti.topic_id = id;
        rd_kafka_wrlock(rk);
        rd_kafka_metadata_cache_topic_update_full(
            rk, &mdt, &mdti, rd_false, rd_false, rd_false, 0);
        rd_kafka_wrunlock(rk);
}

static int unittest_assignment_interest(void) {
        rd_kafka_t *rk = ut_interest_client(rd_true);
        rd_kafka_Uuid_t a = rd_kafka_Uuid_random();
        rd_kafka_Uuid_t b = rd_kafka_Uuid_random();
        rd_kafka_Uuid_t c = rd_kafka_Uuid_random();
        rd_kafka_topic_partition_list_t *first =
            rd_kafka_topic_partition_list_new(3);
        rd_kafka_topic_partition_list_t *next =
            rd_kafka_topic_partition_list_new(2);
        rd_kafka_topic_t *handle;
        rd_bool_t replaced;

        RD_UT_ASSERT(rk, "client");
        rd_kafka_topic_partition_list_add_with_topic_id(first, a, 0);
        rd_kafka_topic_partition_list_add_with_topic_id(first, a, 1);
        rd_kafka_topic_partition_list_add_with_topic_id(first, b, 0);
        rd_kafka_topic_partition_list_add_with_topic_id(next, b, 0);
        rd_kafka_topic_partition_list_add_with_topic_id(next, c, 0);
        rd_kafka_metadata_cache_interest_assignment_set(rk, first);
        ut_interest_id_reply(rk, NULL, a);
        RD_UT_ASSERT(!ut_interest_valid_cnt(rk), "unknown ID has no name");
        ut_interest_id_reply(rk, "a", a);
        ut_interest_id_reply(rk, "b", b);
        ut_interest_id_reply(rk, "unrelated", c);
        RD_UT_ASSERT(ut_interest_valid_cnt(rk) == 2,
                     "pending IDs alone must retain a and b");
        rd_kafka_metadata_cache_interest_assignment_set(rk, next);
        RD_UT_ASSERT(!ut_interest_cached(rk, "a") &&
                         ut_interest_cached(rk, "b"),
                     "replace without losing shared topic");
        /* Same name, new ID. The old response can arrive last. */
        ut_interest_id_reply(rk, "a", c);
        ut_interest_id_reply(rk, "a", a);
        rd_kafka_rdlock(rk);
        replaced = rd_kafka_metadata_cache_find_by_id(rk, c, 1) &&
                   !rd_kafka_metadata_cache_find_by_id(rk, a, 1);
        rd_kafka_rdunlock(rk);
        RD_UT_ASSERT(replaced, "late old ID displaced replacement");
        handle = rd_kafka_topic_new(rk, "b", NULL);
        RD_UT_ASSERT(handle, "topic");
        rd_kafka_metadata_cache_interest_assignment_set(rk, NULL);
        RD_UT_ASSERT(ut_interest_cached(rk, "b") &&
                         !ut_interest_cached(rk, "a"),
                     "handle takes over and abandoned ID is released");
        rd_kafka_topic_destroy(handle);
        ut_interest_id_reply(rk, "a", c);
        RD_UT_ASSERT(!ut_interest_cached(rk, "a"), "late reply after loss");
        rd_kafka_destroy(rk);

        rk = ut_interest_client(rd_false);
        RD_UT_ASSERT(rk, "ordinary client");
        rd_kafka_metadata_cache_interest_assignment_set(rk, first);
        ut_interest_id_reply(rk, "unrelated", c);
        rd_kafka_metadata_cache_interest_assignment_set(rk, NULL);
        RD_UT_ASSERT(ut_interest_cached(rk, "unrelated"),
                     "disabled policy changed the upstream cache");
        rd_kafka_topic_partition_list_destroy(first);
        rd_kafka_topic_partition_list_destroy(next);
        rd_kafka_destroy(rk);
        RD_UT_PASS();
}

static int unittest_sparse_leader_update(void) {
        rd_kafka_t *rk = ut_interest_client(rd_false);
        rd_kafka_metadata_partition_t rows[] = {
            {.id = 1, .leader = 1}, {.id = 2, .leader = 2},
            {.id = 99, .leader = 3}};
        rd_kafka_metadata_partition_internal_t epochs[] = {
            {.id = 1, .leader_epoch = 7}, {.id = 2, .leader_epoch = 8},
            {.id = 99, .leader_epoch = 9}};
        rd_kafka_metadata_topic_t topic = {
            .topic = "sparse", .partition_cnt = 3, .partitions = rows};
        rd_kafka_metadata_topic_internal_t internal = {.partitions = epochs};
        rd_kafka_metadata_broker_t broker = {
            .id = 4, .host = "127.0.0.1", .port = 1};
        rd_kafka_metadata_internal_t update = RD_ZERO_INIT;
        struct rd_kafka_metadata_cache_entry *entry;
        rd_bool_t correct;

        RD_UT_BEGIN();
        RD_UT_ASSERT(rk, "client");
        rd_kafka_wrlock(rk);
        rd_kafka_metadata_cache_topic_update(rk, &topic, &internal, rd_false,
                                             rd_false, rd_false);
        rd_kafka_wrunlock(rk);

        /* Change 1 and 99, plus a missing id whose index is in bounds. */
        rows[0].leader = rows[1].leader = rows[2].leader = 4;
        rows[1].id = epochs[1].id = 0;
        epochs[0].leader_epoch = 10;
        epochs[1].leader_epoch = 11;
        epochs[2].leader_epoch = 12;
        update.metadata.broker_cnt = 1;
        update.metadata.brokers    = &broker;
        update.metadata.topic_cnt  = 1;
        update.metadata.topics     = &topic;
        update.topics              = &internal;
        rd_kafka_metadata_update_op(rk, &update);

        rd_kafka_rdlock(rk);
        entry = rd_kafka_metadata_cache_find(rk, topic.topic, 1);
        correct = entry &&
            entry->rkmce_mtopic.partitions[0].leader == 4 &&
            entry->rkmce_mtopic.partitions[1].leader == 2 &&
            entry->rkmce_mtopic.partitions[2].leader == 4 &&
            entry->rkmce_metadata_internal_topic.partitions[0].leader_epoch == 10 &&
            entry->rkmce_metadata_internal_topic.partitions[1].leader_epoch == 8 &&
            entry->rkmce_metadata_internal_topic.partitions[2].leader_epoch == 12;
        rd_kafka_rdunlock(rk);
        rd_kafka_destroy(rk);
        RD_UT_ASSERT(correct, "leader changes must use the partition id");
        RD_UT_PASS();
}

/* A second incomplete Metadata response changes the set of ids.
 * Comparing epochs by position would cache [2,1,2] instead of [2,3,4]. */
static int unittest_sparse_metadata_refresh(void) {
        rd_kafka_t *rk = ut_interest_client(rd_false);
        rd_kafka_metadata_partition_t rows[] = {
            {.id = 0, .leader = 1}, {.id = 1, .leader = 1},
            {.id = 2, .leader = 2}};
        rd_kafka_metadata_partition_internal_t epochs[] = {
            {.id = 0, .leader_epoch = 1}, {.id = 1, .leader_epoch = 10},
            {.id = 2, .leader_epoch = 10}};
        rd_kafka_metadata_topic_t topic = {
            .topic = "refresh", .partition_cnt = 3, .partitions = rows};
        rd_kafka_metadata_topic_internal_t internal = {.partitions = epochs};
        rd_kafka_metadata_broker_t broker = {
            .id = 4, .host = "127.0.0.1", .port = 1};
        rd_kafka_metadata_internal_t update = RD_ZERO_INIT;
        const rd_kafka_metadata_topic_t *cached;
        const rd_kafka_metadata_partition_t *row;
        const rd_kafka_metadata_partition_internal_t *epoch;
        const int leaders[] = {2, 4, 3};
        const int expected_epochs[] = {10, 2, 1};
        char *racks[] = {"retained"};
        rd_bool_t correct = rd_true;
        int duplicate_changed;
        int i;

        RD_UT_BEGIN();
        RD_UT_ASSERT(rk, "client");
        internal.topic_id = rd_kafka_Uuid_random();
        rows[2].replica_cnt = 1;
        epochs[2].racks = racks;
        epochs[2].racks_cnt = 1;
        rd_kafka_wrlock(rk);
        rd_kafka_metadata_cache_topic_update(rk, &topic, &internal, rd_false,
                                             rd_true, rd_true);
        for (i = 0; i < 3; i++) {
                rows[i].id = epochs[i].id = i + 2;
                rows[i].leader            = 3;
                rows[i].replica_cnt       = 0;
                epochs[i].racks           = NULL;
                epochs[i].racks_cnt       = 0;
                epochs[i].leader_epoch    = i == 0 ? 9 : 1;
        }
        rd_kafka_metadata_cache_topic_update(rk, &topic, &internal, rd_false,
                                             rd_true, rd_true);
        /* A duplicate in a later reply cannot replace this snapshot. */
        rows[2].id = epochs[2].id = 3;
        duplicate_changed = rd_kafka_metadata_cache_topic_update(
            rk, &topic, &internal, rd_false, rd_true, rd_true);
        rd_kafka_wrunlock(rk);

        /* Stale change for 2, fresh change for 3, no change for 4. */
        topic.partition_cnt = 2;
        rows[0].leader = rows[1].leader = 4;
        epochs[1].leader_epoch = 2;
        update.metadata.broker_cnt = 1;
        update.metadata.brokers    = &broker;
        update.metadata.topic_cnt  = 1;
        update.metadata.topics     = &topic;
        update.topics              = &internal;
        rd_kafka_metadata_update_op(rk, &update);

        rd_kafka_rdlock(rk);
        for (i = 0; i < 3; i++) {
                int id = i + 2;
                correct = correct &&
                    rd_kafka_metadata_cache_topic_partition_get(
                        rk, &cached, &row, &epoch, topic.topic, id, 1) == 1 &&
                    cached->partition_cnt == 3 &&
                    row == &cached->partitions[i] && row->id == id &&
                    epoch->id == id &&
                    row->leader == leaders[i] &&
                    epoch->leader_epoch == expected_epochs[i] &&
                    (i == 0 ? epoch->racks_cnt == 1 &&
                                  !strcmp(epoch->racks[0], "retained")
                            : epoch->racks_cnt == 0);
        }
        rd_kafka_rdunlock(rk);
        rd_kafka_destroy(rk);
        RD_UT_ASSERT(correct, "refresh must compare epochs only for equal ids");
        RD_UT_ASSERT(!duplicate_changed, "duplicate IDs replaced the cache");
        RD_UT_PASS();
}

int unittest_metadata_cache(void) {
        int fails = 0;
        fails += unittest_sparse_leader_update();
        fails += unittest_sparse_metadata_refresh();
        fails += unittest_assignment_interest();
        fails += unittest_metadata_cache_interest_disabled();
        fails += unittest_metadata_cache_interest_retention();
        return fails;
}

/**@}*/
