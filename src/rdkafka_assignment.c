/*
 * librdkafka - The Apache Kafka C/C++ library
 *
 * Copyright (c) 2020-2022, Magnus Edenhill
 *               2023 Confluent Inc.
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
 * @name Consumer assignment state.
 *
 * Responsible for managing the state of assigned partitions.
 *
 *
 ******************************************************************************
 * rd_kafka_assignment_serve()
 * ---------------------------
 *
 * It is important to call rd_kafka_assignment_serve() after each change
 * to the assignment through assignment_add, assignment_subtract or
 * assignment_clear as those functions only modify the assignment but does
 * not take any action to transition partitions to or from the assignment
 * states.
 *
 * The reason assignment_serve() is not automatically called from these
 * functions is for the caller to be able to set the current state before
 * the side-effects of serve() kick in, such as the call to
 * rd_kafka_cgrp_assignment_done() that in turn will set the cgrp state.
 *
 *
 *
 ******************************************************************************
 * Querying for committed offsets (.queried list)
 * ----------------------------------------------
 *
 * We only allow one outstanding query (fetch committed offset), this avoids
 * complex handling of partitions that are assigned, unassigned and reassigned
 * all within the window of a OffsetFetch request.
 * Consider the following case:
 *
 *  1. tp1 and tp2 are incrementally assigned.
 *  2. An OffsetFetchRequest is sent for tp1 and tp2
 *  3. tp2 is incremental unassigned.
 *  4. Broker sends OffsetFetchResponse with offsets tp1=10, tp2=20.
 *  4. Some other consumer commits offsets 30 for tp2.
 *  5. tp2 is incrementally assigned again.
 *  6. The OffsetFetchResponse is received.
 *
 * Without extra handling the consumer would start fetching tp1 at offset 10
 * (which is correct) and tp2 at offset 20 (which is incorrect, the last
 *  committed offset is now 30).
 *
 * To alleviate this situation we remove unassigned partitions from the
 * .queried list, and in the OffsetFetch response handler we only use offsets
 * for partitions that are on the .queried list.
 *
 * To make sure the tp1 offset is used and not re-queried we only allow
 * one outstanding OffsetFetch request at the time, meaning that at step 5
 * a new OffsetFetch request will not be sent and tp2 will remain in the
 * .pending list until the outstanding OffsetFetch response is received in
 * step 6. At this point tp2 will transition to .queried and a new
 * OffsetFetch request will be sent.
 *
 * This explanation is more verbose than the code involved.
 *
 ******************************************************************************
 *
 *
 * @remark Try to keep any cgrp state out of this file.
 *
 * FIXME: There are some pretty obvious optimizations that needs to be done here
 *        with regards to partition_list_t lookups. But we can do that when
 *        we know the current implementation works correctly.
 */

#include "rdkafka_int.h"
#include "rdkafka_cgrp.h"
#include "rdkafka_offset.h"
#include "rdkafka_request.h"
#include "rdunittest.h"


static void rd_kafka_assignment_dump(rd_kafka_t *rk) {
        rd_kafka_dbg(rk, CGRP, "DUMP",
                     "Assignment dump (started_cnt=%d, wait_stop_cnt=%d)",
                     rk->rk_consumer.assignment.started_cnt,
                     rk->rk_consumer.assignment.wait_stop_cnt);

        rd_kafka_topic_partition_list_log(rk, "DUMP_ALL", RD_KAFKA_DBG_CGRP,
                                          rk->rk_consumer.assignment.all);

        rd_kafka_topic_partition_list_log(rk, "DUMP_PND", RD_KAFKA_DBG_CGRP,
                                          rk->rk_consumer.assignment.pending);

        rd_kafka_topic_partition_list_log(rk, "DUMP_QRY", RD_KAFKA_DBG_CGRP,
                                          rk->rk_consumer.assignment.queried);

        rd_kafka_topic_partition_list_log(rk, "DUMP_REM", RD_KAFKA_DBG_CGRP,
                                          rk->rk_consumer.assignment.removed);
}

/**
 * @brief The assignment's outstanding OffsetFetch query: the assignment
 *        version and the keys it asked for.
 */
typedef struct rd_kafka_assignment_query_s {
        int64_t version;
        rd_kafka_topic_partition_list_t *keys;
} rd_kafka_assignment_query_t;

static void rd_kafka_assignment_query_destroy(rd_kafka_assignment_query_t *q) {
        rd_kafka_topic_partition_list_destroy(q->keys);
        rd_free(q);
}


/**
 * @brief Put an eligible key back on the pending list for a fresh Stored
 *        lookup.
 */
static void rd_kafka_assignment_requery(rd_kafka_t *rk,
                                        const rd_kafka_topic_partition_t *key,
                                        const char *reason) {
        rd_kafka_topic_partition_t *copy;

        rd_kafka_dbg(rk, CGRP, "OFFSETFETCH",
                     "Adding %s [%" PRId32
                     "] back to pending list for a new committed offset "
                     "lookup: %s",
                     key->topic, key->partition, reason);
        copy = rd_kafka_topic_partition_list_add_copy(
            rk->rk_consumer.assignment.pending, key);
        copy->offset = RD_KAFKA_OFFSET_STORED;
        copy->opaque = NULL;
}


/**
 * @brief Refuse the committed offset lookup of an eligible key: it stays
 *        assigned and unstarted.
 */
static void rd_kafka_assignment_refuse(rd_kafka_t *rk,
                                       const rd_kafka_topic_partition_t *key,
                                       rd_kafka_toppar_t *rktp,
                                       rd_kafka_resp_err_t err,
                                       const char *what) {
        rd_kafka_consumer_err(
            rk->rk_consumer.q, RD_KAFKA_NODEID_UA, err, 0, key->topic, rktp,
            RD_KAFKA_OFFSET_INVALID,
            "Failed to fetch committed offset for "
            "group \"%s\" topic %s [%" PRId32 "]: %s%s",
            rk->rk_group_id->str, key->topic, key->partition, what,
            rd_kafka_err2str(err));
}


/**
 * @brief Reply handler for OffsetFetch queries from the assignment code.
 *
 * At final completion every key of the query that is still eligible (in
 * .queried, with an unchanged applied op version) is settled from the
 * rows the reply actually decoded: a checked start, a new Stored lookup
 * (stale member epoch, or an unstable commit the changed assignment cannot
 * retry), or a refusal with the actual error. A key the reply omitted
 * never starts from a copied default. Then the query slot is released and
 * the assignment served.
 *
 * @param opaque Is the rd_kafka_assignment_query_t of the request.
 *
 * @locality rdkafka main thread
 */
static void rd_kafka_assignment_handle_OffsetFetch(rd_kafka_t *rk,
                                                   rd_kafka_broker_t *rkb,
                                                   rd_kafka_resp_err_t err,
                                                   rd_kafka_buf_t *reply,
                                                   rd_kafka_buf_t *request,
                                                   void *opaque) {
        rd_kafka_topic_partition_list_t *offsets = NULL;
        rd_kafka_assignment_query_t *query       = opaque;
        rd_kafka_topic_partition_t *key;
        /* Only allow retries if there's been no change to the assignment,
         * otherwise rely on assignment state machine to retry. */
        rd_bool_t allow_retry =
            query->version == rk->rk_consumer.assignment.version;
        rd_bool_t stale_epoch = rd_false;
        int eligible_cnt      = 0;

        if (err == RD_KAFKA_RESP_ERR__DESTROY) {
                /* Termination: free the query, serve nothing. */
                rk->rk_consumer.assignment.query_live = rd_false;
                rd_kafka_assignment_query_destroy(query);
                return;
        }

        /* Decode without writing the partitions' committed positions:
         * only an eligible successful row is applied below. */
        err = rd_kafka_handle_OffsetFetch(
            rk, rkb, err, reply, request, &offsets,
            rd_false /* Don't update toppars */, rd_true /* Add parts */,
            allow_retry);
        if (err == RD_KAFKA_RESP_ERR__IN_PROGRESS) {
                if (offsets)
                        rd_kafka_topic_partition_list_destroy(offsets);
                return; /* retrying, the query stays outstanding */
        }

        RD_KAFKA_TPLIST_FOREACH(key, query->keys) {
                rd_kafka_topic_partition_t *eligible =
                    rd_kafka_topic_partition_list_find(
                        rk->rk_consumer.assignment.queried, key->topic,
                        key->partition);
                rd_kafka_topic_partition_t *row;
                rd_kafka_toppar_t *rktp;
                rd_bool_t current;
                rd_kafka_resp_err_t row_err;

                if (!eligible) {
                        rd_kafka_dbg(rk, CGRP, "OFFSETFETCH",
                                     "Ignoring OffsetFetch "
                                     "response for %s [%" PRId32
                                     "] which is no "
                                     "longer in the queried list "
                                     "(possibly unassigned?)",
                                     key->topic, key->partition);
                        continue;
                }

                eligible_cnt++;
                /* May be NULL, borrow ref. */
                rktp = rd_kafka_topic_partition_toppar(rk, eligible);
                current = rd_true;
                if (rktp) {
                        rd_kafka_toppar_lock(rktp);
                        current = rktp->rktp_op_version ==
                                  (int32_t)(intptr_t)eligible->opaque;
                        rd_kafka_toppar_unlock(rktp);
                }
                row = offsets ? rd_kafka_topic_partition_list_find(
                                    offsets, key->topic, key->partition)
                              : NULL;
                row_err = row ? row->err : RD_KAFKA_RESP_ERR_NO_ERROR;

                rd_kafka_topic_partition_list_del(
                    rk->rk_consumer.assignment.queried, key->topic,
                    key->partition);

                if (!current) {
                        rd_kafka_assignment_requery(
                            rk, key, "partition control changed");

                } else if (err == RD_KAFKA_RESP_ERR_STALE_MEMBER_EPOCH ||
                           row_err == RD_KAFKA_RESP_ERR_STALE_MEMBER_EPOCH) {
                        rd_kafka_assignment_requery(rk, key,
                                                    "stale member epoch");
                        stale_epoch = rd_true;

                } else if (err == RD_KAFKA_RESP_ERR_UNSTABLE_OFFSET_COMMIT ||
                           row_err ==
                               RD_KAFKA_RESP_ERR_UNSTABLE_OFFSET_COMMIT) {
                        /* An unchanged assignment retried the request in
                         * the buffer: its retries are exhausted. A changed
                         * assignment looks the key up again. */
                        if (!allow_retry)
                                rd_kafka_assignment_requery(
                                    rk, key,
                                    "on-going transaction is blocking offset "
                                    "retrieval");
                        else
                                rd_kafka_assignment_refuse(
                                    rk, key, rktp,
                                    RD_KAFKA_RESP_ERR_UNSTABLE_OFFSET_COMMIT,
                                    "");

                } else if (err) {
                        /* Refused by the request-level error reported
                         * below. */

                } else if (!row) {
                        rd_kafka_assignment_refuse(
                            rk, key, rktp, RD_KAFKA_RESP_ERR__BAD_MSG,
                            "partition missing from the reply: ");

                } else if (row_err) {
                        rd_kafka_assignment_refuse(rk, key, rktp, row_err, "");

                } else {
                        /* A checked start: the committed offset, or
                         * INVALID for no commit, which the partition
                         * fetcher resolves with auto.offset.reset. */
                        if (rktp) {
                                rd_kafka_toppar_lock(rktp);
                                rktp->rktp_committed_pos =
                                    rd_kafka_topic_partition_get_fetch_pos(row);
                                rd_kafka_toppar_unlock(rktp);
                        }
                        rd_kafka_dbg(rk, CGRP, "OFFSETFETCH",
                                     "Adding %s [%" PRId32
                                     "] back to pending "
                                     "list with offset %s",
                                     row->topic, row->partition,
                                     rd_kafka_offset2str(row->offset));
                        rd_kafka_topic_partition_list_add_copy(
                            rk->rk_consumer.assignment.pending, row)
                            ->opaque = NULL;
                }
        }

        if (err) {
                switch (err) {
                case RD_KAFKA_RESP_ERR_STALE_MEMBER_EPOCH:
                        break;
                case RD_KAFKA_RESP_ERR_UNSTABLE_OFFSET_COMMIT:
                        break;
                case RD_KAFKA_RESP_ERR_UNKNOWN_MEMBER_ID:
                        rd_kafka_cgrp_consumer_expedite_next_heartbeat(
                            rk->rk_cgrp, "OffsetFetch error: Unknown member");
                        /* FALLTHRU */
                default:
                        rd_kafka_dbg(rk, CGRP, "OFFSET",
                                     "Offset fetch error for %d eligible "
                                     "partition(s): %s",
                                     eligible_cnt, rd_kafka_err2str(err));
                        /* A reply none of whose keys is still eligible
                         * cannot refuse the current assignment. */
                        if (eligible_cnt > 0)
                                rd_kafka_consumer_err(
                                    rk->rk_consumer.q,
                                    rd_kafka_broker_id(rkb), err, 0, NULL,
                                    NULL, RD_KAFKA_OFFSET_INVALID,
                                    "Failed to fetch committed offsets for "
                                    "%d partition(s) in group \"%s\": %s",
                                    eligible_cnt, rk->rk_group_id->str,
                                    rd_kafka_err2str(err));
                }
        }

        if (stale_epoch) {
                /* Serve the requeued keys only after a successful
                 * ConsumerGroupHeartbeat: the Stored submitter waits for
                 * this gate, which the heartbeat clears before serving. */
                rk->rk_cgrp->rkcg_consumer_flags |=
                    RD_KAFKA_CGRP_CONSUMER_F_SERVE_PENDING;
                rd_kafka_cgrp_consumer_expedite_next_heartbeat(
                    rk->rk_cgrp, "OffsetFetch error: Stale member epoch");
        }

        if (offsets)
                rd_kafka_topic_partition_list_destroy(offsets);
        rd_kafka_assignment_query_destroy(query);

        /* Release the query slot, then serve pending work. */
        rk->rk_consumer.assignment.query_live = rd_false;
        rd_kafka_assignment_serve(rk);
}


/**
 * @brief Request a started partition stop and mark it as awaiting a stop reply.
 *
 * rktp_started is cleared only when the stop reply is served, so a second
 * removal pass may see rktp_started while the first stop is still outstanding.
 * Keep the outstanding-stop state on the assignment thread instead of peeking
 * at the broker thread's fetch state.
 */
static void rd_kafka_assignment_request_stop(rd_kafka_assignment_t *assignment,
                                             rd_kafka_toppar_t *rktp,
                                             rd_kafka_q_t *stop_replyq) {
        if (!rktp->rktp_started || rktp->rktp_wait_stop)
                return;

        rd_assert(assignment->started_cnt > 0);
        rd_kafka_toppar_lock(rktp);
        rktp->rktp_wait_stop = rd_true;
        rd_kafka_toppar_unlock(rktp);
        assignment->wait_stop_cnt++;
        rd_kafka_toppar_op_fetch_stop(rktp, RD_KAFKA_REPLYQ(stop_replyq, 0));
}


/**
 * @brief Mark a stop reply as served for the partition.
 */
static void rd_kafka_assignment_complete_stop(rd_kafka_assignment_t *assignment,
                                              rd_kafka_toppar_t *rktp) {
        rd_assert(assignment->wait_stop_cnt > 0);
        assignment->wait_stop_cnt--;

        rd_assert(rktp->rktp_wait_stop);
        rd_kafka_toppar_lock(rktp);
        rktp->rktp_wait_stop = rd_false;
        rd_kafka_toppar_unlock(rktp);

        rd_assert(rktp->rktp_started);
        rktp->rktp_started = rd_false;

        rd_assert(assignment->started_cnt > 0);
        assignment->started_cnt--;
}

static void rd_kafka_share_assignment_serve_removals(rd_kafka_t *rk) {
        rd_kafka_topic_partition_t *rktpar;

        RD_KAFKA_TPLIST_FOREACH(rktpar, rk->rk_consumer.assignment.removed) {
                rd_kafka_toppar_t *rktp =
                    rd_kafka_topic_partition_ensure_toppar(
                        rk, rktpar, rd_true); /* Borrow ref */

                /* Remove from pending list if present */
                rd_kafka_topic_partition_list_del(
                    rk->rk_consumer.assignment.pending, rktpar->topic,
                    rktpar->partition);

                /* Detach the partition from the cgrp directly. This sends
                 * SHARE_SESSION_PARTITION_REMOVE to the partition's broker
                 * so it queues a forget on the next ShareFetch. */
                rd_dassert(rktp->rktp_cgrp);
                rd_kafka_cgrp_partition_del(rktp->rktp_cgrp, rktp);

                /* desired_del requires both topic_wrlock and toppar_lock. */
                rd_kafka_topic_wrlock(rktp->rktp_rkt);
                rd_kafka_toppar_lock(rktp);

                /* No longer desired */
                rd_kafka_toppar_desired_del(rktp);

                rd_kafka_toppar_unlock(rktp);
                rd_kafka_topic_wrunlock(rktp->rktp_rkt);

                rd_kafka_dbg(rk, CGRP, "REMOVE",
                             "Removing %s [%" PRId32 "] from share assignment",
                             rktpar->topic, rktpar->partition);
        }

        rd_kafka_dbg(rk, CONSUMER | RD_KAFKA_DBG_CGRP, "REMOVE",
                     "Served %d removed partition(s).",
                     rk->rk_consumer.assignment.removed->cnt);

        rd_kafka_topic_partition_list_clear(rk->rk_consumer.assignment.removed);
}


/**
 * @brief Request a started partition stop and mark it as awaiting a stop reply.
 *
 * rktp_started is cleared only when the stop reply is served, so a second
 * removal pass may see rktp_started while the first stop is still outstanding.
 * Keep the outstanding-stop state on the assignment thread instead of peeking
 * at the broker thread's fetch state.
 */
static void rd_kafka_assignment_request_stop(rd_kafka_assignment_t *assignment,
                                             rd_kafka_toppar_t *rktp,
                                             rd_kafka_q_t *stop_replyq) {
        if (!rktp->rktp_started || rktp->rktp_wait_stop)
                return;

        rd_assert(assignment->started_cnt > 0);
        rktp->rktp_wait_stop = rd_true;
        assignment->wait_stop_cnt++;
        rd_kafka_toppar_op_fetch_stop(rktp, RD_KAFKA_REPLYQ(stop_replyq, 0));
}


/**
 * @brief Mark a stop reply as served for the partition.
 */
static void rd_kafka_assignment_complete_stop(rd_kafka_assignment_t *assignment,
                                              rd_kafka_toppar_t *rktp) {
        rd_assert(assignment->wait_stop_cnt > 0);
        assignment->wait_stop_cnt--;

        rd_assert(rktp->rktp_wait_stop);
        rktp->rktp_wait_stop = rd_false;

        rd_assert(rktp->rktp_started);
        rktp->rktp_started = rd_false;

        rd_assert(assignment->started_cnt > 0);
        assignment->started_cnt--;
}


/**
 * @brief Decommission all partitions in the removed list.
 *
 * stop_replyq is a raw queue pointer owned by the caller. Build a fresh
 * rd_kafka_replyq_t for each FETCH_STOP request so every op owns a separate
 * queue reference.
 *
 * @returns >0 if there are removal operations in progress, else 0.
 */
static int rd_kafka_assignment_serve_removals0(rd_kafka_t *rk,
                                               rd_kafka_q_t *stop_replyq) {
        rd_kafka_topic_partition_t *rktpar;
        int valid_offsets = 0;

        RD_KAFKA_TPLIST_FOREACH(rktpar, rk->rk_consumer.assignment.removed) {
                rd_kafka_toppar_t *rktp =
                    rd_kafka_topic_partition_ensure_toppar(
                        rk, rktpar, rd_true); /* Borrow ref */
                int was_pending, was_queried;

                /* Remove partition from pending and querying lists,
                 * if it happens to be there.
                 * Outstanding OffsetFetch query results will be ignored
                 * for partitions that are no longer on the .queried list. */
                was_pending = rd_kafka_topic_partition_list_del(
                    rk->rk_consumer.assignment.pending, rktpar->topic,
                    rktpar->partition);
                was_queried = rd_kafka_topic_partition_list_del(
                    rk->rk_consumer.assignment.queried, rktpar->topic,
                    rktpar->partition);

                /* If the partition was started, stop the fetcher. */
                rd_kafka_assignment_request_stop(&rk->rk_consumer.assignment,
                                                 rktp, stop_replyq);

                /* Reset the (lib) pause flag which may have been set by
                 * the cgrp when scheduling the rebalance callback. */
                rd_kafka_toppar_op_pause_resume(rktp, rd_false /*resume*/,
                                                RD_KAFKA_TOPPAR_F_LIB_PAUSE,
                                                RD_KAFKA_NO_REPLYQ);

                rd_kafka_toppar_lock(rktp);

                /* Save the currently stored offset and epoch on .removed
                 * so it will be committed below. */
                rd_kafka_topic_partition_set_from_fetch_pos(
                    rktpar, rktp->rktp_stored_pos);
                rd_kafka_topic_partition_set_metadata_from_rktp_stored(rktpar,
                                                                       rktp);
                valid_offsets += !RD_KAFKA_OFFSET_IS_LOGICAL(rktpar->offset);

                /* Reset the stored offset to invalid so that
                 * a manual offset-less commit() or the auto-committer
                 * will not commit a stored offset from a previous
                 * assignment (issue #2782). */
                rd_kafka_offset_store0(
                    rktp, RD_KAFKA_FETCH_POS(RD_KAFKA_OFFSET_INVALID, -1), NULL,
                    0, rd_true, RD_DONT_LOCK);

                /* Partition is no longer desired */
                rd_kafka_toppar_desired_del(rktp);

                rd_assert((rktp->rktp_flags & RD_KAFKA_TOPPAR_F_ASSIGNED));
                rktp->rktp_flags &= ~RD_KAFKA_TOPPAR_F_ASSIGNED;

                rd_kafka_toppar_unlock(rktp);

                if (rk->rk_consumer.recordq)
                        rd_kafka_toppar_recordq_remove(rktp);

                rd_kafka_dbg(rk, CGRP, "REMOVE",
                             "Removing %s [%" PRId32
                             "] from assignment "
                             "(started=%s, wait_stop=%s, pending=%s, "
                             "queried=%s, stored offset=%s)",
                             rktpar->topic, rktpar->partition,
                             RD_STR_ToF(rktp->rktp_started),
                             RD_STR_ToF(rktp->rktp_wait_stop),
                             RD_STR_ToF(was_pending), RD_STR_ToF(was_queried),
                             rd_kafka_offset2str(rktpar->offset));
        }

        rd_kafka_dbg(rk, CONSUMER | RD_KAFKA_DBG_CGRP, "REMOVE",
                     "Served %d removed partition(s), "
                     "with %d offset(s) to commit",
                     rk->rk_consumer.assignment.removed->cnt, valid_offsets);

        /* If enable.auto.commit=true:
         * Commit final offsets to broker for the removed partitions,
         * unless this is a consumer destruction with a close() call. */
        if (valid_offsets > 0 &&
            rk->rk_conf.offset_store_method == RD_KAFKA_OFFSET_METHOD_BROKER &&
            rk->rk_cgrp && rk->rk_conf.enable_auto_commit &&
            !rd_kafka_destroy_flags_no_consumer_close(rk))
                rd_kafka_cgrp_assigned_offsets_commit(
                    rk->rk_cgrp, rk->rk_consumer.assignment.removed,
                    rd_false /* use offsets from .removed */,
                    "unassigned partitions");

        rd_kafka_topic_partition_list_clear(rk->rk_consumer.assignment.removed);

        return rk->rk_consumer.assignment.wait_stop_cnt +
               rk->rk_consumer.wait_commit_cnt;
}


static int rd_kafka_assignment_serve_removals(rd_kafka_t *rk) {
        return rd_kafka_assignment_serve_removals0(rk, rk->rk_ops);
}


static void rd_kafka_share_assignment_serve_pending(rd_kafka_t *rk) {
        int i;

        for (i = rk->rk_consumer.assignment.pending->cnt - 1; i >= 0; i--) {
                rd_kafka_topic_partition_t *rktpar =
                    &rk->rk_consumer.assignment.pending->elems[i];
                rd_kafka_toppar_t *rktp =
                    rd_kafka_topic_partition_ensure_toppar(rk, rktpar, rd_true);

                rd_kafka_dbg(rk, CGRP, "SRVPEND",
                             "Adding share partition %s [%" PRId32
                             "] to assignment",
                             rktpar->topic, rktpar->partition);

                rktp->rktp_cgrp = rk->rk_cgrp;

                rd_kafka_cgrp_partition_add(rktp->rktp_cgrp, rktp);
                rd_kafka_topic_partition_list_del_by_idx(
                    rk->rk_consumer.assignment.pending, i);
        }
}


/**
 * @brief Serve all partitions in the pending list.
 *
 * This either (asynchronously) queries the partition's committed offset, or
 * if the start offset is known, starts the partition fetcher.
 *
 * @returns >0 if there are pending operations in progress for the current
 *          assignment, else 0.
 */
static int rd_kafka_assignment_serve_pending(rd_kafka_t *rk) {
        rd_kafka_topic_partition_list_t *partitions_to_query = NULL;
        /* We can query committed offsets only if all of the following are true:
         *  - We have a group coordinator.
         *  - There are no outstanding commits (since we might need to
         *    read back those commits as our starting position).
         *  - There are no outstanding queries already (since we want to
         *    avoid using a earlier queries response for a partition that
         *    is unassigned and then assigned again).
         */
        rd_kafka_broker_t *coord =
            rk->rk_cgrp ? rd_kafka_cgrp_get_coord(rk->rk_cgrp) : NULL;
        rd_bool_t can_query_offsets =
            coord && rk->rk_consumer.wait_commit_cnt == 0 &&
            !rk->rk_consumer.assignment.query_live &&
            !(rk->rk_cgrp && (rk->rk_cgrp->rkcg_consumer_flags &
                              RD_KAFKA_CGRP_CONSUMER_F_SERVE_PENDING));
        int i;

        if (can_query_offsets)
                partitions_to_query = rd_kafka_topic_partition_list_new(
                    rk->rk_consumer.assignment.pending->cnt);

        /* Scan the list backwards so removals are cheap (no array shuffle) */
        for (i = rk->rk_consumer.assignment.pending->cnt - 1; i >= 0; i--) {
                rd_kafka_topic_partition_t *rktpar =
                    &rk->rk_consumer.assignment.pending->elems[i];
                /* Borrow ref */
                rd_kafka_toppar_t *rktp =
                    rd_kafka_topic_partition_ensure_toppar(rk, rktpar, rd_true);

                rd_assert(!rktp->rktp_started);
                rd_assert(!rktp->rktp_wait_stop);

                if (!RD_KAFKA_OFFSET_IS_LOGICAL(rktpar->offset) ||
                    rktpar->offset == RD_KAFKA_OFFSET_BEGINNING ||
                    rktpar->offset == RD_KAFKA_OFFSET_END ||
                    rktpar->offset == RD_KAFKA_OFFSET_INVALID ||
                    rktpar->offset <= RD_KAFKA_OFFSET_TAIL_BASE) {
                        /* The partition fetcher can handle absolute
                         * as well as beginning/end/tail start offsets, so we're
                         * ready to start the fetcher now.
                         * The INVALID offset means there was no committed
                         * offset and the partition fetcher will employ
                         * auto.offset.reset.
                         *
                         * Start fetcher for partition and forward partition's
                         * fetchq to the group queue unless the assignment
                         * already owns its separate record route. */

                        rd_kafka_dbg(rk, CGRP, "SRVPEND",
                                     "Starting pending assigned partition "
                                     "%s [%" PRId32 "] at %s",
                                     rktpar->topic, rktpar->partition,
                                     rd_kafka_fetch_pos2str(
                                         rd_kafka_topic_partition_get_fetch_pos(
                                             rktpar)));

                        /* Reset the (lib) pause flag which may have been set by
                         * the cgrp when scheduling the rebalance callback. */
                        rd_kafka_toppar_op_pause_resume(
                            rktp, rd_false /*resume*/,
                            RD_KAFKA_TOPPAR_F_LIB_PAUSE, RD_KAFKA_NO_REPLYQ);

                        /* Start the fetcher */
                        rktp->rktp_started = rd_true;
                        rk->rk_consumer.assignment.started_cnt++;

                        rd_kafka_toppar_op_fetch_start(
                            rktp,
                            rd_kafka_topic_partition_get_fetch_pos(rktpar),
                            rk->rk_consumer.recordq ? NULL : rk->rk_consumer.q,
                            RD_KAFKA_NO_REPLYQ);


                } else if (can_query_offsets) {
                        /* Else use the last committed offset for partition.
                         * We can't rely on any internal cached committed offset
                         * so we'll accumulate a list of partitions that need
                         * to be queried and then send FetchOffsetsRequest
                         * to the group coordinator. */

                        rd_dassert(!rd_kafka_topic_partition_list_find(
                            rk->rk_consumer.assignment.queried, rktpar->topic,
                            rktpar->partition));

                        rd_kafka_topic_partition_list_add_copy(
                            partitions_to_query, rktpar);

                        rd_kafka_toppar_lock(rktp);
                        rd_kafka_topic_partition_list_add_copy(
                            rk->rk_consumer.assignment.queried, rktpar)
                            ->opaque =
                            (void *)(intptr_t)rktp->rktp_op_version;
                        rd_kafka_toppar_unlock(rktp);

                        rd_kafka_dbg(rk, CGRP, "SRVPEND",
                                     "Querying committed offset for pending "
                                     "assigned partition %s [%" PRId32 "]",
                                     rktpar->topic, rktpar->partition);


                } else {
                        rd_kafka_dbg(
                            rk, CGRP, "SRVPEND",
                            "Pending assignment partition "
                            "%s [%" PRId32
                            "] can't fetch committed "
                            "offset yet "
                            "(cgrp state %s, awaiting %d commits, "
                            "%d partition(s) already being queried)",
                            rktpar->topic, rktpar->partition,
                            rk->rk_cgrp
                                ? rd_kafka_cgrp_state_names[rk->rk_cgrp
                                                                ->rkcg_state]
                                : "n/a",
                            rk->rk_consumer.wait_commit_cnt,
                            rk->rk_consumer.assignment.queried->cnt);

                        continue; /* Keep rktpar on pending list */
                }

                /* Remove rktpar from the pending list */
                rd_kafka_topic_partition_list_del_by_idx(
                    rk->rk_consumer.assignment.pending, i);
        }


        if (!can_query_offsets) {
                if (coord)
                        rd_kafka_broker_destroy(coord);
                return rk->rk_consumer.assignment.pending->cnt +
                       rk->rk_consumer.assignment.queried->cnt;
        }


        if (partitions_to_query->cnt > 0) {
                rd_kafka_assignment_query_t *query = rd_malloc(sizeof(*query));
                query->version = rk->rk_consumer.assignment.version;
                query->keys =
                    rd_kafka_topic_partition_list_copy(partitions_to_query);
                rk->rk_consumer.assignment.query_live = rd_true;

                rd_kafka_dbg(rk, CGRP, "OFFSETFETCH",
                             "Fetching committed offsets for "
                             "%d pending partition(s) in assignment",
                             partitions_to_query->cnt);

                rd_kafka_OffsetFetchRequest(
                    coord, rk->rk_group_id->str, partitions_to_query, rd_false,
                    -1, NULL,
                    rk->rk_conf.isolation_level ==
                        RD_KAFKA_READ_COMMITTED /*require_stable_offsets*/,
                    0, /* Timeout */
                    RD_KAFKA_REPLYQ(rk->rk_ops, 0),
                    rd_kafka_assignment_handle_OffsetFetch,
                    /* Must be freed by handler */
                    query);
        }

        if (coord)
                rd_kafka_broker_destroy(coord);

        rd_kafka_topic_partition_list_destroy(partitions_to_query);

        return rk->rk_consumer.assignment.pending->cnt +
               rk->rk_consumer.assignment.queried->cnt;
}

/**
 * @brief Serve updates to the share assignment.
 *
 * Call on:
 * - assignment changes
 */
void rd_kafka_share_assignment_serve(rd_kafka_t *rk) {

        rd_kafka_assignment_dump(rk);

        /* Serve any partitions that should be removed */
        if (rk->rk_consumer.assignment.removed->cnt > 0)
                rd_kafka_share_assignment_serve_removals(rk);

        /* Serve pending partitions */
        if (rk->rk_consumer.assignment.pending->cnt > 0)
                rd_kafka_share_assignment_serve_pending(rk);

        /* Share-consumer serve always completes synchronously: removals
         * don't wait for a fetcher stop (no fetcher), pending doesn't wait
         * for an OffsetFetch (no offset commits). Signal done immediately. */
        rd_kafka_cgrp_assignment_done(rk->rk_cgrp);

        rd_kafka_dbg(rk, CGRP, "ASSIGNMENT",
                     "Share assignment served: %d partition(s) assigned",
                     rk->rk_consumer.assignment.all->cnt);
}

/**
 * @brief Serve updates to the assignment.
 *
 * Call on:
 * - assignment changes
 * - wait_commit_cnt reaches 0
 * - partition fetcher is stopped
 */
void rd_kafka_assignment_serve(rd_kafka_t *rk) {
        if (RD_KAFKA_IS_SHARE_CONSUMER(rk)) {
                rd_kafka_share_assignment_serve(rk);
                return;
        }
        int inp_removals = 0;
        int inp_pending  = 0;

        rd_kafka_assignment_dump(rk);

        /* Serve any partitions that should be removed */
        if (rk->rk_consumer.assignment.removed->cnt > 0)
                inp_removals = rd_kafka_assignment_serve_removals(rk);

        /* Serve any partitions in the pending list that need further action,
         * unless we're waiting for a previous assignment change (an unassign
         * in some form) to propagate, or outstanding offset commits
         * to finish (since we might need the committed offsets as start
         * offsets). */
        if (rk->rk_consumer.assignment.wait_stop_cnt == 0 &&
            rk->rk_consumer.wait_commit_cnt == 0 && inp_removals == 0 &&
            rk->rk_consumer.assignment.pending->cnt > 0)
                inp_pending = rd_kafka_assignment_serve_pending(rk);

        if (inp_removals + inp_pending +
                rk->rk_consumer.assignment.queried->cnt +
                rk->rk_consumer.assignment.wait_stop_cnt +
                rk->rk_consumer.wait_commit_cnt ==
            0) {
                /* No assignment operations in progress,
                 * signal assignment done back to cgrp to let it
                 * transition to its next state if necessary.
                 * We may emit this signalling more than necessary and it is
                 * up to the cgrp to only take action if needed, based on its
                 * state. */
                rd_kafka_cgrp_assignment_done(rk->rk_cgrp);
        } else {
                rd_kafka_dbg(rk, CGRP, "ASSIGNMENT",
                             "Current assignment of %d partition(s) "
                             "with %d pending adds, %d offset queries, "
                             "%d partitions awaiting stop and "
                             "%d offset commits in progress",
                             rk->rk_consumer.assignment.all->cnt, inp_pending,
                             rk->rk_consumer.assignment.queried->cnt,
                             rk->rk_consumer.assignment.wait_stop_cnt,
                             rk->rk_consumer.wait_commit_cnt);
        }
}


/**
 * @returns true if the current or previous assignment has operations in
 *          progress, such as waiting for partition fetchers to stop.
 */
rd_bool_t rd_kafka_assignment_in_progress(rd_kafka_t *rk) {
        return rk->rk_consumer.wait_commit_cnt > 0 ||
               rk->rk_consumer.assignment.wait_stop_cnt > 0 ||
               rk->rk_consumer.assignment.pending->cnt > 0 ||
               rk->rk_consumer.assignment.queried->cnt > 0 ||
               rk->rk_consumer.assignment.removed->cnt > 0;
}


/**
 * @brief Share-consumer variant of rd_kafka_assignment_clear().
 */
static int rd_kafka_share_assignment_clear(rd_kafka_t *rk) {
        int cnt = rk->rk_consumer.assignment.all->cnt;

        if (cnt == 0) {
                rd_kafka_dbg(rk, CONSUMER | RD_KAFKA_DBG_CGRP, "CLEARASSIGN",
                             "No current share assignment to clear");
                return 0;
        }

        rd_kafka_dbg(rk, CONSUMER | RD_KAFKA_DBG_CGRP, "CLEARASSIGN",
                     "Clearing current share assignment of %d partition(s)",
                     cnt);

        rd_kafka_topic_partition_list_clear(rk->rk_consumer.assignment.pending);

        rd_kafka_topic_partition_list_add_list(
            rk->rk_consumer.assignment.removed, rk->rk_consumer.assignment.all);
        rd_kafka_topic_partition_list_clear(rk->rk_consumer.assignment.all);

        return cnt;
}


/**
 * @brief Clear the current assignment.
 *
 * @remark Make sure to call rd_kafka_assignment_serve() after successful
 *         return from this function.
 *
 * @returns the number of partitions removed.
 */
int rd_kafka_assignment_clear(rd_kafka_t *rk) {
        int cnt;

        if (RD_KAFKA_IS_SHARE_CONSUMER(rk))
                return rd_kafka_share_assignment_clear(rk);

        cnt = rk->rk_consumer.assignment.all->cnt;

        if (cnt == 0) {
                rd_kafka_dbg(rk, CONSUMER | RD_KAFKA_DBG_CGRP, "CLEARASSIGN",
                             "No current assignment to clear");
                return 0;
        }

        rd_kafka_dbg(rk, CONSUMER | RD_KAFKA_DBG_CGRP, "CLEARASSIGN",
                     "Clearing current assignment of %d partition(s)",
                     rk->rk_consumer.assignment.all->cnt);

        rd_kafka_topic_partition_list_clear(rk->rk_consumer.assignment.pending);
        rd_kafka_topic_partition_list_clear(rk->rk_consumer.assignment.queried);

        rd_kafka_topic_partition_list_add_list(
            rk->rk_consumer.assignment.removed, rk->rk_consumer.assignment.all);
        rd_kafka_topic_partition_list_clear(rk->rk_consumer.assignment.all);

        rk->rk_consumer.assignment.version++;

        return cnt;
}


/**
 * @brief Share-consumer variant of rd_kafka_assignment_add().
 */
static rd_kafka_error_t *
rd_kafka_share_assignment_add(rd_kafka_t *rk,
                              rd_kafka_topic_partition_list_t *partitions) {
        rd_bool_t was_empty = rk->rk_consumer.assignment.all->cnt == 0;
        int i;

        /* Reject duplicates inside the input list and overlap with the
         * current assignment. Offset validation is omitted — broker owns
         * the start position for share consumers. */
        rd_kafka_topic_partition_list_sort(partitions, NULL, NULL);

        for (i = 0; i < partitions->cnt; i++) {
                rd_kafka_topic_partition_t *rktpar = &partitions->elems[i];
                const rd_kafka_topic_partition_t *prev =
                    i > 0 ? &partitions->elems[i - 1] : NULL;

                if (prev && !rd_kafka_topic_partition_cmp(rktpar, prev))
                        return rd_kafka_error_new(
                            RD_KAFKA_RESP_ERR__INVALID_ARG,
                            "Duplicate %s [%" PRId32 "] in input list",
                            rktpar->topic, rktpar->partition);

                if (rd_kafka_topic_partition_list_find(
                        rk->rk_consumer.assignment.all, rktpar->topic,
                        rktpar->partition))
                        return rd_kafka_error_new(RD_KAFKA_RESP_ERR__CONFLICT,
                                                  "%s [%" PRId32
                                                  "] is already part of the "
                                                  "current assignment",
                                                  rktpar->topic,
                                                  rktpar->partition);

                /* Materialize the toppar (creating topic + toppar if
                 * missing) and cache it in rktpar->_private so the next
                 * loop can reuse the lookup. */
                rd_kafka_topic_partition_ensure_toppar(rk, rktpar, rd_true);
        }

        rd_kafka_topic_partition_list_add_list(rk->rk_consumer.assignment.all,
                                               partitions);
        if (!was_empty)
                rd_kafka_topic_partition_list_sort(
                    rk->rk_consumer.assignment.all, NULL, NULL);

        rd_kafka_topic_partition_list_add_list(
            rk->rk_consumer.assignment.pending, partitions);

        rd_kafka_dbg(rk, CONSUMER | RD_KAFKA_DBG_CGRP, "ASSIGNMENT",
                     "Added %d partition(s) to share assignment which "
                     "now consists of %d partition(s), %d in pending state",
                     partitions->cnt, rk->rk_consumer.assignment.all->cnt,
                     rk->rk_consumer.assignment.pending->cnt);

        return NULL;
}


/**
 * @brief Adds \p partitions to the current assignment.
 *
 * Will return error if trying to add a partition that is already in the
 * assignment.
 *
 * @remark Make sure to call rd_kafka_assignment_serve() after successful
 *         return from this function.
 */
rd_kafka_error_t *
rd_kafka_assignment_add(rd_kafka_t *rk,
                        rd_kafka_topic_partition_list_t *partitions) {
        rd_bool_t was_empty = rk->rk_consumer.assignment.all->cnt == 0;
        int i;

        if (RD_KAFKA_IS_SHARE_CONSUMER(rk))
                return rd_kafka_share_assignment_add(rk, partitions);

        /* Make sure there are no duplicates, invalid partitions, or
         * invalid offsets in the input partitions. */
        rd_kafka_topic_partition_list_sort(partitions, NULL, NULL);

        for (i = 0; i < partitions->cnt; i++) {
                rd_kafka_topic_partition_t *rktpar = &partitions->elems[i];
                const rd_kafka_topic_partition_t *prev =
                    i > 0 ? &partitions->elems[i - 1] : NULL;

                if (RD_KAFKA_OFFSET_IS_LOGICAL(rktpar->offset) &&
                    rktpar->offset != RD_KAFKA_OFFSET_BEGINNING &&
                    rktpar->offset != RD_KAFKA_OFFSET_END &&
                    rktpar->offset != RD_KAFKA_OFFSET_STORED &&
                    rktpar->offset != RD_KAFKA_OFFSET_INVALID &&
                    rktpar->offset > RD_KAFKA_OFFSET_TAIL_BASE)
                        return rd_kafka_error_new(
                            RD_KAFKA_RESP_ERR__INVALID_ARG,
                            "%s [%" PRId32
                            "] has invalid start offset %" PRId64,
                            rktpar->topic, rktpar->partition, rktpar->offset);

                if (prev && !rd_kafka_topic_partition_cmp(rktpar, prev))
                        return rd_kafka_error_new(
                            RD_KAFKA_RESP_ERR__INVALID_ARG,
                            "Duplicate %s [%" PRId32 "] in input list",
                            rktpar->topic, rktpar->partition);

                if (rd_kafka_topic_partition_list_find(
                        rk->rk_consumer.assignment.all, rktpar->topic,
                        rktpar->partition))
                        return rd_kafka_error_new(RD_KAFKA_RESP_ERR__CONFLICT,
                                                  "%s [%" PRId32
                                                  "] is already part of the "
                                                  "current assignment",
                                                  rktpar->topic,
                                                  rktpar->partition);

                /* Translate RD_KAFKA_OFFSET_INVALID to RD_KAFKA_OFFSET_STORED,
                 * i.e., read from committed offset, since we use INVALID
                 * internally to differentiate between querying for
                 * committed offset (STORED) and no committed offset (INVALID).
                 */
                if (rktpar->offset == RD_KAFKA_OFFSET_INVALID)
                        rktpar->offset = RD_KAFKA_OFFSET_STORED;

                /* Obtain every handle before the mark/use pass below.
                 * Creation admits each actual handle at its native entry;
                 * refusal can leave admitted local handles, but no missing
                 * handle is marked or used as an assignment. */
                if (!rd_kafka_topic_partition_ensure_toppar(rk, rktpar, rd_true))
                        return rd_kafka_error_new(
                            RD_KAFKA_RESP_ERR__PARTITION_POPULATION,
                            "Assignment exceeds partition.population.max %d",
                            rk->rk_conf.partition_population_max);
        }

        /* Mark all partition objects as assigned and reset the stored
         * offsets back to invalid in case it was explicitly stored during
         * the time the partition was not assigned. */
        for (i = 0; i < partitions->cnt; i++) {
                rd_kafka_topic_partition_t *rktpar = &partitions->elems[i];
                rd_kafka_toppar_t *rktp =
                    rd_kafka_topic_partition_ensure_toppar(rk, rktpar, rd_true);

                rd_kafka_toppar_lock(rktp);

                rd_assert(!(rktp->rktp_flags & RD_KAFKA_TOPPAR_F_ASSIGNED));
                rktp->rktp_flags |= RD_KAFKA_TOPPAR_F_ASSIGNED;

                /* An accepted assignment can receive partition notices
                 * while waiting for an offset, even if Fetch never starts. */
                if (rk->rk_consumer.recordq)
                        rd_kafka_q_fwd_set(rktp->rktp_fetchq,
                                           rk->rk_consumer.recordq);

                /* Reset the stored offset to INVALID to avoid the race
                 * condition described in rdkafka_offset.h */
                rd_kafka_offset_store0(
                    rktp, RD_KAFKA_FETCH_POS(RD_KAFKA_OFFSET_INVALID, -1), NULL,
                    0, rd_true /* force */, RD_DONT_LOCK);

                rd_kafka_toppar_unlock(rktp);
        }


        /* Add the new list of partitions to the current assignment.
         * Only need to sort the final assignment if it was non-empty
         * to begin with since \p partitions is sorted above. */
        rd_kafka_topic_partition_list_add_list(rk->rk_consumer.assignment.all,
                                               partitions);
        if (!was_empty)
                rd_kafka_topic_partition_list_sort(
                    rk->rk_consumer.assignment.all, NULL, NULL);

        /* And add to .pending for serve_pending() to handle. */
        rd_kafka_topic_partition_list_add_list(
            rk->rk_consumer.assignment.pending, partitions);


        rd_kafka_dbg(rk, CONSUMER | RD_KAFKA_DBG_CGRP, "ASSIGNMENT",
                     "Added %d partition(s) to assignment which "
                     "now consists of %d partition(s) where of %d are in "
                     "pending state and %d are being queried",
                     partitions->cnt, rk->rk_consumer.assignment.all->cnt,
                     rk->rk_consumer.assignment.pending->cnt,
                     rk->rk_consumer.assignment.queried->cnt);

        rk->rk_consumer.assignment.version++;

        return NULL;
}


/**
 * @brief Share-consumer variant of rd_kafka_assignment_subtract().
 */
static rd_kafka_error_t *rd_kafka_share_assignment_subtract(
    rd_kafka_t *rk,
    rd_kafka_topic_partition_list_t *partitions) {
        int i;
        int assignment_pre_cnt;

        if (rk->rk_consumer.assignment.all->cnt == 0 && partitions->cnt > 0)
                return rd_kafka_error_new(
                    RD_KAFKA_RESP_ERR__INVALID_ARG,
                    "Can't subtract from empty assignment");

        rd_kafka_topic_partition_list_sort(partitions, NULL, NULL);

        for (i = 0; i < partitions->cnt; i++) {
                rd_kafka_topic_partition_t *rktpar = &partitions->elems[i];

                if (!rd_kafka_topic_partition_list_find(
                        rk->rk_consumer.assignment.all, rktpar->topic,
                        rktpar->partition))
                        return rd_kafka_error_new(
                            RD_KAFKA_RESP_ERR__INVALID_ARG,
                            "%s [%" PRId32
                            "] can't be unassigned since "
                            "it is not in the current assignment",
                            rktpar->topic, rktpar->partition);

                rd_kafka_topic_partition_ensure_toppar(rk, rktpar, rd_true);
        }

        assignment_pre_cnt = rk->rk_consumer.assignment.all->cnt;

        for (i = partitions->cnt - 1; i >= 0; i--) {
                const rd_kafka_topic_partition_t *rktpar =
                    &partitions->elems[i];

                if (!rd_kafka_topic_partition_list_del(
                        rk->rk_consumer.assignment.all, rktpar->topic,
                        rktpar->partition))
                        RD_BUG("Removed partition %s [%" PRId32
                               "] not found in assignment.all",
                               rktpar->topic, rktpar->partition);

                rd_kafka_topic_partition_list_del(
                    rk->rk_consumer.assignment.pending, rktpar->topic,
                    rktpar->partition);

                rd_kafka_topic_partition_list_add_copy(
                    rk->rk_consumer.assignment.removed, rktpar);
        }

        rd_kafka_dbg(rk, CGRP, "REMOVEASSIGN",
                     "Removed %d partition(s) from share assignment of "
                     "%d partition(s)",
                     partitions->cnt, assignment_pre_cnt);

        if (rk->rk_consumer.assignment.all->cnt == 0)
                rd_assert(rk->rk_consumer.assignment.pending->cnt == 0);

        return NULL;
}


/**
 * @brief Remove \p partitions from the current assignment.
 *
 * Will return error if trying to remove a partition that is not in the
 * assignment.
 *
 * @remark Make sure to call rd_kafka_assignment_serve() after successful
 *         return from this function.
 */
rd_kafka_error_t *
rd_kafka_assignment_subtract(rd_kafka_t *rk,
                             rd_kafka_topic_partition_list_t *partitions) {
        int i;
        int matched_queried_partitions = 0;
        int assignment_pre_cnt;

        if (RD_KAFKA_IS_SHARE_CONSUMER(rk))
                return rd_kafka_share_assignment_subtract(rk, partitions);

        if (rk->rk_consumer.assignment.all->cnt == 0 && partitions->cnt > 0)
                return rd_kafka_error_new(
                    RD_KAFKA_RESP_ERR__INVALID_ARG,
                    "Can't subtract from empty assignment");

        /* Verify that all partitions in \p partitions are in the assignment
         * before starting to modify the assignment. */
        rd_kafka_topic_partition_list_sort(partitions, NULL, NULL);

        for (i = 0; i < partitions->cnt; i++) {
                rd_kafka_topic_partition_t *rktpar = &partitions->elems[i];

                if (!rd_kafka_topic_partition_list_find(
                        rk->rk_consumer.assignment.all, rktpar->topic,
                        rktpar->partition))
                        return rd_kafka_error_new(
                            RD_KAFKA_RESP_ERR__INVALID_ARG,
                            "%s [%" PRId32
                            "] can't be unassigned since "
                            "it is not in the current assignment",
                            rktpar->topic, rktpar->partition);

                rd_kafka_topic_partition_ensure_toppar(rk, rktpar, rd_true);
        }


        assignment_pre_cnt = rk->rk_consumer.assignment.all->cnt;

        /* Remove partitions in reverse order to avoid excessive
         * array shuffling of .all.
         * Add the removed partitions to .pending for serve() to handle. */
        for (i = partitions->cnt - 1; i >= 0; i--) {
                const rd_kafka_topic_partition_t *rktpar =
                    &partitions->elems[i];

                if (!rd_kafka_topic_partition_list_del(
                        rk->rk_consumer.assignment.all, rktpar->topic,
                        rktpar->partition))
                        RD_BUG("Removed partition %s [%" PRId32
                               "] not found "
                               "in assignment.all",
                               rktpar->topic, rktpar->partition);

                if (rd_kafka_topic_partition_list_del(
                        rk->rk_consumer.assignment.queried, rktpar->topic,
                        rktpar->partition))
                        matched_queried_partitions++;
                else
                        rd_kafka_topic_partition_list_del(
                            rk->rk_consumer.assignment.pending, rktpar->topic,
                            rktpar->partition);

                /* Add to .removed list which will be served by
                 * serve_removals(). */
                rd_kafka_topic_partition_list_add_copy(
                    rk->rk_consumer.assignment.removed, rktpar);
        }

        rd_kafka_dbg(rk, CGRP, "REMOVEASSIGN",
                     "Removed %d partition(s) "
                     "(%d with outstanding offset queries) from assignment "
                     "of %d partition(s)",
                     partitions->cnt, matched_queried_partitions,
                     assignment_pre_cnt);

        if (rk->rk_consumer.assignment.all->cnt == 0) {
                /* Some safe checking */
                rd_assert(rk->rk_consumer.assignment.pending->cnt == 0);
                rd_assert(rk->rk_consumer.assignment.queried->cnt == 0);
        }

        rk->rk_consumer.assignment.version++;

        return NULL;
}


/**
 * @brief Call when partition fetcher has stopped.
 */
void rd_kafka_assignment_partition_stopped(rd_kafka_t *rk,
                                           rd_kafka_toppar_t *rktp) {
        rd_kafka_assignment_complete_stop(&rk->rk_consumer.assignment, rktp);

        /* If this was the last partition we awaited stop for, serve the
         * assignment to transition any existing assignment to the next state */
        if (rk->rk_consumer.assignment.wait_stop_cnt == 0) {
                rd_kafka_dbg(rk, CGRP, "STOPSERVE",
                             "All partitions awaiting stop are now "
                             "stopped: serving assignment");
                rd_kafka_assignment_serve(rk);
        }
}


static rd_kafka_toppar_t *
unittest_assignment_add_removed_partition(rd_kafka_t *rk,
                                          const char *topic,
                                          int32_t partition) {
        rd_kafka_topic_partition_t *rktpar;
        rd_kafka_toppar_t *rktp;

        rktpar = rd_kafka_topic_partition_list_add(
            rk->rk_consumer.assignment.removed, topic, partition);
        rktp = rd_kafka_topic_partition_ensure_toppar(rk, rktpar, rd_true);

        if (rktp) {
                rd_kafka_toppar_lock(rktp);
                rktp->rktp_flags |= RD_KAFKA_TOPPAR_F_ASSIGNED;
                rd_kafka_toppar_unlock(rktp);
        }

        /* Return a test-owned reference that remains valid after
         * serve_removals0() clears the removed assignment list. */
        return rktp ? rd_kafka_toppar_keep(rktp) : NULL;
}


static int unittest_assignment_stop_pending(void) {
        rd_kafka_t *rk;
        rd_kafka_conf_t *conf;
        rd_kafka_q_t *test_ops;
        rd_kafka_toppar_t *rktp;
        int32_t version;
        char errstr[512];

        conf = rd_kafka_conf_new();
        rd_kafka_conf_set(conf, "enable.auto.commit", "false", NULL, 0);
        rk = rd_kafka_new(RD_KAFKA_CONSUMER, conf, errstr, sizeof(errstr));
        RD_UT_ASSERT(rk, "failed to create consumer: %s", errstr);
        /* Keep this fixture single-threaded and deterministic: no group.id
         * means no consumer group, and FETCH_STOP replies go to a private
         * test queue that is never polled. */
        test_ops = rd_kafka_q_new(rk);

        /* A removal for a partition that was never started must not request
         * FETCH_STOP or alter the assignment stop counters. */
        rktp = unittest_assignment_add_removed_partition(rk, "rdut", 0);
        RD_UT_ASSERT(rktp, "failed to create toppar");
        RD_UT_ASSERT(!RD_KAFKA_TOPPAR_IS_PAUSED(rktp),
                     "test requires an unpaused partition so only FETCH_STOP "
                     "bumps the version");
        version = rd_atomic32_get(&rktp->rktp_version);
        RD_UT_ASSERT(rd_kafka_assignment_serve_removals0(rk, test_ops) == 0,
                     "non-started removal should have no outstanding work");
        RD_UT_ASSERT(rd_atomic32_get(&rktp->rktp_version) == version,
                     "non-started removal must not request FETCH_STOP");
        RD_UT_ASSERT(rk->rk_consumer.assignment.wait_stop_cnt == 0,
                     "non-started removal must not increment wait_stop_cnt");
        RD_UT_ASSERT(rk->rk_consumer.assignment.started_cnt == 0,
                     "non-started removal must not alter started_cnt");
        RD_UT_ASSERT(!rktp->rktp_wait_stop,
                     "non-started removal must not set wait_stop");
        rd_kafka_toppar_destroy(rktp);

        rktp = unittest_assignment_add_removed_partition(rk, "rdut", 0);
        RD_UT_ASSERT(rktp, "failed to re-add toppar to removed list");
        RD_UT_ASSERT(!RD_KAFKA_TOPPAR_IS_PAUSED(rktp),
                     "test requires an unpaused partition so only FETCH_STOP "
                     "bumps the version");
        rk->rk_consumer.assignment.started_cnt = 1;
        rktp->rktp_started                     = rd_true;
        version = rd_atomic32_get(&rktp->rktp_version);
        rd_kafka_assignment_serve_removals0(rk, test_ops);
        RD_UT_ASSERT(rd_atomic32_get(&rktp->rktp_version) == version + 1,
                     "first started removal should request exactly one "
                     "FETCH_STOP");
        RD_UT_ASSERT(rk->rk_consumer.assignment.wait_stop_cnt == 1,
                     "first stop should increment wait_stop_cnt once");
        RD_UT_ASSERT(rktp->rktp_wait_stop,
                     "first stop should set wait_stop on the toppar");
        rd_kafka_toppar_destroy(rktp);

        rktp = unittest_assignment_add_removed_partition(rk, "rdut", 0);
        RD_UT_ASSERT(rktp, "failed to re-add toppar to removed list");
        /* Re-arm the exact pre-reply state before the duplicate removal.  The
         * first removal above proves the production call site reaches
         * FETCH_STOP; this state keeps the duplicate predicate deterministic
         * without depending on asynchronous reply timing. */
        rk->rk_consumer.assignment.wait_stop_cnt = 1;
        rk->rk_consumer.assignment.started_cnt   = 1;
        rktp->rktp_started                       = rd_true;
        rktp->rktp_wait_stop                     = rd_true;
        version = rd_atomic32_get(&rktp->rktp_version);
        rd_kafka_assignment_serve_removals0(rk, test_ops);
        RD_UT_ASSERT(rd_atomic32_get(&rktp->rktp_version) == version,
                     "second removal before reply consumption must not request "
                     "FETCH_STOP");
        RD_UT_ASSERT(rk->rk_consumer.assignment.wait_stop_cnt == 1,
                     "duplicate removal must not increment wait_stop_cnt");

        RD_UT_ASSERT(rktp->rktp_wait_stop,
                     "completion fixture requires a pending stop");
        RD_UT_ASSERT(rk->rk_consumer.assignment.wait_stop_cnt == 1,
                     "completion fixture requires one awaited stop");
        RD_UT_ASSERT(rk->rk_consumer.assignment.started_cnt == 1,
                     "completion fixture requires one started partition");
        RD_UT_ASSERT(rktp->rktp_started,
                     "completion fixture requires a started toppar");
        rd_kafka_assignment_complete_stop(&rk->rk_consumer.assignment, rktp);
        RD_UT_ASSERT(rk->rk_consumer.assignment.wait_stop_cnt == 0,
                     "completion should clear wait_stop_cnt");
        RD_UT_ASSERT(!rktp->rktp_wait_stop,
                     "completion should clear wait_stop");
        RD_UT_ASSERT(!rktp->rktp_started, "completion should clear started");
        RD_UT_ASSERT(rk->rk_consumer.assignment.started_cnt == 0,
                     "completion should decrement started_cnt");
        rd_kafka_toppar_destroy(rktp);

        {
                rd_kafka_toppar_t *rktp0, *rktp1;
                int32_t version0, version1;

                rktp0 =
                    unittest_assignment_add_removed_partition(rk, "rdut", 0);
                rktp1 =
                    unittest_assignment_add_removed_partition(rk, "rdut", 1);
                RD_UT_ASSERT(rktp0 && rktp1,
                             "failed to create two removed toppars");
                RD_UT_ASSERT(!RD_KAFKA_TOPPAR_IS_PAUSED(rktp0) &&
                                 !RD_KAFKA_TOPPAR_IS_PAUSED(rktp1),
                             "test requires unpaused partitions so only "
                             "FETCH_STOP bumps the versions");

                rk->rk_consumer.assignment.started_cnt = 2;
                rktp0->rktp_started                    = rd_true;
                rktp1->rktp_started                    = rd_true;
                version0 = rd_atomic32_get(&rktp0->rktp_version);
                version1 = rd_atomic32_get(&rktp1->rktp_version);

                rd_kafka_assignment_serve_removals0(rk, test_ops);
                RD_UT_ASSERT(rd_atomic32_get(&rktp0->rktp_version) ==
                                 version0 + 1,
                             "first started partition in the same removal "
                             "round should request one FETCH_STOP");
                RD_UT_ASSERT(rd_atomic32_get(&rktp1->rktp_version) ==
                                 version1 + 1,
                             "second started partition in the same removal "
                             "round should request one FETCH_STOP");
                RD_UT_ASSERT(rk->rk_consumer.assignment.wait_stop_cnt == 2,
                             "same removal round should await both stop "
                             "replies");
                RD_UT_ASSERT(rktp0->rktp_wait_stop && rktp1->rktp_wait_stop,
                             "same removal round should set wait_stop on both "
                             "toppars");

                /* In this no-cgrp fixture, consuming the final outstanding
                 * stop through the production path would complete assignment
                 * and dereference the absent cgrp. Consume only the first
                 * production stop here; the final completion stays local to
                 * the helper below. */
                rd_kafka_assignment_partition_stopped(rk, rktp0);
                RD_UT_ASSERT(rk->rk_consumer.assignment.wait_stop_cnt == 1,
                             "production completion should clear exactly one "
                             "waited stop");
                RD_UT_ASSERT(rk->rk_consumer.assignment.started_cnt == 1,
                             "production completion should decrement started "
                             "count once");
                RD_UT_ASSERT(!rktp0->rktp_wait_stop && !rktp0->rktp_started,
                             "production completion should clear the first "
                             "toppar");
                rd_kafka_toppar_destroy(rktp0);
                RD_UT_ASSERT(rktp1->rktp_wait_stop && rktp1->rktp_started,
                             "production completion should leave the second "
                             "toppar pending");

                rd_kafka_assignment_complete_stop(&rk->rk_consumer.assignment,
                                                  rktp1);
                RD_UT_ASSERT(rk->rk_consumer.assignment.wait_stop_cnt == 0,
                             "final helper completion should clear "
                             "wait_stop_cnt");
                RD_UT_ASSERT(rk->rk_consumer.assignment.started_cnt == 0,
                             "final helper completion should clear "
                             "started_cnt");
                RD_UT_ASSERT(!rktp1->rktp_wait_stop && !rktp1->rktp_started,
                             "final helper completion should clear the second "
                             "toppar");
                rd_kafka_toppar_destroy(rktp1);
        }

        rd_kafka_q_destroy_owner(test_ops);
        rd_kafka_destroy_flags(rk, RD_KAFKA_DESTROY_F_NO_CONSUMER_CLOSE);

        RD_UT_PASS();
}


int unittest_assignment(void) {
        int fails = 0;

        fails += unittest_assignment_stop_pending();

        return fails;
}


/**
 * @brief Pause fetching of the currently assigned partitions.
 *
 * Partitions will be resumed by calling rd_kafka_assignment_resume() or
 * from either serve_removals() or serve_pending() above.
 */
void rd_kafka_assignment_pause(rd_kafka_t *rk, const char *reason) {

        /**
         * TODO KIP-932: Check how can remove the invocation
         * of this function altogether for share consumers.
         */
        if (RD_KAFKA_IS_SHARE_CONSUMER(rk)) {
                return;
        }

        if (rk->rk_consumer.assignment.all->cnt == 0)
                return;

        rd_kafka_dbg(rk, CGRP, "PAUSE",
                     "Pausing fetchers for %d assigned partition(s): %s",
                     rk->rk_consumer.assignment.all->cnt, reason);

        rd_kafka_toppars_pause_resume(rk, rd_true /*pause*/, RD_ASYNC,
                                      RD_KAFKA_TOPPAR_F_LIB_PAUSE,
                                      rk->rk_consumer.assignment.all);
}

/**
 * @brief Resume fetching of the currently assigned partitions which have
 *        previously been paused by rd_kafka_assignment_pause().
 */
void rd_kafka_assignment_resume(rd_kafka_t *rk, const char *reason) {

        /**
         * TODO KIP-932: Check how can remove the invocation
         * of this function altogether for share consumers.
         */
        if (RD_KAFKA_IS_SHARE_CONSUMER(rk)) {
                return;
        }

        if (rk->rk_consumer.assignment.all->cnt == 0)
                return;

        rd_kafka_dbg(rk, CGRP, "PAUSE",
                     "Resuming fetchers for %d assigned partition(s): %s",
                     rk->rk_consumer.assignment.all->cnt, reason);

        rd_kafka_toppars_pause_resume(rk, rd_false /*resume*/, RD_ASYNC,
                                      RD_KAFKA_TOPPAR_F_LIB_PAUSE,
                                      rk->rk_consumer.assignment.all);
}



/**
 * @brief Destroy assignment state (but not \p assignment itself)
 */
void rd_kafka_assignment_destroy(rd_kafka_t *rk) {
        if (!rk->rk_consumer.assignment.all)
                return; /* rd_kafka_assignment_init() not called */
        rd_kafka_topic_partition_list_destroy(rk->rk_consumer.assignment.all);
        rd_kafka_topic_partition_list_destroy(
            rk->rk_consumer.assignment.pending);
        rd_kafka_topic_partition_list_destroy(
            rk->rk_consumer.assignment.queried);
        rd_kafka_topic_partition_list_destroy(
            rk->rk_consumer.assignment.removed);
}


/**
 * @brief Initialize the assignment struct.
 */
void rd_kafka_assignment_init(rd_kafka_t *rk) {
        rk->rk_consumer.assignment.all = rd_kafka_topic_partition_list_new(100);
        rk->rk_consumer.assignment.pending =
            rd_kafka_topic_partition_list_new(100);
        rk->rk_consumer.assignment.queried =
            rd_kafka_topic_partition_list_new(100);
        rk->rk_consumer.assignment.removed =
            rd_kafka_topic_partition_list_new(100);
}
