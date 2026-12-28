# Boundless librdkafka native patches

## Boundless #1797 · v2.16.0

The baseline is v2.16.0 (`c6c9973c`). Its LeaveGroup callback logs through
the client even when the broker argument is null (upstream `65160574`).
The direct cgrp unit test passes a null broker and WAIT_COORD and checks
that the pending Leave flag clears. On Linux x86-64 the injected test
segfaulted on `ef8711f4` and passed on this rebuild. This demonstrates the
handler defect only. A null broker through Boundless remains unverified.

The release includes #5545 (cluster ID), #5136 (atomics), #5089 (timer
callback snapshot), #5488 (consumer heartbeat), #5574 (FETCH_STOP) and
#5213 (assignment). The coordinator timer in #5457 is still needed.
The release sets creq_ts_timeout but never checks it. Keep the timer,
the check and the transaction regression from `b1976bf2`.

The transport and SASL callbacks, bounded resource use, local close,
retry and result semantics and partition position changes below still
apply. The earlier run results describe their respective revisions.

Linux x86-64, Debug static build on `c6c9973c` with this patch:

- The direct handler regression passed in `rt-21d1c8e8778a4ab8af6a1225aef3a573`.
  The corresponding failure on `ef8711f4` was `rt-baf147121e59462b8fce747119561b9b`.
- Classic `rt-ffabcb1a0a9e4b918f9250272ccf0547` and consumer
  `rt-a344a9cd850c49afa8b979dc8ebdf6f4` passed the selected native tests,
  including 0000, 0084, 0105, 0117, 0138, 0139, 0143, 0145, 0146 and 0161.
  Classic also covered 0104, 0106, 0113, 0116 and 0160. Consumer covered
  0102, 0147 and 0148.
- With Kafka 4.3.1, `rt-e77ac418db6e44af892fd6b07307fcf3` passed 0015,
  0029, 0034 and 0137 under both protocols and 0084 under classic.
  Classic subscription tests 0045 passed in `rt-8b4f8bcd7ebf44c98a3d3c0a4fa340ba`.

## Earlier patch evidence

CMake native tests 0000, 0146 and 0147 pass on macOS arm64; set
TEST_CONSUMER_GROUP_PROTOCOL=consumer for 0147. Added atomic_exchange verifies
previous-value returns for 32/64 bits, including the full-width 64-bit value.
Retain assignment-removal unit tests from #5574 and cluster-ID mock vectors
from #5545. Other platforms remain separate build/test gates.

A destroy with `RD_KAFKA_DESTROY_F_NO_CONSUMER_CLOSE` ends the commits waiting
for a group coordinator at once instead of `session.timeout.ms` after
termination began: that flag calls for immediate termination and nothing waits
for those commits, while rust-rdkafka's caller-owned close destroys with it
(Boundless #66). Test 0084_destroy_flags_mock: destroy took 30000 ms before,
under 1 ms after. Before #5457, Boundless's send_offsets test without a group coordinator
waited without end; its 0105 subtest passes after. Tests 0084, 0105
(full), 0106, 0113, 0116 and 0117 pass on macOS arm64.

A manual OffsetCommit is sent again only while it was never transmitted
(Boundless W7b). Upstream (`e1db7eaa`) retries a transmitted OffsetCommit up to
twice (#3398), including COORDINATOR_LOAD_IN_PROGRESS and an all-partitions
UNKNOWN_TOPIC_OR_PART reply. It also defers a commit that failed with a
transport error, NOT_COORDINATOR or COORDINATOR_NOT_AVAILABLE until the
coordinator returns, then sends it again. These retries do not serialize
overlapping commits: a later commit can pass an older request during retry
backoff, and the stale retry can overwrite the newer commit.

For ordinary nontransactional commits, COORDINATOR_LOAD_IN_PROGRESS and an
all-partitions UNKNOWN_TOPIC_OR_PART reply prove that the requested offsets
were not appended. The fork still returns these refusals to the program,
which decides whether to commit again, at the cost of upstream's automatic
recovery. A mixed reply is not proof that every partition was unapplied.
Transport failures, NOT_COORDINATOR, COORDINATOR_NOT_AVAILABLE and
REQUEST_TIMED_OUT can instead leave the result ambiguous. Even a certainly
unapplied request can become stale before its retry, so the fork keeps the
same no-transmitted-retry policy for both kinds of failure.

The request uses upstream's RD_KAFKA_REQUEST_NO_RETRIES, under which
rd_kafka_buf_retry() retries a buffer only while rd_kafka_buf_was_sent() is
false, and the consumer group defers only a commit whose request was never
transmitted. A transmitted commit that fails ends with its error. KIP-848's
re-commit of automatic commits after STALE_MEMBER_EPOCH is unchanged. Test 0117
offset_commit_resent_only_if_never_transmitted: before, the transmitted commit
was sent again and returned NO_ERROR (with only the retry limit, the deferral
still sent it again); after, it ends with ERR__TRANSPORT, the
never-transmitted commit is retried once and succeeds, the broker receives 2 OffsetCommits and offset 2
stays committed. 0117's REQUEST_TIMED_OUT test and 0143's offset_commit test
now assert one OffsetCommit and the commit error (before: 2 requests and
success). All local tests pass on macOS arm64 with the classic and consumer
group protocols; 0143's FindCoordinator timing failed twice under the consumer
protocol on a loaded host and passed three reruns, a fixture defect that
Boundless #309 below corrects.

## Boundless #309: 0143 FindCoordinator fixture

Test only; native behavior is unchanged. 0143's `test_find_coordinator` created
the consumer before installing the four FindCoordinator errors. Coordinator
discovery starts at creation on the native thread, so a query answered first
leaves the next one 600 s away and the errors are never consumed. It also
measured the gap after the first FindCoordinator, whose reply retires the
bootstrap broker and resets the query interval by design
(`rdkafka_cgrp.c` `_DESTROY_BROKER`), and asserted no minimum number of gaps.
The subtest now installs the errors before creating the consumer, skips the
gap after the first FindCoordinator, measures only the `num_retries - 1` gaps
that follow an error reply (the query after the last error is answered, and a
later one is not a retry) with the existing bounds, and asserts that all of
them were measured. On macOS arm64 (CMake Debug, static, no SSL/SASL), full
0143 at `d8fbe0cf` passed with the classic (load 21.8) and consumer (load 7.9)
group protocols, the race not reproducing; with this change both passed
(loads 58.7 and 85.1).

## Boundless #308: transactional requests sent again only if unprocessed

A failed AddOffsetsToTxn, TxnOffsetCommit or EndTxn attempt is sent again only
when the coordinator cannot have processed it: it was never transmitted, or
the coordinator refused it before acting. Upstream (`d8fbe0cf`) resends a
transmitted AddOffsetsToTxn and EndTxn through `rd_kafka_buf_retry()` with
`RD_KAFKA_REQUEST_MAX_RETRIES` after transport loss, request expiry,
COORDINATOR_NOT_AVAILABLE, NOT_COORDINATOR, REQUEST_TIMED_OUT,
COORDINATOR_LOAD_IN_PROGRESS, CONCURRENT_TRANSACTIONS and (AddOffsetsToTxn)
UNKNOWN_TOPIC_OR_PART, and a TxnOffsetCommit through a fresh coordinator
request after 500 ms for the same errors; the Java client re-enqueues all
three on disconnect. A transmitted original can still be waiting in a broker
request handler when the automatic copy succeeds and the transaction moves
on; it then acts on later work: a late AddOffsetsToTxn reopens a completed
transaction as ONGOING, which later times out and fences the epoch, a late
TxnOffsetCommit replaces a later offset in the same transaction, and a late
EndTxn (v0-1 carries only ID, epoch and result) commits or aborts the next
transaction.

`rd_kafka_txn_may_resend()` in `rdkafka_txnmgr.c` is the one check the three
resend sites call. It allows a resend when `rd_kafka_buf_was_sent()` is false,
or the answer is CONCURRENT_TRANSACTIONS (a pending transition or PREPARE state
for AddPartitions and EndTxn, failed transaction verification before the
TxnOffsetCommit write), or, for TxnOffsetCommit only, COORDINATOR_LOAD_IN_PROGRESS
(the loading check precedes record generation). The transaction coordinator
can answer COORDINATOR_LOAD_IN_PROGRESS for AddOffsetsToTxn and EndTxn after a
successful log append, so it proves nothing there. Unlike W7b, refusals are
still resent: the transactional API runs one call at a time, so a refused
attempt, which had no effect, cannot act on later work. Every other failure
is returned as a retriable error:

- AddOffsetsToTxn keeps the existing retriable result. An attempt the
  coordinator may have appended (NOT_COORDINATOR, COORDINATOR_NOT_AVAILABLE,
  REQUEST_TIMED_OUT, COORDINATOR_LOAD_IN_PROGRESS, UNKNOWN_TOPIC_OR_PART)
  sets `txn_started`, as `_TRANSPORT`/`_TIMED_OUT`
  already did, so abort_transaction() of an offsets-only transaction still
  sends EndTxn instead of completing locally while the broker transaction
  stays ONGOING. The cost upstream already accepts after transport loss:
  when such an attempt was in fact not appended, that EndTxn finds no ongoing
  transaction and INVALID_TXN_STATE is fatal.
- TxnOffsetCommit returns the retriable error without requiring abort; the
  API-timeout branch is unchanged.
- EndTxn steps COMMITTING_TRANSACTION back to BEGIN_COMMIT (a new valid
  transition) and ABORTING_TRANSACTION back to BEGIN_ABORT, as upstream does
  for a failed abort, so the application's resumed commit_transaction() or
  abort_transaction() sends a new EndTxn instead of waiting for one no longer
  in flight.

Builders keep `MAX_RETRIES`: a never-transmitted or refused attempt is retried
until the API timeout as before. The other group requests keep upstream's
retries:

- SyncGroup: a repeat in another generation gets ILLEGAL_GENERATION; in STABLE
  the coordinator returns the current assignment and ignores the repeated one,
  and a pending write is re-checked by generation. No stale payload overwrites
  later state.
- Classic Heartbeat validates member and generation and only reschedules the
  session timer; it carries no payload to replay.
- ConsumerGroupHeartbeat keeps upstream's retries: the next ordinary heartbeat
  can carry the same epoch and subscription, leaving the late-original route;
  heartbeats carry no sequence to fence it.

Regression, 0105 on macOS arm64 (CMake Debug, static, no SSL/SASL):
`do_test_txn_resent_only_if_unprocessed` runs each of AddOffsetsToTxn,
TxnOffsetCommit, EndTxn(commit) and EndTxn(abort) against a transmitted
request answered only after it timed out, NOT_COORDINATOR,
CONCURRENT_TRANSACTIONS and COORDINATOR_LOAD_IN_PROGRESS, counting requests
with mock request tracking. Before (new test against `d8fbe0cf` source): the
no-answer, NOT_COORDINATOR and (except TxnOffsetCommit) loading cases were
sent again and succeeded, so the expected failure was missing; the
CONCURRENT_TRANSACTIONS and TxnOffsetCommit loading cases passed. After: those
cases fail retriable, not abortable or fatal, after 1 request and the
application's repeat sends exactly 1 more and succeeds; refusals still take 2
requests and succeed. `do_test_txn_abort_after_ambiguous_add_offsets`: an
offsets-only transaction whose AddOffsetsToTxn is answered NOT_COORDINATOR
fails send_offsets retriable and abort then sends 1 EndTxn (before:
send_offsets succeeded after the resend). Changed to assert the rule:
`recoverable_errors`, `endtxn_infinite`, `endtxn_timeout` and `txn_req_cnt`
now inject refusals for the internal retries they test; `endtxn_errors`
scenarios #0-#2 expect a retriable COORDINATOR_NOT_AVAILABLE, NOT_COORDINATOR
or COORDINATOR_LOAD_IN_PROGRESS and an explicit repeat;
`endtxn_timeout_inflight` expects the resumed call to fail retriable when the
in-flight EndTxn times out, and a third call to succeed; `switch_coordinator`
and `switch_coordinator_refresh` repeat commit/abort or send_offsets after a
retriable NOT_COORDINATOR; `offset_commit_doesnt_retry_too_quickly` uses
COORDINATOR_LOAD_IN_PROGRESS for the 500 ms retry delay it measures.
`send_offsets_concurrent_is_retried` and `disconnected_group_coord` (the
never-transmitted resend) are unchanged. Full 0105 passes with the classic
and consumer group protocols. The group test 0117 passes with both
protocols; 0147 and 0148 pass with the consumer protocol and skip with the
classic one, which they do not support; and 0102's mock subtest passes with the consumer protocol (the
mock cluster does not implement static membership for the classic one). The
full local suite (`-l`) passes with both protocols apart from 0138, whose
failure is the W5-D6 fault corrected below (Boundless #440).

## W17d: configured populations and linear aborted transaction storage

The pinned upstream client creates bootstrap, metadata and coordinator brokers
and topic/desired partition handles without aggregate admission. The new optional
`broker.population.max` and `partition.population.max` properties default to zero
(upstream behavior); positive selections admit at their native owners before
creation and retain places until final destruction. Logical coordinator places
are included at client construction; the fixed INTERNAL dummy is infrastructure.
Exhaustion retains a distinct fatal population code. Topic, produce, lookup and
assignment paths propagate refusal without null dereferences, retries or
fabricated success. An eager assignment can already have cleared its previous
assignment when addition refuses, as upstream does for other addition errors.
The existing first pass obtains and checks each handle before marking the assignment; it uses actual per-creation admission, without a quota predictor. The patch preserves those actual effects. Broker list removal no longer refunds
a place while its broker object remains alive. Native threads, supplied transport,
close and transmitted-commit retry behavior are unchanged.

Upstream preallocates the complete Fetch aborted-transaction count for every
PID, giving quadratic storage for distinct PIDs. Per-PID offset vectors now grow
with their actual entries using checked sizes, without a new limit; the existing
Fetch array-count decoder bound and read-committed lookup/pop/sort behavior stay.

Regression evidence (macOS arm64, work branch): `TESTS=0146,0000
RD_UT_TEST=aborted_txns .../test-runner -p1 -Q -l` passed. Population paths cover
bootstrap/learned brokers, logical group allowance, retained replacement after
list removal, UA/desired/metadata growth and assignment refusal. The retained
broker test gates its real thread-exit interceptor, then observes refusal while
the decommissioned object remains alive; the retained toppar test holds its real
handle. The aborted suite checks linear aggregate slots, repeated PID offsets,
next/pop and the existing Fetch count decoder at and beyond its bound. These
focused results do not claim a complete native lane.

## Runtime reply bounds

When a runtime connect callback is set, a Metadata reply may carry at most
4096 topics and partitions together. Upstream
bounds each Metadata array alone (`RD_KAFKAP_TOPICS_MAX`, 1,000,000 topics, and
`RD_KAFKAP_PARTITIONS_MAX`, 100,000 partitions per topic) and allocates from
those counts. It keeps a record's headers unparsed until they are read and
then refuses more than 100,000 (`rd_kafka_msg_headers_parse`). Boundless opens its
clients through `SuppliedTransport` in the companion rust-rdkafka fork, which
sets the callback, so a broker reply cannot make the native client allocate
beyond these counts inside the Boundless process. Boundless's Kafka guide
states the Metadata bound.

`rdkafka_metadata.c` counts topics, then adds each topic's partitions before
allocating them. Without the callback upstream Metadata bounds still apply.

### Ordered record headers (Boundless #3140)

Remove the runtime 128-header peek. Its failure looked like a partial fetch,
stalling the partition. Keep the delimited v2 slice until first access, even
if empty. Upstream v2.16.0 conflates missing and negative counts with zero.
Check the signed 32-bit fields within that slice, preserve legacy absence,
and expose the unchanged 100000 guard and offending count through
`rd_kafka_message_headers_checked`. No extra waits, callbacks or cancellation.
Boundless Kafka codec tests drive real fetches with valid neighbours, checking
delivery or terminal refusal at the record. Retire when upstream exposes
these outcomes without losing the position.

### Broker discovery and Metadata refusals (Boundless #3139)

Our initial limit error lost the count on the way to both callers. Keep
the first rejected sum on this request and pass its description to the
synchronous error or the refresh event. Stop parsing at the original
boundary. The operation owns the error until a waiter takes it, including
when the caller times out. Retry and cleanup rules are unchanged. Boundless
tests check v0 opening, explicit full lookup and regex refresh separately.

Upstream v2.16.0 can request just brokers internally. Its public metadata
call passes a topic list even when no local topics are known. An empty list
requests every topic, so the runtime bound prevented even opening a client
to use one small topic. Boundless Kafka open_metadata uses
`rd_kafka_broker_metadata_with_error` through rust-rdkafka to pass null
lists without auto-creation or group updates. Metadata v0 has no brokers-only
encoding. The same broker wait, timeout, decommission retry, reply ownership
and close handling apply. The native brokers-only request follows the
existing refresh rules for outstanding requests and retry on transport loss.

Both runtime count checks return permanent `_METADATA_LIMIT` through the
same cleanup as a bad reply. No partial result is applied. The requester
gets the failure directly. Background refreshes and group callbacks also
report the limit to the client error queue because their internal completion
does not answer the application. Group refresh scheduling is unchanged.
Reassess the extra API when upstream exposes broker discovery with the
same reply and error ownership. Boundless tests
`broker_discovery_keeps_small_topics_usable` and
`regex_refresh_reports_the_metadata_limit` exercise these paths with the
native mock broker. The header limit is independent.

## W5-D6: preserve the reply selected by the existing error owner

Upstream v2.12.1 (`e1db7eaa`) reduces decoded errors to native integers and
fallback C strings. SaslAuthenticate 58 becomes `_AUTHENTICATION`, admin timeout
7 can become success, and unrelated requests purged by a broker failure inherit
its native error. These values cannot establish which request the peer refused.
The optional immutable `rd_kafka_broker_reply_t` keeps the original API/version,
signed wire code, addressed broker, resource key and decoded-length explanation
on the existing response, error, event, message or keyed result owner. Public
getters borrow it; copies and destruction follow those owners. No public setter,
client error history or new completion event is introduced.

The richer synchronous metadata/watermark/offset/group entries share upstream's
implementation and return its unchanged overall status. They transfer completed
keyed results before the existing reply destruction, including error completion.
Legacy entry points retain their success-only conventions. Group listing retains
each broker's failed callback independently of the last scalar status, and
publishes only fully decoded groups/members; upstream's early counts otherwise
expose null fields when returning partial data. Unanswered offset inputs are
invalidated by the richer entry rather than reported as broker-returned offsets.

Transaction and first-fatal reply copies use the existing locks and source
selection. A previously selected local abortable error remains the EndTxn
answer even if EndTxn subsequently receives a peer error. Produce results,
metadata cache copies, DeleteRecords fanout and consumer error events carry the
selected source through their existing transfers. Transport failures, local
parse/state errors, intermediate retry replies and synthesized EOF have no reply.

Upstream's Fetch EOF synthesis can overwrite a received partition refusal on an
empty partition. It now requires a successful response before synthesizing EOF;
Apache Kafka's FetchCollector.initialize likewise handles errors before successful
fetch state. The real empty-partition Fetch regression otherwise receives no
application error. Fetch request-level errors retain request scope. This changes
neither the existing application-error branches nor their suppression/backoff.

Comparison with upstream: existing codec/correlation, retry actions, transaction
flags, deadlines, callback dispatch, purge and close stay in place; the prior
no-transmitted-OffsetCommit-retry patch remains intact. Reply custody is attached
only after successful decoding and only to the result selected for publication.
Length-bearing peer text stays separate from native fallback diagnostics.

Regression entry points: native `0000`, `RD_UT_TEST=failure_rows`, drives the
actual ListGroups/DescribeGroups callbacks (callback ordering, multiple broker
refusals and incomplete tails) and EndTxn's earlier-local-error selection. The
consumer fork's `test_failure_rows` drives actual admin/offset/group frames,
empty-partition Fetch through both Rust routes, transaction/fatal custody and
owner destruction. Focused revision/platform results are recorded with the
consumer implementation; no complete native lane is claimed here.


### W5-D6 review corrections: Produce keys and full-i32 formatting

The Produce decoder skipped TopicName below version 10, although D6's selected
reply used it for every supported version. It now uses the existing string
decoder unconditionally; version-specific leader tags and retry selection stay
unchanged. The consumer's existing real Produce outcome regression negotiates
version 9 as well as retaining the 30000 default-version case, and checks the
ordinary result and publication-child capture after native destruction.

At upstream v2.12.1 (`e1db7eaa`) and the prior pin, err2str/err2name subtract
RD_KAFKA_RESP_ERR__BEGIN before checking the range. Safe UnknownCode(i32::MAX)
therefore reaches signed overflow. Both native entries now short-circuit on the
existing range guards before index arithmetic, preserving known output and the
native Err-N?/ERR_N? fallbacks. The existing Rust native-formatting test exercises
both i32 extremes through name and Display; sanitizer results are recorded with
the review correction validation.

The existing group callback unit now identifies errors by distinct decoded broker
ids rather than collection position. Both callback schedules, two refusals,
overall native status and complete-group-prefix assertions remain.


Review-correction validation on macOS arm64: the native build and both
`RD_UT_TEST=failure_rows` units pass (including keyed broker lookup and both
callback schedules). At the same native source, Rust 1.97.0's existing
`types::tests::test_display_error` passes for EOF and both full-i32 extremes
through name and Display with native CFLAGS `-fsanitize=undefined
-fno-sanitize-recover=undefined` and `UBSAN_OPTIONS=halt_on_error=1`. The Rust
harness explicitly links the Apple Clang UBSan runtime; an initial link without
that runtime failed before running the test. No sanitizer report occurs in the
passing run. This remains a focused correction check, not a full native lane.

### W5-D6 correction: reply custody for admin offset results (Boundless #440)

W5-D6 read the API key and version for a partition's or group's reply from
`request` in the shared `rd_kafka_handle_OffsetCommit` and
`rd_kafka_handle_OffsetFetch`. The admin parsers
(`rd_kafka_AlterConsumerGroupOffsetsResponse_parse`,
`rd_kafka_ListConsumerGroupOffsetsResponse_parse`) call those handlers
without a request buffer, so a broker error in either admin result
dereferenced NULL in `rd_kafka_broker_reply_new`: 0138's
`AlterConsumerGroupOffsets_errors` never got its result (the process faults;
on macOS it shows as a hang until the runner's timeout). Upstream
(`e1db7eaa`) passes 0138. W7b was not involved: the admin parser calls the
handler with `ignore_cgrp`, which never resends.

Both handlers now take that identity from the response they parsed, which
carries its request's header (`rd_kafka_req_response`), as the admin
topic/config/group parsers already do. All 35 reply-custody calls were
checked; only these handlers can see a NULL request. No API, lock or retry
changes.

Regression, 0138 on macOS arm64 (CMake Debug, static, no SSL/SASL): the
existing `AlterConsumerGroupOffsets_errors` subtests and the new
`ListConsumerGroupOffsets_errors` (an injected OffsetFetch
GROUP_AUTHORIZATION_FAILED reaches the result) pass with the classic and
consumer group protocols. Before (work-branch test, unfixed source), the new
subtest got no result until the runner killed it.

## Boundless #179: complete header-name octets

Upstream-derived `rd_kafka_header_get_all` discards the stored name length,
although `rd_kafka_header_add` and copy retain it. The additive
`rd_kafka_header_get_all_with_name_size` borrows the same name/value pointers
and also returns the complete name length, excluding the appended terminator.
Embedded NUL is data; empty names and null versus empty values are preserved.
An absent index returns `_NOENT` without writing outputs. Legacy getters,
storage, codecs, ownership, retry and transport behavior are unchanged.

Regression: `rdunittest.c::unittest_header_name_size` drives add/get/copy/get/
destroy with invalid UTF-8, NUL, empty and duplicate names, null/empty/binary
values and absent indices. On macOS arm64 at the #179 work-branch source,
CMake static native build and `TESTS=0000 RD_UT_TEST=header_name_size
build/tests/test-runner -p1 -Q -l` both exited 0. This is a broker-free getter
check, not full native/platform acceptance.

## Boundless #442: compressed batches decoded to their end

A Fetch batch's gzip or LZ4 payload yields records only when it decodes to
its end. Upstream (`e1db7eaa`) and the prior pin decoded only a gzip batch's
first member, dropping further members and ignoring any bytes after it, and
`rd_gz_decompress` never returned for a member cut short: pass 2 sizes its
buffer from pass 1, so a stream without its end met `Z_BUF_ERROR` with
`avail_out == 0` and its loop spun on the broker thread, which client
destruction then waits for. `rd_kafka_lz4_decompress` stopped when its input
ran out, so a frame without its end mark or content checksum was accepted
(the checksum was never verified).

`rd_gz_decompress_bounded` now decodes every member (RFC 1952 2.2) in both
passes; a following member is read with gzip-only window bits, while the
first keeps upstream's gzip/zlib detection. It returns NULL, which the reader
reports as `_BAD_COMPRESSION`, when the input ends inside a member, when bytes
after a member do not start one, or when `inflate` can make no progress; its
`maximum` bounds all members' output together, as `inflateReset2` clears
`total_out`. `rd_kafka_lz4_decompress` answers `_BAD_COMPRESSION` unless
`LZ4F_decompress` returned 0, the finished frame (`lz4frame.h`); output growth,
its receive bound and `_BAD_MSG` for bytes after a finished frame are
unchanged. The consumer's handling of a failed batch is upstream's: an error
for the partition at the batch offset, repeated on each fetch.

Mature decoders: the JDK 21 `GZIPInputStream` that Kafka's Java consumer uses
decodes further members and ignores other bytes after a member;
CPython's `gzip.decompress` and async-compression (`multiple_members`) decode
further members and refuse other bytes, as this patch does, and all refuse a
cut member. Kafka's `Lz4BlockInputStream` refuses a frame without its end
mark (`PREMATURE_EOS`).

Regression, macOS arm64 (CMake Debug, static, no SSL/SASL):
`RD_UT_TEST=gzip` (one member; two members in order; a sum over the bound
refused and at the bound accepted; garbage after a member, a member without
its trailer, cut inside its deflate data or a second member cut short, and no
input refused) and `RD_UT_TEST=lz4` (complete frames with and without content
checksum; without end mark or checksum `_BAD_COMPRESSION`; bytes after the
frame `_BAD_MSG`; a 1 MiB frame without content size that must grow its
output decodes fully) pass. Against the previous decoders the gzip unit fails
at the two members (only the first decoded) and the LZ4 unit at the frame
without its end mark (accepted). Boundless's
`protocols::kafka::tests::codecs::a_compressed_batch_reaches_the_program_only_when_decoded_to_its_end`
drives crafted batches through the Fetch reader. With this patch and #440's
correction, 0000 (every unit), 0138, 0105 and 0143 pass with the classic and
consumer group protocols.

Full local suite (`-l`) at `fedec461` on macOS arm64: with the classic group
protocol every test passes except 0146's `broker_population_max`, which failed
once at load average 17-20 and passed alone; with the consumer protocol every
test passes except 0104, which times out in the same way at the prior pin
`753d47e3` and at upstream `e1db7eaa`. Its follower-down subtest takes down
the mock broker that coordinates the test's group, and closing the consumer
then waits for the deferred offset commit until `session.timeout.ms` has
passed (`rdkafka_cgrp.c`); the consumer protocol keeps the library's 45 s
default, which exceeds 0104's 50 s limit. Upstream's CI runs this suite with
`CI=true`, which raises the time-limit multiplier; with it, 0104 passes at
`e1db7eaa` and at `fedec461`. Full local suites under the consumer protocol
set `CI=true` as upstream does.

Windows CMake builds include Snappy (Boundless #595). With
`WITHOUT_WIN32_CONFIG`, on by default for CMake on Windows, `src/CMakeLists.txt`
defined `WITH_SNAPPY` from a CMake variable that nothing declares, so it was
always 0: producers refused `compression.codec=snappy` ("snappy not enabled at
build time") and Snappy batches could not be decoded. Every other build enables
it unconditionally: `snappy.c` is always compiled, the generated `config.h`
defines `WITH_SNAPPY 1`, `BUILT_WITH` lists SNAPPY and the Visual Studio
project's `win32_config.h` defines it too. Upstream (`e1db7eaa`) keeps the
undeclared variable. This branch now defines it as 1, as `config.h` does.
Windows 11 x64 at `3f8ff956` through rust-rdkafka `417ae5f5`: Boundless's
current Kafka 4.3.1 real-peer suite passes 214 tests, including the
five-codec test whose Snappy selection had been refused before.

## Boundless #1046: the runtime connect callback runs without the broker lock

`runtime_connect_cb` is called with no broker lock held. Under `rkb_lock` the
transport copies `rkb_nodename` with `rd_strdupa`, unlocks, and passes the copy,
`rkb_runtime_id` (assigned once at broker creation) and the opaque to the
callback (`rd_kafka_transport_connect`). Boundless's supplied transport performs
the whole dial in that callback (proxy, TLS, the frozen identity, its deadline)
and waits for its Tokio runtime there. While the callback held `rkb_lock`,
every broker scan stopped at that broker for the dial: the idempotent PID timer
(`rd_kafka_idemp_pid_timer_cb`, under `rd_kafka_wrlock(rk)`, via
`rd_kafka_broker_random0`) and the 1 s timer's `rd_kafka_connect_any`. With the
PID timer stuck holding `rk`'s write lock, a Produce on the runtime thread
(`rd_kafka_producev` → `rd_kafka_topic_new0`) waited for `rk`. The runtime the
dial needed could then never run, and the operation, its cutoff and the
connection hung (Boundless #1046). With `connect_any` stuck, every main-thread
timer stopped for the length of the dial.

Upstream (`40b8217`, and the 2.12.1 base) holds `rkb_lock` across the plain
`connect_cb` only to borrow `rkb_nodename` ("for rkb_nodename"). It releases the
lock before interpreting the return and runs its only blocking connect step,
the host lookup, unlocked (`rd_kafka_broker_connect`). Its SASL client copies
the nodename under the lock and calls the provider unlocked
(`rd_kafka_sasl_client_new`), and this branch's runtime SASL hooks already run
that way. This patch applies the same pattern to `runtime_connect_cb` only. The
plain `connect_cb` branch is unchanged. The error and retry handling after the
return is upstream's and unchanged: on error the unpublished socket is closed
and the broker takes its transport-failure path and reconnect backoff.

State during the call:
- Only the broker thread connects. It set CONNECT under the lock before resolve
  and alone owns `rkb_transport`, the address cursor and the backoff; other
  threads can only queue ops.
- A logical broker renamed during the dial (`rd_kafka_broker_set_nodename`)
  bumps `rkb_nodename_epoch` and queues CONNECT, whose handler retires the
  connection made from the older name. Nothing checks the copy before the
  returned transport is installed. That is the same window upstream has between
  its unlocked resolve and the callback, and after the callback unlocks.
- Termination waits for the callback to return, as before.

Scope of the guarantee: no librdkafka lock is held while a Boundless callback
waits for the runtime. A broker thread inside the dial still cannot serve its
ops, so runtime-side Boundless code must not wait synchronously on broker-thread
work (blocking `purge`, `flush`, synchronous metadata, destroy). Boundless runs
those on its maintenance thread or blocking workers; this patch does not change
that requirement.

Relied on by Boundless `src/protocols/kafka/runtime.rs` (the supplied
transport's connect closure). Regression:
`protocols::kafka::tests::outcomes::a_produce_answers_its_cutoff_while_a_broker_dial_waits_on_the_runtime`.
Its native witness is `rd_kafka_connect_any`'s broker scan, logged while a real
dial is held in the callback. Evidence, Boundless `7c611a4a`:
- Linux, with rust-rdkafka `417ae5f5` (librdkafka `3f8ff956`): the test fails
  at the witness's bound. The broker scans never pass the held broker.
- Linux, with this patch (rust-rdkafka `9f70fefb`, librdkafka `f7cce2f4`): the
  test passes.
- With this patch: the Kafka module tests pass on macOS arm64, the Kafka
  real-peer suite passes on Linux, and rust-rdkafka's `transport` unit tests
  pass on Linux (8 of 8). Before the
fix, a single-thread Boundless reproduction (pool run
`rt-44e6faa86411433f8c01e1b378d044b4`, Linux) showed the PID timer blocked on the
broker mutex, Produce blocked on `rk`, and the callback's runtime wait never
completing.

## Boundless #1071: consumer-wide record prefetch

Upstream 2.12.1 starts assigned fetchers on the group queue. A caller that
splits partition queues to keep group callbacks moving grants each split its
own full fetch allowance and can leave first replies on the group queue.
`enable.consumer.record.queue` installs a single event-only destination
when the partition is marked assigned. Group, OffsetFetch and other control
events keep their existing queue. A stored-offset refusal can leave an
accepted assignment without a started fetcher. Metadata notices for that
partition still reach the record queue. The Fetch scheduler reads the forwarded counts and bytes as
before. Responses already requested can pass the scheduling threshold.

Upstream checks the request version before decoding and later concatenates
the batch through the partition queue. A stop in between can unlink the
destination, leaving an old reply in the private partition queue. The opt-in
handoff checks the applied partition version, broker and active route under
the partition and queue locks before publishing decoded records, versioned
Fetch errors or EOF and committing their decoded position. An outstanding
stop also fences publication because an eager replacement can attach its
record route before the previous stop applies. Issued versions
still filter delivery as upstream does. Deferred out-of-range position
resets remain a separate control path (Boundless #1072).

Upstream enqueues version barriers for accumulating batch readers and
purges only a stale queue prefix. The opt-in event reader needs no batch
barrier. Applied transitions retire the affected partition's obsolete ops
throughout the shared queue. Assignment removal reclaims every remaining
operation of the partition and unlinks its source, including when Fetch
never started. The source lock serializes that work with singleton
insertion. An unassigned source drops late notices at the same enqueue
entry because it has no reader. Native destruction
disables and empties the shared queue before broker decommissioning.

Linux x86-64 regression 0160 (pool `rt-87e8d562a50f49f99ed49efd2bd59382`)
checks the first assignment's record route, selective retirement across 32
completed Pauses, resumption at ordered offsets, and destruction with unread
responses. It holds a broker reply after preliminary validation across stop
and re-add and checks that only the replacement offset is published. The
same run executed and passed all five subtests of upstream regression 0137
(batch barriers against Kafka 4.3.1) and all three subtests of 0145
(pause/resume against the mock broker). It executed both subtests of 0160.
The earlier quick-mode receipt skipped the subtests.


Review regression evidence on Linux x86-64, pool
`rt-31b4447f9d0b415980d12b667a243e60`. 0160 passed three subtests. The
held Fetch is released both after an eager replacement and during the
stopped interval before re-add. The latter also drives the Metadata
singleton publisher and verifies the private source and record queue stay
empty and the stopped cursor is unchanged. Both replacements deliver from
offset 1. All five upstream 0137 subtests passed against Kafka 4.3.1 and
all three 0145 subtests passed against the mock broker.

## Boundless Kafka memory: partition conditions read through position

Upstream 2.12.1 enqueues an error op on the partition's queue from
`rd_kafka_toppar_enq_error` on every Metadata reply that leaves an assigned or
desired partition's topic missing or erroring, and from the ListOffsets reply
handler after every permanent logical-offset lookup failure while
`auto.offset.reset` queries again. With `enable.consumer.record.queue` both
reach the shared record queue without passing the Fetch decision, so a reader
that polls only when it has room accumulates them without bound. Java's
consumer keeps these conditions as state and reports them when the
application calls into it; aiokafka and Sarama retry a missing topic silently.

`consumer.partition.conditions` (default false, so upstream behaviour is
unchanged) stops both enqueues:

- `rd_kafka_toppar_enq_error` returns before enqueuing;
- the permanent ListOffsets branch still runs `rd_kafka_offset_reset`. When
  that leaves the partition in `OFFSET_QUERY` or `OFFSET_WAIT` it records the
  error in the new `rktp_offset_query_err` and enqueues nothing; when the
  reset recovered from a cached start (fetch state `ACTIVE`) the explanatory
  error is a debug log only. When the reset stops the partition in
  `FETCH_RESET_ERROR`, librdkafka queues both `AUTO_OFFSET_RESET` and the
  original lookup error. Replacing the stopped state can remove pending
  notices before polling. See **Terminal offset reset stays recoverable**
  below. The temporary branch records its error while its retry is pending.

`rktp_offset_query_err` is written under the partition lock and cleared only
when the start is resolved, stopped or replaced: in
`rd_kafka_toppar_set_fetch_state` when the state leaves
`OFFSET_QUERY`/`OFFSET_WAIT`, and in `rd_kafka_toppar_fetch_start` and
`rd_kafka_toppar_seek` after they install a new position. A pause or resume
version bump keeps it. `rkt_notexists_err` keeps the reason
`rd_kafka_topic_set_notexists` accepted, written under the topic write lock
on every accepted call and cleared in `rd_kafka_topic_set_state` when the
topic leaves `NOTEXISTS`; `rkt_err` and its readers are unchanged.

`rd_kafka_position_conditions()` reads each listed partition's application
position and both conditions without creating a topic or partition or marking
one desired: `rd_kafka_topic_find`, then the known or desired partition under
the topic read lock, then the partition lock, librdkafka's own order. The
Metadata condition is `rkt_notexists_err` for `NOTEXISTS`, `rkt_err` for
`ERROR`, `_UNKNOWN_TOPIC` for `UNKNOWN`, and `_UNKNOWN_PARTITION` for an
`EXISTS` topic whose partition carries `RD_KAFKA_TOPPAR_F_UNKNOWN`. A
partition whose handle is gone gets the row `rd_kafka_position()` gives:
`RD_KAFKA_OFFSET_INVALID` and `_UNKNOWN_PARTITION`.

## Boundless Kafka memory: Metadata cache interest retention

Upstream `rd_kafka_parse_Metadata` inserts every topic of every reply into the
cache through `rd_kafka_metadata_cache_topic_update`, although the loop's
comment says only requested or existing entries are updated, and entries live
until `metadata.max.age.ms`. All-topics replies, Program lookups of distinct
topics or a broker that adds unrequested topics grow the cache between
expiries. Java's `Metadata.handleMetadataResponse` skips topics for which
`retainTopic` is false: the consumer retains its subscription, regex matches
of the latest full update and the transient topics of an offset lookup for
its duration (`ConsumerMetadata.java`, `OffsetFetcher.java`, 4.3.1).

`metadata.cache.interest` (default false) caches a reply topic only while it
has an interest: a topic handle, the consumer group subscription (literal
names, or regex matches stamped by the latest accepted all-topics reply), a pending KIP-848 assignment ID, or
an in-progress leader lookup. Both leader-lookup entries register their
topics in a refcounted name list from start until reply or timeout. A reply
topic without interest is not inserted and an existing entry for it is
removed. `rd_kafka_metadata_cache_interest_release()` removes an entry at the
moment its last interest ends, under the cache write lock: at the final
destroy of a topic handle, at a lookup's release of its names, at a
subscription change for the names the old subscription held, and, in the
same locked update that stamps a new full-reply generation, for regex entries
the new reply no longer lists. The 1 s timer keeps ordinary expiry only.
Hints (`_WAIT_CACHE` and `_NOENT`) are cache entries under the same rule:
`rd_kafka_metadata_cache_hint` inserts one only for a topic with an interest,
and still returns an uninterested topic in its query list, so which topics
are requested is unchanged and only the coalescing entry is not kept. The
release and the sweep remove hints as well as valid entries, so a replaced
subscription's hints go with it. Upstream retires a hint only when a reply for
it is parsed (`rd_kafka_metadata_cache_purge_hints`) or at its expiry
(`socket.timeout.ms`); both stay.

The full-reply generation is advanced only under `metadata.cache.interest`,
through `rd_kafka_metadata_cache_full_generation_next`; with the property off
the parser and the cache take upstream's path. Generations run `1..INT_MAX`
and 0 stays "no full reply": at the rollover every entry's generation is
cleared before the new one starts, so no earlier snapshot can become current.
A full reply accepted before a regex subscription cached none of its matches,
so setting a subscription that contains a regex clears `rk_ts_full_metadata`
and the group's next join requests a new full reply, as Java requests a
metadata update on a pattern subscription.

Evidence for both properties: Linux x86-64 pool run
`rt-955771829fae47329a6610fd3fce6a2f` built 2.12.1 with this patch
(`914ec2bf`) and ran it against a Kafka 4.3.1 broker: `0000_unittests`
(including the Metadata cache interest unit tests), every
`0160_consumer_record_queue` subtest, `0137_barrier_batch_consume`,
`0145_pause_resume_mock`, `0146_metadata_mock` and the other `0045` tests
passed. `0045_subscribe_many_updates` "with rebalance callback" failed there
while other broker tests ran in parallel: its direct all-topics Metadata
request did not list the freshly created `topic99` within 5 s. That test sets
neither property, and with both off every changed path keeps upstream
behaviour. Run alone it passed 7 of 8 times on the patch
(`rt-bf3109a2574e496b9bd9e1d3374624f4`, 2 of 3, the same 5 s wait failing;
`rt-6d167c3511dd4ba9af2b6ae23226b2c4`, 5 of 5) and 8 of 8 on the base
(`rt-30cb5f7643a540e791a41a16b3fbda37`, `rt-1f4f8fa7aab944429d3df26982c7d79b`),
where the same wait took up to 4.3 s of its 5 s.

The hint and generation follow-up (`2d18d2f3`) ran in Linux x86-64 pool run
`rt-ce139da87665472b83bc6c91be206e0d` against a Kafka 4.3.1 broker, one test
at a time. CTest ran 6 cases with 0 failures: `0000_unittests` (Metadata cache
unit tests, including subscription turnover with replies held, counting
hints, and the generation rollover), `0160` with its 13 subtests, `0137`,
`0145`, `0146` and `0045` (`subscribe_update`, `subscribe_update_mock`,
`subscribe_update_racks_mock`, `resubscribe_with_regex` and
`subscribe_many_updates` passed; `subscribe_update_non_exist_and_partchange`
and `subscribe_update_topic_remove` skipped: they need the `noautocreate` scenario,
which this broker setup does not run). The
pool run itself exited 1: the evidence wrapper required a "PASS (" line from
`0000_unittests`, which reports its unit tests as `RDUT: PASS` instead. The `0045`
visibility failure above also occurs on the base: pool run
`rt-4565f019124c46ff9a020e8338db1923` ran the broker `0045` tests 30 times in
sequence on unpatched 2.12.1 against one broker, and the first repetition
already failed the same 5 s wait for `topic99`.

Cache entries are built with `rkmce_full_generation` 0 in both constructors
(`rd_kafka_metadata_cache_entry_new` and the partition-merge copy), so a hint
or partial-reply entry is never regex-owned by an indeterminate stamp; a full
reply stamps its entries after construction. The cache unit test checks a
hint's zero stamp and that replacing its literal subscription with a matching
regex, when the latest full reply did not list it, removes the hint.

Evidence for `b7dc5023`, Linux x86-64 against a Kafka 4.3.1 broker, one test
at a time: pool run `rt-b1b96cb95f624db0bfef84ad47373972` (wrapper exit 1)
ran 6 CTest cases. `0000_unittests` (both Metadata cache unit tests), `0160`
with its 13 subtests, `0137`, `0145` and `0045` passed, with the same two
`noautocreate` `0045` tests skipped. `0146` failed one subtest,
"producer, two leader changes": its leader-change migration took 1,211 ms
against a 500 ms bound, a full 1 s spent before the next produce began. The
same subtest failed once in five `0146` runs on the patch
(`rt-5fa0f76f080146749a983b681288db17`) and passed in five on the base
(`rt-2b5790b51a99431fb26fdeb15e85b956`). Run 40 times with every leader-change
subtest, it passed 160 of 160 on the patch
(`rt-abee9ce4689d4ae4b7db0065896fcd04`, at most 233 ms) and failed once on the
base, at 1,205 ms (`rt-7248b7b11309496fb29ffa04a1c48b64`): an intermittent
mock-cluster delay, not this patch. Pool run
`rt-2663238a858641c58e64dab9d711ce34` reran `0000` and `0160` through the
corrected wrapper, which counts `RDUT: PASS` lines for `0000`: exit 0.

## Explicit epoch-zero timestamp

Upstream's legacy timestamp argument maps zero to the producer clock. The
opt-in exact tag passes zero through the common native message constructor.
The legacy variadic tag and single and batch APIs retain their clock default.
Boundless's Produce adapter uses this tag through Rust `BaseRecord`.
The Boundless Kafka test `epoch_zero_and_an_omitted_produce_timestamp_are_distinct`
checks the timestamps on consumed records and the original delivery reports.

## Boundless #1072, #1073, #1616: position currency (kafka-2)

Base: `a24ab676` on `boundless` (2.12.1 with the patches above). Compared with
upstream releases v2.12.1 through v2.16.0 and master `52d97b8d`; none of the
paths below changed there except the stock batch progress fix.

Each patch here has a test that fails without it. Earlier kafka-2 patches for
ListOffsets lookup selection, leader-epoch validation selection, assignment
OffsetFetch settlement, the legacy Stored lookup and application progress
booked under the partition lock had no such evidence and were reverted; those
paths are upstream's again (with #5213 below). Boundless documents the
weaker result that follows (a pending `assign(END)` lookup can undo a Seek,
upstream confluentinc/librdkafka#5698) in its Kafka integration guide.

**Upstream #5213, taken as written.** `7afc6ca6` (released in v2.13.2) is
cherry-picked unchanged with its `0137-barrier_batch_consume` EOF test: batch
consume books progress only for a successful `RD_KAFKA_OP_FETCH`, so an error
notice (EOF, either reset notice) no longer advances the application position.
Only its CHANGELOG hunk was dropped.

**A Stored Seek is refused before a version is issued.** A list Seek first
looks up the partition handle. A missing handle gives `_UNKNOWN_PARTITION`.
For a known partition, upstream also refuses
`RD_KAFKA_OFFSET_STORED` with `_INVALID_ARG`, but in the Seek handler
(`rd_kafka_toppar_seek`), after `rd_kafka_toppar_op_seek` has issued the new
version barrier. The refused Seek therefore still makes dequeue discard the
queued records of the unchanged position (Boundless #1073). The check moves
into `rd_kafka_toppar_op_seek`, before the barrier; it destroys the reply
queue and returns the same `_INVALID_ARG`. Error path compared with upstream:
the same code reaches the caller, now as the submission result instead of the
handler's reply; sibling rows of a list Seek are still applied.

**Terminal offset reset stays recoverable.** With `auto.offset.reset=error`
upstream leaves the partition in `NONE` with an error notice that a later
Pause/Resume or Seek barrier purges or that outlives a replacing Seek.
The partition now enters `RD_KAFKA_TOPPAR_FETCH_RESET_ERROR`; its notice is
marked terminal (`rd_kafka_consumer_err_terminal`), survives the version
purge (`rd_kafka_q_purge_toppar_version` stops at terminal notices) and is
retired only by an accepted start, stop or Seek, which follow the forwarding
chain. Seek accepts the state unless a stop is pending (`_STATE`). Upstream's
error path purges the notice with each barrier. Here terminal notices remain
until the state is replaced. A failed start can queue both reset and lookup
errors.

**Fetch replies and definitive Fetch resets apply only to the current
position.** Upstream checks the broker and fetch version before the reply is
decoded but publishes records, moves the cursor and starts an
`OFFSET_OUT_OF_RANGE` reset without rechecking, and its preferred-replica and
backoff branches act on a stale reply. The selected request buffer
(`rktp_fetch_request`) is recorded at Fetch build; `rd_kafka_toppar_fetch_current`
is the one check, and `rd_kafka_toppar_fetch_publish` the final handoff for
both queues. A definitive out-of-range reset is taken only from a current
reply; it is a callback op carrying its applied version, and
`rktp_fetch_reset_version` keeps the partition from fetching at that version
until the op is applied. A migration does not discard it, so it is applied by
version alone, as upstream always applies the reset (an earlier revision
dropped it on migration and restarted from the original start offset).
Retry/backoff: upstream backs off the partition for any error reply; a stale
reply here does not back off the current position.

**Tail is counted back once.** Upstream subtracts the Tail count in
`rd_kafka_toppar_next_offset_handle` whenever the partition's query position
is a Tail selector, so an absolute position installed later (a leader-epoch
truncation correction, an absolute Seek) is counted back again. The
subtraction moves into `rd_kafka_toppar_handle_Offset`, where the ListOffsets
reply for that selector is applied; every other position is installed as
given.

**A forced clear refuses a replaced assignment change.** Under a fatal error
or termination upstream turns every assign call into a full unassign and
reports success, also for a call that asked for something else. The clear
still runs, and only a false success is removed: a nonempty `assign()` or
`incremental_assign()`, and an `incremental_unassign()` whose partitions are
not exactly the current assignment, answer `_FATAL` (naming the actual fatal
error) or `_STATE` while terminating. A full unassign keeps the clear's
result, an empty incremental call is acknowledged, and an
`incremental_unassign()` of exactly the current assignment, which the clear
performs, keeps its success: the revoke callback of a closing cooperative
consumer (upstream 0029, 0117, 0147, 0139 under the consumer protocol).

Tests: `tests/0161-position_currency.c` (Stored Seek refusal incl. legacy API
and mixed rows, terminal reset recovery with and without Pause/Resume, a Fetch
reset held across a migration, forced-clear assignment results incl. a
matching `incremental_unassign()`, Tail counted back once after an absolute
Seek); upstream `0137` for #5213. Boundless relies on these through its Kafka
driver (`src/protocols/kafka/runtime.rs`); its wire regressions
`kafka_batch_old_fetch_error_keeps_replacement_assignment`,
`kafka_batch_tail_start_keeps_the_absolute_epoch_correction`,
`kafka_batch_refused_stored_seek_keeps_queued_records` and
`kafka_batch_assign_substituted_by_fatal_keeps_the_end` fail without them.

Evidence, Linux x86-64, Debug static build (code identical to the tested
`ef8711f4`): pool run `rt-810c4d6a0a404ec8962e31e50b7ab6f3` passed `0000`,
`0104`, `0117`, `0139`, `0143`, `0145`, `0146`, `0147`, `0148`, `0160` and
`0161` under the classic protocol; `rt-b5c167dce09244dcaf45edf71505caf5`
passed `0000`, `0117`, `0139`, `0143`, `0145`, `0146`, `0147`, `0148` and
`0161` under the consumer protocol; `rt-93f1c517b7a141e9a4abf710b1f3d097`
passed `0015`, `0029`, `0034` and upstream `0137` against a Kafka 4.3.1
broker under both protocols. The `0161` migration subtest fails without the
Fetch reset fix (`rt-2a12783e6c934ba6846af9f6953366f6`, at `6e40518f`). Two
consumer-protocol failures occur on the unpatched base `a24ab676` the same
way and are not caused by these patches: `0104` "with follower down" close
timeout (Boundless #450) and `0160` `test_cache_regex_subscription` timeout
(Boundless #1676). Boundless's Kafka module with real peers passed 270 tests
including its kafka-2 regressions (`rt-72c3b79623e245e8981824b98e26c2be`).

## Boundless #2096 · counted group text

[Upstream #5717](https://github.com/confluentinc/librdkafka/issues/5717)
reports truncated client IDs. In addition, the ListGroups follow-up can ask
DescribeGroups for a different group when the listed ID contains NUL.
Boundless Kafka list_groups in operations.rs needs the original identity and
complete member text. Carry the listed slices through request construction
and retain byte lengths for group and member strings through Rust decoding.
A null listed ID fails that broker's result before targeting another group.
Other error, retry and timeout handling is unchanged.

The wrapper's kafka_group_list_uses_the_complete_listed_id_and_member_text
captures both requested IDs and checks distinct member suffixes.
group_and_member_text_are_fallible checks full UTF-8 fields.

## Boundless #2441 · flexible SaslAuthenticate

Kafka connections to brokers offering only SaslAuthenticate v2 need a
flexible frame. Select up to v2 and use the versioned bytes codec and tag
reader. Keep handshake selection and the SASL exchange unchanged. Remove
when upstream supports v2. Exercise kafka_flexible_authentication in the
wrapper and in_place_sasl_reauthentication and kafka_connect_preserves_authentication
in Boundless.

## Boundless #2440, #2451, #2439 · administrative writes

CreateTopics and AlterConfigs accept counted keys and nullable values.
Carry their lengths through copying and serialization. Route the empty
BROKER resource as cluster defaults without converting it to broker zero.
Keep the single named broker restriction. Remove when equivalent upstream
interfaces are available. The wrapper test admin_counted_configs_and_broker_defaults
captures both requests and checks the returned default resource.

## Boundless #2425 · transactional consumer offsets

Boundless src/protocols/kafka/operations.rs sends live consumer metadata
with SendOffsetsToTransaction. Upstream librdkafka can negotiate
TxnOffsetCommit v0–2 and silently omit the generation, member or instance.
Require v3 when any of these is present. Keep group-only negotiation and
the existing unsupported-version error path, including its abort requirement.
Timeouts, retries and shutdown are unchanged.

The rust-rdkafka test joined_offsets_require_txn_offset_commit_v3 checks
that v2 sends no offset commit and allows abort after AddOffsetsToTxn,
and that v3 sends membership and commits. Retire the patch when upstream
prevents this downgrade.

## Boundless #2439, #2441, #2096 · reply attribution

Boundless src/protocols/kafka/operations.rs uses an empty BROKER name
for cluster defaults in alter_configs. Upstream rejects empty names.
Only an actual zero-length BROKER reply may match the new default.
A null BROKER name or a nonempty one starting with NUL takes the
unexpected-resource parse error before C string conversion. For named
resources see the counted-name repair for Boundless #2453. A reply
with an embedded NUL cannot match by prefix.
Retry and timeout handling is unchanged.

admin_default_requires_an_empty_reply_name checks both invalid names
and a refusal for the empty name. The Boundless test
kafka_configuration_writes_keep_counted_values_and_broker_destinations
distinguishes that refusal from broker zero.

Keep the upstream SASL refusal order for kafka_connect. After the code
and message, return an authentication failure before decoding success
fields, even if the lifetime is missing. Flexible success still reads
the token, lifetime and tags. Retry and timeout handling is unchanged.

kafka_group_list_rejects_null_id_before_describe verifies that a null ID
in ListGroups returns the broker's parse error and sends no DescribeGroups.

## Boundless #2797 · retry wait after many retries

[Upstream #5656](https://github.com/confluentinc/librdkafka/pull/5656),
merged as `74c584019d53aa477f4229a859f8940c14505bf8` after v2.16.0, is not in
a stable release. v2.16.0 computes a message's retry wait as
`2^(retries - 1) * retry.backoff.ms` in a 32-bit int. The product overflows
from the 26th retry with the default 100 ms, or the 14th with 300000 ms, and
the message is retried too early. The KIP-848 and share consumer heartbeat
overflows from its 32nd failure in a row.

Boundless src/protocols/kafka sets `message.send.max.retries` in runtime.rs
and both retry waits in command.rs. A producer needs its waits to hold for
its whole retry count. The code and tests are upstream's, unchanged. Only its
changelog entry is left out, because that section lists commits this branch
does not carry.

Waits that did not overflow are unchanged. Later ones stay at
`retry.backoff.max.ms`. Request retries keep their waits and only share the new
helper. Which failures are retried or counted, timeouts and shutdown are
unchanged.

The largest safe `message.send.max.retries` is 2147483646. A message's count
can reach the maximum, and rd_kafka_retry_msgq then adds one before comparing.
At 2147483647, which is also the default, that signed addition overflows.
Upstream has the same addition and this branch does not change it.

unittest_msgq_many_retries checks waits through retry 2147483646 and refusal
of the next one. Upstream's unit tests check the helper and the queue, and
0143 checks 40 produce retries and 40 failed heartbeats against the mock
cluster. Retire this patch with the first upstream release that contains
#5656. Keep the bound while the addition remains.

## Boundless #2823 · Metadata during consumer assignment

Boundless sets `metadata.cache.interest` in src/protocols/kafka/profile.rs.
The consumer protocol receives topic IDs in a heartbeat before it has
names or fetch handles. Its by-ID Metadata reply is partial. Requiring a
full regex snapshot here dropped the reply and left reconciliation waiting
for the same IDs on every heartbeat. This is a defect of this fork's
interest filter. Upstream retains these replies.

Keep the latest outstanding assignment's distinct IDs under the Metadata
cache lock. Leader lookups count references by name and cannot represent
an unresolved ID or distinguish two incarnations of one name. Install
replacement IDs before sweeping. Count the name supplied by a reply with
a matching ID, even across full snapshot replacement. A late reply for the
previous incarnation cannot displace the pending binding. An unknown ID
without a name creates no entry and remains eligible for the next lookup.

The group transfers interest to the handles acquired by incremental
assignment. A partial assignment keeps the pending set. Acknowledgement,
an unchanged completed target, replacement, loss, unsubscribe and group
reset release outstanding interest. Final cache destruction owns any set
left during termination. Other partial replies still require independent
interest. Classic uses the existing full snapshot rule. Committed-offset
reads pass names to OffsetFetch directly and require no new cache owner.
The property defaults off. No changes to request selection, retry, timeout,
error reporting or group shutdown policy.

The Metadata cache unit test covers unknown IDs, shared partitions, a
replacement during lookup, late replies, transfer and the disabled policy.
Run 0193_assignment_interest against Kafka 4 with TEST_CONSUMER_GROUP_PROTOCOL
set to classic and consumer. It compares literal, pattern and mixed
subscriptions with the property off and on, including a later match and
32 unrelated topics. Keep the Boundless partial_metadata_replies_do_not_grow_a_regex_subscription_cache
regression. Retire this addition with the interest filter or when upstream
provides equivalent bounded retention through assignment.

## Consumer rejoin reason (Boundless #2860)

Upstream v2.16.0 and master a6bc54ac9 pass an uninitialized va_list as
one argument to another variadic function. MSVC runtime checks stopped
three Windows processes on unassignment, even for literal reasons.
Boundless src/protocols/kafka/runtime.rs uses the Consumer group protocol
and handles revocation, unsubscribe and close in the Server process.

Format once in rd_kafka_cgrp_rejoin and pass the bounded string to the
Consumer helper. Classic formatting and both protocols' group transitions,
timers, error handling and shutdown are unchanged. The cgrp unit suite's
unittest_consumer_rejoin_reason checks substitutions and a literal percent
through the log callback. Retire when upstream ships correct forwarding.
Recheck upstream at the next pin update.

## Boundless #2830 · committed offset query after a coordinator error

Upstream v2.16.0 and master 9f2e1607 retry OffsetFetch after
COORDINATOR_LOAD_IN_PROGRESS and a lost connection, but not after
NOT_COORDINATOR or COORDINATOR_NOT_AVAILABLE. Since OffsetFetch v2 these
come with an empty partition list. The partitions then stay on the queried
list, which blocks every later query, so an assignment that starts at the
committed offset never delivers a record. The same happens after any
retriable error when the assignment changed while the request was in flight.
A local error that is not retriable reads a NULL offset list.

The source changes are upstream's open confluentinc/librdkafka#5589 at
70c326a1 (issue #5586), with two differences:

- `rd_kafka_handle_OffsetFetch_err_action` alone decides whether an error is
  transient. #5589 names the three coordinator errors again in the assignment
  code, and leaves the partitions queried after another retriable reply such
  as REQUEST_TIMED_OUT.
- A result superseded by a newer request is dropped before it is parsed, and
  the partition's committed position is written only for a partition still
  waiting for it. Upstream and #5589 match a reply by topic and partition. A
  late reply to a former assignment of the same partition then decides where
  the new one starts, or overwrites its committed position so that a later
  commit is skipped. Retrying makes such late replies more likely.

Behavior on the changed paths:

- NOT_COORDINATOR and COORDINATOR_NOT_AVAILABLE look the coordinator up and
  retry with `retry.backoff.ms` to `retry.backoff.max.ms`. No error is raised,
  as for COORDINATOR_LOAD_IN_PROGRESS upstream and as in the Java consumer.
- A retriable failure that cannot be retried because the assignment changed
  puts the partitions back on the pending list with offset STORED. A removed
  partition is no longer queried and does not come back.
- A newer request is sent only when no partition waits for the older one. The
  older one's offsets, error, coordinator lookup and throttle time are
  dropped, and it is not retried. Upstream raised its error.
- A reply that is not superseded still counts for each partition that waits
  for it when the assignment changed meanwhile, as upstream.
- Every other error is raised once and not retried, as upstream. The
  partitions wait until they are assigned again.
- `rd_kafka_committed()` retries the two errors until its timeout, then
  returns `_TIMED_OUT`. Upstream returned the error at once.
- Unassign and close do not wait for a retry. Share consumers do not use
  OffsetFetch in their assignment and are unchanged.

The mock broker answers group errors from v2 with an empty list and refuses
a request sent to a broker that is not the coordinator. Regression:
`0199_offsetfetch_not_coord_mock` with the classic and consumer protocols.
Boundless src/protocols/kafka/runtime.rs assigns partitions at their committed
offset. Retire when upstream releases #5589 or an equal fix, after checking
REQUEST_TIMED_OUT with a changed assignment and a partition assigned again
while its request is in flight.

## Broker reply fields checked before use

Upstream v2.16.0 behaves as described in every entry but the first. Reassess
them at each pin update. No request, retry, timeout or close path changes.
Boundless src/protocols/kafka/tests/reply_fields.rs sends each reply through a
mock broker to the decoder.

- **Metadata row without a name (Boundless #3207).** This corrects this
  fork's own retention of broker replies in rd_kafka_parse_Metadata0. It
  measured the topic name without checking for null, which a broker returns
  for an unknown topic ID. Replies are looked up by name, so a row without
  one now keeps none. src/protocols/kafka/operations.rs reads the retained
  replies. Retire with the retention.
  Test a_metadata_row_without_a_name_is_an_invalid_response.
- **Assignment from a row without a name (Boundless #3207).** An elected
  classic group leader matches the raw Metadata reply to member subscriptions
  by name, and neither a literal nor a pattern accepts a missing one.
  rd_kafka_cgrp_assignor_run now fails such a reply with _BAD_MSG before
  matching. The failure takes the existing path: it is logged and the member
  rejoins, which requests Metadata again. Lookups by topic ID, where a missing
  name is legal, do not come here. Upstream v2.16.0 has no check. The other
  readers of a raw reply that Boundless reaches test the name or do not read
  it. rd_kafka_metadata_copy_internal and DescribeTopics read it unchecked,
  and Boundless calls neither.
  Test a_leader_does_not_assign_from_a_metadata_row_without_a_name.
- **Consumer group member ID (Boundless #3499).** The ConsumerGroupHeartbeat
  handler passed the counted string as a C string. It now copies the counted
  length first, as the JoinGroup handler does. The copy is on the heap because
  a compact string has no 16-bit length bound. The ShareGroupHeartbeat handler
  has the same call and stays as upstream, because Boundless opens no share
  consumer. Test a_member_id_ends_at_its_counted_length.
- **Leader change (Boundless #3515).** rd_kafka_metadata_update_op checked a
  partition number against the upper bound only. A number below zero is now
  logged and ignored the same way. The Fetch update also counted CurrentLeader
  tags that name no leader but wrote no row for them. Its row count is now the
  number written. Tests a_produce_leader_change_below_partition_zero_is_ignored,
  a_fetch_leader_change_below_partition_zero_is_ignored and
  a_fetch_leader_change_without_a_leader_adds_no_row.
- **Partition lookup (Boundless #3520).**
  rd_kafka_metadata_cache_topic_partition_get searched a possibly sparse list
  by partition number and then used the number as the position in the parallel
  internal list. It now uses the position it found. Boundless reaches it from
  watermarks, offsets_for_times and delete_records.
  Test a_sparse_partition_keeps_its_own_leader_epoch.

### Metadata limit as data (Boundless #3139)

The previous extension preserved the first refused count only in prose.
Keep it on the owned error, including copies and queued refresh errors.
The two getters return that count and the parser's maximum. Keep the event
description, disabled-event logging, disposal, retry and deadline behavior.
Boundless Kafka Program tests read the measurements on opening, explicit
lookup and background refresh. Retire with the runtime Metadata guard.

### Produce record errors (Boundless #3322)

Backport the Produce changes and request unit test of confluentinc/librdkafka
#5580, fd6854d10f3d6b907a1af42278cf424b0a04fc03. In 2.16 the decoder
allocates a record error array without checking its count against the batch.
Boundless producers require a bad reply to fail through the request's normal
parse error path, keeping retry, timeout and delivery handling intact.
Native 0000 checks Produce v8 and v9 with empty, exact and invalid counts.
Telemetry is independent. Drop this patch with the first fixed release.

### LeaveGroup on cooperative close (Boundless #3322)

Backport confluentinc/librdkafka #5613, 26b39a8e371301f550625b14a8d9f4f7be4c38f4.
A classic cooperative member with no partitions could finish closing without
leaving the group, making other members wait for the session timeout. Send
LeaveGroup at termination when nothing is being revoked, or after pending
unassignment and revoke-time commit. Keep the existing close timeout,
cancellation and retry paths. Native 0197 exercises idle and assigned members
and commit ordering. Drop this patch with the first fixed release.

### Resolve transaction participation before abort (Boundless #3322)

Backport confluentinc/librdkafka #5678, afa82de2a7dce632b2888c55224fb662b2fecb31.
2.16 counts requests, so even a definite refusal of every partition can
lead to EndTxn and a fatal INVALID_TXN_STATE. Boundless producers need to
reuse the transaction handle after abort. Keep upstream's new wait for an
unresolved AddPartitionsToTxn, including retries during abort. Preserve
the caller deadline, cancellation on destruction and the ability to
resume an abort after timeout. Send EndTxn for actual participation or
an uncertain outcome. Retain the fork's broker facts and resend rule
above, including possible participation on an ambiguous AddOffsets reply.
Native 0105 covers refusal, mixed results, delayed answers, timeout and
recovery. Drop the backport when a release includes it, retaining the
fork's separate resend and reply handling.

### Counted configuration names (Boundless #2453)

Adapt the pending confluentinc/librdkafka PR #5737 (4fa82d83ee53a6bf187c4dd2037646b725acdbc7).
2.16 matches a C string prefix, so a successful reply can name a different
resource from the one Boundless asked to alter or describe. Reject embedded
NUL and null names before conversion in all three config parsers. Keep the
fork's counted name for broker facts and allow a genuine empty broker name.
Use the existing bad-message path with no new retries, timeout or cancellation
behavior. Native 0000 exercises exact and mismatched names on all three APIs.
Recheck when #5737 changes and retire when the upstream fix ships.

### Classic leader accepts expanded topic names (Boundless #3528)

In 2.16 the classic assignor evaluates a subscription received in JoinGroup
as a local expression if it begins with a caret. The sender controls what
the leader compiles in the Server process. Drop these entries when decoding
the list, before either topic collection or matching. Preserve the member
even with no remaining entries, including ownership and assignment state.
Report the counted member ID, subscription index, generation and counted
entry to Boundless synchronously once per entry. No rejoin, retry, timeout
or shutdown changes. Local pattern expansion and the consumer protocol
are separate. This intentionally loses the extension used by 0.9.0 and
0.9.1 senders. The Boundless scripted classic leader regression checks
SyncGroup and notifications. Reassess at each release for upstream support
for literal-only member subscriptions with an observation hook.

### Configuration size with the classic subscription hook (Boundless #3528)

Our additional callback exhausted the modified-property bitmap on macOS.
The native constructor asserted before a client could open. Increase the
index space one 64-bit word as directed by rdkafka_conf.h. The index is
a byte offset, so compile both size invariants on each target even with
runtime assertions disabled. Keep the existing runtime checks. No change
to property defaults, deadlines, retries or shutdown. The Boundless
classic leader test and current Kafka peers construct actual configurations.
On each upgrade keep enough words for the combined layout, dropping the
size adjustment when upstream provides enough room.

### Produce reply identity (Boundless #3695)

In 2.16 and upstream 9f2e1607 a one-row response can confirm a different
topic or partition from the one sent. Boundless must not tell a Program
that the assigned record was stored there. Check the complete counted key
before consuming status, record errors, offset, timestamp or leader tags.
A mismatch is a permanent bad message with possibly-persisted status.
Keep the original idempotent epoch recovery and transactional abort handling
for permanent errors. No replay of the uncertain write. Other retry,
timeout and cancellation paths are unchanged. The delivery event owns the
unexpected key once for the batch, independently of any broker refusal.
The Boundless relay checks identity, status and the next send. Reassess
each release and drop the local check once upstream validates the target
and preserves uncertainty. The upstream report awaits owner submission.

### Sparse leader changes (Boundless #3695)

2.16 and upstream 9f2e1607 use a partition id as a cache index when applying
Produce or Fetch leader tags. A partial list can then redirect another
partition. Use the same binary search as the read path and use the located
row for both the epoch comparison and the two writes. Keep rejection of
negative or absent IDs and stale epochs, and normal cache propagation.
Native 0000 unittest_sparse_leader_update checks a hole, an in-range id
at another slot and a large id. No retry or lifetime changes. Reassess at
each release and drop when upstream matches by id. Report with the owner.

The reliable-epoch refresh in rd_kafka_metadata_cache_topic_update_merge_partitions
also compares by position in 2.16.0. Two sorted but incomplete replies
can produce a mixed, unsorted array or duplicate a partition. Both the
cache lookup and the leader change above need unique, sorted IDs. Keep
the incoming ID set and count, retaining a newer cached epoch, leader
and racks together only for that ID. A repeated ID in one reply has no
unique pairing and leaves the previous entry alone. Keep the upstream
choice for unknown epochs, topic replacement and unreliable epochs.
No change to retry, timeout, cancellation or shutdown. Native 0000
unittest_sparse_metadata_refresh checks two snapshots of one topic,
a duplicate, fresh and stale leader changes, rack ownership and all
three lookups. Include the refresh in the same upstream report and
retire this part once upstream preserves the invariant across refreshes.

## Boundless #3817 · ListOffsets reply timestamps

Upstream v2.16.0 returns the broker timestamp in the admin result info,
but the list used by offsets_for_times drops it. Boundless needs the actual
reply beside each matching offset, even when another partition failed.
Keep the value on the private partition through list copies and keyed
updates. Clear it with the previous replies before reusing a list. The
getter returns -1 for an absent timestamp, including ListOffsets v0.
There is no extra request or change to retry, timeout or error selection.

Native 0000 request unit unittest_ListOffsets_timestamp checks v0, v1 zero,
copying, an unanswered key and clearing. The Rust kafka_partial_offsets_survive_native_error
and Server partition_refusals_reach_the_program tests cover the caller.
Retire when upstream exposes this on the same partial-result path.

## Boundless #3770 · first fatal population demand

Our broker and partition admissions previously exposed no structured
counts. Copy held, requested and target at the winning fatal selection
under the existing client write lock. The snapshot follows the error
copy, independent of later releases. There is no second counter read or
change to the admission, first-fatal, purge, retry or termination rules.
Tests in 0146 check broker and batched partition demand. Boundless Kafka
failure::population reads this through rust-rdkafka. Retire with the
population admission patch or equivalent upstream fatal details.

## Boundless #3771 · oversized response headers

rd_kafka_event_response_frame borrows the header and connected peer from
the original error event. Copy API coordinates only for a match in this
broker's wait queue. The existing disconnect, suppression and retry rules
still apply. The broker unit tests check signed sizes and non-consuming
lookup. rust-rdkafka and Boundless test delivery with scripted peers.
Remove when the same facts are available on upstream error events.

For supplied transport the saved peer is the runtime dial argument.
rd_ut_frame_peer checks coordinator changes before and during handoff.

## Boundless #2424 · legacy Produce formats

The inherited v2.16.0 writer silently omits headers below magic 2 and
timestamps below magic 1. See confluentinc/librdkafka#5722. Test 0159
starts from the test in open PR #5734 (1ed6e28e), extended for nonzero
timestamps and our explicit epoch zero. Check both reports and log length.

Decide at each leader's writer. Split a fresh batch before a record that
would lose a field. Reject that record through the permanent Produce
failure path before queuing bytes, retaining the chosen format on the
delivery event. A reconstructed idempotent batch must keep its original
sequence span. Reject it together and keep any earlier uncertainty about
persistence. Use normal flight accounting, epoch recovery and transaction
failure handling. Empty headers and automatic timestamps impose no floor.
The event getter borrows a fixed-size summary until event destruction.
Remove the guard when upstream protects both fields, retaining the event
facts and explicit zero until there are equivalent APIs.

The request unit test also reconstructs a downgraded idempotent span
with a timestamp in its middle and checks flight count, all delivery
reports and prior persistence uncertainty. No changes to cancellation,
timeout, backoff or close. Boundless uses this through rust-rdkafka's
BaseProducer and the Kafka delivery conversion in output.rs.

For a legacy retry, inspect the span before sizing it. The request unit
ut_legacy_produce_retry builds a fitting magic 2 batch, times it out and
downgrades to magic 1. Its final header lies beyond the legacy byte cut.
Only a refused span bypasses wire size checks. The consistency check
for incomplete retries stays in place.

## Boundless #2226 · counted DescribeConfigs entries

v2.16.0 returns only terminated pointers. Reading those as C strings
silently loses data after a NUL. See confluentinc/librdkafka#5718 for
values. Expose both byte lengths already kept for writes, including on
copied synonyms, so rust-rdkafka can read complete names and values.
Keep null distinct from empty by the existing pointer. The admin unit
ut_ConfigEntry_sizes checks copies, synonyms and the C string sentinel.
Retire when upstream supplies equivalent counted accessors.

## Boundless #3233 · local producer record size

v2.16.0 rejects before enqueue in rd_kafka_msg_new0 with the same code
the broker uses for a size refusal. Boundless needs the local estimate
and maximum for the Program. Return them only at that comparison via an
optional producev/produceva output. The caller owns the output through
the call. The limit, returned code, queue accounting, accepted record
ownership, retry, delivery and close remain unchanged. The msg unit
ut_local_produce_size checks the key, payload, header and framing.
Remove this extension if upstream returns equivalent per-call facts.

## Boundless #3723 · Runtime Metadata storage

The runtime's borrowed reply adds a pointer to each internal topic.
Even the unextended layout can outgrow v2.16.0's four wire lengths
for short names. Master 9f2e1607 still uses that estimate. For runtime
connections count the broker arrays and allow for the larger decoded
item, capped by both the frame and our existing combined item limit.
This also covers the optional replica rack pointers. A null broker array
is malformed. An allocation failure returns CRIT_SYS_RESOURCE through
the existing cleanup instead of asserting. Retry and cache policy stay
unchanged. Other clients retain the upstream estimate.

Boundless NativeClient::connect needs the full v0 fallback to fit.
Run 0000 metadata_layout and the Program's short and long name opening
cases. Recheck on upgrade and drop this once upstream sizing covers
our extended layout. No matching upstream fix found at 9f2e1607.

## Boundless #2278 and #2427 · ListOffsets request semantics

v2.16.0 and master 9f2e1607 select any common version up to v7. A v0
segment lookup can silently lose the requested lower bound (upstream
#5719). Omitting read-committed isolation on v1 can return the high
watermark instead of the stable offset. Both can move a checkpoint past
records. The maximum-timestamp selector needs v7. Recheck #5719 and
isolation coverage at each upgrade and retire the gate when upstream
negotiates these minima. Retain the row facts until provided upstream.

Only the outcome API used by Boundless offsets_for_times and watermarks
requests this check. Before writing each leader request, reject an
insufficient version with the existing permanent unsupported error.
Retain unsent rows until callback or destruction and keep other replies.
Transport retry, timeout, ordinary offset reset, lag, and admin paths
are unchanged. Run 0000 request (unittest_ListOffsets_versions) and
rust-rdkafka test_failure_rows for row lifetime and copy coverage.

## Boundless #3233 · Runtime producer queue

v2.16.0 and 9f2e1607 charge payload only. Boundless releases temporary key
and header charges once the native send copies them. For runtime transports
charge the original key, counted header names and values alongside the
payload against queue.buffering.max.kbytes. Keep one debit on the message
through retries. The original destruction path refunds it even when failed
partitioning detached the caller's headers. Non-runtime producers keep
upstream accounting. Keep the count check and queue-full result. A blocking
runtime send larger than the entire budget cannot become eligible by
waiting, so refuse it immediately. Boundless uses nonblocking enqueue.

The optional producev/produceva queue snapshot is taken under the admission
lock for the rejected call. No reply or status is inferred later. The
Boundless Kafka producer uses it for enqueue_rejected. Run 0000 msg
(ut_producer_queue_bytes includes a blocking key one byte larger than
the empty queue), rust-rdkafka failure rows and the Boundless
queue-pressure tests. Reassess at upgrades and remove when upstream
accounts all raw spans and exposes the refusal counters.

## Boundless #3233 · producer record framing

The runtime selects message.max.bytes from the raw body budget. Keep the
native estimator and its two worst-case header lengths together in
rd_kafka_produce_message_max_bytes. Check the Rust binding in
producer_limit_includes_record_and_header_lengths and the configuration
bounds in ut_local_produce_size. This is integration policy on 2.16.0.
Retire when the public API exposes equivalent sizing or the runtime no
longer needs a separate raw budget.
