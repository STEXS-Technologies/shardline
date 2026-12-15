# Benchmarks

Shardline has two complementary benchmark classes.

## Protocol integration versus released 1.12.1

On October 22, 2026, the published 1.12.1 Linux binary and the integrated
protocol build were compared using the operational-cost runner below. Each
used 1 and 2 API replicas, 32 objects of 1 MiB, 8 clients, unique and repeated
data, and two repetitions. The entire comparison was repeated in reverse
binary order: four observations per dataset and replica count.

| Workload | Replicas | 1.12.1 S3 attempts | Integrated S3 attempts |
| --- | ---: | ---: | ---: |
| Unique initial ingestion | 1 or 2 | 128 | 128 |
| Repeated initial ingestion | 1 | 104 | 104 |
| Repeated initial ingestion | 2 | 112 | 112 |
| Unique mixed PUT/GET with GC | 1 or 2 | 294 | 258 |
| Repeated mixed PUT/GET with GC | 1 or 2 | 198 | 186 |

Counts include backend probes and maintenance attempts, not only successful
client requests. PostgreSQL query counts also matched for each corresponding
phase. Durable Xorb payloads were identical: 32 containers totaling 33,588,848
bytes for unique data and 8 totaling 8,397,128 bytes for repeated data. Each
binary passed 2,304 post-GC response byte comparisons across both run orders.
The TLS-patched integrated build repeated the same matrix, passing another
1,152 byte comparisons with identical request counts and Xorb payloads.

Fewer requests do not mean less backend transfer during GC. The integrated
collector validates source containers instead of trusting unauthenticated
`_xorb_chunks` sidecars. MinIO response bytes during the unique mixed+GC
workload increased from 67,260,673 to 100,797,088 (about 50%); repeated data
increased from 67,206,604 to 75,591,132 (about 12%). The extra transfer is one
complete read per unique container in that scan. Normal ingestion and the mixed
workload without GC retained their backend transfer counts. These trace bytes
include protocol overhead and are not a cloud-egress billing measurement.

The integrity check remains required. Recovering this maintenance-read cost
would require verifiable membership evidence; restoring trust in the old plain
sidecars would reopen the integrity gap. Do not describe this comparison as
preserving all operational costs.

Timing varied between run orders, so these shared-host bursts do not establish a
throughput or p99 improvement, production scale-out efficiency, cloud bills,
NVMe wear, or the memory ceiling of large concurrent uploads. Keep raw runner
output outside the checkout; use the same fixture options to reproduce this
comparison with the target release binaries.

## Native shard publication requests

The October 25 MinIO qualification uses a native shard referencing two Xorbs.
Removing its preliminary existence probe saves one HEAD per registration. The
pre-change test observes one unwanted HEAD on first publication;
the updated implementation issues none on either initial publication or replay.
Its conditional write decides the existing/new response and still checks the
complete stored shard bytes before accepting a duplicate.

| Updated operation | Source GETs | Existing-shard verification GETs | Preliminary HEADs |
| --- | ---: | ---: | ---: |
| Initial publication | 2 | 0 | 0 |
| Replay through the same object-store client | 2 | 1 | 0 |

The same test injects corrupt source bytes and corrupt existing-shard bytes;
both reject registration, and the latter never invokes metadata publication.
It counts actual provider attempts with a loopback proxy and owns its MinIO
fixture. Reproduce with Docker available:

```sh
cargo nextest run --locked -p shardline-server --features docker \
  --test native_shard_reads --run-ignored only
```

This reduces request overhead, not payload bytes, decoded-chunk copies or
cross-request source validation. It is not an end-to-end throughput or cloud
billing measurement; a fresh replica can also require a conditional create
attempt before discovering an existing shard.

## Performance and latency

Run the reproducible local matrix:

```bash
scripts/benchmark-matrix.sh
```

The command records commit, host, toolchain, fixture shape, throughput, operation
latency, CPU utilization, cache cold/hot latency, and reuse ratios in a timestamped
directory under `benchmark-results/`. Override the matrix without changing the runner:

```bash
SHARDLINE_BENCH_MATRIX_CONCURRENCY='1 32 128' \
SHARDLINE_BENCH_MATRIX_ITERATIONS=10 \
scripts/benchmark-matrix.sh
```

For HTTP latency and sustained request behavior against an already-running deployment:

```bash
scripts/load_benchmark.sh --duration 60 --warmup 10 --concurrency '1 10 50 100'
```

By default this is a read/health latency benchmark. The runner will not invent a
write result by POSTing to the health endpoint. Supply an endpoint that is explicitly
safe for benchmark writes when one is available:

```bash
scripts/load_benchmark.sh \
  --read-url http://127.0.0.1:28080/healthz \
  --write-url http://127.0.0.1:28080/<real-write-endpoint> \
  --duration 60 --warmup 10 --concurrency '1 10 50 100'
```

The load runner reports request count, success/error rate, throughput, p50/p95/p99,
and min/max latency. Its latency ends at response headers, and its memory field is
a client RSS snapshot; use the contention runner below for complete-response latency
and server peak RSS. Write and mixed-workload results are only emitted
when `BENCH_WRITE_URL`/`--write-url` is configured; otherwise the mixed lane is
explicitly read-only.

## Uploads while GC runs

Compare two Linux binaries with disposable PostgreSQL and MinIO services:

```bash
python3 -B scripts/shardline/benchmark_gc_contention.py \
  /path/to/current/shardline /path/to/1.11.3/shardline \
  /tmp/shardline-gc-comparison
```

This runs three pairs in alternating order, with 16 clients each uploading and
reading 128 distinct 64 KiB objects while mark-and-sweep GC runs. It measures complete
PUT/GET p50/p95/p99, request throughput, server CPU/peak RSS, and GC cost. Every
object is checked again after GC finishes. Any failed request, GC failure, or byte
mismatch fails the run. Override `BENCH_CONCURRENCY`, `BENCH_OPERATIONS`, or
`BENCH_REPEATS` for larger samples.

GC starts again 0.5 seconds after each completed run and stops when the request
workload finishes. Completed GC counts can differ between binaries and are included
in each result. Compare repeated runs on an otherwise idle host before extrapolating.

The services are removed afterward; local diagnostics remain at the output path.
This measures live-object scanning and publication contention, not deletion-heavy
GC, multiple API nodes, or cloud network latency. CPU/RSS describe Shardline
processes; PostgreSQL and MinIO resource use is excluded.

## Local S3 cost and replica scaling

Measure real S3-backed HTTP uploads across 1, 2, 4 and 8 Shardline API replicas:

```bash
python3 -B scripts/shardline/validate_performance.py \
  /path/to/release/shardline /tmp/shardline-performance \
  --objects 32 --clients 16 --repeats 2
```

Use a release binary. The runner requires Linux with readable cgroup v2 counters,
Docker, Python 3.11+ with `boto3`, the MinIO `mc` client, and a host CA certificate bundle.
It creates its own PostgreSQL and MinIO containers, limits each Shardline replica
to one CPU and 1 GiB, and removes its containers afterward. Output must be outside
the checkout. The default workload is larger: 128 objects and three repetitions.
For before/after comparisons, pass `--binary-source-revision <revision>` for each
executable. Metadata records that supplied revision separately from
`harness_commit` and always records the executable's SHA-256; the checkout's
commit alone does not identify a previously built or released binary.

The three fixtures separate unique incompressible content, four identical copies
of each incompressible object, and distinct compressible objects. Each file is
1 MiB by default; change it with `--object-bytes`. Client count and uploaded bytes
stay fixed as replicas increase. Repetitions alternate replica order and the order
of the mixed workloads with and without GC.

The example is a smoke matrix, not a sustained-load acceptance run. It gives 32
samples per HTTP method per lane, so its p99 is the slowest sample. Increase the
object count and repetitions for tail-latency studies. A successful run means
the measurements and byte checks passed, not that a scaling target was reached.

Read `summary.md` for throughput, tail latency and scaling efficiency. `results.json`
also records:

- S3 API attempts, including failed dedupe probes, per uploaded decimal GB;
- individual chunk, Xorb and evidence bytes before and after GC;
- PostgreSQL query counts/time, statement-generated WAL bytes, records and full-page
  images, database size, and sampled connection/lock peaks;
- container CPU and peak memory, plus load-generator CPU/RSS;
- direct-S3 PUT/GET reference measurements with the same payloads and client count.

PostgreSQL results distinguish top-level statements from SQL executed inside
triggers and functions. `calls` and `statement_wal_bytes` include both; their
totals can count nested work more than once. Use `top_level_calls` and
`top_level_statement_wal_bytes` for comparisons without that nesting overlap.
Top-level calls still do not equal network round trips, and statement WAL is
not physical disk writes, total cluster WAL, replication traffic or NVMe wear.
Older result files lack these separate counters and cannot establish a
physical-WAL increase from their summed total. Observer queries are excluded.

Request counts come from MinIO's live S3 trace, including bucket-list operations.
The trace must acknowledge a probe before each snapshot, and its API totals must
match MinIO's independent v3 server counters. The direct-S3 reference must observe
exactly one PUT and GET per object. Response timing includes the entire body.
Every acknowledged object is read back from every replica after GC. A failed
request, mismatched byte, missing trace, or failed collector fails the run.

Initial ingestion measures uploads alone, followed by two GC runs on disposable
data. The runner requests zero retention, but the CLI enforces a minimum of one
hour. These short runs measure storage during quarantine, not the eventual
footprint after retention expires. The mixed lanes then add two identical logical copies to
compare warm deduplication with and without concurrent GC. A completed collector
must have a CLI process lifetime overlapping the maintenance workload; this does
not mean every request overlaps the collector's scan or exclusive lock. The
initial stored/logical ratio excludes
those later copies. Inspect quarantine counts and retention before interpreting
individual chunk bytes as permanently retained or already reclaimable.

S3-protocol uploads using SQLite or PostgreSQL metadata and local or S3 storage pack each bounded
batch directly into its container. A successful upload verifies the complete stored container before
publishing metadata, without first writing individual chunk objects. Container
storage failures fall back to verified individual chunks. Public chunk-upload
APIs keep their existing behavior. Compare backend request counts and object
classes as well as bytes: avoiding temporary chunk objects lowers request and
quarantine costs even when the eventual packed footprint is unchanged.
LFS, OCI and Bazel digest uploads use the same direct-packing path with local or S3
storage, for both SQLite and PostgreSQL metadata. They retain source SHA-256
validation and upload-intent recovery. Native Xet already uploads containers;
the public generic upload API still stores its independently downloadable chunks.

Direct packing uses the existing hashing pool (`SHARDLINE_HASHING_POOL_SIZE`,
default 8). Each active batch holds a slot from its first raw chunk through
packing, stored-container verification or fallback. Waiting uploads do not copy
a packing batch, and cancelled running CPU work retains its slot until it ends.
The normal raw batch target is 32 MiB; a single CDC chunk can exceed that target
with unusually large configured chunk sizes. Encoded containers, request buffers
and metadata also consume memory, so measure process RSS under representative
concurrency rather than treating the raw batch target as a total memory limit.

Packed-file downloads obtain container length and data in one S3 GET, avoiding
the separate HEAD on successful reads. The complete container is still checked
before its selected bytes are exposed, using a temporary file to bound memory.
Legacy individual chunks retain their fallback path; storage failures still fail
the download when a container is known to exist.

This is a **shared-host S3 API baseline**, not evidence of eight-host production
scaling. S3 routes run on the API role; this does not benchmark native LFS/Xet
transfer replicas. Stored payload bytes exclude object-store filesystem overhead,
replication, versioning and PostgreSQL storage. Memory includes container page
cache; connection/lock samples can miss spikes shorter than 0.5 seconds. The 70%
scale-out efficiency target is a comparison target, not a supported guarantee.

Separate-host load generators, native LFS/Xet comparisons, node termination during
load, and 100 TB–1 PB metadata/object cardinality remain separate validation work.
Increasing a logical byte estimate without creating the corresponding metadata
and object population does not establish large-scale viability.

### October 26 paired replica check

Released v1.12.1 (`ede71ea4`) and the candidate executable from `97df1303`
each completed three repetitions of this matrix using harness `e57a1960`:

```bash
python3 scripts/shardline/validate_performance.py \
  /absolute/path/to/shardline /private/new-output-directory \
  --binary-source-revision <executable-source-commit> \
  --replicas 1 2 4 8 --datasets unique repeated \
  --objects 128 --object-bytes 1048576 --clients 32 --repeats 3 \
  --replica-cpus 1 --replica-memory 1g
```

The predecessor ran first, followed by the candidate, with boto3 1.43.95 and
fresh disposable PostgreSQL/MinIO deployments on the same host. All 48 lanes
passed, including 69,120 exact post-GC reads and backend trace reconciliation.
Medians below count complete upload and download responses, in MiB/s;
each cell shows **v1.12.1 → candidate**.

| Replicas | Unique mixed | Repeated mixed | Unique mixed + GC | Repeated mixed + GC |
| --- | ---: | ---: | ---: | ---: |
| 1 | 341 → 359 | 358 → 360 | 262 → 263 | 311 → 300 |
| 2 | 556 → 597 | 602 → 586 | 371 → 387 | 476 → 469 |
| 4 | 771 → 804 | 803 → 783 | 443 → 448 | 513 → 531 |
| 8 | 784 → 808 | 776 → 799 | 427 → 436 | 524 → 555 |

These results do not establish a general throughput or tail-latency gain.
Candidate eight-replica mixed scaling efficiency was about 28% for both
datasets, below the 70% engineering target. Shared clients/backends and warm
host caches limit what this fixed-size burst says about production scaling.
One-replica GC PUT p99 changed from 462 to 443 ms for unique data and from
301 to 308 ms for repeated data; three bursts do not establish sustained tails.

Ingestion backend requests were unchanged: 512 for unique data and 416 for
repeated data per 128-object lane. One-replica top-level SQL calls increased
from 2,560 to 2,688, and median top-level statement WAL rose from about
1.42 to 1.83 MB. New publication metadata and derived lookup indexes add write
work; this run does not prove a net database saving. Server cgroup
memory high-water medians remained approximately 85–87 MiB, including page cache.

Settling GC made 1,347 → 575 requests for unique data and 387 → 191 for
repeated data, but response bytes nearly doubled: approximately 135 → 269 MB
and 34 → 67 MB respectively. Fewer requests therefore do not establish a lower
total bill. Traced bytes include protocol overhead, and these short runs do
not establish retention-expired storage, physical NVMe writes or hardware life.

### Operational-efficiency measurements

A local SQLite qualification populated one million synthetic file records
through the real membership-refresh triggers, using the `b569f583` executable's
normal migrations. The production candidate query retained its 256-row batch
limit. A shared hash returned 256 candidates, a unique hash in the final record
returned one, and missing-hash/wrong-repository probes returned none. All four
plans searched the covering membership index and then the record-key index;
SQLite integrity and foreign-key checks passed. Observed query times were
1.06/0.065/0.037/0.034 ms respectively with warm host caches. These are single
SQL observations, not HTTP authorization, cold-cache latency or million-object
storage measurements. A separate disposable PostgreSQL 16 test populated one
million records through the actual refresh triggers and called
`PostgresRecordStore::first_repository_hash_record` directly. After 32 common-hash
lookups, shared, final-record, missing-hash and wrong-repository probes returned
the expected results in 0.32–0.50 ms across two runs with warm caches.
This explicitly ignored qualification can be run with a migrated disposable
`DATABASE_URL` using `cargo test -p shardline-index --all-features --lib
indexed_membership_million_record_candidate_lookups -- --ignored --nocapture`.
Neither test proves complete HTTP authorization, prompt revocation, cold-cache
latency or proportional compatibility fallbacks.

An additional October 26 comparison used actual v1.12.1 and candidate
`b569f583`, harness `605d9fcc`, eight 36-MiB objects, eight clients and three
repetitions of unique/repeated data. Each fresh PostgreSQL/MinIO deployment
had one API replica limited to one CPU/1 GiB. All 12 lanes passed, including
288 exact post-GC reads, 60 GC commands and trace/API reconciliation.

| Median observation | Unique: v1.12.1 → candidate | Repeated: v1.12.1 → candidate |
| --- | ---: | ---: |
| Ingestion backend requests | 56 → 56 | 44 → 44 |
| Ingestion top-level SQL calls | 160 → 168 | 160 → 168 |
| Ingestion top-level statement WAL bytes | 333,073 → 365,876 | 334,340 → 367,144 |
| Settling-GC requests | 227 → 127 | 107 → 79 |
| Settling-GC response bytes | 302,597,920 → 604,532,175 | 75,656,122 → 151,141,027 |

This preserves the earlier conclusion: GC uses fewer requests but transfers
more backend bytes, and publication adds database work. Concurrent unrelated
host activity prevents attributing timing deltas to the code. The earlier
intermittent GC exit-2 failure did not recur here; its root cause remains
unproven, and passing repetitions do not establish a fix. These zero-retention
fixtures do not replace the separate real-default-retention drill.

The follow-up used harness `e5ee04be` and the same binaries/workload across
1/2/4/8 API replicas, again with three repetitions per dataset. All 48 lanes
passed, including 4,320 exact post-GC reads, 222 GC commands and independent
trace/API reconciliation. Median unique-ingest requests remained 56 at every
replica count; repeated-ingest requests were 44/48/56/56 for both binaries.
The table's median SQL calls and settling-GC request/byte counts also held at
every replica count. This extends the correctness and backend-cost check;
unrelated host activity prevents an isolated timing or production scaling claim.

The measured savings differ by backend and workload. The detailed fixtures
below explain the boundaries; none requires weaker durability settings.

| Area | Verified reduction | Important limit |
| --- | --- | --- |
| Local object storage | Direct packing reduced process disk writes by 47.9% in the measured upload fixture | Additional verification reads remain; SSD lifetime was not measured |
| SQLite | Direct packing reduced GC database syncs and writes in the measured fixture | Ordinary publication syncs remain; skipping unchanged payload assignments did not reduce WAL |
| PostgreSQL | Less WAL for large unchanged records, fewer evidence queries and one fewer query per S3 metadata deletion | Small-record WAL savings were negligible; locks and transactional evidence remain |
| S3 | Fewer staging objects, requests and repeated fsck reads | Full verification still reads complete content; eventual retained bytes need not decrease |
| Temporary snapshots | Existing kernel copies can share extents on Btrfs while remaining isolated | Filesystem and scratch placement matter; this was already present before the patch |

These savings must not be added as percentages of a single bill. Uploads,
downloads, metadata publication and maintenance have different costs and
frequencies. Use the [cost-per-TB method](#operational-cost-per-logical-tb) to
combine measured quantities for an actual workload.

The final server library regression against product code at `e2661a64` passed
3,403 tests with no failures. Six explicit task-history capacity drills were
ignored by the normal suite and were not rerun in that check. The preceding
storage regression passed 492 tests; the index regression passed 780 with a
disposable PostgreSQL instance configured. These regressions complement the
workload-specific evidence below; they do not certify every deployment shape.

#### Shared-host replica and latency qualification

These local PostgreSQL/MinIO measurements compare main-equivalent product code
(`c2301dac`, based on `01f2c9e3`) with `48727f81`. Each lane uploaded 32 objects
of 1 MiB using 16 clients, with two repeats at 1, 2, 4 and 8 API replicas.
Backend counts include attempted requests, including retries.

| Initial upload workload | Replicas | Median backend requests before → after |
| --- | --- | --- |
| Repeated content | 1 | 1,205 → 104 |
| Repeated content | 2 | 1,391 → 112 |
| Repeated content | 4 / 8 | 1,605 → 128 |
| Unique content | 1 / 2 / 4 / 8 | 1,188 → 128 |

All 5,760 post-GC full-body checks passed. These counts demonstrate lower request
amplification for this fixture; two shared-host repeats do not establish stable
tail-latency or production scale-out improvements.

The admission-qualified candidate (production code at `73a93ae6`) subsequently
passed all 24 lanes across unique, repeated and compressible data, the same four
replica counts and two repeats. All 8,640 post-GC reads matched, backend traces
matched MinIO counters, and no database deadlocks were reported. Unique and
compressible initial uploads each made 128 requests per lane; repeated uploads
made 104 / 112 / 128 / 128 at 1 / 2 / 4 / 8 replicas in both repeats. Workspace
compilation overlapped part of this run, so its timings are not used as additional
latency or scaling evidence.

A separate October 17 comparison alternated the main-equivalent and
admission-qualified binaries across three pairs, with no compilation running.
Each run used 128 one-MiB objects, 16 clients, and one or two API replicas limited
to one CPU and 1 GiB each. The table shows medians across three runs; CPU seconds
cover MinIO's container during initial ingestion of 128 MiB.

| Initial upload workload | Replicas | Backend requests before → after | MinIO CPU seconds before → after |
| --- | --- | --- | --- |
| Unique content | 1 | 4,848 → 512 | 5.926 → 0.832 |
| Unique content | 2 | 4,848 → 512 | 5.309 → 0.721 |
| Repeated content | 1 | 4,828 → 416 | 2.875 → 0.368 |
| Repeated content | 2 | 5,495 → 448 | 3.490 → 0.511 |

All 13,824 post-GC full-body checks passed, and all lane traces matched MinIO's
independent counters. Shardline CPU also fell in each initial-ingestion lane,
but PostgreSQL CPU did not improve uniformly: the two-replica repeated-content
lane rose from 0.800 to 0.927 seconds. Median initial-upload throughput increased
in all four lanes, but individual timings varied substantially. Warm mixed reads
also had a regression: with two replicas and unique content, the median of the
three GET p99 measurements rose from 45.2 to 61.0 ms, despite higher aggregate
throughput. These short shared-host runs support lower request and object-store
CPU costs, not a universal latency improvement or production scaling claim.
Concurrent-GC phases perform different numbers of collections as workload
duration changes; they are not comparisons of a fixed amount of GC work.

Read-only follow-up reproduced the tail-latency trade-off. Three alternating
pairs read 128 warmed one-MiB files through two replicas with 16 clients. Each
run measured eight rounds of 1,024 complete responses. All 55,296 reads, including
warmup, matched. Main-equivalent runs used two backend requests per read and the
candidate used one; traces matched independent counters. The median round p99
within each run was 48.1–48.3 ms before and 65.5–70.7 ms after, while median
throughput increased from 530–558 to 810–990 MiB/s.

A separate quota diagnostic observed substantially more CPU throttling on the
candidate at one CPU per replica. At four CPUs neither version was throttled,
and median round p99 was 46.7 ms before and 11.3 ms after. On the one-CPU candidate,
setting the existing `SHARDLINE_BLOCKING_IO_POOL_SIZE=2` reduced p99 to 40.0 ms
with approximately 990 MiB/s throughput. These are local diagnostic results,
not default-sizing recommendations: a smaller blocking pool can limit useful
concurrency when backend requests have longer latency. Measure that trade-off
on the intended deployment before tuning; the patch keeps existing pool defaults.

A controlled proxy adding 25 ms to each backend GET/HEAD demonstrated that
trade-off on the one-CPU candidate. The default pool of 16 delivered about
463 MiB/s with median round p99 of 38.1 ms; a pool of 2 delivered 139 MiB/s
with p99 of 117.9 ms. Both configurations made one backend GET per read, all
8,192 body checks passed, and traces matched independent counters. This is an
artificial-delay diagnostic, not a cloud-provider or production benchmark.

#### Temporary storage and retention

A separate retention check uploaded 384 MiB of logical content (128 one-MiB
files each of unique, repeated and compressible data) through two replicas per
version. Repeated-data identities were separated from the unique dataset. The
test waited the actual one-hour minimum retention period without changing clocks
or quarantine timestamps, then ran GC and read every file through both replicas.
All 1,536 full-body checks passed, both quarantine tables were empty, and backend
traces matched independent MinIO counters.

Direct packing avoided 3,824 temporary chunk objects totaling 169,005,073 bytes.
After retention and GC, both versions held exactly 578 objects totaling
168,862,899 bytes: 288 containers plus 290 maintenance/evidence objects. The final
sweep made 17,641 backend requests before and 1,189 after. This fixture therefore
demonstrates lower temporary storage and cleanup request costs, with an unchanged
eventual stored footprint; it does not demonstrate additional compression or
deduplication savings.

#### Local filesystem and SQLite writes

Before the local direct-packing extension, an October 17 filesystem/SQLite check compared the same main-equivalent and
candidate binaries in three pairs on an NVMe-backed Btrfs filesystem, rather
than the host's memory-backed `/tmp`. Each version uploaded 32 unique one-MiB
files with eight clients, overwrote them with identical content, and read them
again. Syscall tracing covered those phases; timings under tracing are not
throughput measurements. The table gives median syscall counts across three
runs, excluding startup, maintenance and restart.

| Local backend work per 32-file phase | Before → after |
| --- | --- |
| Initial object filesystem writes | 579 → 579 |
| Initial SQLite sync calls | 253 → 256 |
| Identical-overwrite object filesystem writes | 0 → 0 |
| Identical-overwrite SQLite sync calls | 253 → 253 |
| Read-only SQLite database/WAL writes and sync calls | 0 → 0 |

The read-only phase still wrote SQLite's `-shm` coordination file as connections
opened and closed; these were not database-page or WAL checkpoint writes. This
fixture established no material filesystem/SQLite I/O saving before that extension.
Identical local objects already avoid rewriting payloads, while verification and
file/directory syncs remain necessary to acknowledge a durable winner safely.
SQLite retains WAL mode and `synchronous=FULL`. All 768 full-body comparisons,
including reads after GC and server restart, passed. Every deployment passed
Shardline fsck, SQLite `integrity_check` and `foreign_key_check`. Process I/O
accounting on a cached, compressed filesystem is not a cloud-volume billing
estimate; S3 and PostgreSQL savings above must not be generalized to local storage.

The subsequent local direct-packing extension was measured separately against
the preceding branch binary, using the same disk-backed workload in three pairs.
Median initial object writes fell from 579 to 32 and object sync calls from
2,477 to 296. Ordinary SQLite publication syncs were essentially unchanged
(256 to 250). GC SQLite syncs fell from 2,240 to 52 and SQLite write calls from
18,733 to 664 because redundant raw chunks no longer needed quarantine records.
All 768 full-body comparisons passed, including reads with released v1.12.0
after GC; fsck and SQLite integrity checks passed. A separate SIGKILL during a
72 MiB replacement preserved the old published content; retry, GC and released
v1.12.0 reads of the replacement also passed. These checks establish tested
compatibility, rather than an unconditional guarantee against every failure.

An October 17 follow-up measured local write bytes rather than syscall counts.
Three before/after pairs compared the preceding branch binary with the local
direct-packing binary on the host's WD_BLACK SN850X 1 TB NVMe and Btrfs filesystem.
Each fresh deployment uploaded 32 unique, incompressible one-MiB files through
eight clients and read every file back. Pair order alternated. Startup was
excluded; filesystem sync completed before the ending counter sample.

| Local upload measurement per 32 MiB input | Before median | Direct packing median | Reduction |
| --- | --- | --- | --- |
| Server kernel-accounted disk writes (`/proc/PID/io: write_bytes`) | 122.2 MiB | 63.6 MiB | 47.9% |
| Whole-drive NVMe SMART host writes | 211.9 MiB | 126.5 MiB | 40.3% |

All 192 full-body read comparisons and six subsequent fsck checks passed.
Existing file/directory syncs and SQLite `synchronous=FULL` remained enabled.
The measurements cover initial ingestion and reads, not the subsequent fsck,
GC, rollback or a crash drill; those have separate evidence above.

The process counter measures kernel-accounted storage writes, not internal NAND
programming. SMART host writes include every application on this system drive.
Three-second idle samples ranged from 27.8 to 237.3 MiB, so the whole-drive
reduction is a noisy observation, not an isolated Shardline result. No idle-rate
subtraction was applied. Filesystem compression, allocation and SSD internal
write amplification also affect the relationship between these counters and
wear. These results support lower local write pressure for this fixture;
they do not establish a drive-lifetime multiplier or annual replacement saving.
An endurance estimate needs longer isolated runs, the drive's rated write
endurance and replacement cost, and the deployment's complete write workload.

An October 26 follow-up compared actual released v1.12.1 with the executable
from `97df1303` on NVMe-backed Btrfs. Three fresh pairs alternated binary order.
Each deployment used local objects and SQLite, 32 deterministic incompressible
one-MiB files (`SHAKE-256("local-io-v1:<index>")`), eight HTTP clients, an
identical overwrite and complete reads before and after GC. Startup was excluded
from I/O deltas; normal durability settings were used without dropping caches.

| Server observation | v1.12.1 median | Candidate median |
| --- | ---: | ---: |
| Initial upload: process `write_bytes` | 63.5 MiB | 46.3 MiB |
| Identical overwrite: process `write_bytes` | 26.3 MiB | 7.2 MiB |
| Warm 32-file read phases: process `write_bytes` | 1.0–1.4 MiB | 0 MiB |
| Lifetime peak RSS after overwrite | 43.9 MiB | 55.1 MiB |

All 768 full-body comparisons passed, including reads after restarting each
deployment with v1.12.1. All six fsck runs passed; SQLite `integrity_check` and
`foreign_key_check` passed before and after those restarts. These process
counters exclude the separate GC/fsck processes and are not complete deployment
or internal NAND writes. Read caches were warm; no cold-read or drive-lifetime
gain is established. The lower server write pressure came with approximately
11 MiB higher observed peak RSS in this fixture, not a universal memory ceiling.

#### Local snapshot copies

An October 17 local-snapshot audit found that the current production
`materialize_object_to_tempfile` already uses Rust's file-to-file `std::io::copy`
fast path. A syscall trace of its existing large-object regression on Btrfs
showed `copy_file_range` copying 2,097,169 bytes, followed by EOF. No replacement
copy implementation was needed. These private snapshots preserve the bytes
shared by container validation and later decoding; replacing them with a source
file handle would change that guarantee.

A separate 32 MiB incompressible-file probe on the same NVMe-backed Btrfs
filesystem alternated three kernel-copy/buffered-copy pairs. Each output was
synced before reading `/proc/self/io`, then compared completely with its source:

| Snapshot method | Process `write_bytes` per copy | Elapsed time including output sync |
| --- | --- | --- |
| Existing kernel file-copy path | 81,920–114,688 bytes | 0.49–0.57 ms |
| Explicit 256 KiB buffered copy | 33,619,968–33,669,120 bytes | 11.24–12.67 ms |

All six copies matched; modifying each output left its source unchanged. A
Shardline regression additionally mutates the source after materialization and
checks that the snapshot remains unchanged, then checks isolation in the other
direction. It passes with temporary files on both tmpfs and Btrfs. On this host
the default `/tmp` is tmpfs; the Btrfs run explicitly set `TMPDIR` to a disposable
directory on the local-storage filesystem.

To check snapshot isolation with a chosen scratch filesystem, create a private
directory there and run:

```bash
TMPDIR=/path/to/private-scratch cargo test -p shardline-server-core --lib materialized_local_snapshot
```

These are measurements of an existing capability, not a before/after patch
gain or a physical NAND-wear measurement. Filesystem support, mount boundaries,
compression and temporary-file placement affect copy behavior. Keeping scratch
files on the same copy-on-write filesystem can permit cheap isolated copies;
tmpfs avoids direct SSD scratch writes but consumes memory and may use swap.
Measure the chosen layout's memory, disk accounting and capacity before applying
the numbers to a deployment. Durable object and SQLite sync policies are unchanged.

#### S3 write-coordination CPU

A Linux `perf` flamegraph of the previous coordination path with 4,096 held
keys and 32,768 transient acquisitions showed most sampled CPU in lock-map
scanning and weak-reference checks. Registration now lasts through both waiting
and ownership; the last registration removes only its own map entry. This avoids
scanning unrelated keys without adding a cleanup task or changing conditional
object writes and integrity verification.

The same unoptimized diagnostic took 1.11 seconds before and 66 milliseconds
after the change. These single shared-host observations measure coordination
only, excluding S3, hashing and payload transfer; they do not establish an
end-to-end throughput improvement. Cancellation and concurrent registry churn
also have ordinary regression tests. Reproduce the isolated diagnostic with:

```bash
cargo test --locked -p shardline-storage --all-features --lib \
  many_live_keys_coordination_cpu_diagnostic \
  -- --ignored --test-threads=1 --nocapture
```

A release-binary check used 32 concurrent HTTP clients and 32 one-MiB objects
on owned PostgreSQL/MinIO, with unique and repeated data before and after the
change. All four lanes passed, including 384 byte-verified post-GC reads;
ingest, mixed-workload and settling-GC request counts matched between builds.
A stock Hub 2.2 / `hf_xet` 1.7 one-GiB upload/edit/download run also passed,
retaining the 17,037/44/6,401/52 backend request counts and all 6,240 duplicate
chunk verification GETs. These checks qualify behavior for those workloads;
they do not establish lower cloud bills or production scale-out efficiency.

#### Footerless Xet staging

Owned request staging verifies footerless Xorb members and appends their footer
in place. The public borrowed-file API preserves its input and uses a separate
normalized copy. A Linux diagnostic with 64 MiB of uncompressed content and 256
members measured these normalization writes on file-backed scratch:

| Path | Logical bytes written (`wchar`) | Process-accounted `write_bytes` |
| --- | ---: | ---: |
| Borrowed input, normalized copy | 67,123,320 | 67,141,632 |
| Owned staging, appended footer | 12,408 | 12,288 |

The avoided logical write is exactly the 67,110,912-byte input, including chunk
headers. Both outputs have the same verified canonical content. Reproduce this
diagnostic alone, with `TMPDIR` on the scratch filesystem being evaluated:

```bash
cargo test --locked -p shardline-xet-adapter --lib \
  footerless_owned_staging_avoids_one_payload_write \
  -- --ignored --test-threads=1 --nocapture
```

This measures normalization only, excluding fixture creation and object
publication. Kernel accounting does not measure NAND wear; temporary dirty pages
may be discarded before writeback. Total upload cost still includes staging,
verification, decoded chunk storage and durable container persistence. The
normalization diagnostic alone does not establish a reduction in those total costs.

Upload-intent identity preparation also uses the owned-staging path, rather than
making a normalized copy before the storage adapter receives the file. With
stock Hub 2.2.0 / `hf_xet` 1.7.0, a 36 MiB incompressible upload and verified
download succeed with a separate 64 MiB container tmpfs for staging. The earlier
copy path cannot complete the initial upload under that limit. This is a scratch
capacity check, not a throughput comparison or a measurement of NVMe writes.

Two paired 512 MiB incompressible stock-client runs compared the earlier
selected-decode executable (`c035ece4`) with owned upload-identity staging
(`111fff8c`). Run order was earlier/new, then new/earlier; each used a fresh
PostgreSQL/MinIO deployment, Hub 2.2.0 / `hf_xet` 1.7.0, one server CPU, a
1 GiB server memory limit and unchanged worker settings. Unique upload phases
measured the following server-process counters:

| Counter | Earlier staging | Owned identity staging |
| --- | ---: | ---: |
| Logical writes (`wchar`) | 2,691,685,661–2,691,696,591 | 2,154,741,381–2,154,751,965 |
| Kernel-accounted `write_bytes` | 1,612,279,808–1,613,406,208 | 1,075,167,232–1,075,630,080 |
| Logical reads (`rchar`) | 4,835,950,894 | 4,835,950,889–4,835,950,894 |
| S3 requests | 8,538 | 8,538 |

This removes approximately one payload-sized staging write: about 20% of
server logical writes and 33% of kernel-accounted writes in this fixture.
All four campaigns passed exact downloads, cold overlapping-upload dedup and
independent MinIO trace reconciliation. Retained payload remained approximately
1.075 GB, including the decoded chunk copies. Upload elapsed time was
6.07–6.17 seconds earlier and 5.64–5.69 seconds with owned staging, but two
shared-host pairs do not establish production throughput or tail latency.
Process counters exclude PostgreSQL/MinIO writes and are not NAND wear or SSD
lifetime measurements. No reduction in backend requests or retained storage,
or performance parity with upstream Xet, is established by this change.

The same owned PostgreSQL/MinIO fixture then fills that tmpfs until no bytes are
available. The failed upload leaves the Hub revision unchanged and its file
unpublished; after removing the filler, an identical retry succeeds without a
server restart and both old and new files download with matching SHA-256 hashes.
Server diagnostics confirm ENOSPC. The stock client keeps retrying HTTP 500 until
the harness cancels its process group after 30 seconds, so this does not establish
prompt client failure or a server-side transfer deadline. Only the isolated tmpfs
is filled; the host filesystem and durable backends retain space.

#### S3 requests and upload resources

Native member persistence hands its verified decoded buffer to the object
adapter as owned bytes. This avoids the S3 adapter copying a borrowed member
into a second owned buffer; member validation, conditional creation and the
256 KiB pending-write budget remain unchanged. This changes upload persistence,
not the download decoder.

Two reversed-order pairs with stock Hub 2.2.0 / `hf_xet` 1.7.0, fresh
PostgreSQL/MinIO fixtures and 512 MiB incompressible uploads passed exact
downloads, cold overlapping-upload dedup and independent trace reconciliation.
The server had one CPU and a 1 GiB memory limit. Unique-upload server cgroup CPU
was 4.47–4.49 seconds with borrowed member bodies and 4.21–4.29 seconds with
owned bodies. Elapsed times overlapped: 5.62–6.08 versus 5.35–5.93 seconds.
Every unique upload still made 8,538 S3 requests, with approximately 2.155 GB
of process logical writes. These shared-host pairs support removing the copy;
they do not prove a throughput, RSS, backend-cost or upstream-Xet advantage.

The local async object adapter also transfers an already-owned member body to
its blocking worker instead of cloning the payload. Borrowed callers still
receive an owned copy before the worker starts. The worker retains the body
through existing integrity checks and file/directory synchronization. This
removes an allocation and copy for owned inputs; no whole-client throughput,
RSS or physical-write reduction is attributed to that local change here.
Four reversed-order 512 MiB native-CAS runs comparing `260ddaa7` with
`a9e3290a` passed all eight SHA-256 downloads with unchanged retained bytes.
Initial-upload timings were 9.02/29.07 seconds before and 10.12/11.34 seconds
after; server CPU ranges also overlapped. The variable shared-host results do
not establish a throughput or CPU improvement from removing that copy.

Lifecycle repair has a separate shared-container optimization: a bounded,
run-local set remembers fully verified packed sources while scanning latest and
version records. In a real MinIO fixture with four files sharing one container,
this reduces source GETs from eight to one per scan. Every file record is still
parsed, and a later repair reads the source again and detects intervening
corruption. The set holds at most 4,096 identities, with rereads after turnover;
it retains no container payloads. This fixture does not establish a reduction
in GC's transfer cost across separate commands or total production repair cost.

Protocol packing can also reuse a native Xorb with identical ordered chunks but
a different compression encoding. Reuse verifies the retained container's full
content and native identity, then records its actual packed offsets. This avoids
the standalone-chunk fallback for this case without rewriting the existing
container. It applies only when the chunk boundaries and resulting Xorb identity
match; it does not establish physical deduplication across arbitrary ingestion
layouts or remove the legacy decoded copies retained for rollback compatibility.
An encoding conflict requires a complete retained-object verification read, so
this behavior alone does not establish lower request cost for every workload.

With SQLite metadata and real MinIO, direct packing reduced upload requests for
32 unique one-MiB objects from 1,144 to 96. It replaced 540 individual chunk
PUTs and 540 chunk GETs with 32 container PUTs and 32 complete verification GETs;
32 bucket-operation requests remained: one legacy direct-object cleanup delete
per successful PUT. This preserves compatibility with older object layouts;
probing first would replace each absent-object delete with a HEAD rather than
reduce request count. Temporary object bytes fell from
67,277,422 to 33,588,512.

Two untraced pairs per workload measured server RSS at 10 ms intervals and
process I/O counters, with eight clients and SQLite on NVMe-backed Btrfs:

| Upload workload | Before | Direct packing |
| --- | --- | --- |
| 32 × 1 MiB: sampled peak RSS | 50–52 MiB | 45 MiB |
| 32 × 1 MiB: server CPU | 0.42–0.45 s | 0.25–0.27 s |
| 8 × 36 MiB: sampled peak RSS | 393–509 MiB | 185–255 MiB |
| 8 × 36 MiB: server CPU | 2.45–2.49 s | 1.18–1.22 s |
| 8 × 36 MiB: S3 upload requests | 9,474 | 40 |
| 8 × 36 MiB: process write traffic (`wchar`) | 587 MiB | 293 MiB |
| 8 × 36 MiB: process disk-write accounting | 7.7–7.8 MiB | 9.2–9.4 MiB |

The measured request saving did not increase peak RSS, but it did not reduce
every I/O counter: larger-upload disk-write accounting increased. `wchar`
includes sockets and files; it is not a disk-only measure. Disk reads were
cached, so these runs cannot establish cold-storage read savings. Local object
packing also adds complete-container verification reads while removing raw
staging writes. All resource-run reads, GC, released-v1.12.0 rollback reads and
SQLite checks passed. These shared-host runs quantify these fixtures, not
production scale-out or a universal memory ceiling.

#### Fsck reads and validation reuse

An additional fsck comparison against real MinIO used 32 one-MiB direct-packed
files, including their latest and version records. Reusing one verified
disk-backed container snapshot for adjacent references reduced container GETs
and HEADs from 1,080 each to 64 each. Total fsck S3 requests fell from 3,242 to
1,210, and object-store response traffic from 1,133,627,779 to 67,177,571 bytes.
All 1,080 member-object HEAD checks remained; range, length and required-member
validation were retained. The snapshot is discarded between records and when
the container changes. Both versions completed clean fsck, GC, released-v1.12.0
reads and SQLite integrity checks. This reduces repeated remote reads and
temporary-file copies without retaining container payloads in RAM.

A further fsck change uses the fully validated chunk descriptors instead of
decoding the temporary container again for every reference. On a local fixture
with 1,094 chunk references, process-wide `read()` calls fell from 185,391 to
17,181; both runs reported zero integrity issues. These are syscall counts,
not physical disk-byte or cloud-billing measurements. Full initial validation
still hashes every decoded chunk and verifies boundaries, lengths and the
container commitment. Per-reference range/length checks and individual member
object checks remain. Only verified metadata is retained within a record;
the temporary container file can be removed immediately after validation.

Native-Xet container inspection also avoids a separate container HEAD: one full
GET supplies presence, length and bytes for the same disk-backed verification.
Standalone native members use bounded full GETs instead of HEAD followed by GET,
retaining the 2 MiB limit, response-length validation and native content hashes.
An owned MinIO regression with an existing member observes two GETs and no HEADs,
versus two GETs and one member HEAD after the earlier container optimization.
Missing members also use GET, so their request count does not decrease. Oversized
members retain a metadata probe for their precise length diagnostic. Required
missing members, corrupt member bytes and corrupt containers still produce
findings; absent optional members remain valid. These changes reduce requests,
not payload bytes, and do not establish a throughput gain.

Ordinary standalone chunks use the same bounded reader. A MinIO fixture with
one fixed-size chunk now uses one GET and one optional-container HEAD, versus
one GET and three HEADs with the preceding scanner. The original-code control
reproduced those three HEADs before the final implementation was restored.
The layout probe remains for legacy single-chunk CDC records; ordinary fixed
chunks and native terms no longer perform that unnecessary probe. Missing and
corrupt chunks, oversized objects, legacy LZ4 data and excessive declared
decompression sizes retain their checks. This is a request-count reduction for
the measured FSCK path, not an upload or download throughput result.

The final binary also passed a PostgreSQL-metadata/local-object drill with
eight concurrent 36 MiB uploads, identical overwrites, GC and fsck. It retained
16 containers and no redundant raw objects. All 24 full-body reads passed,
including eight reads using released v1.12.0 after maintenance. This is a
single-host compatibility/correctness check, not a cluster scaling result.

Native missing-copy resolution also checks the derived descriptor and its
complete ordered member index. For an existing PostgreSQL descriptor, this
lookup now uses one statement instead of four. A lateral subquery reads at most
8,193 ordered member rows alongside the descriptor in one PostgreSQL statement
snapshot; the extra row detects an index exceeding the 8,192-member limit.
This removes the explicit read transaction's begin/commit and the second read
round trip without adding a cache. Owned PostgreSQL command logs for the same
three tests showed 137 combined lookups in place of 137 explicit read
transactions and their separate descriptor/member reads. The eight additional
member reads used by repair remained unchanged. This does not reduce
source-object integrity checks, prove lower disk writes, or establish an
end-to-end throughput improvement. Qualification includes
8,192 members, final-member corruption, excess rows and concurrent atomic
descriptor/member updates.

An additional synthetic-index check used 1,048,576 member rows across 128
containers. The maximum-size lookup read its 8,192 members through the index,
with no temporary block reads or writes at either 4 MiB or 64 KiB `work_mem`
on PostgreSQL 16. A warm shared-host Rust debug-build check, with ten warmups
and 100 samples per trial, measured median lookup times of 81.3 / 86.5 / 85.8 /
85.3 ms in candidate/previous/previous/candidate order. Tail latency was mixed.
These are index-only component measurements, not native payload verification,
release-build throughput, production scaling or an NVMe-endurance result.

#### Small metadata reads

Small-object reads used for OCI media types and legacy metadata now obtain
length and bytes from one S3 GET instead of HEAD plus GET. An HTTP-provider
fixture checks GET-only behavior for success, oversized objects, missing
objects and denied reads. The caller retains its 64 MiB buffering limit;
response tests reject partial ranges and short or overlong bodies. This removes
one request per successful affected read; missing objects still need one request.
No application-throughput improvement has been
measured for this separate change. Local object reads retain their existing
path, and no disk staging or additional payload copy is introduced.

#### Protocol integration comparison with v1.12.1

An October 24, 2026 shared-host comparison used released v1.12.1
(`3a68b53d`) and candidate production code `fd6956a6`, with harness `d21ce4b9`.
Three paired runs alternated binary order. Each used one API replica limited to
one CPU and 1 GiB, disposable PostgreSQL/MinIO, 16 clients, and 128 × 1 MiB
objects. Repeated-data lanes used four copies of each unique object.

Median complete-response throughput in MiB/s:

| Workload | v1.12.1 | Candidate | Change |
| --- | ---: | ---: | ---: |
| Unique uploads | 202.37 | 210.93 | +4.2% |
| Repeated uploads | 237.43 | 236.54 | -0.4% |
| Unique mixed upload/download | 355.74 | 362.25 | +1.8% |
| Repeated mixed upload/download | 365.86 | 352.45 | -3.7% |
| Unique mixed traffic with GC | 265.57 | 238.02 | -10.4% |
| Repeated mixed traffic with GC | 309.69 | 291.97 | -5.7% |

All twelve lanes passed byte comparisons, including 4,608 post-GC reads across
both binaries, and reconciled MinIO trace counters. Median unique-lane GC PUT
p99 increased from 319 to 465 ms. API CPU and lifetime cgroup peak memory were
similar; PostgreSQL aggregate execution time increased, with shared maintenance
lock acquisition dominating the recorded query time. Aggregate query time
includes concurrent waits and nested statements; it is not elapsed wall time.

In the first unique-data GC lane, backend attempts fell from 1,062 to 930,
while traced response bytes rose from approximately 269 to 403 MB. The candidate
verifies container payloads instead of accepting unauthenticated member-cache
sidecars. Fewer requests therefore do not establish lower backend transfer cost
or faster GC. Restoring trust in those sidecars would sacrifice the integrity
property this candidate is intended to preserve.

These approximately one-second phases identify a regression to investigate,
not a sustained performance qualification. Other host activity was not excluded.
Cgroup memory includes page cache and is not process RSS. This comparison does
not measure native Xet, cloud cost, multi-host scaling, or the external report's
18 MB/s upload and 60 MB/s download. A throughput fix is not established by these
results. Repeat with longer contention workloads and profile before changing
publication or maintenance safety checks.

A follow-up removes a second decompression pass when GC only needs the member
hashes already produced by full container validation. A separate diagnostic
repeated the same 128-object mixed workload twenty times with continuous GC,
in before/after and after/before order. Per-run median GC CPU was 0.360 seconds
before and 0.350–0.355 seconds after; median GC peak process RSS was
32.7–32.8 MiB before and 31.3 MiB after. GC elapsed time was effectively unchanged.
Throughput changes had opposite signs across the two pairs, so these shared-host
results do not establish an overall speedup. All four runs verified their
responses, including 1,536 post-GC reads. Full payload verification remains
mandatory; neither S3 transfer reduction nor increased NVMe lifetime is claimed.

A further follow-up validates contiguous container members sequentially and
uses a fixed 64 KiB read buffer when GC scans their materialized source. It still
decodes and hashes every member, checks the footer boundaries and verifies the
container commitment. No persisted format or metadata migration changes.

Summary-only `strace` measurements of the same preloaded PostgreSQL/MinIO GC
scan, before concurrent traffic, recorded:

| GC process syscalls | Before | After | Reduction |
| --- | ---: | ---: | ---: |
| `read` | 42,944 | 17,266 | 59.8% |
| `lseek` | 3,332 | 1,228 | 63.1% |

Both instrumented runs passed 384 post-GC byte comparisons. Separate,
uninstrumented twenty-iteration runs used before/after and after/before order;
all four passed another 1,536 post-GC comparisons. Per-run median GC CPU was
0.340–0.350 seconds before and 0.330–0.345 seconds after. GC peak process RSS
remained approximately 31–31.5 MiB. Mixed throughput was 258–261 MiB/s before
and 233–260 MiB/s after, with no consistent improvement across pairs. These
shared-host results establish fewer local read/seek calls, not a throughput fix.
The buffer adds at most 64 KiB per active scan; this change does not remove
source verification reads, S3 requests or scratch-file writes. Syscall counts
are not physical device writes or a measurement of NVMe lifetime.
The optimized candidate also passed five actual v1.12.1 upgrade/rollback tests
on local and PostgreSQL/MinIO storage, and a stock Hub 2.2.0 / hf_xet 1.7.0
1 GiB native upload/download with complete SHA-256 verification. These are
compatibility checks, not additional paired performance measurements.

The next follow-up removes a redundant container HEAD from GC of packed generic
records. The full validation GET supplies the existence result, including a
missing source; only that GC pass reuses the observation across latest/history
records. Corrupt or unreadable sources still stop collection. The legacy public
member-visitor API retains its existing return type and behavior.

Against `8f5d60bc`, the same preloaded 128-container PostgreSQL/MinIO scan used
414 S3 attempts before and 286 after (30.9% fewer): container HEADs fell from
128 to zero, while all 128 successful container GETs and the 134,435,501 traced
response bytes remained unchanged. Both runs reconciled MinIO traces with
server counters and passed 384 post-GC byte comparisons.

Four separate twenty-iteration contention runs, in before/after and after/before
order, measured per-run median mixed throughput of 259.93–261.19 MiB/s before
and 267.71–281.49 MiB/s after: improvements of 3.0% and 7.8% in the two pairs.
Median GC elapsed time fell from approximately 0.718 to 0.666–0.668 seconds;
GC CPU fell from 0.330–0.340 to 0.310–0.320 seconds, with peak process RSS
remaining approximately 31 MiB. All four reconciled their traces and passed
another 1,536 post-GC byte comparisons. Five actual v1.12.1 upgrade/rollback
tests also pass; native local and PostgreSQL/MinIO cases now run candidate GC
before verifying old and new content with the released binary.

These shared-host results support this specific request reduction and an
encouraging contention improvement. They do not establish production scaling,
a general p99 improvement, or a new paired throughput qualification against
released v1.12.1. Full source verification and existing ownership/deletion
barriers remain mandatory.

An additional paired comparison tests production code `7b540c35` against the
actual released v1.12.1 binary, using that same fixed-record contention fixture.
Four uninstrumented runs use released/candidate/candidate/released order, each
with twenty mixed-traffic phases and continuous GC. No build or profiler ran
alongside these measurements; unrelated host activity was not excluded.

| Per-run median | Released, first | Candidate, first | Candidate, second | Released, second |
| --- | ---: | ---: | ---: | ---: |
| Mixed throughput (MiB/s) | 297.69 | 280.31 | 266.09 | 295.09 |
| PUT p99 (ms) | 159.76 | 205.64 | 216.52 | 141.88 |
| GET p99 (ms) | 62.15 | 63.53 | 63.98 | 63.31 |
| GC CPU (seconds) | 0.180 | 0.300 | 0.300 | 0.175 |
| GC peak process RSS (MiB) | 28.01 | 31.18 | 31.10 | 28.09 |

The two pairs retain a 5.8% and 9.8% throughput deficit against v1.12.1.
PUT p99 remains higher. The candidate's settling scan uses 286 S3 attempts
versus 798 for the released binary, but source GET counts remain 128 and traced
response bytes remain approximately 134.4–134.5 MB. This small generic-upload
fixture does not reproduce the transfer-byte increase of the earlier fixture.
Full payload verification still costs more GC CPU than the released path;
lower request counts do not resolve that contention cost. Every run reconciles
its MinIO traces and passes 384 post-GC byte comparisons (1,536 total).
These results leave the latest-stable throughput gate open. The latency rows
are medians of each phase's p99, not pooled p99 values for the complete run.
They do not qualify production scaling, native Xet throughput or disk endurance.

A subsequent GC profile of the complete CLI scan recorded 953 cycle samples
with no lost samples. Approximately 14% of inclusive sampled cycles passed
through temporary-file writes (`shmem_file_write_iter`), and approximately 4%
through temporary-file eviction. This includes CLI startup and is a diagnostic
profile, not a timing comparison. It motivated using the existing bounded
materialization path with a fixed 2 MiB memory allowance for GC verification.
Every source is still fetched and fully validated before members are exposed;
larger sources spill to disk, and no source-health cache is introduced.

Four uninstrumented before/after/after/before runs of the same twenty-phase
fixture measured median GC CPU of 0.310 seconds before versus 0.250 after
(19% less). Peak GC process RSS increased from 31.00–31.22 to 33.76–33.79 MiB.
Mixed throughput changed from 281.78 to 291.55 MiB/s in the first pair, but from
282.65 to 251.29 MiB/s in the reverse-order pair. GC elapsed time stayed around
0.62 seconds. These inconsistent throughput results do not close the regression
against v1.12.1 or establish better tail latency. Other host activity was not
excluded; generating the earlier flamegraph overlapped the start of the first
baseline run.

Separate syscall-traced settling scans show read calls falling from 17,266 to
14,834, writes from 2,248 to 1,783, seeks from 1,228 to 76, and unlinks from 132
to four: the 128 small source snapshots no longer require scratch files. Both
scans still use 286 S3 attempts and transfer exactly 134,435,501 traced response
bytes. All six runs reconcile MinIO traces and pass 2,304 post-GC byte checks.
The scratch filesystem was tmpfs, so these syscall counts do not establish
physical NVMe writes or service life. The improvement trades a small fixed
memory allowance for fewer temporary-file operations and lower measured GC CPU;
local filesystem sources continue to be read directly.
All 938 server-core, adapter and GC tests pass, as do strict adapter/GC Clippy
checks and five actual v1.12.1 upgrade/rollback cases, including native local
and PostgreSQL/MinIO reads by the predecessor after candidate GC. A regression
case verifies that corruption in the final member of a source larger than the
memory allowance stops collection before any member is exposed.

A fresh profile of `615b4fd1` records 834 GC cycle samples with no lost samples.
About 13.3% of self samples fall in certificate PEM/base64 decoding. This scan
includes CLI startup. The adapter eagerly constructed a separate HTTP client
for multipart completion even when a read or GC never used it. That client now
initializes on first use, shared across adapter clones, before creating remote
multipart state. TLS verification, conditional completion headers and retry
policies remain unchanged. A separate API profile identifies MD5 compression
as its largest CPU consumer (28.4% of self samples); required S3 checksums and
ETags are retained. These profiles identify costs, not predicted speedups.

Six twenty-phase before/after runs measure median GC CPU falling from 0.260 to
0.240 seconds (about 8% less), with GC wall time effectively unchanged at
0.617–0.620 seconds. Peak GC RSS ranges from 33.28–33.53 MiB before and
33.06–33.39 MiB after. Mixed throughput varies from 273.80–286.95 MiB/s before
and 248.14–288.41 MiB/s after, so this does not establish a throughput or tail
latency improvement, or close the v1.12.1 regression. A formatting check overlapped
the first baseline; the final four ran in after/before/before/after order after
all task builds, tests and profilers stopped. Other host activity was not excluded.
Every settling scan retains 286 S3 attempts and exactly 134,435,501 traced
response bytes. All six reconcile their request traces and pass 2,304 post-GC
byte comparisons. All 515 storage tests and six actual v1.12.1 upgrade/rollback
cases pass, together with strict storage Clippy. This is a startup CPU reduction;
it does not reduce S3 request charges or establish physical disk savings.

A follow-up comparison at `f02ba074` controlled maintenance work: exactly one
overlapping GC per phase, twenty phases per run, against the released v1.12.1
binary. The continuous-GC fixture instead waits 0.5 seconds after each completion,
so faster scans can change the number of GCs performed during a comparison.

| Run order | Binary | Median MiB/s | Median phase PUT p99 (ms) |
| --- | --- | ---: | ---: |
| 1 | v1.12.1 | 238.58 | 387.84 |
| 2 | f02ba074 | 242.16 | 376.72 |
| 3 | f02ba074 | 258.93 | 358.23 |
| 4 | v1.12.1 | 256.60 | 359.07 |

These controlled runs do not establish a throughput regression: paired throughput
changes are +1.5% and +0.9%, with comparable tail latency. GC CPU remains higher,
at 0.23–0.24 seconds versus 0.18 seconds. All four reconcile MinIO traces and
pass 384 post-GC byte comparisons each. Separate 20 ms lock sampling observes
steady exclusive barrier spans around 260–300 ms for the candidate and 260–280 ms
for v1.12.1; this does not justify changing the barrier's safety contract.
The shared-host fixture still does not qualify production scaling or other workloads.

The larger-file check on October 25 compares `f815935a` with the actual released
v1.12.1 executable: eight 36 MiB objects, four clients, one API replica limited
to one CPU and 1 GiB RAM, and three repetitions for both unique and repeated
data. The candidate ran first, followed by the predecessor; this was not an
alternating-order comparison. Other host activity was not excluded.

| Measurement | Unique: v1.12.1 | Unique: candidate | Repeated: v1.12.1 | Repeated: candidate |
| --- | ---: | ---: | ---: | ---: |
| Median mixed throughput with GC (MiB/s) | 311.94 | 273.89 | 326.56 | 317.44 |
| Backend requests across two settling GCs | 227 | 127 | 107 | 79 |
| Backend response bytes across those GCs (decimal MB) | 302.60 | 604.53 | 75.66 | 151.14 |

Fewer requests therefore do not establish lower total cost: this workload
transfers approximately twice as many backend bytes and has lower observed
throughput. The candidate authenticates source containers again on each GC;
saved member sidecars do not establish current source health. Reusing them as
a health cache would bypass that check. Request counts matched MinIO traces,
and all 288 post-GC byte comparisons passed across the two versions. These runs
did not reproduce the intermittent GC failures observed in earlier trials,
so their cause remains unresolved. This larger-file throughput and transfer-cost
gate stays open; the smaller controlled result above does not close it.

#### Native Hugging Face/Xet transfers

An October 24, 2026 measurement used production binary `d61d7342`,
`huggingface_hub` 2.2.0 and `hf_xet` 1.7.0, authenticated Hub/Xet frontends,
and disposable PostgreSQL/MinIO. One server process was limited to four CPUs
and 1 GiB on a shared host. Deterministic incompressible files were generated
before timing. Each client started with an empty client cache; backend and OS
caches were not cold. Times include client startup and full transfer completion.

| Logical file | Upload MiB/s | Download MiB/s | Upload backend attempts | Download backend attempts |
| --- | ---: | ---: | ---: | ---: |
| 512 MiB, three runs | 59.70–71.88 | 530.36–559.53 | 8,636 each | 22 each |
| 1 GiB, one run | 55.53 | 483.54 | 17,030 | 42 |

The 512 MiB medians were 68.50 MiB/s upload and 559.47 MiB/s download.
Every upload increased native Xorb and shard counters without using the basic
Hub body-upload path. Downloads used native Xorb transfers and matched the
original size and SHA-256. Request totals reconciled with MinIO traces.

The 1 GiB run reached 158.9 MiB server process peak RSS. Client peaks were
796 MiB during upload and 648 MiB during download; these are separate processes.
Server process-accounted writes increased by approximately 3.23 GB during upload
and 1.28 GB during download. Those Linux I/O counters do not isolate scratch
writes, PostgreSQL/MinIO writes, physical device writes or NVMe wear.

Native ingestion still retained approximately 2.002 times the logical payload:
the 1 GiB fixture produced 16,736 standalone chunks and 17 Xorbs, plus shard
metadata. Upload traces received 2.15 GB and returned 1.07 GB; download traces
returned 1.28 GB. This independently confirms redundant native chunk storage
and read amplification remain optimization targets. Generic direct-packing
savings do not establish equivalent native-Xet savings.

These loopback measurements are not a paired v1.12.1 speedup, a reproduction of
the external 18/60 MB/s report, sustained concurrency qualification, or evidence
of multi-host scaling. They establish successful large native transfers under
this configuration, rather than resolution of the overall throughput issue.

An October 25 comparison isolates bounded native member writes against
`4ddf37fb`, using the same 512 MiB fixture, client versions, PostgreSQL/MinIO,
four-CPU server limit and 1 GiB memory limit described above. Three accepted
runs per binary comprise an A/B/B/A sequence and a B/A pair. A compiler monitor
rejected later samples when another project resumed compilation; those samples
are excluded. This remains a shared-host measurement with warm backend caches.

| Upload metric | Sequential baseline | Bounded member writes |
| --- | ---: | ---: |
| Median throughput | 46.63 MiB/s | 67.15 MiB/s |
| Server peak RSS range | 127.2–153.3 MiB | 127.9–151.3 MiB |
| Median server CPU | 4.14 seconds | 4.28 seconds |
| S3 requests | 8,636 each | 8,636 each |
| Median process-accounted writes | 1.612 GB | 1.612 GB |

The candidate overlaps at most four S3 member writes, retaining at most 256 KiB
of decoded pending members or one larger member alone. Local member writes stay
serial. Source validation and all member writes finish before container
publication. The experiment preserves standalone chunk copies and does not
reduce retained storage, API request charges or measured disk writes.

All six native downloads matched the source size and SHA-256. Download throughput
varied from 242–716 MiB/s for the baseline and 349–670 MiB/s for the candidate;
these short runs do not establish a download improvement. The candidate also
passes twelve stock-client SIGKILL/retry scenarios across local and
PostgreSQL/MinIO storage, plus seven actual v1.12.1 upgrade/rollback tests.
These checks do not close the wider throughput, concurrency or recovery matrix.

#### PostgreSQL shared-hash authorization

Signed reconstruction downloads can now check the named file's current
authoritative record before searching every file sharing its container. In a
warm, unoptimized October 25 diagnostic with one million valid records, a
range found in the last matching record took 28,639.743 ms through repository
discovery and 0.301 ms through the exact-file proof on the same dataset.
At 100,000 records, the exact-file proof took 0.360 ms. Each result was checked;
combined ranges, denials and committed revocation also passed their existing
fallback checks. These are individual synthetic samples on a shared host with
other qualification work running, not production latency or HTTP throughput.

The shortcut requires a complete current-file proof for the exact repository,
container and requested bytes. It does not authorize from the signed file name
alone. A missing or replaced file, historical-only ownership, a combined proof,
or footer access can still require repository discovery. No metadata format,
object layout or integrity check changes; a failed shortcut adds one lookup.
This does not establish constant-time authorization for every request or measure
S3, disk, WAL or monetary savings.

To compare both lookup paths on one disposable, owner-migrated PostgreSQL
database with `DATABASE_URL` exported:

```bash
cargo test --locked -p shardline-server --lib --all-features \
  record_store::xorb_range::scale::signed_file_hint_authorization_scale \
  -- --ignored --exact --nocapture
```

This diagnostic seeds latest records so the named file is directly readable;
the historical-record diagnostic below remains separate. Use the same build
profile for comparisons. Production qualification must measure optimized
executables, concurrency and tail latency separately.

An October 25 synthetic diagnostic exercises the application range proof with
2, 10,000, 100,000 and 1,000,000 valid file records sharing one member hash.
The first authoritative record covers the requested bytes. Each variant uses a
fresh PostgreSQL 16 container, the real owner migrations and the same
single-connection pool. Three checks per size include a subsequent query on that
pool, exposing work required to drain an unfinished result set.

| Matching records | Streaming lookup, median ms | Bounded first lookup, median ms |
| --- | ---: | ---: |
| 2 | 0.575 | 0.683 |
| 10,000 | 41.936 | 0.551 |
| 100,000 | 423.536 | 0.487 |
| 1,000,000 | 3,050.553 | 0.462 |

PostgreSQL-container outbound traffic across the complete isolated diagnostic
fell from 2,453,938,377 to 111,433 bytes. These counters include fixture setup,
server-side seeding, all checks and schema cleanup; they are not per-request payloads.
Both runs returned the correct proof and reused the connection successfully.
The earlier parsing-only optimization still transferred the full result set;
the bounded query avoids that transfer when its one record proves access.

This is a shared-host, debug-build diagnostic with warm repeated checks and
uncontrolled host activity. It is not an accepted production throughput
comparison, a p95/p99 result, or a cold-I/O measurement. Small candidate sets do
not show an established speedup. A partial first proof is discarded before a
fresh full traversal, which costs an extra query; multi-record and footer proofs
still need their existing complete authorization checks. This does not measure
S3 requests, source-object health, physical disk writes or storage savings.

To reproduce, use a disposable PostgreSQL database with the owner migrations
applied and `DATABASE_URL` exported:

```bash
cargo test --locked -p shardline-server --lib \
  record_store::xorb_range::scale::shared_hash_range_authorization_scale \
  -- --ignored --exact --nocapture
```

The diagnostic is explicitly ignored in ordinary unit runs. Set
`SHARDLINE_RANGE_SCALE_MAX_RECORDS=10000` for its smaller two-size run; supported
ceilings are 2, 10,000, 100,000 and 1,000,000. It creates and drops its own schema.

The first-match diagnostic does not establish the cost of authorizing a range
whose reference occurs later, combining several records, or denying access.
Run the separate diagnostic against the same disposable setup to cover those
cases, including wrong scopes, missing hashes and committed reference deletion:

```bash
cargo test --locked --release -p shardline-server --lib \
  record_store::xorb_range::scale::shared_hash_late_and_negative_authorization_scale \
  -- --ignored --exact --nocapture
```

It verifies each result and subsequent reuse of the same one-connection pool.
Each proof has a 120-second deadline. The fixture deliberately gives many valid
records the same container hash; this is a fanout diagnostic, not an HTTP load
test or a measurement of cold storage. Compare equivalent build profiles and
record late, combined and denied proofs separately from early matches. A fast
early match must not be presented as bounded lookup cost for all ranges.

An optimized, all-features diagnostic on October 25 compared the per-record
blocking handoff with bounded conversion batches. Both runs seeded one million
valid records and passed every proof, denial, committed-revocation and same-pool
reuse assertion:

| Proof at one million records | Per-record handoff, ms | Bounded batches, ms |
| --- | ---: | ---: |
| Match in last record | 9,114 | 3,489 |
| Combined range | 9,165 | 3,637 |
| Uncovered range denied | 9,805 | 3,637 |
| Deleted grant denied | 9,029 | 3,246 |

The fallback still reads and verifies authoritative records from one SQL
snapshot. Batching amortizes blocking-pool handoffs for up to sixteen already
available rows, targeting 64 KiB of raw row values plus one oversized row per
admitted batch. It retains the existing global admission budget, does not wait
for speculative network rows, and preserves ordered errors and early proof
completion. These bounds describe the owned batch, not total process RSS or
SQL driver's existing buffers.

These are single shared-host measurements, with short profiling attachments
overlapping some proofs and unrelated activity during fixture setup. Complete
test duration was about 198 seconds before and 196 seconds after; setup dominates
that total. The table measures a specific fallback, not upload/download throughput,
production tail latency or backend savings. The scan remains proportional to
candidate count, and missing-hash queries are unaffected by conversion batching.

Three additional alternating release-build pairs at 100,000 records all passed.
Their median late/combined/uncovered proof times were 974/971/1,011 ms before
and 409/418/390 ms after. Whole-process user plus system CPU medians fell from
4.43 to 1.54 seconds. Median peak RSS increased from 20,084 to 21,108 KiB;
individual paired increases were 176–1,044 KiB. Resource figures include fixture
orchestration inside the test process, but exclude PostgreSQL and measure neither
object-store I/O nor production concurrency. This exchanges a small bounded
buffer for fewer thread handoffs; it does not reduce the database result set.

The separate first-candidate probe uses an unnamed statement so PostgreSQL can
plan for the requested hash instead of reusing a generic plan trained on common
content. Its authorization join and connection-wide planner settings are
unchanged. In a subsequent optimized million-record run, wrong-scope and
missing-hash denials took 0.592 and 0.421 ms, respectively; fallback proofs still
took 3.3–3.5 seconds. This does not eliminate proportional fallback work.

Three alternating 100,000-record pairs measured these trade-offs against the
batched implementation with its cached first probe:

| Measurement | Cached probe | Unnamed probe |
| --- | ---: | ---: |
| Median wrong-scope denial, ms | 18.594 | 0.558 |
| Median missing-hash denial, ms | 4.002 | 0.436 |
| Median warm successful probe, ms | 0.1575 | 0.486 |
| Median application user + system CPU, seconds | 1.49 | 1.50 |
| Median peak application RSS, KiB | 20,476 | 30,828 |

The cached missing-hash samples varied from 3.073 to 183.081 ms. Replanning costs
an extra round trip and increases successful-probe latency in this fixture.
Separate two-record tests reproduced the RSS difference. Allocation profiling
measured almost identical peak heap allocations (about 590 KB); sampled process
maps placed the additional resident memory in executable file mappings, with
about 0.75 MiB anonymous resident memory in both processes. These observations
distinguish executable residency from heap growth; they do not establish equal
RSS, production memory requirements or PostgreSQL CPU cost. All paired tests
passed the same coverage, denial, revocation and connection-reuse assertions.

The streaming candidate lookup now also uses an unnamed statement. A separate
PostgreSQL 16 adapter diagnostic populated one million valid, trigger-indexed
records, primed 64 common-hash streaming lookups, then requested common, late,
absent and wrong-repository candidates. The visitor stopped at its first valid
record; it did not drain all common-hash results. Two baseline/fixed pairs gave:

| Streaming probe at one million records | Cached plan, ms | Parameter-aware plan, ms |
| --- | ---: | ---: |
| Common hash, first record | 5.35–5.47 | 5.17–6.06 |
| Late record | 678–739 | 0.75–0.84 |
| Absent hash | 52.98–56.41 | 0.78–0.82 |
| Wrong repository | 142.68–162.63 | 0.71–0.88 |

All four runs passed the record, repository-scope and member-hash assertions.
Separate owned-fixture query plans showed that generic plans can traverse the
ordered record-key index, while parameter-aware sparse probes use the
membership lookup index. Replanning has a cost; these observations do not prove
lower aggregate PostgreSQL CPU, RSS, production tail latency or Xet transfer
times. They also do not remove proportional traversal when a valid proof
actually requires many candidates. The first-candidate probe is unchanged.
In the separate SQL-only fixture, after a million membership updates and a
completed vacuum, the sparse streaming query touched 55,291 shared buffers
with a forced generic plan versus 13 with a custom plan. Before the updates,
the counts were 65,346 versus 13. Buffer accesses include cache hits and are
not physical disk-read bytes; the synthetic SQL fixture does not validate HTTP
authorization or establish an SSD endurance improvement.
Reproduce with the ignored `indexed_membership_million_record_candidate_lookups`
test described above; a disposable, migrated PostgreSQL database is required.

#### Stopping unused PostgreSQL candidate results

Returning from a streaming visitor did not stop PostgreSQL from producing the
remaining result set. With parameter-aware plans already enabled, the same
million-record adapter workload made 68 streaming candidate queries, including
64 common-hash priming calls, and PostgreSQL produced 64,999,936 rows even
though each successful visitor stopped at its first record.

The lookup now starts with a 16-record page and grows later pages to at most
1,024 records. Ordered keyset seeks run in one read-only, repeatable-read
transaction, preserving the old single-statement snapshot across concurrent
publication and deletion. Existing record-conversion admission and byte bounds
remain in place; pages are streamed rather than buffered as complete vectors.
Both joined tables carry the keyset bound. In a separate million-record SQL
fixture, bounding only membership made a late page scan 901,024 file records
to return 1,024. Bounding both inputs reduced that scan to 1,024 records.
This prevents repeated scans of earlier file records during long traversals.

| Backend observation for the million-record workload | Unbounded stream | Paged stream |
| --- | ---: | ---: |
| Candidate SELECT calls | 68 | 68 |
| Rows produced by PostgreSQL | 64,999,936 | 1,041 |

Both runs passed the same record, member-hash and repository-scope assertions.
These counts come from `pg_stat_statements` on disposable PostgreSQL 16
instances. Paging adds transaction setup and completion commands, which are
excluded from the SELECT count; a genuinely long traversal also needs more
SELECTs. This is evidence of reduced unused result production, not a measured
whole-Xet throughput, memory, physical-disk or production cost improvement.
The snapshot regression replaces 1,499 of 1,500 records during traversal and
checks both the original snapshot and a fresh read. Separate checks cover late
malformed records, valid early exits and cancellation of a blocked read.

A separate paired run also visited every one of the 999,999 matching records.
The unpaged traversal took 28.34 seconds and the paged traversal 29.82 seconds
on the shared host, using matching unoptimized build settings. Thus this
single pair shows about 5% additional full-traversal time, not a full-scan
speedup. Including the early-exit calls, the workload used 69 versus 1,048
candidate SELECTs and produced 65,999,935 versus 1,001,040 rows. The extra
round trips are the cost of bounding unused results. These adapter diagnostics
do not establish production tail latency or stock-client throughput.

An October 27 PostgreSQL 16 diagnostic kept the real membership triggers,
disabled autovacuum, and changed the member hash in one million records.
With both keyset bounds present, a revoked-hash probe returned no rows but
visited 14,915 shared buffers and took 43.25 ms. After explicit vacuum and
analysis, the same probe visited four buffers and took 0.066 ms. Pages of
1,024 current records took 11.14–11.43 ms before vacuum and 10.71–10.94 ms
afterward. These are individual instrumented SQL observations, including
cache hits, not HTTP latency, physical I/O or production percentiles.
They identify stale-index cleanup as one remaining cost after bulk updates;
they do not justify removing the authoritative record join. Keep autovacuum
enabled and inspect dead tuples and vacuum progress when diagnosing latency
after large metadata changes. This diagnostic does not resolve every source
of post-update HTTP latency.

#### Denied native Xorb HEAD requests

Native Xorb HEAD now checks published repository references before reading
backend metadata. With an uploaded but unpublished 64 KiB Xorb, the original
MinIO control sent one provider HEAD before returning 404; the new path sends
none. Disposable local-metadata and PostgreSQL cases also confirm zero provider
HEAD/GET requests for another repository's object and an unreferenced missing
hash. Authorized HEAD retains HTTP 200, the correct `Content-Length`, one provider
HEAD and no GETs.

These are request counts, not a total-cost or throughput benchmark. Missing
objects now encounter the repository lookup first; the metadata fallback costs
described above remain relevant. Run the actual HTTP/provider checks with:

```bash
cargo nextest run -p shardline-server --features docker --test native_shard_reads \
  --run-ignored all -E 'test(native_head::)'
```

#### PostgreSQL publication

Separate targeted comparisons measured unchanged-record PostgreSQL WAL at
608,616 → 61,472 bytes for sixteen 36 MiB replacements (`48727f81`); small-record
savings were negligible. Reusing verified Merkle parents (`6fb93b6c` → `8670f51a`)
reduced database calls from 155,648 to 147,456 per 4,096 small-object PUT/GET pairs.
In sequential four-replica runs, median server CPU fell from 9.14 to 8.56 seconds
and PostgreSQL CPU from 15.20 to 11.86 seconds, with unchanged backend requests
and 16,384 verified post-GC reads per version. Timing remains host-dependent.

#### Duplicate S3 file and copy verification

An October 17 comparison targeted repeated file-backed S3 uploads, which still
compared an existing object with a local file through separate 256 KiB GETs.
The new path uses one full-range streamed GET, retaining complete byte equality,
the initial metadata check and conditional creation. Local reads are buffered
at 256 KiB so transport-frame sizes do not dictate disk read sizes. It adds no
temporary file and does not retain the complete object in memory.

Three alternating before/after pairs used a disposable MinIO service and three
duplicate verifications of a seeded 32 MiB object per run. Each verification
fell from one HEAD plus 128 GETs to one HEAD plus one GET: 129 to two requests
(98.4% fewer). Object response bytes were unchanged. Including the identical
seed upload, each run made 398 requests before and 17 after; all aggregate API
counts matched independent MinIO counters. Median time for the three measured
verifications, including caller-side SHA-256/BLAKE3 calculation but excluding
seeding, fell from 297.7 to 91.8 ms. These are shared-host results for this path,
not a general upload-throughput or disk-endurance measurement.

Three additional pairs measured whole-process peak RSS with GNU time: 43.3–43.6
MiB before and 43.1–43.9 MiB after. These peaks include fixture construction and
seed upload; they do not isolate comparison buffers or establish a production
memory ceiling. The request reduction does not remove the complete local or
remote byte read needed to prove equality, so no disk-read-byte or SSD-wear
saving is claimed for this change.

The HTTP-provider regression exercises both file-backed upload entry points
with a 32 MiB existing object and asserts one HEAD plus one GET. Negative cases
cover prefix/tail corruption, shorter/longer objects, missing objects, denied
reads, incorrect response ranges and a body truncated after valid headers.
File length is checked through the opened handle and at EOF. A single response
also avoids combining remote ranges fetched from different object revisions.

To reproduce the duplicate-file workload against a disposable bucket:

```bash
S3_BENCH_ENDPOINT=http://127.0.0.1:9010 \
S3_BENCH_BUCKET=shardline-bench \
cargo bench -p shardline-storage --bench s3_put_file_fixed -- existing --iterations 3
```

Set `S3_BENCH_ACCESS_KEY` and `S3_BENCH_SECRET_KEY` for the fixture. The benchmark
seeds its own unique key before timing and requires each measured call to find
that existing object. Delete the disposable bucket after collecting results.

Existing-copy verification uses the same streaming principle for two remote
objects. Previously it read each object in separate 256 KiB ranges. A 32 MiB
comparison therefore required 256 GETs plus a destination HEAD. The current
helper uses two complete GETs and obtains length from those exact responses,
without a destination HEAD for nonempty objects. Empty objects retain the
metadata-only check. A missing destination returns a conflict after one GET,
without fetching the source. The HTTP-provider regression asserts that
request count on equal 32 MiB objects and rejects a final-byte mismatch without
changing either object. Separate stream tests cover independent frame sizes,
empty frames, early/tail mismatches, short/long bodies and transport failures.
Invalid-length/range, truncated, denied and missing response cases are rejected.
The existing MinIO copy/idempotency/conflict test also passes. These checks
establish request reduction and comparison behavior, not a measured throughput
or RSS improvement. Both objects still need to be read completely on success;
no backend-byte, local-disk-write or SSD-endurance reduction is claimed.
Comparison retains one transport frame per object, adds no temporary file and
does not buffer whole objects. Each response must declare the expected complete
length and range, and both bodies must reach EOF at that length.

#### Hub PostgreSQL file metadata

Hub file metadata writes now use INSERT batches of at most 1,000 entries inside
the existing transaction. A repeated path starts another statement, preserving
ordered updates instead of dropping intermediate entries. Invalid sizes still
abort the complete transaction, including batches already executed.

A PostgreSQL statement-trigger counter observed three INSERTs for 1,003 input
entries containing repeated paths; the previous loop issued one INSERT per entry.
This measures fewer database round trips, not a throughput, WAL, storage-cost or
SSD-endurance improvement. Statement-level triggers run once per batch.
The same contract verifies that unchanged replay preserves the row's PostgreSQL
version and that a later invalid-size entry rolls back earlier writes. An invalid
intermediate duplicate is rejected even if a later entry would replace it.
An injected PostgreSQL trigger rejection in a later batch also rolls back all
earlier inserts and updates; repeated-path updates preserve the final LFS flag.

#### PostgreSQL deletion

An October 17 PostgreSQL deletion comparison replaced a listing-row SELECT
followed by DELETE with `DELETE ... RETURNING` in both S3 metadata deletion
paths. The removed row still supplies the complete before-state for reliability
evidence. Existing advisory/ownership locks, transactions, evidence verification,
deferred database gates and legacy record-deletion fallback remain in place.
An invalid returned row or invalid evidence aborts the transaction.

Two alternating before/after pairs ran the existing create/delete/delete-absent
regression against a disposable PostgreSQL 16 instance with
`pg_stat_statements.track=all`. The two deletion calls used two DELETEs and two
listing-row SELECTs before, and two returning DELETEs afterward. An unrelated
SELECT during setup remained. Across the matched listing SELECTs and DELETEs,
including that setup SELECT, shared-buffer hits fell from 12 to ten; both
versions recorded zero physical block reads and 54 WAL bytes. This establishes one fewer SQL round trip
per deletion attempt, including absent objects, rather than a WAL or SSD-wear
saving. It does not establish a production latency improvement. The S3 evidence
corruption regression exercises both deletion entry points and checks that the
listing row survives their failed transactions.

The same final audit removed a SELECT-before-DELETE from unconditional
PostgreSQL quarantine-candidate and retention-hold deletion. Each now returns
the removed row from DELETE for the unchanged lifecycle evidence checks,
saving one query per attempt. DELETE retains the row lock until transaction
completion, and retention-hold advisory locking remains in place. Conditional
`if_matches` paths retain their existing checks. A real-PostgreSQL regression
covers deletion, repeated absence, recreation and rollback on corrupt evidence
for both paths. Two reversed-order PostgreSQL 16 counter comparisons of the
quarantine baseline-repair regression confirmed one fewer SELECT. Across its
matched row SELECTs and DELETEs, WAL fell from 108 to 54 bytes because the
separate `FOR UPDATE` row-lock record was avoided. This is a small fixture-level
delta, excluding evidence writes and the rest of the transaction; it is not a
50% total-WAL reduction or a disk-endurance estimate. No WAL reduction was
measured for retention-hold deletion separately.

Stale temporary-upload cleanup now batches up to 1,000 eligible objects through
the S3 bulk-delete API. An HTTP fixture checks that 1,000 keys use one POST and
that a per-key access-denied result cannot be reported as success while the
single-delete retry is also denied. Providers without usable bulk deletion
fall back to the existing single-delete API. Repeating deletion is safe only
for these unique generated temporary keys, including partially deleted batches.
Stream-result tests
reject missing, duplicate and unexpected results; concurrent cleanup and retry
tests preserve unselected objects. Existing MinIO tests retain the age and
exact reserved-namespace selection checks. Successful counts are returned only
after every batch succeeds; partial failure may delete some artifacts, with
remaining artifacts discoverable by the next sweep. Memory holds at most 1,000
selected paths in addition to listing buffers. This saves cleanup requests when
abandoned uploads accumulate, not ordinary per-upload cleanup, payload bytes or
database operations. It does not batch destructive user-object deletions across
their safety fences or change the 32 MiB packing default.

#### Unchanged SQLite payloads

A separate SQLite SQL probe with sixteen unchanged one-MiB payloads produced
the same 65,952 WAL bytes for the current payload-plus-timestamp upsert and a
timestamp-only update. Both used WAL, `synchronous=FULL`, disabled automatic
checkpointing and a truncated WAL before measurement, and passed integrity
checks. This narrow probe does not measure complete Shardline publication;
it provides no evidence for changing SQLite publication SQL to reduce writes.

#### Admission, compatibility and failure qualification

Packing-admission qualification used 64 concurrent unique 36 MiB uploads against
one API replica with 1 CPU and a 1 GiB memory limit. All uploads and 64 post-GC
reads passed; process peak RSS was approximately 500 MiB. An earlier run ended
with a client broken pipe; a separate overload test established that request
admission timeout responses can close an upload before its body is sent.
After correcting those responses, a deliberately restricted 0.25-CPU run returned
19 successes and 45 HTTP 503 responses with retry guidance. All 64 objects retained
valid old or new content after GC, every acknowledged replacement was present,
and peak process RSS was approximately 414 MiB with no OOM kill. These are bounded
fixture results, not a universal memory or latency guarantee.

The checksum-verified published v1.12.0 Linux binary also passed a two-replica
shared-PostgreSQL/shared-bucket round trip: released writes, branch reads and
writes, released reads and writes after rollback, then branch reads after GC.
All 96 full-body reads matched across 36 MiB files. A separate round trip through
LFS, OCI and Bazel endpoints used the same released binary, two replicas and
36 MiB files. All 72 full-body reads matched: 12 candidate reads of released
writes, 24 released reads after candidate writes and GC, and 36 candidate reads
after rollback writes and another GC. Backend trace totals matched MinIO
counters. These checks verify the exercised representations and transitions;
other protocol and fault combinations need their own qualification.

A two-replica fault drill killed and restarted a server during an incomplete
72 MiB replacement after sending 36 MiB, preserving the previous object. It then
completed 32 identical 36 MiB uploads through both replicas and eight uploads whose
clients discarded acknowledgements. Both replicas returned the expected content
after GC. Discarding client acknowledgements does not simulate a lost S3 response.

The packing regression suite separately injects a backend that stores a container
but returns HTTP 503. Conditional retry must recover the existing object, verify
it and reconstruct the original bytes without creating individual chunk objects.
GC regression coverage also deletes a listed orphan before sweep and checks that
quarantine cleanup and a repeated sweep do not resurrect data. These controlled
cases complement the deployment drill; they do not cover every network failure.

#### Workload limits and remaining costs

A historical release-mode microbenchmark of per-key write coordination measured about
0.16 µs per acquisition with 128 other keys held, 0.49 µs with 512 and 10.4 µs
with 8,192 (10,000 acquisitions per size, one thread, no S3 traffic). That
implementation scanned active keys during acquisition. The current implementation
removes each inactive entry directly; see [S3 write-coordination CPU](#s3-write-coordination-cpu)
for the profiling evidence and the limits of that measurement.

Partial-overlap files expose a different limit. A separate two-replica comparison
used 32 versions of one incompressible 4 MiB file, each replacing a distinct 4 KiB
region, with 16 clients. Main-equivalent code made 4,299 backend requests during
ingestion; the admission-qualified candidate made 128. Both stored the same 32
containers totaling 134,336,312 bytes for 134,217,728 logical bytes. Main also kept
97 individual chunk objects totaling 7,259,864 bytes during quarantine; the
candidate omitted them. All 128 post-GC cross-replica reads matched across the
two versions.

This S3 protocol path packs each file's batches independently. Shared CDC chunks
inside different containers do not by themselves reduce the final container
footprint. The patch reduces request and temporary-storage amplification, but
these measurements do not demonstrate better partial-overlap storage savings.
Measure versioned and partially overlapping customer data separately from exact
duplicates before estimating a bill reduction.

Small range reads have another cost. For one incompressible 36 MiB file, a 4 KiB
read at offset zero caused MinIO to report 33,495,294 response bytes, while a 4 KiB
read at offset 33 MiB reported 4,285,994 bytes. Both versions fetched the complete
selected container to verify integrity. The candidate reduced each read from
two backend requests to one; response bytes stayed unchanged. A full 36 MiB read
used four requests on main-equivalent code and two on the candidate. All six
responses matched the requested bytes and backend trace totals matched MinIO
counters. These are provider-reported transfer counts, not cloud billing figures.
Measure small random reads separately from full downloads when estimating cost;
fewer requests do not necessarily mean fewer backend bytes.

In that historical fixture, the offset-zero request transferred
about 8,178 backend bytes per logical byte returned. It is not a measured average
for random reads.

The current candidate authenticates small explicit ranges in large S3-backed
containers using their existing member commitments. It checks the footer against
the independently trusted Xorb root, then decodes and verifies each selected
member's hash and length before returning its bytes. Packed offsets alone are
never trusted. Full downloads continue to validate the complete container;
legacy footers and standalone chunks retain the existing read path.

A range proof establishes the requested bytes, not the health of unrequested
payloads. Corruption outside those members remains detectable by full downloads
and FSCK. Selected corruption fails before the first response bytes, or terminates
an already-started stream if encountered in a later member. This distinction is
intentional: an authenticated range read is not a complete-container scrub.
Admission bounds footer parsing, selected-member reads and decoding, including
slow readers and cancellation. Measure the extra footer/member GETs as well as
transferred bytes; lower transfer amplification alone does not prove lower bills.

An owned MinIO qualification uses one incompressible 4 MiB container with 64 KiB
members. Each tested 4 KiB read (prefix, middle and tail) fetched 68,744 provider
body bytes in three GETs, compared with 4,198,008 bytes in one complete-container
GET: 98.4% less backend transfer. These are real proxy-observed response-body
counts; the test also checks exact returned bytes and rejects selected corruption.
Full downloads still use one GET. This fixture is smaller than the historical
36 MiB benchmark above and does not establish a latency, RSS or cloud-bill result.
An additional signed Botocore workflow verifies full and small ranged reads
against PostgreSQL/MinIO, recreates the server with an empty local root, and
repeats them. After a separately verified warm-up read, the full GET and three
4 KiB ranges use ten backend GETs and less than 5 MiB of response bodies.
This excludes first-request recovery traffic and is a server recreation test,
not a process-kill recovery measurement. Partial S3 responses omit whole-object
checksum headers; selected-member verification remains enforced by Shardline.
Run the mandatory Docker-backed check with:

```bash
cargo test --locked -p shardline-server --features docker --lib \
  authenticated_ranges_on_real_minio -- --ignored --nocapture
```

An October 17 experiment compared the unchanged 32 MiB raw packing cap with
a temporary 4 MiB cap, using one incompressible 36 MiB file, PostgreSQL and real
MinIO. Two pairs reversed execution order and produced identical request and
transfer counts. The experiment changed packing size, not the read verifier or
persisted record format. Both binaries still verified each selected container
in full. The table reports MinIO response bytes and observed API attempts.

| Operation or footprint | 32 MiB cap | Experimental 4 MiB cap |
| --- | --- | --- |
| 4 KiB read at offset zero: backend bytes | 33,495,294 | 4,111,970 |
| 4 KiB read at offset 33 MiB: backend bytes | 4,285,994 | 4,191,077 |
| Each of those range reads: GETs | 1 | 1 |
| Full 36 MiB download: GETs | 2 | 10 |
| Full download: backend bytes | 37,781,288 | 37,782,248 |
| Upload: PUT / GET / HEAD / cleanup requests | 2 / 2 / 2 / 1 | 10 / 10 / 10 / 1 |
| Stored containers | 2 | 10 |
| Stored container bytes before GC | 37,781,288 | 37,782,248 |

The prefix read transferred 87.7% fewer backend bytes, but the later range
improved by only 2.2%. The 4 MiB cap also increased upload attempts from seven
to 31 and full-download GETs fivefold. CDC chunk boundaries mean a nominal
36 MiB file need not fit in nine containers capped at 4 MiB. This is a packing
trade-off, not selective chunk verification or a universal cost reduction.

All 20 candidate/baseline response comparisons passed, including ranges near
the 4 MiB and 32 MiB offsets and full downloads. All four deployments passed GC
and fsck; twelve additional range/full reads with released v1.12.0 passed after
GC. Trace API counts matched independent MinIO counters. These runs do not
establish tail latency, crash behavior or a uniformly sampled random-read mean.
The existing 55 download tests also passed, including rejection of corruption
outside the requested range. Checking only footer-declared hashes cannot detect
corruption in payload bytes that were never fetched.

The experiment was reverted; the branch retains the 32 MiB cap. For this file,
smaller packing adds eight PUTs and sixteen GET/HEADs per upload, plus eight GETs
per full download, while saving about 29.4 MB per measured prefix read. Whether
that lowers cost depends on the read mix, chargeable backend transfer and
compute/I/O costs. Measure those inputs before changing the default. Existing
objects retain their original layout; changing the cap would affect new writes
without automatically improving old-object range reads.

## Operational cost per logical TB

Report operational cost alongside throughput and latency:

`cost per logical TB = attributable operating cost / (verified logical bytes / 10^12)`

Keep upload and download results separate, and give a combined result only for
an explicitly stated workload mix. Count each acknowledged logical upload once
and each successfully verified download's returned bytes once. Failed attempts
and retries contribute cost but no additional successful logical bytes. For
ranges, count returned bytes, not the full object size or backend transfer.

| Cost component | Evidence to collect |
| --- | --- |
| Object storage | Retained and temporary byte-hours over the measured retention/GC cycle |
| API requests | Attempts by operation and storage class, including retries and failures |
| Network | Backend and client bytes, separating chargeable routes from free transfer |
| Database | Query/lock load, WAL and storage I/O, with attributable service cost |
| Compute | Server and backend CPU/memory consumption with allocated infrastructure cost |
| Local hardware wear | Isolated host-write deltas and an explicitly stated endurance/replacement model |

Apply provider, region, tier and contract prices to the measured quantities;
request counts alone are not a bill. Avoid counting database compute twice when
it is already included in infrastructure cost, or adding estimated SSD wear to
a rental price that already covers hardware replacement. For owned hardware,
an endurance-based allocation is a model, not a prediction of drive failure.

Publish the workload's object sizes, uniqueness/compressibility, read ranges,
protocols, replica count, cache state and retention policy with the result.
Include maintenance, temporary storage and unsuccessful work over the same time
window, with correctness checks passing. Storage cost per retained TB-month
remains a separate useful metric; it cannot be compared directly with cost per
TB processed without a stated retention period and access frequency.

The measurements above establish individual resource reductions. They do not
yet establish an all-in production cost per TB, a cluster scaling guarantee or
an SSD replacement saving. Small-range read amplification must be represented
in the workload rather than hidden by full-download throughput.

## Repeated legacy chunk reads

An HTTP-backed S3 fixture reconstructs eight consecutive occurrences of the same
64 KiB standalone chunk. Before stream-local reuse, both raw `FixedChunkV1` and
compressed `XorbCdcV1` records issue eight payload GETs. With reuse, each issues
one payload GET and returns the same complete bytes. This is an 87.5% reduction
in those payload requests, not in all requests for an arbitrary workload;
packed-container discovery can issue additional requests.

A disposable real-MinIO check also passes both representations at the size
boundary. At 64 KiB, it observes two total GETs (missing-container discovery and
one payload) and one encoded chunk's response bytes. At 65,537 bytes, it observes
nine GETs and eight encoded chunks' response bytes. Complete reconstructed bytes
are checked in every case.

The stream shares one complete verified output buffer of at most 64 KiB. It
does not reuse larger chunks or retain whole chunks from partial outputs.
Boundary tests at 65,537 bytes retain eight payload GETs, and partial first/last
chunks retain their two independent reads. New streams authenticate storage
again and reject corruption. Storage formats, retained bytes and write durability
are unchanged. These request counts do not establish RSS, physical device wear,
whole-workload throughput or native Xet upload parity.

## Native Xet backend-cost check

### Upstream local CAS reference comparison

#### Owned footerless preparation

An 8,389,632-byte uncompressed footerless fixture measures Linux thread read
characters during owned staging preparation. Before removing a duplicate
canonical validation, preparation read 25,188,844 bytes; afterward it reads
16,792,948 bytes, approximately one third less. Fixture creation and subsequent
independent digest checks are excluded from those counters.

The owned preparation path still authenticates footerless members before
appending a footer, then fully validates the resulting container and computes
its serialized digest before returning it. The standalone normalization API
retains its complete-result validation. Tests reject payload mutation and footer
removal between append and final validation; cancellation checks remain.
Immutable storage still verifies the source before publication.

These counters measure preparation only. They do not establish whole-upload
throughput, lower retained storage or S3 request counts, physical device I/O,
SSD lifetime, or parity with native Xet.

A separate same-profile 512 MiB baseline/candidate/candidate/baseline control
measures the complete initial upload. Server logical reads fell from approximately
3.246 GB to 2.709 GB (16.6%); read calls fell from 357,166–357,169 to
254,549–254,554 (28.7%). Initial retained file lengths were identical at
1,087,992,784 bytes, and all eight complete downloads passed SHA-256 checks.
No competing compilation was detected. Upload times of 6.52–7.15 seconds before
and 6.29–6.94 seconds after overlap; two observations per binary on this shared
host do not establish a reliable throughput improvement. Process read counters
include file and socket reads and do not establish physical device savings.

#### Bounded native member reads

Before the decoded-copy writer was removed, native member persistence buffered
its staging reader with a fixed 64 KiB allocation. An instrumented fixture
publishing 128 uncompressed 1 KiB members
made 256 source `Read` calls before the change and three afterward. This
measures calls to the reader, not physical device I/O, SSD lifetime or complete
upload throughput. It is separate from the reference timings below.

Every reread member retains its length, offset and content-hash checks. The
existing decoded-byte/concurrency limits, immutable-object verification and
durable-write synchronization remain. The buffer adds 64 KiB per active member
persistence operation; its size does not grow with file or container length.

A same-profile baseline/candidate/candidate/baseline control used the 512 MiB
stock-client fixture described below. All eight downloads verified; no competing
compilation was detected in this sequence. Initial-upload server read calls
fell from 429,820–429,824 to 360,287–360,292, approximately 16%. Retained file
lengths were identical at 1,088,203,472 bytes. These process counters do not
measure physical device traffic.

Initial uploads took 9.93–11.33 seconds before and 6.80–9.37 seconds afterward.
Complete verified downloads also varied, from 0.66–0.74 seconds before to
0.71–1.16 seconds afterward, although this change affects member persistence.
The shared host and two observations per binary do not establish a reliable
throughput improvement or download regression. An earlier sequence detected
competing compilation; its timing results were rejected.

Qualification passed the adapter suite and doctests, strict server/adapter
Clippy, both actual 512 MiB stock-client SIGKILL recovery scenarios and both
actual-v1.12.1 native upgrade/rollback scenarios on local and PostgreSQL/MinIO
storage. Per-member mutation rejection and cancellation tests remain enabled.

#### Matched-build upstream comparison

An October 27 control compares Shardline `82f52d53` with unmodified upstream
xet-core `629562cd9fc37432317eb57811faf13a6935c601`. Both binaries use the
same compiler and release settings: optimization level 3, thin LTO, one codegen
unit, abort-on-panic, no debug information, stripped symbols and frame pointers.
The stock hf_xet 1.7.0/Hub 2.2.0 fixture uses the same 512 MiB incompressible
file and 256 KiB tail edit as the successful whole-upload control above.
Order is upstream/Shardline/Shardline/upstream, with fresh client processes and
caches, identical CPU affinity and local filesystem storage. All eight complete
downloads passed independent SHA-256 checks; no competing compilation was
detected. An earlier attempt detected competing compilation and its timings
were rejected.

| Measurement | Shardline | Upstream local CAS |
| --- | ---: | ---: |
| Initial upload | 6.35–6.48 s | 1.14–1.16 s |
| Upload after edit | 0.72–0.75 s | 0.27–0.30 s |
| Complete initial download, including client SHA-256 | 0.67–0.69 s | 0.86–1.03 s |
| Initial-upload server peak RSS | 50–52 MiB | 207 MiB |
| Initial retained file lengths | 1,087,992,784 B | 538,731,316 B |

Matching build settings does not equalize persistence contracts: upstream's
development CAS has weaker synchronization guarantees, while Shardline retains
decoded chunk copies for released-reader compatibility. These results establish
neither upload parity nor storage parity. The upload gap remains approximately
5.6 times in these samples. This shared host also runs the preserved aging
retention fixture; two observations per implementation do not establish
production Hugging Face performance, isolated-host performance, p95/p99 latency,
physical device savings or SSD lifetime.

An updated matched-profile run at `f59d2dff`, including the upload-local
repeated-member optimization, used the same frozen upstream binary, client,
corpus and upstream/Shardline/Shardline/upstream order. All eight downloads
passed SHA-256 verification, and its monitor detected no competing compilation.

| Measurement | Updated Shardline | Upstream local CAS |
| --- | ---: | ---: |
| Initial upload | 9.49–9.90 s | 1.19–1.36 s |
| Upload after edit | 0.70–0.98 s | 0.27–0.50 s |
| Complete initial download, including client SHA-256 | 0.78–1.40 s | 0.97–1.05 s |
| Initial-upload server peak RSS | Approximately 50 MiB | Approximately 206 MiB |
| Initial retained file lengths | 1,087,992,784 B | 538,731,316 B |

These observations still show substantial upload and storage gaps. The
repeated-member change targets consecutive duplicate members; it does not
establish a speed or storage improvement for this incompressible corpus.
The shared host and two observations per implementation do not establish a
regression against the earlier run, either. A separate interleaved old/new
control encountered competing compilation, so its timings were rejected;
all of its downloads verified. An earlier attempt at the updated upstream
comparison was rejected for the same reason. The persistence-contract and
production-performance limitations above continue to apply.

#### Upload synchronization diagnostic

A separate syscall trace uses the same frozen binaries, stock client and
512 MiB corpus as the matched-build comparison. During the initial upload,
Shardline issues 91,985 `fsync` calls; upstream issues one `fdatasync` call.
Neither trace reports a synchronization error. Initial and edited downloads
from both implementations pass independent SHA-256 verification.

`strace -f -c -w` reports 26.14 seconds of summed syscall wall time for
Shardline and 0.000534 seconds for upstream. Thread waits overlap, so this is
not elapsed upload time or the fraction of the untraced performance gap caused
by synchronization. Tracing perturbs execution, and unrelated compilation was
present on the shared host; these timings are diagnostic only. The counts
identify local publication synchronization as further work to investigate,
not permission to omit payload or directory durability. No synchronization
behavior changed, and these counts are not a production cost-per-TB estimate.
The exact count also depends on storage-root depth: anchored writes synchronize
each directory in the root's path, including existing names, to protect
concurrent creation and retries after a failed directory sync. This fixture
uses a deeply nested validation directory. Its count must not be extrapolated
to a deployment with a different root or treated as 91,985 payload flushes.

#### Earlier runtime control with different build profiles

An October 27 control uses Shardline `9f3d47dc` and unmodified upstream
xet-core `629562cd9fc37432317eb57811faf13a6935c601`, with stock hf_xet 1.7.0
and Hub 2.2.0. The fixture is 512 MiB of incompressible content followed by a
256 KiB tail edit. The order is upstream/Shardline/Shardline/upstream, with
fresh client processes and caches, the same logical CPU affinity and local
filesystem. All eight complete downloads passed independent SHA-256 checks.
No competing compilation was observed during the timed sequence.

| Measurement | Shardline | Upstream local CAS |
| --- | ---: | ---: |
| Initial upload | 6.19–6.90 s | 1.07–1.17 s |
| Upload after edit | 0.73–0.75 s | 0.29–0.30 s |
| Complete download, including client SHA-256 | 0.65–0.67 s | 0.87–1.27 s |
| Initial-upload server peak RSS | 59 MiB | 208 MiB |
| Initial retained file lengths | 1,087,967,176 B | 538,730,548 B |

These binaries use different optimized native release settings: Shardline uses
thin LTO, one codegen unit, abort-on-panic and frame pointers; upstream's
recorded release uses fat LTO, debug information and no additional rustflags.
They are not identical build profiles. Upstream is a development CAS with
weaker synchronization guarantees, not Hugging Face's production service.
The host is shared, including an aging retention fixture; these two observations
per implementation do not establish isolated-host or tail-latency performance.

Shardline's initial-upload logical process reads remain approximately 3.247 GB.
Decoded chunk copies remain alongside Xorbs for old-reader compatibility.
There is no demonstrated upload parity or retained-storage reduction. This
local-storage control does not exercise or quantify the PostgreSQL connection
checkout optimization in `9f3d47dc`.

#### Owned validation across upload phases

A subsequent candidate based on `04ddedff` carries an opaque, owned validation
result from native upload identity preparation into storage. It retains staged
file ownership, cancellation/admission, footerless normalization, member hash
checks during rereads and final serialized-object verification before immutable
publication. Existing storage formats, decoded chunk copies and synchronization
remain unchanged. The existing public upload entry points remain available.

Using the same optimized build profile, 512 MiB incompressible corpus, 256 KiB
tail edit, stock hf_xet 1.7.0 and CPU affinity as the comparison below, the order
was previous/candidate/candidate/previous. All eight downloads passed independent
SHA-256 verification. No local build or qualification test overlapped the timed
comparison; this remains a shared-host measurement.

| Measurement | Previous staged-validation build | Owned-validation candidate |
| --- | ---: | ---: |
| Initial-upload process read characters | 3.783 GB | 3.246 GB |
| Initial upload | 6.25–7.58 s | 6.30–6.55 s |
| Initial-upload server peak RSS | 50–51 MiB | 48–51 MiB |
| Initial retained file lengths | 1,087,903,184 B | 1,087,903,184 B |

The approximately 537 MB (14.2%) reduction is in logical process reads, including
file and socket reads, not physical device reads. Upload timings overlap and
do not establish a throughput speedup. Process-accounted writes varied in both
directions; these runs establish neither lower disk writes nor increased SSD
lifetime. Backend API request savings and reduced retained storage are not
claimed for this change.

A separate upstream/candidate/candidate/upstream sequence used the same corpus
and unmodified upstream xet-core `629562cd9fc37432317eb57811faf13a6935c601`:

| Measurement | Owned-validation candidate | Upstream local CAS |
| --- | ---: | ---: |
| Initial upload | 6.80–6.87 s | 1.15–1.21 s |
| Upload after edit | 0.70–0.71 s | 0.28–0.33 s |
| Complete download, including client SHA-256 | 0.64–0.81 s | 0.94–1.17 s |
| Initial-upload server peak RSS | 48–49 MiB | 221–235 MiB |
| Initial retained file lengths | 1,087,903,184 B | 538,725,364 B |

All eight downloads in this second sequence also verified. Upstream's local
development server has weaker synchronization guarantees and is not Hugging
Face's production service. This is not a production parity, cost or tail-latency
result. Shardline still has substantial upload and duplicate-storage gaps.

Qualification passed 392 adapter tests, 24 doctests, seven server cancellation
and identity tests, seven configured PostgreSQL/local retry cases, strict
server/adapter Clippy, both 512 MiB stock-client process-cut scenarios and two
actual-v1.12.1 native upgrade/rollback scenarios. New mutation tests reject both
changed member payloads and changed footers after preparation, and explicitly
cover footerless persistence and abandonment cleanup. The full release and
supported-client matrices remain separate requirements.

#### Canonical staged-validation comparison

On October 27, an optimized candidate based on `ee44af54` removed the second
complete canonical-Xorb validation in staged-file preparation. It retains full
validation, the serialized storage digest, footerless normalization and final
immutable-write verification. A Linux thread-I/O regression measured
8,402,262–8,402,271 read characters for an 8,395,896-byte canonical container,
versus 16,798,158 before this change. These are logical process reads, not
physical device reads or a measurement of SSD lifetime.

The same 512 MiB incompressible corpus and 256 KiB tail edit were then tested
with stock hf_xet 1.7.0 against upstream xet-core
`629562cd9fc37432317eb57811faf13a6935c601` and the candidate, in
upstream/candidate/candidate/upstream order. Each operation used a fresh client
process and cache; servers used the same logical CPU and local filesystem.
All eight full downloads passed independent SHA-256 verification.

| Measurement | Shardline candidate | Upstream local CAS |
| --- | ---: | ---: |
| Initial upload | 6.09–6.82 s | 1.09–1.15 s |
| Upload after edit | 0.68–0.72 s | 0.28–0.30 s |
| Complete download, including client SHA-256 | 0.62–0.68 s | 0.80–0.86 s |
| Server peak RSS after initial upload | 52–54 MiB | 250 MiB |
| Retained file lengths after initial upload | 1,087,903,184 B | 538,725,364 B |

Shardline initial-upload process read characters were approximately 3.78 GB.
This leaves substantial upload work and duplicate retained storage to address;
the preparation optimization does not establish native Xet performance parity.
The upstream development server has weaker durability synchronization and is
not Hugging Face's production service. Two observations per implementation on
a shared host do not establish production throughput, tail latency or a general
speedup ratio. Retained file lengths include metadata and are not allocated
disk blocks or post-retention storage accounting.

Qualification of this candidate passed 388 adapter tests, 24 adapter doctests,
10 focused server tests, strict adapter/server Clippy, both local and remote
512 MiB process-cut scenarios, and two actual-v1.12.1 native-Xet upgrade and
rollback scenarios. These checks do not complete the broader release matrix.

#### Local member-write concurrency qualification

A subsequent local-disk experiment compared exact optimized executables with
serial member persistence (`2a77ea20`) and at most four pending member writes.
Both retain the 256 KiB pending decoded-data budget (one larger member runs
alone), member hash verification, file and parent-directory synchronization,
and admission ownership through already-started writes after cancellation.
It changes scheduling, not the persisted representation or acknowledgment rule.

Three reversed-order comparisons used the same 512 MiB incompressible corpus,
256 KiB edit and stock hf_xet 1.7 client described below. The six serial initial
uploads took 8.89–23.38 seconds; six concurrent initial uploads took
6.59–7.14 seconds. Shared-host contention affected the serial outlier, so this
does not establish a production speedup percentage. Retained file lengths
remained 1,087,903,184 bytes initially and 1,088,532,774 after the edit.
Every downloaded file passed independent SHA-256 verification.

Upload process peak RSS in the two comparisons that captured it was
41,444–43,400 KiB serially and 49,840–52,212 KiB concurrently. This is a measured
memory trade-off, not an RSS reduction. Initial single-download timings showed
a possible regression; the final control performed three fresh-client downloads
per file and server instance. Its twelve candidate downloads took 0.66–0.72
seconds, overlapping the stable baseline observations (0.67–0.89 seconds);
earlier baseline observations reached 2.04 seconds. No consistent download
regression or general download advantage was established.

Adapter tests and 17 selected actual-v1.12.1 upgrade/rollback cases passed;
31 other deployment cases were excluded by the selection. These controls do
not establish saturation safety, final-head CI, multi-host scaling, hardware
wear savings or upstream upload parity. Native decoded-chunk duplication and
the initial-upload gap against upstream remain open.

A follow-up safety control started 32 cold-client uploads of the same 36 MiB
file simultaneously, then ran 32 independently SHA-256-verified downloads
with eight concurrent readers against each exact executable. Both completed.
Baseline peak server RSS was 81,908 KiB; candidate peak RSS was 135,864 KiB.
The 583 durable chunk/Xorb objects matched by identity, length and SHA-256,
totaling 75,530,184 bytes in each run. Small total-directory differences came
from metadata, which is not included in that payload comparison. This is a
same-content contention control, not unique-file saturation or a scaling test.

A separate 32-client control used distinct incompressible 36 MiB files and the
same eight-reader download limit. Both binaries completed all uploads and 32
verified downloads. Their 18,838 durable chunk/Xorb objects matched by identity,
length and SHA-256, totaling 2,416,976,080 bytes per binary. Peak server RSS was
133,216 KiB serially and 100,172 KiB concurrently. Together with the opposite
memory result for identical files, this demonstrates workload dependence;
it does not establish a general RSS reduction or a sustained-load ceiling.
These controls did not measure 64-client or multi-host operation.

The current-source stock-client process test also passed all six lifecycle
interruption points for a 512 MiB upload: intent creation, storing, object work,
stored, metadata committed and visible. It verified recovery after SIGKILL;
this local control does not qualify remote-provider failure semantics.
The corresponding PostgreSQL/MinIO stock-client test subsequently passed the
same six boundaries in 243.27 seconds. That configured test ran against the
current source; twelve other process-test cases were excluded by its filter.
Neither result substitutes for the complete distributed-integrity gate.

An October 26 direct-CAS HTTP comparison used stock hf_xet 1.7.0 against
Shardline `07bedb55` and the unmodified upstream `local_cas_server` from
[xet-core `629562cd`](https://github.com/huggingface/xet-core/tree/629562cd9fc37432317eb57811faf13a6935c601).
Both optimized executables used local disk and the same logical server CPU
on one host, with no container memory limit. The workload used identical
incompressible 512 MiB files and a 256 KiB tail edit. Each operation started
a fresh client process and cache. Two runs per server used reversed order;
all eight downloads passed independent SHA-256 verification. Server and OS
storage caches were warm. These calls bypassed the Hub control plane.

| Direct-CAS operation | Shardline seconds | Upstream local reference seconds |
| --- | ---: | ---: |
| Initial upload | 8.83–9.01 | 1.21–1.24 |
| Initial full download, including SHA-256 | 0.70–0.82 | 0.98–1.24 |
| Tail-edit upload from a cold client | 4.13–4.58 | 0.26–0.31 |
| Edited full download, including SHA-256 | 0.87–1.10 | 1.01–1.04 |

Immediate retained file lengths, including metadata, were 1,087,903,184 bytes
for Shardline after the first upload and 1,486,840,653 after the edit. The
upstream reference recorded 538,725,364 and 538,533,091 bytes respectively;
its metadata can compact between observations. These totals are not allocated
disk blocks or retention-expired GC results. Shardline still retains decoded
chunk copies for its released compatibility contract.

The measurements establish substantial remaining upload and retained-byte
gaps. They do not establish overall parity: upstream labels this server a
testing/development reference, and it does not provide equivalent Shardline
authorization, maintenance and distributed durability guarantees. It is also
not Hugging Face's production service. In the pinned reference source,
`xet_client/src/cas_client/simulation/local_client.rs` writes Xorbs through
`SafeFileCreator`; its `close()` implementation in
`xet_runtime/src/file_utils/safe_file_creator.rs` flushes the buffered writer
and renames the temporary file without a file or parent-directory `fsync`.
Shardline's local publication synchronizes both payload and directory names
before acknowledging them. This is a durability-contract difference, not a
measurement of how much of the upload gap it explains. These results do not
describe Hugging Face's production persistence implementation.
Two shared-host runs cannot establish
tail latency, production scaling, network-byte counts or hardware lifetime.
Do not compare these local-disk numbers directly with the PostgreSQL/MinIO
measurements below as if their storage topology were equivalent.

#### Bounded related-container deduplication

A subsequent candidate returned related verified Xorb descriptors from one
indexed file record, rather than only the container containing the sampled
chunk. Every member retains its repository authorization mask; unrelated
members cannot match the public dedup key. Expansion stops at 64 containers
or 32,768 total members, subject to configured limits; an already larger
primary retains its existing single-container behavior. PostgreSQL protects the
advertised set against remote-delete admission and omits unresolved optional
sources. Deployments without the additive database guard retain the existing
single-container fallback until owner migration installs it.

Repeating the direct-CAS control with the exact same corpus produced these
two-run ranges. All eight downloads passed SHA-256 verification.

| Direct-CAS operation | Related-container candidate seconds | Upstream local reference seconds |
| --- | ---: | ---: |
| Initial upload | 9.25–9.93 | 1.09–1.29 |
| Initial full download, including SHA-256 | 0.63–0.74 | 0.95–0.96 |
| Tail-edit upload from a cold client | 0.70–0.84 | 0.26–0.29 |
| Edited full download, including SHA-256 | 0.65–0.72 | 0.93–0.98 |

Candidate retained file lengths were 1,087,903,184 bytes after initial upload
and 1,088,532,774 after the edit: 629,590 added bytes, versus 398,937,469
in the earlier single-container fixture. Initial storage duplication and
initial-upload throughput remain open gaps. These results do not establish
upstream parity or statistical download superiority.

A repeat on executable `260ddaa7`, including the later PostgreSQL candidate
planning and paging changes, used the same corpus, reference, cold clients and
reversed order. All eight downloads again passed SHA-256 verification.

| Direct-CAS operation | Shardline `260ddaa7` seconds | Upstream local reference seconds |
| --- | ---: | ---: |
| Initial upload | 8.83–9.51 | 1.09–1.17 |
| Initial full download, including SHA-256 | 0.64–0.68 | 0.88–0.90 |
| Tail-edit upload from a cold client | 0.73–0.75 | 0.28–0.29 |
| Edited full download, including SHA-256 | 0.63–0.64 | 0.88–0.90 |

Shardline retained 1,087,903,184 bytes initially and 1,088,532,774 after the
edit, unchanged from the preceding candidate. This local-disk workload does
not exercise PostgreSQL, so it cannot measure the database lookup improvement.
It confirms that initial-upload and retained-byte gaps remain in the current
executable. The same reference durability and production-comparability limits
above apply; these two-run ranges do not establish general download superiority.

The October 27 repeat on runtime `84cc1a97` used the same upstream revision,
corpus, fresh clients and reversed order. All eight downloads passed SHA-256.

| Direct-CAS operation | Shardline `84cc1a97` seconds | Upstream local reference seconds |
| --- | ---: | ---: |
| Initial upload | 6.43–7.00 | 1.13–1.21 |
| Initial full download, including SHA-256 | 0.98–1.14 | 0.87–0.98 |
| Tail-edit upload from a cold client | 0.71–0.73 | 0.30 |
| Edited full download, including SHA-256 | 0.78–0.94 | 0.91–1.15 |

Initial upload server peak RSS was 49,300–50,108 KiB for Shardline and
233,508–242,128 KiB for the upstream reference in this fixture. This is server
RSS, separate from the stock client's memory. Retained lengths were unchanged:
Shardline 1,087,903,184 bytes initially and 1,088,532,774 after the edit;
upstream 538,725,364 and 538,533,091 bytes. Initial upload and storage parity
remain open; the latest download timings do not support a general advantage.
The reference's weaker local synchronization contract, shared-host limitations
and distinction from Hugging Face production still apply.

The October 27 repeat on `85e225ca` used matched release profiles for both
servers (optimization level 3, thin LTO, one code-generation unit, aborting
panics, stripped symbols and frame pointers). Stock hf_xet 1.7.0 used the same
512 MiB incompressible fixture and 256 KiB tail edit, with fresh client
processes/caches and upstream/Shardline/Shardline/upstream ordering. All eight
downloads passed SHA-256. A first run overlapped compilation and was excluded
from timing conclusions; the repeat observed no competing compilation or
qualification tests.

| Direct-CAS operation | Shardline `85e225ca` seconds | Upstream local reference seconds |
| --- | ---: | ---: |
| Initial upload | 5.94–7.79 | 1.15–1.36 |
| Initial full download, including SHA-256 | 0.64–0.77 | 0.84–1.06 |
| Tail-edit upload from a cold client | 0.68–0.74 | 0.27–0.29 |
| Edited full download, including SHA-256 | 0.66–0.72 | 0.83–0.92 |

Initial retained lengths were 1,087,992,784 bytes for Shardline and 538,731,316
for upstream; after the edit, 1,088,534,296 and 538,495,004 bytes respectively.
Initial-upload server peak RSS was 49,192–50,908 KiB versus
211,124–211,824 KiB. These are server measurements, separate from client
memory. Upload speed and retained-storage parity remain open. The two download
observations do not establish general superiority, production performance,
tail latency or scale-out efficiency. The same weaker reference persistence
contract and shared-host qualifications apply.

For those initial uploads, Linux server-process `write_bytes` increased by
1,656,995,840–1,722,712,064 bytes for Shardline and
537,808,896–537,890,816 bytes for upstream. This accounting includes temporary
and filesystem writes; it is not physical NVMe NAND wear or a backend-inclusive
cost estimate. Reducing persisted bytes alone would not establish that the
remaining ingestion I/O amplification has been removed.

#### Native uploads without decoded copies

Runtime `62795b73` removes decoded standalone-chunk writes from native Xet
ingestion. Both memory and file inputs retain the verified canonical container;
generic standalone chunk uploads retain their separate contract. Existing data
remains readable, but new independent native chunk reads require the upgraded
reader. See [the rollout boundary](COMPATIBILITY_STATUS.md#current-source-tree-contract).

The October 27 repeat used the same checksummed 512 MiB incompressible corpus,
256 KiB tail edit, stock hf_xet 1.7.0 / Hub 2.2.0, matched release profiles and
upstream/Shardline/Shardline/upstream ordering described above. Both servers
used the same one-logical-CPU affinity. No competing compilation or qualification
was observed during the timed sequence. All eight downloads passed SHA-256.
The frozen Shardline binary's SHA-256 was
`f16dcd4dd967ac1e5d7a826149f2d1bc68bd4ca2a4c2c71eb6101fbd1f74b508`.

| Direct-CAS operation | Shardline `62795b73` seconds | Upstream local reference seconds |
| --- | ---: | ---: |
| Initial upload | 2.40–2.75 | 1.17 |
| Initial full download, including SHA-256 | 0.64–0.66 | 0.91 |
| Tail-edit upload from a cold client | 0.71–0.74 | 0.27–0.31 |
| Edited full download, including SHA-256 | 0.68–0.70 | 0.87 |

Initial retained file lengths, including metadata, were 551,121,872 bytes for
Shardline and 538,731,316 bytes for upstream, a 2.30% difference. After the
edit they were 551,393,972 and 538,495,004 bytes, a 2.40% difference. This
removes the previous approximately twofold retained-byte amplification, but
does not establish exact total-storage parity. After the edit, both stores
contained the same ten Xorb identities. Their serialized Xorb files occupied
537,608,956 and 537,541,940 bytes respectively; serialized encodings were not
byte-identical. Logical downloads were independently verified. These are
initial/post-edit lengths, not post-retention economic or production-corpus results.

Initial-upload server peak RSS was 53,020–53,284 KiB for Shardline versus
211,868–212,084 KiB for upstream. Linux server-process `write_bytes` increased
by 559,476,736–563,277,824 bytes versus 537,792,512–537,841,664 bytes.
This accounting includes scratch and filesystem writes, not physical NAND wear.
The earlier `85e225ca` run above used the same corpus and method, but was a
separate campaign; its timings are historical observations rather than a new
paired before/after measurement.

Upload-speed parity remains open. Two observations per server do not prove
general download superiority, p95/p99, multi-node scaling or hosted Hugging Face
performance. The reference development CAS has weaker persistence and
synchronization semantics; this optimization retains Shardline's immutable
publication and validation checks. Shared-host limitations still apply.

A separate symbolized CPU profile of this path used the same 512 MiB fixture,
stock client and single logical server CPU. Sampling at 199 Hz captured 274
samples with no lost samples. SHA-256 file verification accounted for about
15% of sampled cycles; BLAKE3 verification appeared across several workers.
Kernel copying, networking and filesystem allocation also appeared among the
largest individual entries. These are sampled CPU costs, not wall-clock time
attribution, and the short capture cannot explain the complete upload gap.
Instrumented timings are excluded from the table. The profile provides no
justification for skipping member authentication, file identity verification
or durable publication to match the development CAS.

A later remote profile used the copy-free runtime with shard read buffering,
PostgreSQL/MinIO, the stock Hub 2.2.0 / hf_xet 1.7.0 client and a 512 MiB
incompressible file. Native counters confirmed nine Xorbs and one shard, with
no regular Hub body upload; the complete download passed SHA-256 verification.
Sampling at 99 Hz captured 1,211 samples with none lost. Among self-cycle
entries, BLAKE3's bulk AVX-512 routine accounted for about 22%, SHA-256's digest
routine 11%, and kernel file copying 11%. Application offsets were resolved
using independently verified identical executable-code bytes and ELF mappings
from a symbol-bearing build. These short, instrumented observations locate CPU
work; they do not measure wall-clock attribution or upload-speed parity.
A separate symbol-bearing repeat encountered 414 MinIO HTTP 507 storage-reserve
responses and was stopped. Its timings and CPU samples are excluded. Repeated
reads and scratch handling remain optimization targets; authentication and
durable publication remain required.

The subsequent ingress-checksum removal (`2e443f49`), together with footerless
preparation refactoring, was exercised against the preceding optimized binary
and the pinned upstream CAS on one identical 512 MiB corpus and 256 KiB tail
edit, twice per executable. All twelve full downloads passed SHA-256. The four
Shardline lanes retained identical Xorb keys, lengths and SHA-256 hashes,
totaling 537,597,299 payload bytes after the edit. Their total file lengths,
including metadata and journals, also matched: 550,890,136 bytes initially and
551,158,971 after the edit. Competing compilation was observed during this
campaign, so its timing results are excluded. This establishes fixture-specific
payload preservation, not a quantified upload-speed improvement.

The same optimized runtime also completed a separate stock Hub 2.2.0/hf_xet
1.7.0 upload and SHA-256-verified download of 512 MiB through PostgreSQL and
MinIO. Native ingestion recorded nine Xorbs, one shard and no regular Hub body
uploads. Upload traffic remained 169 S3 requests, and retained storage comprised
16 objects totaling 537,890,475 bytes, including 537,345,752 Xorb bytes. This
confirms that the ingress refactoring preserved the tested copy-free backend
costs. Competing compilation was active, so this run supplies no throughput
comparison or native-speed parity claim.

The stopped profile's SQLite files comprised a 5,439,488-byte database,
7,774,472-byte WAL and 32,768-byte shared-memory file. An isolated copy passed
SQLite integrity checks before and after a successful truncating checkpoint;
the resulting database occupied 5,509,120 bytes. Thus this snapshot includes
reusable journal space as well as retained metadata. This diagnostic does not
change the live-server measurements above, establish steady-state storage cost
or justify forcing a checkpoint on every upload. The largest database page
consumers were verified Xorb descriptors and their chunk membership indexes.

A bounded 64 KiB read buffer for shard source validation was then compared
against the copy-free runtime in baseline/candidate/candidate/baseline order,
using the same 512 MiB corpus, cold stock clients and release profiles. No
competing compiler or nextest qualification was observed. Initial-upload Linux
process read calls fell from 246,384–246,388 to 151,972–151,982; edited-upload
calls fell from 104,550 to 10,085. Retained bytes were identical and all eight
downloads passed SHA-256. Initial upload times overlapped (2.59–3.74 seconds
versus 2.94–3.42); edited uploads took 0.711–0.712 versus 0.667–0.699 seconds.
The result establishes fewer read syscalls, not a general throughput gain or
less physical storage I/O. The buffer lasts only for validation and is dropped
before later member reads; cancellation and content checks remain in place.

A separate preparation-read buffering prototype was removed. Its 512 MiB
baseline/candidate/candidate/baseline control cut initial-upload read calls from
151,960–151,978 to 57,534–57,540, with identical retained bytes and eight verified
downloads. However, candidate uploads took 3.12–4.68 seconds versus 2.48–2.76,
and peak RSS was 52,004–54,112 versus 41,052–41,780 KiB. A repeat again verified
all bytes but observed competing compilation, excluding its timings. The
prototype passed 375 adapter tests, yet fewer syscalls did not demonstrate a
speed or memory improvement. These observations do not isolate the cause of
the RSS difference or establish a general regression.

A separate 1 GiB diagnostic used deterministic incompressible blocks and a
256 KiB tail replacement, fresh stock clients, the same optimized binaries and
one logical server CPU. Both initial and edited downloads from each server
passed independent SHA-256 checks. Shardline's retained file lengths rose from
1,096,177,888 to 1,096,491,979 bytes after the cold-client edit, a 314,091-byte
increase including metadata. Its final 18 Xorbs occupied 1,074,991,059 bytes.
This fixture did not reproduce the hundreds-of-megabytes edit amplification
observed in the historical remote fixture below. It does not establish optimal
reuse for every corpus or reproduce that earlier fixture exactly.

The same diagnostic observed initial/edited upload times of 6.23/1.29 seconds
for Shardline and 3.71/0.69 seconds for upstream. Initial-upload server peak
RSS was 51,172 versus 329,588 KiB. These are single-run, shared-host local-CAS
observations without a contention qualification, not a speed-parity result or
an aggregate memory bound. Upstream's development CAS retains weaker durability
semantics. Input checksums, inventory and verified results were preserved before
removing the completed diagnostic's payload copies.

An additional October 27 experiment buffered footer serialization in 64 KiB
blocks. A 64 MiB instrumented baseline/candidate/candidate/baseline comparison
reduced staging writes from 3,333–3,341 to 167–171, while preserving
67,167,784 staging bytes, 11,597 synchronization calls and all eight verified
downloads. These traced timings were excluded from performance conclusions.

The separate uninstrumented 512 MiB comparison observed no competing compiler
activity. Baseline uploads took 11.69 and 15.78 seconds; the candidate took
15.70 and 12.47 seconds. Candidate peak server RSS was 57–61 MiB versus
48–49 MiB for the baseline. Retained bytes were identical and all eight
downloads passed SHA-256. Adapter tests and local/remote process-interruption
checks passed, but fewer syscalls did not demonstrate faster ingestion or less
disk writing. The prototype was removed. These shared-host observations do
not establish a regression, SSD lifetime savings or native Xet parity.

#### Local staged-upload duplicate read accounting

An October 27 Linux thread-I/O regression measured an 8 MiB temporary-file
upload on the same filesystem as the object store. Fresh publication read
8,388,710 bytes. An identical retry previously read 25,165,935 bytes: candidate
verification followed by reading both files again for comparison. Verifying
the existing object against the expected BLAKE3 digest and length instead
reduced the retry to 16,777,327 bytes, approximately 33% fewer process-accounted
read bytes. Fresh publication remains one complete read. Both paths retain
anchored publication and durability checks.

Reproduce on Linux:

```bash
cargo test --locked -p shardline-storage --lib \
  local_temporary_upload_reads_each_candidate_and_existing_object_once -- --nocapture
```

These `/proc/thread-self/io` counters include cached reads and small
measurement overhead. They do not measure physical device reads, writes,
NAND wear, native-client throughput or production latency. Hashing the existing
object replaces byte comparison; no end-to-end speedup is established here.

#### Bounded preparation buffering and current native comparison

A 64 KiB source buffer below the existing digest/checkpoint reader reduced
canonical preparation's 8 MiB/128-member fixture from 1,556 read syscalls to
137. Footerless preparation made 525 calls. Complete format/member/root and
final storage verification remain enabled. The adapter suite passed 380 tests
with one ignored; the real 512 MiB hf_xet client recovered at all six process
kill boundaries.

In a matched 512 MiB baseline/candidate/candidate/baseline run, upload read
calls fell from 150,617–150,624 to 56,856–56,860. Server CPU ticks fell from
120–123 to 114–115, but peak RSS increased from 51,456–52,208 to
53,564–55,244 KiB. Upload times overlapped widely: baseline 1.43–4.46 seconds,
candidate 3.32–3.48 seconds. All eight downloads passed SHA-256, retained bytes
were identical, and no competing compiler was observed. Fewer calls do not
establish a throughput improvement.

A separate upstream/candidate/candidate/upstream comparison used stock hf_xet
1.7.0, fresh caches, the same 512 MiB source/tail edit, and one server CPU:

| Metric | Buffered Shardline | Native upstream reference |
| --- | --- | --- |
| Initial upload | 175–177 MiB/s | 471–494 MiB/s |
| Server CPU ticks | 115–134 | 86–89 |
| Server peak RSS | 47,496–48,204 KiB | 211,364–211,688 KiB |
| Initial retained bytes | 550,890,136 | 538,716,820 |

All eight downloads verified; no competing compiler was observed. One candidate
tail-edit upload took 8.35 seconds, versus 0.94 seconds in its other run; stable
tail latency is unproven. Shared-host timings and different upstream durability
semantics limit this comparison. Upload parity remains open.

A separate write/sync trace observed 87 `fsync` calls totaling approximately
0.16 seconds across threads. Instrumented syscall durations are not additive
wall-time attribution and do not justify weakening durability. All payload
copies were inventoried and verified before removal; private traces remain
outside the repository.

#### Current October 27 native upload CPU diagnostic

Production source `850c1673` was profiled with a stock hf_xet 1.7.0 client,
the same 512 MiB incompressible corpus and 256 KiB tail edit, local filesystem
storage and one logical server CPU. Both files downloaded with independently
verified SHA-256 in each of two diagnostic runs. The optimized stripped binary's
SHA-256 was `fec904d8b0960ccb265499b6d395a88a9008172abcc628cc2b14075ca6159f01`.
A symbol-preserving rebuild had byte-identical `.text` sections, independently
compared with SHA-256 `c259c503663b68ac158027f8e9a2260b628e11b9344cb0d8eed49c3622637d31`.

The initial 199 Hz CPU profile contained only 182 samples. A second 999 Hz run
captured 1,141 samples with zero lost samples. Its self-cycle shares included
BLAKE3 bulk hashing at 25.18%, BLAKE3 compression at 2.16%, SHA-256 blocks at
19.64%, and kernel `_copy_to_iter` at 9.06%. Inclusive stacks attributed 33.34%
to upload preparation and 27.26% to shard registration's Xorb range loading and
validation. Inclusive shares contain child functions and must not be added to
self shares. Hashing is part of the integrity contract; these percentages are
not removable overhead or predicted speedups.

The profile identifies preparation and registration as targets for controlled
experiments that preserve authenticated members, final storage verification
and source-health checks. A flamegraph and raw sampled stacks were retained
outside the repository. This shared-host, instrumented diagnostic has no
upstream control and establishes neither upload parity nor a latency improvement.
Completed payload copies were checksummed and reverified before removal.

#### Intermediate October 27 upload comparison

The checksummed optimized `4af923c9` executable was compared with the preceding
`74406a92` executable and upstream xet-core
`629562cd9fc37432317eb57811faf13a6935c601`. Release settings and frame-pointer
flags match. Stock Hub 2.2.0/hf_xet 1.7.0 used one 512 MiB incompressible corpus
and a 256 KiB tail edit, fresh client processes/caches, local filesystem storage
and identical one-CPU server affinity. Order was baseline/candidate/upstream/
upstream/candidate/baseline. All twelve complete downloads passed independent
SHA-256 verification; the monitor observed no compiler during the campaign.

| Measurement | Shardline `4af923c9` | Upstream local CAS |
| --- | ---: | ---: |
| Initial upload | 3.63–4.82 s (106–141 MiB/s) | 1.05–1.06 s (481–489 MiB/s) |
| Cold-client tail-edit upload | 0.647–0.661 s | 0.268–0.276 s |
| Initial complete download, including client SHA-256 | 0.68–1.14 s | 0.88–1.26 s |
| Initial-upload server CPU | 1.21–1.29 s | 0.86–0.87 s |
| Initial-upload server peak RSS | 44,100–44,352 KiB | 211,392–212,068 KiB |
| Initial retained file lengths, including metadata/journals | 550,890,136 B | 538,716,820 B |

The preceding Shardline binary took 4.49–4.77 seconds for initial uploads;
the overlapping ranges and two observations per executable do not establish a
speed improvement. Shardline still trails upstream upload speed in this control.
Its initial retained total is approximately 2.26% larger. After the edit, both
Shardline executables retain identical totals of 551,158,971 bytes, including
537,597,299 bytes in ten Xorbs. Metadata and reusable journals remain included.
Process-accounted initial-upload writes were 558–559 MB versus approximately
538 MB upstream; these counters do not establish physical NAND wear.

This remains a shared-host observation with weaker durability in the upstream
development CAS, not hosted Hugging Face throughput, production scaling,
tail latency or a causal regression against older benchmark campaigns. Only
6.8 GiB of filesystem space remained when checked after the campaign; storage
pressure is another uncontrolled factor. Completed payload copies were
checksummed before reclamation, while results and binary/corpus identities
were retained. Server
RSS excludes client memory. The gap between server CPU and elapsed time is not
an attribution of that time to any particular storage or synchronization call.
The later memory-backed preparation change `e4429182` is not in this frozen
executable; these measurements must not be presented as final-head results.

#### Reusing serialized validation reads

An earlier control compared runtime `84cc1a97` with a candidate that derives
the serialized storage digest from bytes already read by native Xorb validation.
It hashes only a contiguous prefix, then reads any remaining suffix in order;
footer-first probes, backward seeks and overlapping reads cannot reorder or
duplicate digest bytes. A bounded 64 KiB buffer batches small validation reads
for BLAKE3. Native content/member validation, final immutable-write verification,
cancellation and durable publication remain in place.

The same 512 MiB corpus, stock hf_xet 1.7.0, one logical server CPU and local
disk were used in baseline/candidate/candidate/baseline order. All eight
downloads passed independent SHA-256 verification.

| Initial-upload metric | Runtime `84cc1a97` | Buffered read-reuse candidate |
| --- | ---: | ---: |
| Process-accounted bytes read (`rchar`) | 4,857,134,586–4,857,155,065 | 4,320,176,962–4,320,193,345 |
| Read system calls (`syscr`) | 658,515–658,519 | 592,968–592,971 |
| Server CPU seconds | 5.50–5.87 | 5.52–5.60 |
| Completed upload seconds | 7.05–7.35 | 6.70–6.78 |
| Upload server peak RSS, KiB | 49,736–50,680 | 48,916–51,320 |

This removes approximately 537 MB of process-accounted reads per initial
upload, about 11% in this fixture. Retained file lengths remained identical:
1,087,903,184 bytes initially and 1,088,532,774 after the edit. Measured CPU
and RSS ranges overlap. Two shared-host runs do not establish a general
throughput improvement or tail-latency bound. Warm-cache `rchar` is not physical
disk traffic; process-accounted writes did not demonstrate a reduction. This
control therefore does not establish lower S3 request charges, storage costs
or NVMe wear, and does not close the upstream upload/storage parity gaps.

An earlier unbuffered implementation removed the same read pass but increased
CPU and elapsed upload time. Batching small hash updates was necessary to avoid
that regression; fewer reads alone were not sufficient evidence of improvement.

#### Larger direct-CAS comparison

Runtime `d59c741d` and the same pinned upstream reference were also tested with
a 1,025 MiB incompressible file and a 256 KiB tail edit. Two separate
upstream/Shardline/Shardline/upstream sequences reused that corpus, with fresh
client processes and caches. All sixteen downloads passed independent SHA-256
verification. The one-CPU local-disk setup still bypassed the Hub control plane.

| Direct-CAS metric | Shardline `d59c741d` | Upstream local reference |
| --- | ---: | ---: |
| Initial upload seconds | 13.37–19.18 | 1.89–13.51 |
| Tail-edit upload seconds | 1.40–1.57 | 0.53–0.87 |
| Initial full download seconds, including SHA-256 | 1.26–1.36 | 1.73–3.83 |
| Edited full download seconds, including SHA-256 | 1.25–1.44 | 1.67–2.02 |
| Initial upload server CPU seconds | 11.20–11.64 | 1.66–5.77 |
| Initial upload server peak RSS, KiB | 65,208–68,360 | 279,232–352,664 |
| Initial retained file lengths, decimal GB | approximately 2.172 | approximately 1.077 |

The upstream initial-upload observations were 13.51, 1.89, 2.01 and 1.98
seconds; the first observation is retained rather than excluded. Shardline
observations were 19.18, 18.49, 13.37 and 14.34 seconds. The variability prevents
a robust single speed ratio. Shardline's lower download times in this fixture
do not establish general superiority, production throughput or tail latency.
Server RSS excludes the stock client's memory, and the retained totals include
metadata before retention-expired GC. Native decoded copies still account for
substantial additional storage. These controls extend local direct-CAS byte
correctness beyond 1 GiB; they do not qualify Hub-only, remote-storage,
multi-host or all supported-client large-file deployments. The upstream
durability and production-comparability qualifications above still apply.

A separate four-run PostgreSQL/MinIO comparison used baseline/candidate/
candidate/baseline order, stock Hub 2.2.0/hf_xet 1.7.0, one combined-role
server limited to one CPU/1 GiB, and 512 MiB incompressible files with a
256 KiB tail edit. Each upload and download used a fresh client cache.
All eight downloads passed SHA-256 verification, and API traces reconciled
with MinIO counters.

| Edited-upload metric | Single-container baseline | Related-container candidate |
| --- | ---: | ---: |
| Backend S3 requests | 3,384 | 61 |
| Native Xorb upload bytes | 210,709,611 | 310,157 |
| Added retained payload bytes | 211,391,666 | 623,418–623,420 |
| PostgreSQL calls, including nested calls | 3,879 | 311 |
| Statement WAL bytes | 2,903,168–2,903,169 | 87,394–87,471 |
| Client operation seconds | 2.75–2.76 | 1.29 |
| Shardline CPU seconds | 2.32–2.33 | 0.81 |
| Shardline process-accounted read bytes (`rchar`) | 2,393,132,250 | 539,824,192 |
| Shardline process-accounted physical write bytes (`write_bytes`) | 1,102,475,264 | 537,665,536 |

Initial uploads still made 8,538 backend requests and 9,402 PostgreSQL calls;
initial retained payload stayed approximately 1,074.75 MB. Edited-download
requests fell from 28 to 24. WAL is statement-attributed rather than complete
cluster WAL. Retained payload excludes metadata and is measured before GC;
it differs from the local reference's retained-file accounting. These are
shared-host fixture results, not a production cost-per-TB or scale-out claim.
Server cgroup lifetime memory peaks through the edit were 372–444 MB for
baseline and 327–339 MB for candidate, including charged cache; they are not
isolated application RSS or proof of an aggregate concurrency ceiling. Warm
cache physical read accounting was zero in both. Remaining verification and
staging writes still matter; lower process I/O does not establish device-level
write amplification, NAND endurance or a replacement interval.

### PostgreSQL and MinIO backend cost

#### Copy-free native ingestion

An October 27 comparison used frozen copy-retaining runtime `f59d2dff` and
the copy-free runtime with shard read buffering (`74406a92`). Both used the
same deterministic 512 MiB incompressible input, stock Hub 2.2.0/hf_xet 1.7.0,
fresh client homes and disposable PostgreSQL/MinIO. Each combined-role server
had four CPUs and a 1 GiB limit. Two successful runs per runtime completed
native upload, shard publication and an independently SHA-256-verified download;
MinIO traces reconciled with provider counters.

| Initial native upload | Copy-retaining | Copy-free |
| --- | ---: | ---: |
| Backend requests | 8,635 | 169 |
| Standalone chunk PUTs | 8,460 | 0 |
| Retained objects | 8,476 | 16 |
| Retained payload bytes | 1,074,761,387–1,074,761,389 | 537,890,475 |
| Trace bytes received by MinIO | 1,075,611,992–1,075,611,994 | 537,911,460 |
| PostgreSQL calls, top-level / nested | 1,029 / 8,572 | 1,029 / 8,572 |
| Top-level statement WAL | approximately 6.64 MB | approximately 6.64 MB |
| Server-process write bytes | approximately 1.075 GB | approximately 1.075 GB |
| Server-process peak RSS | 162,736–164,912 KiB | 163,640–212,264 KiB |

This fixture demonstrates 98.0% fewer S3 requests and approximately 50% less
retained payload, without a corresponding reduction in PostgreSQL work or
temporary disk writes. RSS ranges overlap but the copy-free maximum was higher;
there is no demonstrated memory saving. Uploads took 12.23–12.38 seconds versus
4.12–4.67 seconds. These are shared-host observations, not a native-CAS parity,
production latency or scale-out result. Process I/O is not physical NAND wear.
All readers must be upgraded before accepting copy-free native uploads; old
standalone-chunk readers cannot fully serve the new layout.

One additional copy-free attempt failed: MinIO returned 507 for 676 multipart
part attempts as host disk space became constrained, and the stock client
ultimately reported an error. It is excluded from successful performance
results. After reclaiming only completed benchmark payload copies, the repeat
passed. Failed-run diagnostics were retained. These retained-byte measurements
precede GC retention and are not annual cloud-bill projections.

#### Historical measurements with decoded copies

The following observations predate removal of the decoded-copy writer. Its
request-hint and repeated-member optimizations describe the old implementation,
not an additional write path retained by the copy-free runtime.

A separate October 26 run used executable `97df1303`, Hub 2.2.0/hf_xet
1.7.0 and the same runner with `--file-mib 1024`. One combined-role server
was limited to one CPU/1 GiB. Both fresh-client downloads passed SHA-256
verification, and backend traces reconciled with MinIO API counters.

| One-GiB operation | Client operation seconds | Backend requests |
| --- | ---: | ---: |
| Initial native upload | 10.32 | 17,037 |
| Initial cold-client download | 3.37 | 44 |
| 256-KiB tail edit, cold-client upload | 74.94 | 12,641 |
| Edited cold-client download | 4.43 | 52 |

This exposes a remaining large-file cost: the edit still sent 398,909,600
Xorb bytes and made 6,240 duplicate standalone-chunk PUT attempts plus 6,240
chunk GETs. Fifteen dedup shard hits establish reuse, not optimal reuse.
Initial retained payload was 2,149,499,884 bytes; the second version added
399,886,933 bytes. Compatibility chunk copies remain included. The server
cgroup lifetime peak was 708.1 MiB, including charged cache; this is not
application RSS or a concurrency ceiling. These are single-run observations
with warm backend caches, not production throughput or a before/after win.

Repeating that one-GiB fixture with the request-order hint window increased
from 512 to 32,768 keys reduced edited-upload backend requests from 12,641
to 6,401. Duplicate chunk PUTs fell from 6,240 to zero; all 6,240 verified
chunk GETs remained, alongside four new chunk PUTs. Initial-upload requests
remained 17,037, download requests remained 44/52, and retained chunk/Xorb
payloads were unchanged. Both downloads and trace reconciliation passed.
The hint stores bounded key digests, not payload bytes, and a hit still checks
remote content length and hash; stale hints retain conditional-create fallback.

The edited upload took 5.00 seconds in the repeat versus 74.94 in the control.
Other host activity was present, so this pair establishes the request change,
not a repeatable latency multiplier. Server cgroup lifetime peaks were 708.1
and 678.2 MiB respectively, including cache; their difference does not isolate
hint memory or establish an RSS reduction. Native chunk-copy storage and the
398.9 MB of edited client Xorb traffic remain separate optimization gaps.

The Linux client-memory sampler now reads the native client's own
`/proc/self/status` `VmHWM`. Earlier `getrusage` figures could inherit the
fixture generator's pre-exec memory peak and must not be used as isolated
client RSS measurements. A fresh one-GiB run with the corrected sampler again
passed both downloads and recorded 17,037/44/6,401/52 backend requests.
Client peaks were 777,144/476,040/486,464/958,784 KiB for initial upload,
initial download, edited upload and edited download respectively. These are
stock-client observations, separate from Shardline cgroup memory, and do not
establish a concurrent-client memory ceiling.

The first repeated-member optimization made consecutive identical members
within one uploaded Xorb share the first
immutable chunk write. Every member is still decoded and checked against its
native hash, offsets, length and storage digest; success waits for persistence.
The reuse state holds one identity pair and ends with the upload. A controlled
HTTP-provider fixture with 128 identical 4 KiB members measured 128 requests
before this change and one afterward. Mutation, existing-object conflict and
fresh-call retry controls pass. SQLite/filesystem and PostgreSQL/MinIO drills
also read repeated-member content with unchanged v1.12.1 after GC and rebuild.
This is a specific repeated-member saving, not a stock-client throughput result
or a reduction in unique-data storage copies.

A PostgreSQL/MinIO follow-up uploaded that same 128-member Xorb through the
native HTTP endpoint, then retried it unchanged. Initial-upload requests fell
from 133 to six; retry requests fell from 129 to two. Each phase avoided 127
standalone-chunk GETs, saving 508 KiB of backend response bytes. Both versions
retained two objects totaling 535,672 bytes, and independent reads verified the
stored chunk and complete Xorb exactly. Traces reconciled with MinIO's API
counters. This single local comparison covers Xorb upload and retry before
shard publication, using a frozen pre-change binary and the updated debug
binary. It establishes request counts, not comparable CPU, memory or latency.
Stock clients may deduplicate repetitions before constructing an Xorb; these
figures must not be applied to all native uploads or annual storage bills.

A subsequent change also shares nonconsecutive repetitions within an upload,
retaining at most 128 identity triples (native hash, storage digest and length)
and no decoded payloads. Every occurrence is still decoded and authenticated;
all required writes must complete before success. Once the set fills, other
identities use the normal storage path, with consecutive repetition sharing
retained. The set is discarded after each upload, so retries verify storage
again. No persisted format, chunk-copy requirement or durability rule changes.

For 128 alternating A/B members of 4 KiB each, a real PostgreSQL/MinIO HTTP
comparison reduced initial-upload requests from 133 to seven and unchanged
retry requests from 129 to three. Each phase avoided 126 standalone-chunk GETs
and 504 KiB of backend response bytes. Both versions retained the same three
objects totaling 539,768 bytes. Independent backend reads verified both chunk
copies and the complete Xorb. This compares a frozen optimized previous binary
with the updated debug binary: it establishes request counts, not a latency,
CPU or memory improvement. Unique-data uploads do not receive this saving.
Tests cover the identity-set limit, mutation of a repeated occurrence, failed
and cancelled persistence, and retry after six actual process-kill boundaries.
The PostgreSQL/MinIO crash drill also covers 256 alternating 128 KiB members:
two replacement replicas retry equivalent encodings after each boundary,
corrupted retries are rejected, and both legacy decoded chunk copies remain
byte-for-byte intact. These recovery checks establish neither throughput parity
nor removal of the duplicate-storage requirement.

Run the stock Hub/Xet client against disposable PostgreSQL and MinIO:

```bash
python3 scripts/shardline/validate_native_cost.py \
  /absolute/path/to/shardline /absolute/path/to/client-env/bin/python \
  /private/path/outside-checkout/native-cost --file-mib 36
```

The runner needs Docker, `mc`, boto3 in its own Python environment, and
`huggingface_hub` plus `hf_xet` in the client environment. It creates one
CPU-limited combined-role Hub server with private backend storage. Each upload
and download uses a fresh client process/cache. Both downloaded files must
match their SHA-256, and upload counters must establish actual native Xorb
ingestion and deduplication. Missing prerequisites or failed verification fail
the run. Backend traces are reconciled against MinIO's independent API counters.
Tokens, signed URLs and raw client diagnostics are excluded from results.

On October 26, 2026, three independent runs used Hub 2.3.0/hf_xet 1.7.0,
one combined-role replica limited to one CPU/1 GiB, and a deterministic
incompressible 36 MiB file followed by a 256 KiB tail edit. The executable
SHA-256 was
`eeab4aff879300ea6be594348e22e67e9e6a79d8c569b9d911bdb705139a767c`.
This is a resource-cost observation for that frozen candidate, not a comparison
against released v1.12.1 or a final-head qualification.

| Operation | Backend attempts (each run) | Median backend response bytes | Query calls (each run) | Median statement WAL bytes |
| --- | ---: | ---: | ---: | ---: |
| Initial native upload | 633 | 37,783,560 | 864 | 480,824 |
| Initial cold download | 6 | 37,781,414 | 39 | 0 |
| Edited version, cold upload client | 38 | 38,126,666 | 269 | 55,601 |
| Edited version, cold download client | 8 | 38,125,013 | 42 | 0 |

The edited upload sent 343,237 Xorb bytes to Shardline versus 37,753,312 for
the initial upload: about 99.1% fewer client Xorb bytes. Backend attempts fell
by about 94.0% between these two operations. These compare unique versus
overlapping content in this fixture, not before/after software performance.
The initial upload made 572 standalone chunk PUTs; the edited version made
five. Initial median retained payload was 75,567,954 bytes, about 2.002 times
the logical file size, including compatibility chunk copies. The edited
version added about 689 KB of retained payload.

The remaining cost is material: verifying the edited publication still read
about 38.1 MB from the backend, despite receiving only 343 KB of new Xorb data
from the client. Backend response bytes include protocol overhead and error
bodies; they are not a cloud billing quantity. Removing compatibility copies
or source validation requires separate integrity and released-reader proofs.
This run does not justify bypassing either check.

The fixture is sequential on one shared host with warm server/backend caches;
it does not measure tail latency or multi-host scale-out. Resource results
separate client CPU/RSS from server/backend cgroup observations. Statement WAL
is not device writes or NVMe wear. Inventories are immediate, with no claim of
retention-expired GC savings, byte-hours, cloud prices or all-in cost per TB.

Resource samples also report phase deltas from cgroup v2 `io.stat`, separately
for each block device. Compare `rbytes`, `wbytes`, `rios` and `wios` on the same
device across equivalent runs; do not sum stacked device entries. Missing or
reset counters invalidate the measurement. These are kernel-accounted block
operations during the observation window, so delayed writeback can cross phase
boundaries. They exclude device-internal write amplification and do not measure
NAND wear or predict NVMe lifetime.

Add `--slow-readers 32` for an explicit plain-HTTP pressure check. It starts
32 simultaneous readers with 32 KiB client buffers and a delay between reads,
then 32 readers that abandon their responses after the first buffer. A complete
plain-HTTP read and a cold stock-Xet download must succeed afterward. Every
completed body is length/SHA-256 verified, redirects are confined to the same
Shardline origin, and server process peak RSS must remain below 384 MiB during
the two bursts. Abandoned responses contribute backend cost but no successful
logical bytes, so their results omit requests-per-GB normalization.

The October 26 check on source `8f1b5d36`, using the same client versions and
36 MiB workload above, passed with the combined Hub replica limited to one
CPU/1 GiB and PostgreSQL/MinIO storage. The executable SHA-256 was
`6c08095cbd443a8c586cfa8a7db286bdc6775aa07f8c19e46056fe5135f5dc16`.
All 32 slow readers completed verified downloads; all 32 abandonment clients
stopped before completing the file. Observed server peak RSS was about 131 MiB
after the complete-read burst and 152 MiB after the abandonment burst and
following plain read. Backend attempts were 256 and 224 respectively, and the
trace reconciled against MinIO counters. Both subsequent download checks passed.

Abandonment still caused approximately 1.209 GB of backend response transfer
in this burst. Cancellation releases response resources, but cannot reclaim
verification reads already performed before the first client buffer. This is
one shared-host pressure qualification, not sustained-load or multi-host
performance evidence, and not a 32-reader/1 GiB-file qualification.

### Rejected serialized-digest fusion experiment

A prototype computed the normalized upload's serialized BLAKE3 digest during
existing full validation instead of rereading the complete staging file.
Four reversed-order 512 MiB PostgreSQL/MinIO campaigns passed exact downloads
and trace reconciliation. Application reads fell from 4.836 GB to 4.299 GB,
and read syscalls from 653,205 to approximately 587,665. Backend requests
remained 8,538; physical read accounting was zero in both warm-cache cases.

The prototype used 4.299/4.314 server CPU seconds versus 4.238/4.176 for the
control. Upload times were 6.150/5.452 seconds versus 5.340/5.491. These two
pairs do not establish a speedup or hardware-wear saving. The prototype was
removed rather than retaining extra machinery for an unproven overall benefit.
The existing complete validation and serialized identity checks remain.

### Adjacent native download sources

Native plain-HTTP downloads now retain one response-local Xorb source across
adjacent terms. Every term still validates the complete source and rechecks
selected members. Changing sources releases the old spool before fetching the
next one. A real MinIO regression with source order `A,A,B,A` reduces GETs from
four to three; it also checks eviction, fresh-response corruption and cancellation.
A separate test corrupts a retained local inode between terms and requires
rejection before the next member is sent.

Two alternating before/after pairs compared `78fb1fe1` with `9d6f6092`, using
stock Hub 2.2.0 / hf_xet 1.7.0, 512 MiB incompressible content, a 256 KiB tail
edit, four CPU cores and a 1 GiB server limit. Each run verified unique and
overlapping native downloads, four complete slow plain-HTTP downloads, four
abandoned responses and subsequent complete plain/native downloads. MinIO
traces reconciled against provider request counters in all four runs.

| Four complete 512 MiB plain-HTTP downloads | Before, two runs | After, two runs |
| --- | ---: | ---: |
| Backend requests | 84 | 84 |
| Backend response bytes | 3.566 GB | 3.566 GB |
| Server CPU | 6.14–6.66 s | 6.08–6.20 s |
| Server process peak RSS | 134.5–172.9 MiB | 105.8–156.7 MiB |
| Kernel-accounted writes on the same host device | 1.883–1.915 GB | 2.000–2.169 GB |

This generated workload does not exercise adjacent repeated terms, so the
change saves no backend requests or bytes here. Memory ranges overlap; the
write observations are higher afterward and affected by delayed writeback.
These runs establish neither lower disk writes nor longer SSD lifetime.
Slow-reader timings are client-paced, not an upstream-Xet throughput comparison.
The targeted request reduction must not be generalized to all native workloads.

### Selected-member decoding after full validation

A DWARF profile of four plain-HTTP native downloads attributed about 30% of
inclusive samples to full source validation and 23% to the subsequent decoding
pass. That second pass decoded unrequested members too. Reconstruction now
seeks directly to selected members after validating the complete container,
and rehashes every returned member. It retains the same source-health checks,
container spool limit, cancellation and file SHA-256 verification.

Two alternating pairs compared `9d6f6092` with this decoder using the same
512 MiB native fixture, four CPU cores and four unpaced complete HTTP readers.
Use `--slow-readers 4 --reader-delay-ms 0` to remove the default 1 ms delay
after each 32 KiB client read. All unique/overlapping uploads, complete and
cancelled downloads, subsequent reads and MinIO trace reconciliations passed.

For the logical-I/O columns below, sample `/proc/<server-pid>/io` immediately
before and after the four-reader phase and subtract `rchar`, `syscr` and
`write_bytes` independently. Read the host process counters with appropriate
permissions, rather than summing container and host counters. `rchar` counts
logical reads, including page-cache hits; it is not physical device traffic.
These extra process-counter samples were collected alongside the harness;
they are not fields in its default result JSON.

| Four complete plain-HTTP downloads | Before | Selected-member decoder |
| --- | ---: | ---: |
| Logical process file-read bytes | 7.130 GB | 5.714 GB |
| Read syscalls | 1,195,736 | 991,532 |
| Backend requests | 84 | 84 |
| Backend response bytes | 3.566 GB | 3.566 GB |
| Server CPU, two runs | 6.55–6.85 s | 6.40–6.47 s |
| Complete-response wall time, two runs | 1.87–2.86 s | 1.97–2.79 s |

Logical reads fall about 20% and read syscalls about 17%, without additional
backend calls. Timing reverses across pairs, so these measurements establish
less internal work, not a repeatable throughput gain. Accounted process writes
remain about 3.57 GB in both versions; no SSD-wear saving is established.
Process peak RSS stays below 168 MiB in these runs but includes the preceding
uploads and does not isolate this decoder's memory use. This change concerns
Shardline's native-term reconstruction for plain HTTP reads, not a measured
speedup of stock `hf_xet` CAS transfers or parity with upstream Xet.

### Native transfer metadata requests

The native serialized-member HTTP contract uses real MinIO with both local and
PostgreSQL metadata. An authorized explicit member range previously used one
HEAD and one GET. It now uses one GET and zero HEAD requests when authoritative
file metadata already covers the requested offsets. The complete GET is still
validated before response bytes are exposed; the response length comes from
that verified source, and published member offsets must match its layout.

The contract also replaces a shared Xorb with a different valid compression
encoding under the same native content hash. The old member grant is rejected
rather than widening access to the other repository's bytes. Corruption outside
the requested member also fails verification. Suffix and open-ended requests,
incomplete coverage and standalone HEAD requests retain metadata discovery.
This removes one backend request for the qualified path; it does not reduce
container bytes fetched or establish a throughput, SSD-wear or upstream-Xet
parity improvement.

A stock Hub 2.2.0/hf_xet 1.7.0 check uploaded and downloaded the same 64 MiB
incompressible file through real PostgreSQL/MinIO, with fresh clients and owned
deployments in before/after/after/before order. All four downloads passed
independent SHA-256 verification and their traces reconciled with MinIO API
counters. For the member-read change alone, backend requests fell from eight to seven in both
pairs: one Xorb GET remains, its HEAD disappears, and the three other
HEAD/GET pairs remain. Both versions retained 1,066 objects totaling
134,346,551–134,346,555 payload bytes; the few-byte variation is metadata,
with identical chunk, Xorb and shard lengths. These debug-binary controls do not
establish a production timing or memory improvement.

The following Hub archive change reuses the existing bounded single-GET reader
for Git identity and pack reads. It preserves size limits, response-length
checks, pack parsing and commit-identity verification. Two further stock-client
runs of the same fixture each used four GETs and zero HEADs for the complete
download: three identity reads and one Xorb read. Both downloads passed SHA-256
and reconciled MinIO request counters. This halves the original eight requests
for this workflow, with unchanged chunk, Xorb and shard lengths and about
67.17 MB of backend response data. It does not remove full-Xorb verification,
scratch writes or decoded legacy copies, and is not evidence of upstream upload
or storage parity.

### Remote registration without scratch copies

An October 27, 2026 shared-host comparison used release binaries, stock
Hub 2.2.0/hf_xet 1.7.0 and fresh PostgreSQL/MinIO deployments in
before/after/after/before order. Each uploaded a 36 MiB incompressible file,
then a version with a 256 KiB tail edit. All eight cold downloads verified
SHA-256. The candidate binary's SHA-256 starts with `8b18fcfb2c2d`;
the earlier candidate's starts with `30f01a074112`.

| Measurement | Earlier candidate | Streaming registration |
| --- | ---: | ---: |
| Unique upload: S3 requests | 48 | 48 |
| Edited upload: S3 requests | 27 | 27 |
| Unique upload: server read syscall bytes | 37,808,473 | 1 |
| Unique upload: server write syscall bytes | 75,640,006–75,640,972 | 37,857,770–37,857,938 |
| Unique upload: process-accounted storage write bytes | 37,781,504 | 0 |
| Edited upload: process-accounted storage write bytes | 38,125,568 | 0 |
| Cold full download: process-accounted storage write bytes | 37,781,504 | 37,781,504 |

The upload path no longer writes and rereads a complete registration source.
The full-download source copy remains. Xorb and shard object counts and lengths
are identical; small differences in other metadata bytes are not payload savings.
SQL statement WAL also matches within one byte: 480,815–480,816 bytes for the
unique upload and 55,484–55,485 for the edit.

Server counters come from `/proc/PID/io`, separately from the stock client and
backend containers. Read/write syscall bytes include operations beyond files;
process-accounted storage writes are not measured NAND writes. Cgroup block-I/O
observations do not establish the same physical-write reduction. These results
therefore demonstrate fewer internal copies, not longer SSD lifetime or lower
S3 request charges. Revisited registration terms can still add range GETs.

A separate six-lane 512 MiB comparison verified all twelve downloads, but its
monitor caught unrelated compiler activity. Its throughput timings are excluded;
this change does not yet establish faster uploads or native Xet speed parity.

### Remaining local native-upload costs

An October 27 diagnostic profiled a 512 MiB upload with the same stock client
against Shardline and the pinned upstream local test CAS. The symbol-enabled
Shardline executable had an identical machine-code section to the release
candidate above. All original and edited downloads verified SHA-256. Profiling
and syscall tracing introduce overhead; these runs are attribution evidence,
not new qualified throughput measurements or a production-service comparison.

| Synchronization during the initial upload | Shardline | Upstream local test CAS |
| --- | ---: | ---: |
| Calls | 234 `fsync` | 1 `fdatasync` |
| Summed thread time | 2.030 s | 0.018 s |

Within Shardline, eight Xorb temporary-file syncs accounted for approximately
1.078 seconds and 53 SQLite WAL syncs for 0.922 seconds. Seventy syncs of
ancestors above the data root accounted for only 0.006 seconds. Thread times
can overlap and must not be added to infer elapsed upload time or predicted
savings. The upstream test CAS flushes and renames object files without the
equivalent file/directory synchronization; it is not the hosted Hugging Face
service and does not establish that service's durability contract.

The separate CPU profile attributed approximately 29% of sampled cycles
inclusively to shard record construction and referenced-Xorb validation.
BLAKE3 and SHA-256 together accounted for approximately 40% of self cycles.
Inclusive stacks overlap; their percentages cannot be summed. This identifies
registration verification and durable publication as remaining costs, without
justifying removal of full-file SHA-256 or durable object acknowledgement.

At the time of this profile, the shared CAS coordinator persisted each upload lifecycle transition
separately, including `Stored`, `MetadataCommitted` and `Visible` after object
work returns. Combining applicable final transitions while retaining their
evidence was an optimization candidate, not qualified by this
measurement. Changes must preserve interrupted-upload recovery, concurrent
duplicate attempts, historical evidence and callers with distinct metadata
publication boundaries.

A subsequent SQLite change removes a separate connection and blocking-task hop
from each explicit upload-state transition: reading the current row, verifying
its evidence and updating it now share one immediate transaction. It retains
every lifecycle commit, `synchronous=FULL`, and the existing evidence format.
This reduces repeated connection setup; it does not reduce the sync count above.
An alternating six-lane release comparison then completed with no observed
compiler overlap and all twelve downloads verified. The previous binary was
`8b18fcfb2c2d`; the new binary was `575f98bc9adf`. Each server used the same one
logical CPU and each operation used a fresh stock-client cache.

| 512 MiB initial upload | Previous Shardline | One-connection transition | Upstream local test CAS |
| --- | ---: | ---: | ---: |
| Completed upload seconds, two observations | 2.004 / 2.911 | 2.791 / 3.949 | 1.063 / 1.046 |
| Server CPU ticks, two observations | 115 / 115 | 116 / 116 | 87 / 85 |
| Retained file bytes | 550,890,136 | 550,890,136 | 538,716,820 |

These observations do not demonstrate a speed improvement. New-file elapsed
times vary substantially despite nearly identical Shardline CPU time; the
connection change does not address durable payload syncs or reduce lifecycle
commit count. Edited-file uploads took 0.645–0.671 seconds previously and
0.645–0.666 seconds after the change, with unchanged retained bytes of
551,158,971. Those overlapping ranges also do not establish a speed gain.
The upstream edited-file control took 0.268–0.272 seconds and has different
durability, identity-verification and retention behavior. These are shared-host
local-adapter observations, not production throughput or equivalent-guarantee
parity. Cold client caches do not imply cold filesystem caches.

A later implementation combines `Stored`, `MetadataCommitted` and `Visible`
in one SQLite/PostgreSQL transaction after the coordinator's object and domain
metadata work succeeds. Every ordered evidence event is retained, with the same
encoding and normal durability settings. Older/custom adapters retain a default
sequential implementation, and completion tolerates a concurrent older writer
advancing an intermediate state. Measurements above predate this later change.

A release comparison of `575f98bc9adf` against the batched candidate
`2040f5afcd57` verified all twelve downloads with no observed compiler overlap.
The unchanged 512 MiB corpus, fresh client caches, one server CPU and alternating
six-lane order match the preceding test.

| Measurement | Before batching | Batched completion |
| --- | ---: | ---: |
| Initial upload seconds, two observations | 1.350 / 1.374 | 1.338 / 1.323 |
| Initial upload server CPU ticks | 117 / 118 | 115 / 114 |
| Edited upload seconds | 0.666 / 0.626 | 0.657 / 0.627 |
| Initial upload sync calls, separate traced diagnostic | 234 | 194 |
| SQLite WAL sync calls, traced diagnostic | 53 | 33 |

This shows fewer synchronization calls and a small new-file improvement in this
shared-host run; two observations do not establish a general throughput gain.
Edited timings overlap. The upstream local test CAS took 1.034 / 1.040 seconds
for the initial upload, so native parity remains unproven. Its guarantees still
differ as described above. Earlier slower Shardline observations demonstrate
that elapsed results vary with the storage/host window; they must not be used
to attribute the entire cross-run difference to batching.

The final Xorb and shard inventories have identical object counts, lengths and
SHA-256 digests before and after batching. Retained SQLite WAL was 593,280 bytes
smaller after both uploads; payload storage was unchanged. This is not a measured
NAND-write reduction, SSD-lifetime estimate or S3-charge reduction. Tracing adds
overhead, and summed synchronization duration did not improve in that diagnostic;
sync-count reduction alone is not a latency measurement.

An additional current-source CPU diagnostic used a symbol-enabled release
build (`cad2fd791395`) and the same stock client and 512 MiB corpus. All four
original/edited downloads across Shardline and the upstream control verified
SHA-256. Registration and referenced-container validation accounted for about
29% of inclusive sampled cycles; local `put_if_absent` accounted for about 22%.
SHA-256 accounted for 19.76% of self cycles and the principal BLAKE3 routine
for 23.76%. Inclusive percentages overlap with hashing and must not be summed.
These identify verification and persistence as continuing CPU costs, rather
than proving a single function explains the elapsed-time gap.

This symbol-enabled executable did not have an identical machine-code section
to the frozen throughput candidate. Its profile is therefore a separate
current-source diagnostic, not exact attribution of the earlier measured
binary. Profiling timings are excluded from throughput claims; CPU samples
also do not measure time waiting for durable storage synchronization.

Source inspection of the pinned upstream simulation's `upload_shard` confirms
it parses and reserializes shard metadata, stores it, and registers its indexes;
that method does not reconstruct the referenced payload to verify the complete
file's SHA-256. Shardline does. In the additional diagnostic, initial-upload
server CPU was 111 ticks for Shardline versus 88 for that reference; the edited
upload used 35 versus zero observed ticks. SHA-256's sampled cost is consistent
with a substantial part of this CPU difference, but does not prove a complete
wall-time decomposition. The reference remains useful for protocol overhead
comparison, not equivalent-guarantee production speed certification.

A separate local mechanism probe compared hashing a 32 MiB buffer before one
write with hashing 1 MiB pieces while writing, followed by file synchronization
in both cases. Three alternating 12-pair runs using BLAKE3 1.8.4 had median
times of 18.24/17.27, 18.37/17.01 and 18.20/17.97 milliseconds respectively.
Every persisted buffer matched the source. This excludes Shardline's anchored
publication, directory synchronization and concurrent workloads; it does not
justify a production upload-speed claim or weakening the final storage check.
No production write-path change was made on this evidence alone.

### Verified SHA-256 prefix reuse

A bounded process-local cache reuses genuine SHA-256 states from previously
verified file prefixes. Keys bind repository scope and ordered Xorb roots,
member ranges and lengths. A cache hit still authenticates the source members
and checks the final file identity. Failed verification does not publish states.
The cache holds at most 1,024 states, with at most 16 pending states per file;
it stores no payload buffers and introduces no persisted format changes.
Restart, eviction or another replica simply requires normal hashing again.

Two alternating six-lane comparisons used stock Hub 2.2.0/hf_xet 1.7.0, the
same 512 MiB corpus and 256 KiB tail edit, fresh client caches and one server
CPU. All 24 complete downloads verified SHA-256; no compiler overlap was
observed. The baseline executable starts with `652c4319016b`, the candidate
with `ec7559d08a25`. Four observations per implementation gave:

| Measurement | Before reuse | Prefix reuse |
| --- | ---: | ---: |
| Initial upload seconds | 1.299–1.345 | 1.294–1.326 |
| Edited upload seconds | 0.620–0.673 | 0.420–0.447 |
| Edited upload server CPU ticks | 35–36 | 16 |
| Initial-upload peak server RSS, KiB | 165,468–166,560 | 170,860–175,000 |
| Retained bytes after both uploads | 550,565,691 | 550,565,691 |

Median edited-upload elapsed time fell approximately 31%; initial timings
overlap. Read syscall bytes remain approximately 543 MB for the edited upload:
source authentication still runs, so this is a CPU improvement, not reduced
backend I/O. Peak RSS was 4–9 MiB higher in these observations; the measurements
do not isolate its cause or establish concurrent-memory behavior. Do not infer
unchanged process memory merely from the small bounded cache.

The upstream local test CAS took 1.017–1.024 seconds initially and
0.256–0.308 seconds for edits. Shardline remains slower. This comparison retains
the different durability and file-verification guarantees described above; it
does not demonstrate production-service parity, multi-replica cache benefits,
or improvements across every frontend. A process restart cannot depend on this
disposable cache for correctness.

A separate pressure run exercised 16 simultaneous distinct 128 MiB files and
their tail-edited versions, using four server CPU quota and a hard 1 GiB memory
limit with swap disabled. Two baseline and two candidate lanes completed all
128 uploads and 128 cold, SHA-256-verified downloads without OOM. Upload peak
RSS was 180,552–182,208 KiB before reuse and 183,352–184,188 KiB with reuse.
The edited-phase high-water mark also includes the preceding verified original
downloads. These are observed bounds for this workload, not arbitrary-concurrency
guarantees. Unrelated compilation overlapped the run, so all pressure-run timing
results are excluded. Fixture cleanup required a permission repair after the
first verified lane; its successful result was retained before continuing.

The paired-run inventories also separate remaining storage costs after the
original and edited files. Both implementations retained ten Xorb identities:

| Retained file bytes | Shardline | Upstream local test CAS |
| --- | ---: | ---: |
| Serialized Xorbs, excluding upstream tag sidecars | 537,597,299 | 537,531,499 |
| Shard objects | 528,560 | 396,604 |
| Main metadata database | 5,332,992 | 548,864 |
| SQLite WAL and shared-memory files | 7,106,840 | Not applicable |
| Xorb tag sidecars | Not applicable | 300 |
| Total | 550,565,691 | 538,477,267 |

The 12,088,424-byte total difference is mostly database/WAL footprint. The
Xorb difference is 65,800 bytes, approximately 0.012% of the reference Xorb
bytes, rather than another decoded payload copy. This is one small workload;
it does not prove storage parity across corpora. WAL allocation, checkpointing
and database page reuse differ from live logical metadata size, so this total
must not be extrapolated linearly into storage cost per TB or treated as
post-retention/GC steady-state usage.

### Overlapping native upload verification

Native shard registration can overlap member authentication with whole-file
SHA-256 when an additional slot is immediately available from the existing
blocking-work admission limit. It never waits for that second slot: one-CPU
and saturated requests retain sequential verification. Sources below 8 MiB
remain sequential. The helper uses two queued 64 KiB blocks and is joined
before its admission token is released, including cancellation and failure.
Final file identity and current-source authentication checks remain required.

An alternating six-lane stock Hub 2.2.0/hf_xet 1.7.0 comparison used the same
512 MiB corpus and tail edit, two server CPUs, fresh client caches and binaries
`ec7559d08a25` (before) and `115109a48c52` (after). Initial uploads took
1.127–1.156 seconds before and 1.047–1.067 seconds after: approximately 7.4%
less median elapsed time. Total server CPU increased from 115–116 to 120–122
ticks. Edited-upload timings overlapped, 0.430–0.437 versus 0.427–0.440 seconds.
This is an elapsed-time gain from parallel work, not reduced CPU cost.

A separate one-CPU control retained the sequential path: initial times
overlapped at 1.283–1.322 versus 1.301–1.320 seconds. All 24 full downloads
across these comparisons verified SHA-256, with no compiler overlap observed.
Adapter verification tests, cancellation/retry, admission-release tests and
strict workspace linting also passed; these do not constitute full release
qualification or a measurement of saturated cluster throughput.

The upstream local test CAS still took 0.815–0.830 seconds initially in the
two-CPU comparison. Its durability and file-identity verification differ as
described above. Native speed parity remains unproven, and this result must
not be advertised as an improvement across all frontends.

Current-source recovery qualification also exercised stock hf_xet 1.7.0 with
512 MiB files: all six named durable crash points passed for Xorb storage and
shard registration, on local storage and PostgreSQL/MinIO replica takeover
(four targeted tests, 24 scenarios). A separate mixed 1.7.0/1.5.2 upload-retry
test passed its six crash points. Successful retries downloaded and verified
the complete file. A post-publication registration can remain explicitly
unresolved when the stock retry does not resend its original request; this
does not establish that the original request completed. These drills exercise
durable publication boundaries, not SIGKILL inside the SHA worker or complete
release qualification. Worker cancellation and final identity have separate
adapter tests.

### Native upload request-phase attribution

A streaming-proxy diagnostic traced a stock 512 MiB upload and tail edit
against the retained candidate `115109a48c52` and pinned upstream local test
CAS. Both original and edited downloads verified SHA-256 on both servers.
The proxy adds copying and connection overhead: these observations locate
phases and are not qualified throughput or transfer-parity measurements.

| Initial-upload phase | Shardline | Upstream local test CAS |
| --- | ---: | ---: |
| First Xorb request to last completed Xorb response | 579 ms | 624 ms |
| Complete `/v2/shards` request and response | 264 ms | 2 ms |

Shardline returned registration response headers in about 0.5 ms, but the
response body completed only after verification. Header latency would hide
the expensive phase. Edited-file registration took 127 ms versus 1 ms.
The Xorb window includes concurrent client work and must not be calculated
by summing individual request durations.

This diagnostic places the remaining delay in final registration, consistent
with the CPU profile and source: Shardline authenticates current source members
and verifies the complete file SHA-256; the pinned simulation CAS registers
shard metadata without that whole-file verification. Initial file ordering
arrives in the final shard, so hashing HTTP arrival order is not an equivalent
file-identity check. Future registration optimizations must preserve current
source authentication and final SHA-256, including on cold caches and replicas.

### Adjacent registration terms

Cached, adjacent terms from the same Xorb can share one authenticated range
read. Individual term lengths, member hashes, logical order and final file
SHA-256 remain verified. Gaps, overlap and backwards jumps remain separate.
An adapter S3 fixture reduces three reads to two; an actual MinIO test verifies
equivalent whole and 128-term layouts with distinct 64 KiB members. These are
request-count and correctness results, not evidence of cold-upload speed parity.

A matched optimized 512 MiB control on two server CPUs, using the same stock
Hub/Xet clients and complete verified downloads, measured:

| Upload | Previous optimized binary | Adjacent-term candidate | Upstream local test CAS |
| --- | ---: | ---: | ---: |
| Initial | 1.001–1.016 s | 1.031–1.033 s | 0.786–0.806 s |
| Tail edit | 0.406–0.424 s | 0.444–0.449 s | 0.279–0.291 s |

Two runs per binary are insufficient to establish a small regression, but these
results demonstrate no throughput benefit on this fixture and do not establish
parity. The candidate binary SHA-256 was
`32931583a8add1e3b5be29d3d5a11fa94690a587971d773003102561cbc401fb`.
The harness observed no competing compiler. An earlier contaminated run was
excluded. This remains a local-backend comparison with the simulation's different
verification/durability contract, not a production-service performance claim.


### Native upload foundation audit

A further 512 MiB audit used CPU sampling and a separate syscall trace against
the optimized candidate before verified-body publication and upstream commit
`629562cd9fc37432317eb57811faf13a6935c601`. Symbolized binaries were checked
against their benchmark binaries: their executable `.text` sections match.
Both complete original and edited downloads verified SHA-256. Profiling and
tracing runs locate costs; their elapsed times are not throughput qualification.

| Observation during initial upload | Shardline | Upstream local test CAS |
| --- | ---: | ---: |
| Process file-read bytes (`rchar`, not physical disk reads) | 552,964,015 | 394,049 |
| SHA-256 sampled CPU cycles | 18.5% | No full-file SHA-256 registration pass |
| BLAKE3 sampled CPU cycles | 23.0% | 6.8% in separate symbolized capture |
| File/directory sync calls in separate trace | 194 `fsync` | 1 database `fdatasync` |

These percentages are CPU attribution, not additive elapsed-time savings.
Upstream's sampled memory-copy share was larger, not smaller. Its handler
collects and copies the upload, reconstructs the footer and member hashes, then
writes the object. It does not reread the stored file during shard registration.
Its `SafeFileCreator::close` flushes and renames without explicitly syncing the
object and directory; its redb publication does issue a database sync.

Shardline's BLAKE3 stacks identify three distinct paths: incremental ingress,
storage's `put_if_absent` recheck of the same owned serialized bytes, and
registration authentication of stored members. The storage recheck is eliminated
for prepared native uploads through an immutable verified-body type shared by
protocols and storage. An unchecked digest argument would not
establish that the published bytes are the verified bytes. Existing-object
conflict verification must remain intact.

The sync trace also identifies repeated root/ancestor-directory synchronization,
in addition to object publication and SQLite WAL syncs. Reusing an established
durable directory anchor may reduce that work, but simply skipping sync for an
existing directory is unsafe when another writer has created it without yet
making its name durable. Replacement, retry and crash tests are required.

The largest serialized phase remains final registration: the previously traced
264 ms versus 2 ms includes current-source member authentication and file-order
SHA-256. File order arrives in the shard after Xorb upload. Removing that check,
hashing arrival order or treating chunk hashes as composable SHA-256 states
would change the integrity contract. The audit therefore identifies specific
removable work without establishing that its removal alone reaches parity.

### Immutable verified-body publication

Native preparation now seals the serialized bytes and their BLAKE3 commitment
in a shared storage type. Local and S3 publication check that bound commitment
without hashing the same owned buffer again. Ordinary writes still verify their
payloads; existing-object comparison, conditional creation, source authentication,
file SHA-256 and durability syncs remain. The public storage trait has an
additive default method, leaving existing adapter implementations valid.
There is no storage-format, configuration or existing-data migration change.

A clean paired 512 MiB upload comparison on two server CPUs measured:

| Upload | Before verified bodies | Verified-body candidate | Upstream local test CAS |
| --- | ---: | ---: | ---: |
| Initial, two runs | 1.015 / 1.055 s | 0.986 / 1.022 s | 0.844 / 0.931 s |
| Tail edit, two runs | 0.446 / 0.418 s | 0.434 / 0.420 s | 0.283 / 0.269 s |

The observed initial-upload median improves by about 3%; two repetitions do not
establish a general performance guarantee. Server upload CPU accounting fell
from 110 / 120 ticks to 102 / 106 ticks. All complete downloads verified SHA-256,
and both pairs retained identical hashes and lengths for all ten Xorbs
(537,597,299 bytes). No competing compiler was observed; an earlier contaminated
campaign was excluded. The candidate SHA-256 was
`2172e8d82bd093be8ab3a20da4547642f53cb97452557704338cb52c869b6f0b`.

This removes measured duplicate work but does not establish upstream parity.
Directory synchronization is unchanged. Actual 1.12.1 local and PostgreSQL/MinIO
native upload, upgrade and rollback tests pass against this candidate. The
disposable MinIO migration fixture uses tmpfs; it qualifies protocol/content
compatibility and does not establish physical-disk durability or hardware wear.

### Native shard-registration attribution

An October 28 diagnostic used the same 512 MiB fixture, cold `hf_xet` 1.7 client
caches, local backend and server affinity to CPUs 0–1. The release baseline was
`ce1f7ff6`, executable SHA-256
`2172e8d82bd093be8ab3a20da4547642f53cb97452557704338cb52c869b6f0b`;
the reference was upstream local test CAS at `629562cd9fc37432317eb57811faf13a6935c601`.
A streaming proxy measured the complete `/v2/shards` response body, not just
headers. These are phase diagnostics, **not new throughput results**.

| Initial registration measurement | Observed time |
| --- | ---: |
| Uninstrumented release, two complete responses through proxy | 260.7 / 265.0 ms |
| Upstream local test CAS, matching responses | 2.4 / 2.7 ms |
| Instrumented Shardline, two complete responses | 261.0 / 264.3 ms |
| Verification preparation, inclusive | 212.5 / 212.5 ms |
| SHA-256 worker updates, overlapping preparation | 199.6 / 199.6 ms |
| Member BLAKE3 authentication, overlapping SHA | 63.8 / 63.8 ms |
| Member decoding, including source reads | 49.8 / 50.8 ms |
| Source `Read` calls, included in decoding | 25.7 / 26.5 ms |
| Shard metadata parsing | 0.25 / 0.24 ms |
| Logical file Merkle verification | 0.83 / 0.84 ms |
| SHA worker finish/join after preceding work | 0.04 / 0.04 ms |
| Shard object persistence | 3.4 / 6.7 ms |
| Domain metadata publication callback, inclusive | 35.7 / 35.9 ms |

Do not add the overlapping rows. Producer copy/channel/backpressure time was
89–91 ms, overlapping the SHA worker; it is not an additional 90 ms bottleneck.
Process reads were served from the page cache (`read_bytes=0`); these numbers do
not measure cold-disk latency or NVMe wear.

Private, detached diagnostic builds disabled one operation at a time. These
shortcuts are absent from release sources and must never qualify integrity or
durability. Without SHA, initial preparation took about 111 ms; without member
hashing it still took about 211 ms. Removing member authentication therefore did
not materially shorten initial preparation while SHA remained on the critical
path. It did shorten edited-file preparation, where the existing verified-prefix
cache already reduces SHA updates to about 0.12 ms. Publication had occasional
large storage-latency outliers, so complete-response ablation deltas alone are
not a reliable estimate of verification cost.

A separate probe retained real sync operations and recorded 23 sync calls
during initial registration, totaling 10.9 ms of call durations. The diagnostic
no-sync control produced 249.8 / 254.8 ms complete responses; verification still
took 212–217 ms. Sync time is a subset of publication/lifecycle time, and summed
call durations are not a general wall-time savings forecast.

Removing the captured shard's SHA metadata did not remove derivation: scoped
preparation still took 218 ms, versus 221 ms with metadata. Disabling derivation
in that metadata-free diagnostic took 109 ms. A future explicit CAS-only policy
could defer this identity, but changing the current default would remove a
Hub-compatible mapping and would not accelerate ordinary uploads that assert
SHA-256. Asserted SHA identities must still be verified before publication.

The remaining initial-upload cost is chiefly mandatory file verification, with
measured durable syncs and additional metadata-publication work. The latter is
not proven irreducible, but this investigation identified no large redundant
verification pass to remove: source authentication and SHA already overlap.
A persisted descriptor alone cannot detect source corruption introduced after
upload, pin content against GC, or establish durability after a crash. Existing
corruption checks and authenticated reads remain in place. Across 22 diagnostic
lanes, all 44 complete original and edited downloads verified SHA-256; this does not
certify the intentionally weakened diagnostic modes as safe.

No verification, sync, admission, recovery, layout or public identity behavior
was changed as a result of this investigation. The previously reported clean
upload timings remain the throughput evidence; upstream parity is not claimed
for servers with different verification and durability contracts.

### Rejected native member-index batching

Further instrumentation of the same native workload attributed the initial
metadata callback to about 19.3 ms of descriptor/member-index staging, 15.8 ms
of database commit, 0.49 ms of connection/transaction setup, and 0.41 ms of
file/mapping/identity updates. Database commit includes WAL writes and sync;
its entire duration must not be described as sync latency.

Two detached Rust prototypes attempted to reduce per-member SQL execution:
one used `json_each` over the already validated serialized descriptor; the other
used prepared 64-member `VALUES` batches. Both retained structural validation,
conflict handling, the complete member index and the existing transaction/sync
behavior. PostgreSQL's existing batch implementation was unchanged.

The isolated publication benchmark replayed the captured ten descriptors and
8,195 members into fresh initialized local databases on CPUs 0–1. Each variant
ran eight times per block, in baseline/candidate/candidate/baseline order.
Initialization was outside the timed interval; every committed index was read
back and compared against all expected Xorb/hash/index tuples.

| Implementation | Descriptor staging median across blocks | Complete publication median across blocks |
| --- | ---: | ---: |
| Existing prepared single-row insertion | 19.2–19.4 ms | 35.3–35.7 ms |
| JSON batch prototype | 30.7–30.9 ms | 47.0–47.3 ms |
| 64-member VALUES prototype | 71.8–72.1 ms | 88.0–88.4 ms |

These component measurements do not establish full-upload throughput. Both
prototypes were slower and were discarded without changing release code.
Reducing SQL statement count alone did not improve this SQLite workload.
This follow-up establishes no additional safe upload-speed gain; existing
verification and durability remain intact.

### Verified SHA prefix reuse across equivalent term layouts

A subsequent source audit found that the process-local SHA prefix cache keyed
the exact term boundaries. Splitting a contiguous range of the same Xorb into
two valid adjacent terms therefore repeated SHA work even when its complete
decoded content had already been authenticated in the same repository scope.

The cache now canonicalizes adjacent ranges within each lookup group. This
changes only the cache key: the original terms still receive individual length
checks, every source member is authenticated, the logical file Merkle identity
is checked, and the final SHA is compared with the asserted identity. Gaps,
overlaps, backwards ranges and different scopes remain distinct. The cache
bounds and publication rules are unchanged. Nothing new is persisted; a restart
or cache eviction falls back to complete verification.

The matched two-CPU 512 MiB preparation diagnostic first registered a captured
stock-client shard, then registered equivalent metadata with each multi-member
term split in two. Metadata retained the stock client's asserted SHA-256.
Baseline/candidate/candidate/baseline observations were:

| Preparation | Baseline | Candidate |
| --- | ---: | ---: |
| First file, cold process cache | 213.5 / 212.3 ms | 213.4 / 213.7 ms |
| Equivalent fragmented retry | 209.7 / 209.3 ms | 114.1 / 115.4 ms |

A separate test used release binaries and complete `/v2/shards` response bodies
after an actual stock `hf_xet` upload. The valid fragmented retry took
236.0 / 264.0 ms before and 132.7 / 131.4 ms after. Repeating the same fragmented
request, which both implementations already cache, took 122–130 ms before and
124–126 ms after. Every original and edited file was then downloaded through
the stock client and verified against its full SHA-256.

This is a measured improvement for equivalent fragmented retries in a warm
process cache, not a first-upload improvement or an upstream-parity result.
The metadata variant is a constructed valid protocol fixture, not a claim that
every stock client emits these exact splits. Actual MinIO registration also
passes using the same scope for whole and fragmented layouts; forged split
lengths, changed-source corruption and cancellation remain rejected.

A separate complete stock-client upload control had substantial timing drift:
baseline/candidate/candidate/baseline initial uploads took 0.985 / 1.175 /
1.526 / 1.633 seconds. Both variants slowed across the sequence, so these
observations do not establish a general cold-upload throughput difference.
All eight complete original/edited downloads in that control verified SHA-256.
Actual released v1.12.1 local and PostgreSQL/MinIO upgrade-and-rollback tests
also passed with the candidate release binary.
The adapter library passed 416 tests plus its ignored I/O qualification.
All three PostgreSQL/MinIO HTTP recovery tests passed: disconnect/retry,
ownership loss without publication, and stalled verification followed by
successful publication. Their small MinIO fixtures use tmpfs to isolate these
protocol tests from the host disk reserve; this does not qualify physical-disk
power-loss durability. Strict adapter/server all-target Clippy passed.

### Ordered sparse-prefix reuse

A follow-up audit found different SHA-prefix grouping between initial source
validation and cached-source reads. Initial validation can cover increasing,
disjoint terms in one source; cached reads previously looked up each contiguous
range separately. The first cached use could therefore hash an early range
again before reaching an already verified later prefix.

Cached reads now prefer an existing complete ordered prefix. When it is absent,
they retain per-range lookup and snapshots, including existing shorter-prefix
hits. Gaps still cause separate authenticated reads; no additional bytes are
fetched to bridge them. Every selected member, original term length, asserted
SHA-256 and file Merkle identity remains checked. Cache bounds, persistence,
ownership checks and durability are unchanged.

An isolated release-mode component fixture selected the first and last quarters
of each source term from the captured 512 MiB stock-client upload. Its logical
file contained 267,109,018 bytes. After authenticated initial verification,
baseline/candidate/candidate/baseline observations were:

| Cached file verification | Baseline | Candidate |
| --- | ---: | ---: |
| First cached use | 89.1 / 89.7 ms | 70.5 / 71.2 ms |
| Two later repeats per process | 70.9–71.9 ms | 70.6–72.3 ms |

Every observation checked the same full asserted SHA-256. The first cached use
improved by about 20%; later repeats already benefited from per-range cached
states. This measures the file-record verification component using constructed
valid sparse metadata and current source reads, not complete HTTP upload time,
first-time ingestion, production traffic frequency or upstream parity. Skipping
SHA work also does not create new intermediate SHA snapshots that were never
computed; future edits still fall back to verification when no prefix matches.

Qualification passed 417 adapter library tests, strict adapter/server all-target
Clippy, actual MinIO whole/fragmented/sparse registration, and all three
PostgreSQL/MinIO HTTP recovery cases (disconnect/retry, ownership loss without
publication, stalled verification followed by publication). The cache remains
process-local; this change introduces no persistent format or schema migration.

### Rejected decoded-buffer ownership experiment

An experiment transferred decoded buffers directly into HTTP responses instead
of copying each payload. Two alternating pairs of four 512 MiB readers passed
all integrity/recovery checks but showed overlapping timing and memory ranges,
with unchanged backend requests and I/O. Under sixteen concurrent 1 GiB reads,
the candidate completed in 43.3 and 37.2 seconds; an immediate baseline control
took 32.7 seconds. All three runs verified complete files, cancellation recovery
and MinIO traces on four CPUs with a 1 GiB server limit.

The handoff was reverted before publication: removing a copy did not establish
a practical improvement. Retained decoder-buffer capacity is a possible source
of memory pressure, not a proven explanation. The existing exact-length payload
copy, bounded channel and complete-source/member checks remain.

### Large slow-reader admission limit

A subsequent 32-reader, 1 GiB run on four CPUs with a 1 GiB server limit
did not pass: the plain-HTTP phase returned HTTP 503. Readers paused 1 ms
after every 32 KiB, imposing at least 32.8 seconds per complete file before
network and verification work. Default admission weight 256 and reconstruction
weight 16 allow at most 16 active reconstructions before other work; a queued
download waits at most 30 seconds. This workload can therefore exhaust the
queue deadline even with healthy storage. Overload responses retain a
`Retry-After` header; they must not be counted as successful downloads.

This result does not qualify 32 simultaneous slow 1 GiB readers. Keep the
admission bounds when comparing workloads, report rejected requests, and
distinguish client pacing from server throughput. Higher limits require a
separate resource-pressure qualification, rather than assuming spare RAM or
disk bandwidth.

An unpaced repeat also reached HTTP 503 after both stock-client uploads and
downloads verified successfully. Removing the client delay therefore does
not establish 32-reader capacity on this four-CPU host. A separate attempt
failed during a stock-client download before pressure began; its generic
diagnostic did not identify the cause, so that failure remains unexplained.

A separate 16-reader unpaced control passed on the same four-CPU, 1 GiB
configuration with stock Hub 2.2.0 / `hf_xet` 1.7.0. All 16 complete 1 GiB
files matched SHA-256 in a 36.9-second batch. The subsequent 16 abandoned
responses and complete plain/stock-client recovery downloads also passed;
MinIO trace counts reconciled. Server process peak RSS stayed below 290 MiB
through the pressure and recovery phases. This is one shared-host capacity
observation, not a comparative throughput improvement or a p99 measurement.
Its batch duration also shows why a second wave can exceed the 30-second
queue deadline without artificial client pacing.

Two further unpaced runs with the same executable and the existing
`SHARDLINE_BLOCKING_IO_POOL_SIZE=8` override completed all 32 concurrent
1 GiB files in 51.6 and 52.4 seconds. Each run also verified 32 abandoned
responses, subsequent complete plain and stock-client downloads, and independent
MinIO trace reconciliation. Process peak RSS during complete downloads was
177 and 272 MiB. Each complete batch used 1,088 backend requests, transferring
about 59.9 GB for 32 GiB of logical content. A matched run with the default
16-worker setting returned HTTP 503.

This is a resource-sizing diagnostic on one shared host, not a default change
or an upstream Xet comparison. Fewer simultaneous source spools can relieve
memory pressure, but these runs do not isolate that mechanism or establish
physical SSD endurance savings. Smaller pools can also reduce throughput when
backend latency is higher, as the delayed-backend experiment above demonstrates.
Retain the existing admission, integrity and cancellation checks when evaluating
pool sizes for a deployment.

A 36 MiB control completed all 32 readers, cancellations and verified recovery
with both settings. Complete-download batch times were 1.15 seconds with 16
workers and 1.28 seconds with 8; both made 256 backend requests. This single
pair is insufficient to quantify a small-file regression, but it reinforces
that the large-file result does not justify lowering the global default.

## Released v1.12.1 cost-preservation check

An October 29, 2026 local comparison used the released v1.12.1 executable and
candidate `d3565024`, with disposable PostgreSQL/MinIO and one CPU-limited API
replica. Both unique and repeated data passed exact download checks after
concurrent GC. One ordered pair per workload is cost-accounting evidence,
not a stable throughput or tail-latency comparison.

| Upload workload | Backend ingestion requests, release → candidate | Packed payload bytes, release and candidate |
| --- | ---: | ---: |
| 128 × 1 MiB unique | 512 → 512 | 134,358,080 |
| 128 × 1 MiB repeated | 416 → 416 | 33,588,848 |
| 8 × 36 MiB unique | 56 → 56 | 302,252,152 |
| 8 × 36 MiB repeated | 44 → 44 | 75,563,360 |

Preserved object-store ingestion cost does not mean every cost stayed unchanged.
Top-level PostgreSQL statement calls increased 5%. Top-level statement WAL
increased about 29% for the small-object fixture and 10% for the larger files.
Per-query diagnostics attribute the extra statements to record-membership
indexes and multipart-count proof maintenance. Nested statement WAL overlaps
parent statements; neither sum establishes physical disk writes or SSD wear.

Across two settling GC passes, unique-data requests fell from 1,347 to 575 for
the small-object fixture, but response bytes rose from about 135 MB to 269 MB.
The release reused an unauthenticated member-list sidecar on later scans;
the candidate verifies the actual container on each scan. Keep that integrity
check: fewer requests and fewer transferred bytes are different goals.

The 1/2/4/8-replica shared-host matrix also preserved packed bytes and ingestion
request counts, with 11,520 exact post-GC reads per executable. Timing repeats
showed large variance, including stalls in the unchanged release. These runs
do not qualify production scaling efficiency or performance parity. Cgroup
memory peaks include page cache and are not application RSS bounds.
In the larger-file pair, the candidate's server cgroup peaks were approximately
305 MB (unique) and 290 MB (repeated), compared with 262 MB and 254 MB in the
release. These observations do not establish a concurrency memory bound or
support a claim that memory use stayed unchanged.

Reproduce each executable's small-object run using
[`validate_performance.py`](../scripts/shardline/validate_performance.py):

```bash
python3 scripts/shardline/validate_performance.py /absolute/path/to/shardline \
  /private/path/outside-checkout/cost-check \
  --replicas 1 --datasets unique repeated --objects 128 \
  --object-bytes 1048576 --clients 16 --repeats 1
```

For the larger-file fixture use eight objects of 37,748,736 bytes and four
clients. Use separate output directories and identical backend/host settings
for each executable. Retain failed and slow runs; these short checks establish
neither retention-expired savings nor annual cloud bills or NVMe lifetime.

## Production-shaped incident and recovery

Run the exact incident drills as separate nextest processes:

```bash
scripts/production-reliability-benchmark.sh
```

The report measures end-to-end wall time for:

- PostgreSQL failure during upload;
- backup, destroy, restore, fsck, and byte verification;
- PostgreSQL failure during LFS, OCI, and S3 multipart operations;
- repeated kill/restart cycles and leak checks.

Each scenario has isolated stdout/stderr logs, timing data, peak RSS, exit status,
JSON output, and a Markdown summary. A failed or skipped drill makes the runner fail;
no recovery result is treated as a successful measurement.

These measurements are baselines for a fixed host and deployment shape. Compare runs
only with matching fixture, service, database, object-store, CPU, and toolchain
metadata.

## Maintenance cleanup source inventory

The November 16, 2026 inventory compares baseline
`e53a33e00a3c2feae4ee8e2417927763663421c7` with cleanup commit
`3417c244c32cedecd1f1ded64292d8380c90d970`. It counts all tracked `.rs`
lines, including tests, comments and blank lines. Uncommitted work and generated
untracked files are excluded. These counts measure source size, not runtime cost
or the amount of additional code that can safely be removed.

Per-file counts from `git grep -I -c '^' <commit> -- '*.rs'` were independently
checked against the line count of every Rust blob in each Git snapshot.

| Scope | Baseline lines | Cleanup lines | Net reduction |
| --- | ---: | ---: | ---: |
| Entire repository | 603,649 | 568,434 | 35,215 (5.83%) |
| Server | 220,570 | 209,561 | 11,009 (4.99%) |
| Server core | 6,454 | 5,334 | 1,120 (17.35%) |
| Hub API | 43,749 | 41,070 | 2,679 (6.12%) |
| Storage | 20,373 | 18,427 | 1,946 (9.55%) |
| S3 adapter | 10,954 | 9,928 | 1,026 (9.37%) |
| Xet adapter | 17,801 | 15,730 | 2,071 (11.63%) |
| Xet core | 14,456 | 11,220 | 3,236 (22.39%) |
| OCI adapter | 7,700 | 6,575 | 1,125 (14.61%) |
| Cache | 6,573 | 5,268 | 1,305 (19.85%) |
| Index | 71,472 | 68,417 | 3,055 (4.27%) |
| CAS | 3,447 | 2,622 | 825 (23.93%) |
| GC | 10,954 | 9,949 | 1,005 (9.17%) |
| Fsck | 8,989 | 8,493 | 496 (5.52%) |
| Rebuild | 4,326 | 3,519 | 807 (18.65%) |
| CLI | 37,677 | 36,861 | 816 (2.17%) |
| SDK | 26,965 | 24,219 | 2,746 (10.18%) |
| Protocol | 4,076 | 3,502 | 574 (14.08%) |
| Protocol adapters | 1,670 | 1,414 | 256 (15.33%) |
| Provider events | 5,283 | 4,905 | 378 (7.16%) |
| VCS | 9,393 | 8,228 | 1,165 (12.40%) |
| Validation | 977 | 628 | 349 (35.72%) |

The SDK component decrease includes tests relocated to the E2E workspace. Those
lines remain in the repository total and are not counted as repository deletions.

The inventory at `46fe2321` included 1,123 fewer Rust lines since `c78b7e1e`. The client and
server share one CDC boundary engine; SDK metadata decoding no longer copies
identical response structs; Xorb packing reuses the core footer writer and
already-computed chunk hashes. Shared shard field readers also fix legacy v2
imports. Real-server SDK tests moved to the E2E workspace rather than being
removed; standalone SDK tests no longer pull in the full server.

At `1e4d3958`, the complete local CLI library suite passed all 597 tests
with Rust 1.99 and strict CLI library/test Clippy passed with Rust 1.100. This
covers the combined command-dispatch, report-writer, migration-root, atomic-output
and retained-evidence scanner simplifications. The scanner retains each candidate
in one bounded queue without separate filename strings. Existing cleanup tests
also check first-page selection, continuation and wraparound. External PostgreSQL
and native-client prerequisites were not required in this run; tests with optional
fixture guards do not establish those integration guarantees. This is not a
production or hosted-CI qualification.

At `38f35a53`, the complete SDK test run passed all 353 tests, including
12 public-API conformance tests against the independent mock frontend. Strict
SDK library/test Clippy passed with Rust 1.100; tests used Rust 1.99. Recent
simplifications remove duplicate retry markers, unused channel error wrappers,
unreachable writer-state checks and temporary reconstruction buffers. The public
429 retry policy now controls requests; a regression test failed against the
previous implementation, which sent six requests when retries were disabled.
Deduplication queries still fail fast. Tests also check token-refresh opt-in and
loop bounds, missing chunk-location rejection before metadata publication,
reader failures and panics, cancellation, memory limits and permit lifetimes.
Repeated Xorb round-trip and retry fixtures were combined while retaining payload
cases and jittered/plain retry coverage. These runs do not measure a throughput or build-time
improvement. The mock frontend does not qualify the production server or its
tree/revision routes.

At `40665b6d`, all 314 selected non-PostgreSQL helper, LFS, Bazel and OCI
tests passed, with strict server library/test Clippy. Bazel flat GET and HEAD
share the same Action Cache lookup and fall back to CAS only on a missing object;
storage failures propagate. The regression fixture checks both methods against
healthy CAS content and a broken Action Cache object path. This run does not
establish PostgreSQL or production qualification.

At `ecbb5054`, all 86 selected LFS and batch tests passed after simplifying
transfer actions and CAS credential negotiation; strict server library/test
Clippy also passed. The run covers basic fallback on internal signing failure,
Xet upload/download headers and existing-object responses. At `4a47b867`, all
442 selected server-core, OCI and protocol-support tests passed, with strict
core/server Clippy. Validator cases were consolidated without dropping prior
literal inputs, and tag/session length-boundary cases were added.

At `11e2a48a`, all 450 reliability/OCI/S3-adapter tests and 392 selected
non-PostgreSQL server OCI/S3 tests passed. Strict library/test Clippy passed for
the three affected crates. Both adapters share typed evidence suffix selection;
OCI selects new events before serializing them instead of filtering and copying
full JSON histories. Tests cover borrowed suffix boundaries, incremental
snapshot appends, tampered Merkle records and uncommitted journal tails. At
`4c57ff23`, all 206 OCI-adapter tests and strict adapter Clippy passed after
consolidating journal write/sync/length accounting. These tests ran on Linux;
the portable filesystem branch was not executed. Tests used Rust 1.99 and strict
Clippy used Rust 1.100. These checks do not measure throughput or build-time gains.

At `b80182540965b1be928a4607990f1423bc42d2e1`, all 105 reliability tests and all 279
S3/OCI-adapter library tests passed with all features, followed by all 12 selected
server LFS evidence tests (3,253 server tests filtered out). Reliability
library/test Clippy passed with warnings denied. This checkpoint covers the
shared Merkle builders after removing duplicate parent-head state and redundant
JSON clones. The expanded builder test checks three-event chains, parity between
typed and discriminator-based builders, and suffix appends linked to an existing
head. Adapter and LFS tests also exercise tampering rejection, repair, journal
tails and incremental publication. Tests used Rust 1.99 and Clippy used Rust
1.100 on Linux. These are local functional checks; they do not qualify
PostgreSQL/object-storage deployment, portable filesystem behavior, production
throughput or the historical hosted SDK memory-test failure.

At `c3dc54cd`, all 58 CAS tests passed with all features after simplifying
upload lifecycle orchestration and raw-blob storage requirements. The raw-blob
contract uses a unit index to prove that writing an object does not require an
index implementation. Duplicate error tests were consolidated without dropping
variant messages or conversion categories; derived-trait smoke tests were removed.

At `724c732d`, all 150 cache tests passed, including 20 Redis integration tests
with `SHARDLINE_REQUIRE_NATIVE_CLIENTS=1` and Docker infrastructure required.
This covers loader cancellation, replacement accounting, stale reservation
rejection, cross-replica loading, TTL expiry and mutual TLS. Ten key-format tests
became one table retaining every input and asserting complete serialized keys.

At `bed20c61`, all 12 selected transfer-limiter and related error tests passed.
The closed-semaphore test now closes the semaphore, and timeout coverage uses
paused time without a spawned task. At `248c9250`, all 47 download-stream tests
passed after simplifying container routing and grouping, eliminating a full
file-record clone, and consolidating four range tests across both local and
dispatched reads. Integrity, truncation, file-growth and cancellation tests remain.
Strict library/test Clippy passed for CAS, cache and server at their respective
revisions. Tests used Rust 1.99 and strict Clippy used Rust 1.100. These checks
provide no new production-throughput or build-time measurement.

At `ef1d8e7a`, the dedicated native S3 listing pagination integration binary
passed both SQLite and PostgreSQL lanes with Rust 1.99. PostgreSQL 16 ran in a
disposable container with `DATABASE_URL` configured and
`SHARDLINE_REQUIRE_POSTGRES_TESTS=1`; neither lane skipped. The test exercises
v1/v2 HTTP listing walks, delimiter rollups, Unicode ordering, cursor boundaries,
zero page sizes and invalid limits. PostgreSQL contained 21 S3 index rows after
the run, independently confirming that the database lane executed. Object storage
was local; this does not qualify PostgreSQL with a remote object store or measure
listing read amplification.

The same revision passed all 329 selected adapter-library and non-PostgreSQL S3
server-route tests, and strict adapter library/test Clippy. Multipart completion
now stores each part checksum once; public CRC-specific and generic accessors
retain their behavior. Query and listing parsers no longer convert through
intermediate name enums, and ordinary v2 XML listing responses borrow their
result until URL encoding requires a copy.

At `46fe2321`, raw-Xorb construction shares one implementation and server
packing omits an unused boundary vector. Thirty-two duplicated compression/raw
smoke tests were consolidated, moving their unique wire-value, scheme-name and
passthrough assertions into retained tests. All 282 other top-level test bodies
were unchanged. Core/adapter tests (633/295), ingestion tests (153), and five
SDK/server byte-identity tests passed, as did strict core/server Clippy. One
pre-existing adapter I/O diagnostic remained ignored. This pass removed 420 net
Rust lines; no build-time speedup is inferred from that count.

At `c78b7e1e`, all 23 selected server CDC and client chunker tests passed,
including upstream golden boundaries and client/server equivalence across frame
sizes and target sizes. Strict Rust 1.100 server library/test Clippy passed.
At `5c840ed0`, both required PostgreSQL reuse tests passed: slow source
verification releases discovery locks and the metadata connection, while
publication rejects a source admitted for deletion. These focused checks do not
replace a full release qualification.

At `7b101b0b`, all 908 selected Hub API and index Hub library tests passed in
98.296 seconds using a disposable PostgreSQL 16 database with
`SHARDLINE_REQUIRE_POSTGRES_TESTS=1`; 699 unrelated tests were filtered out.
This run exercises both SQLite and PostgreSQL storage paths. Strict Rust 1.100
Clippy for index library and test targets also passed. Reproduce the selection
against a migrated, disposable database with:

```bash
SHARDLINE_REQUIRE_POSTGRES_TESTS=1 cargo nextest run --locked \
  -p shardline-index -p shardline-hub-api --lib --all-features --test-threads 1 \
  -E 'package(shardline-hub-api) or (package(shardline-index) and test(hub))'
```

The inventory revision is not a release qualification stamp. The complete local
distributed gate below passed again at `5b056cb6`, after the shared protocol
cleanup and multipart buffering changes. A combined run at `0eaeaa81` passed
all 565 selected S3, OCI, LFS, Bazel, admin and shared protocol-helper library tests
in 68.494 seconds, with PostgreSQL 16 configured and `SHARDLINE_REQUIRE_POSTGRES_TESTS=1`. The run included ignored tests
in those modules, including the PostgreSQL/MinIO disconnected-copy recovery test;
2,828 unrelated tests were filtered out. Tests ran serially using all server
features. Independent hosted CI and a multi-host PostgreSQL/S3 split-role topology
remain separate qualification requirements.

With a disposable PostgreSQL database available through `DATABASE_URL` and Docker
available for the selected MinIO fixtures, reproduce the combined selection with:

```bash
SHARDLINE_REQUIRE_POSTGRES_TESTS=1 cargo nextest run -p shardline-server \
  --lib --all-features --run-ignored all --test-threads 1 \
  -E 'test(app::protocol_routes::lfs) | test(app::protocol_routes::s3::) | test(app::protocol_routes::oci::) | test(app::protocol_routes::bazel::) | test(app::admin_api::) | test(app::protocol_routes::helpers::)'
```

Component rows are selected examples; other components gained coverage, so their
reductions must not be summed to obtain the repository total. Reproduce a row
using the corresponding commit and path; use `'*.rs'` for the total:

```bash
set -o pipefail
git grep -I -n '^' 248c9250dace1da32bb972b3f9c3df0daa7dfef3 -- 'crates/shardline-server/*.rs' | wc -l
git grep -I -n '^' 248c9250dace1da32bb972b3f9c3df0daa7dfef3 -- '*.rs' | wc -l
```

The cleanup reuses Cargo build artifacts, narrows ordinary binary and
integration-test targets, reuses the pinned Nextest installer, removes unused
dependencies/features, shares root/E2E Cargo artifacts in the E2E CI job and
avoids unnecessary CI tool installation. Local E2E commands also
reuse the root `target/` directory through `.cargo/config.toml`; an explicit
`CARGO_TARGET_DIR` or `--target-dir` still takes precedence. Cargo keeps distinct
feature and profile artifacts separate within that directory. These are structural
reductions in work.
Controlled fresh-artifact, warm and edited-source Cargo observations appear below. Default-profile Cargo, Docker and hosted-CI
critical-path comparisons remain outstanding; no general percentage build-time
improvement is claimed. A source reduction also does not establish a throughput,
latency, memory or I/O improvement.

### Recorded Cargo build sample

At commit `c21ac9cd8a5df982401e0cfcc708323b8b035c3a`, an x86_64 Linux
shared-host sample used Rust
1.99.0 (`b940084d7`) and Cargo 1.99.0 (`5f94df478`), four build jobs, no Rust
compiler wrapper, and `CARGO_PROFILE_DEV_DEBUG=0`. This overrides the repository's
default debug information setting. The target directory already contained
compiled dependencies; no artifacts were cleaned between the three commands.

| Sample | Wall time | Result |
| --- | ---: | --- |
| Populate current CLI artifacts using existing dependency cache | 29.139 s | Passed |
| Unchanged-source build 1 | 0.244 s | Passed |
| Unchanged-source build 2 | 0.234 s | Passed |

The resulting executable passed `shardline --version`. The first sample is not
a cold build, and the other two measure Cargo's unchanged-source path rather
than recompilation after an edit. These observations do not compare the baseline
or establish a build-time speedup. The separate comparison below adds controlled
fresh-artifact and edited-source samples. Reproduce this historical command three times
from the specified commit, keeping the same target directory:

```bash
/usr/bin/time -v env RUSTC_WRAPPER= CARGO_PROFILE_DEV_DEBUG=0 \
  cargo build --locked -p shardline --bin shardline -j4 --timings
```

A later observation at `6869c27497334c0333846e30040260f30cba0ae8` used the same four-job,
debug-disabled CLI command with an existing dependency cache. Rebuilding current
artifacts took 25.662 s; the immediate unchanged-source repeat took 0.243 s.
Both commands and the resulting executable's `--version` check passed. No artifacts
were cleaned. This is a current-build observation, not a baseline comparison or
evidence of a speedup; the earlier preparation sample used different cached inputs.

### Controlled local Cargo comparison

On November 14, 2026, baseline `e53a33e00a3c2feae4ee8e2417927763663421c7` and cleanup
`2b96abf61e07c621a661196eb06c022339b941da` used the same direct CLI build command below,
Rust 1.99.0, Cargo 1.99.0 and four jobs on an x86_64 Linux host with an
AMD Ryzen 9 7950X (32 logical CPUs). Debug information was disabled explicitly;
Rust incremental compilation remained disabled by the repository profile.
Each revision had its own initially absent target directory on `/tmp` tmpfs.
Registry/source caches and OS page caches were retained; these are fresh-artifact
builds, not measurements with cold filesystem caches or dependency downloads.

| Workload | Baseline | Cleanup |
| --- | ---: | ---: |
| Fresh artifacts, one sample | 72.130 s | 68.995 s |
| Unchanged source, range of two samples | 0.219–0.233 s | 0.226–0.235 s |
| CLI entrypoint comment edit, one sample | 1.179 s | 1.187 s |
| Server library comment edit, median of three (range) | 14.717 s (14.649–14.786 s) | 14.510 s (14.284–14.780 s) |

The entrypoint edit appended a comment to `crates/shardline/src/main.rs`.
The server edits changed a numbered comment in `crates/shardline-server/src/lib.rs`;
all six logs confirmed recompilation of both the server and CLI. Source files
were restored afterward. Server-edit order was baseline, cleanup, cleanup,
baseline, baseline, cleanup. Two preparation builds restored entrypoint artifacts
before that series and are excluded from the table. All 16 builds and executable version checks passed.
A one-second process sampler observed no competing Cargo or Rust compiler process;
other shared-host activity and sample-order effects remain uncontrolled.

Warm and server-edit ranges overlap, so these observations do not establish a
repeatable build-time speedup. A direct CLI build excludes unit/integration test
code, so the source inventory, which includes tests, cannot predict its timings.
These samples do not measure the task runner, release profile, Docker build,
test compilation or hosted CI. Reproduce each revision with a separate target
directory; preserve it for unchanged-source and controlled comment-edit samples:

```bash
RUSTC_WRAPPER= CARGO_PROFILE_DEV_DEBUG=0 \
  CARGO_TARGET_DIR=/tmp/shardline-build-REVISION \
  cargo build --offline --locked -p shardline --bin shardline -j4 --timings
```

The focused [invariant ledger](../scripts/shardline/invariants.toml) maps retained
storage, recovery and evidence checks. It is an index of the changed guarantees,
not a substitute for the existing integration and release gates. Further source
cuts require evidence of duplicated inputs, failure boundaries and assertions;
the inventory does not justify removing an arbitrary percentage of tests.

### Metrics recording without HTTP middleware

On November 15, 2026, `0c57f12d5df4d39847488b3a8f5ea2035664012e`
made the metrics crate's HTTP middleware optional and moved the Xet adapter's
Axum fixture dependency to development dependencies. The metrics crate keeps
`http` enabled by default for public API compatibility; engine dependencies opt
out and server/Hub dependencies enable it explicitly. Recording, registration,
and Prometheus text encoding use the same implementation in both configurations.

Compared with parent `5f5351eb780a477b963a1b6ebc0623a64363ece4`, normal dependency
trees exclude Axum, axum-core, matchit, mime, and serde_path_to_error from isolated
SDK and index builds. The index additionally excludes httpdate; the SDK still
uses it for client retry handling. These packages remain available to HTTP tests.

A focused check of the metrics-only target used Rust 1.99.0, Cargo 1.99.0,
x86_64 Linux, two build jobs, the repository's default dev profile, no compiler
wrapper, and three initially absent target directories per revision on `/tmp`
tmpfs. Registry and OS caches were retained. All six checks passed, in order
baseline, candidate, candidate, baseline, baseline, candidate.

| Metrics-only check | Baseline | With optional HTTP middleware |
| --- | ---: | ---: |
| Compiled packages, each sample | 60 | 23 |
| Wall time, median (range) | 7.25 s (6.86–7.60 s) | 3.10 s (2.74–3.15 s) |

Run from each revision with a new target directory for every sample:

```bash
/usr/bin/time -v env RUSTC_WRAPPER= \
  CARGO_TARGET_DIR=/tmp/shardline-metrics-REVISION-SAMPLE \
  cargo check --offline --locked -j2 -p shardline-metrics \
    --no-default-features --lib --message-format=json-render-diagnostics
```

Package counts are distinct `package_id` values in Cargo's `compiler-artifact`
JSON messages. These are shared-host, fresh-artifact checks, not cold-machine
builds. They demonstrate less work for metrics-only consumers; they do not
measure a full SDK or index build-time improvement. Server/CLI builds retain
HTTP middleware, so no server/CLI, release or CI speedup is attributed to this
change. Both metrics feature configurations, Xet HTTP fixtures, and the real
server metrics semantics test pass; default-profile and CI gates remain intact.

### Standalone SDK test compilation

On November 15, 2026, two fresh-artifact pairs compared
`23b9ad7af34a3bf524e3a915e666ab7937b5496d` with
`f1b385b8142d3de65c3ff8a64abe9394990a6bb9`. Both used Linux x86_64,
Rust/Cargo 1.99.0, four jobs, disabled dev/test debug information and incremental
compilation, no compiler wrapper, and a new target directory for every build.
Registry and filesystem caches remained warm. Run order was baseline, candidate,
candidate, baseline; all four builds passed.

| SDK-only test compilation | Baseline | Current branch |
| --- | ---: | ---: |
| Wall time, first sample | 83.53 s | 49.50 s |
| Wall time, second sample | 80.15 s | 48.14 s |
| Distinct packages in the host dependency tree | 447 | 362 |

The SDK no longer has a server dev-dependency. Its real-server suite and five
container interoperability tests now live in the existing E2E workspace, with
CI selections updated. SDK unit and mock-protocol tests remain local. Thus this
measures cheaper SDK-only iteration, not the complete qualification workload or
a server/CLI build improvement. The 256 MiB and ignored 1 GiB memory gates also
passed after moving, with their original limits.

These are shared-host observations, not isolated cold-machine or hosted-CI
measurements. Background host work was not excluded; a graph refresh could
overlap the first baseline. The samples do not establish a universal build-time
percentage. Reproduce from each revision with an initially absent target path:

```bash
/usr/bin/time -v env RUSTC_WRAPPER= CARGO_INCREMENTAL=0 \
  CARGO_PROFILE_DEV_DEBUG=0 CARGO_PROFILE_TEST_DEBUG=0 CARGO_BUILD_JOBS=4 \
  CARGO_TARGET_DIR=/path/to/new-sdk-target-REVISION-SAMPLE \
  cargo +1.99.0 test --offline --locked --no-run -p sdx --tests
```

### SDK streaming RSS qualification remains open (2026-11-16)

A three-iteration local run at `96da1316f02a41fce15b9a647011ba68995f00dc` passed both original
workloads in every iteration (six transfers total, 699.044 seconds). The run
used the same shared Linux development host and Rust 1.99.0 test profile with
debug information disabled. Byte identity, length, the 64 MiB decoded-buffer
cap and the strict 65,536 KiB additional-RSS threshold were unchanged.

| Iteration | 256 MiB additional RSS, KiB | 1 GiB additional RSS, KiB |
| --- | ---: | ---: |
| 1 | 47,800 | 52,296 |
| 2 | 55,208 | 60,960 |
| 3 | 55,076 | 55,136 |

Reproduce with the command below plus `--stress-count 3 --test-threads 1`.
These repeated local passes do not establish the cause of the hosted failure.

Further 256 MiB checks at `f28038e7` restricted the test process and its
children to CPUs 0–1 using `taskset --cpu-list 0,1`. Each configuration ran
three sequential iterations; all nine transfers passed byte identity, length
and the unchanged additional-RSS gate. Other E2E tests were filtered out.

| Compiler | Debug information | Additional RSS by iteration, KiB | Three-test elapsed time |
| --- | --- | --- | --- |
| Rust 1.99.0 | Disabled | 46,708 / 57,008 / 49,696 | 68.198 s |
| Rust 1.100.0 | Disabled | 58,132 / 59,716 / 60,036 | 71.566 s |
| Rust 1.100.0 | Full; incremental compilation disabled | 45,292 / 49,080 / 54,040 | 80.637 s |

The original hosted job log identifies Rust 1.100.0
(`0ef1bc386 2026-11-09`) and an unoptimized test build with debug information.
The final row matches that compiler and those profile settings; earlier local
Rust 1.99.0 passes did not control for this difference. Reproduce the final row
with:

```bash
env RUSTC_WRAPPER= CARGO_PROFILE_DEV_DEBUG=2 CARGO_PROFILE_TEST_DEBUG=2 \
  CARGO_PROFILE_DEV_INCREMENTAL=false CARGO_PROFILE_TEST_INCREMENTAL=false \
  CARGO_BUILD_JOBS=4 taskset --cpu-list 0,1 \
  cargo +1.100.0 nextest run --offline --locked --manifest-path e2e/Cargo.toml \
  --all-features --test sdk_client_e2e --run-ignored all --no-fail-fast \
  --success-output final --stress-count 3 --test-threads 1 \
  -E 'test(stream_large_file_memory_bounded_cat)'
```

These checks used the current cleanup source and the shared local host, not
the historical merge checkout or the hosted runner. CPU affinity also does not
reproduce a hosted machine's memory limits or scheduling environment. The
results do not establish a compiler or debug-profile cause, qualify the 1 GiB
workload under these settings, or resolve the historical failure.

A subsequent comparison used the exact historical merge checkout
`74444f209ba0f56fd3db81cfc8d2036330bc8637`. Its Git tree is identical to candidate
`a0c995f27545a5fdfd277433fc5d238fd7379bc7`. With the same Rust 1.100.0,
full-debug, nonincremental and two-CPU settings, all three original 256 MiB
transfers passed in 76.163 seconds, with additional RSS of 54,268, 53,684 and
54,228 KiB. The historical command uses `-p sdx --test e2e` in place of
`--manifest-path e2e/Cargo.toml --test sdk_client_e2e`. This source-matched
comparison still did not reproduce the hosted failure. It also means the
current local passes cannot be attributed to a cleanup fix.

On November 17, both original workloads were also run together with
`--test-threads 2`, using the same compiler, profile and CPU affinity. Each
source checkout passed byte identity, length and the unchanged RSS gate for
both transfers; 28 unrelated E2E cases were filtered out.

| Source | 256 MiB additional RSS, KiB | 1 GiB additional RSS, KiB | Two-test elapsed time |
| --- | ---: | ---: | ---: |
| Historical merge `74444f20` | 52,404 | 51,232 | 237.793 s |
| Cleanup `abf47371` | 49,016 | 49,476 | 241.215 s |

For this concurrent comparison, replace `--stress-count 3 --test-threads 1`
above with `--test-threads 2` and select both tests:
`-E 'test(stream_large_file_memory_bounded_cat) or test(stream_gib_file_memory_bounded_cat)'`.
The historical checkout still uses its original `-p sdx --test e2e` target.
This closes the local concurrent-scheduling comparison, including the 1 GiB
workload under the matched profile. It does not reproduce the hosted machine,
explain its failure or demonstrate a performance improvement. Further identical
local repetitions would not close that remaining environment gap.

The earlier local passes above do not explain the failure in
[hosted E2E run 43704721020](https://github.com/STEXS-Technologies/shardline/actions/runs/43704721020).
Its checkout was PR merge `74444f2`, merging candidate `a0c995f27545a5fdfd277433fc5d238fd7379bc7`
into baseline `e53a33e00a3c2feae4ee8e2417927763663421c7`.
The 256 MiB transfer passed byte identity and length checks but failed its
unchanged 65,536 KiB additional-RSS gate: baseline 27,168 KiB, peak VmHWM
93,260 KiB, delta 66,092 KiB (556 KiB over the gate). The child transfer took
2,971 ms; the parent test, including upload/setup, took 41.837 s. The 1 GiB
test passed in 305.857 s, but its successful diagnostic output was suppressed.
Later qualification steps were skipped after this failure.

The workflow now retains successful memory-test output and runs both selected
tests despite a failure. Neither memory threshold nor byte-identity checking
has been relaxed. A decoded-payload semaphore is not a process-RSS limit:
encoded responses, metadata, offsets, allocator retention and runtime overhead
also contribute. These are possible contributors, not an established cause of
the hosted failure. A small overshoot alone does not prove an environment issue
or justify increasing the gate.

Reproduction on the cleanup branch uses the existing E2E workspace and both
original workload sizes:

```bash
cargo nextest run --locked --manifest-path e2e/Cargo.toml --all-features \
  --test sdk_client_e2e --run-ignored all --no-fail-fast --success-output final \
  -E 'test(stream_large_file_memory_bounded_cat) or test(stream_gib_file_memory_bounded_cat)'
```

A local run at `4e835206a8a79a2a068416a30a62c96848429182` passed both tests on
November 16, 2026. It used Linux x86_64, Rust/Cargo 1.99.0, four build jobs,
disabled dev/test debug information, no compiler wrapper, warm dependency
artifacts and the normal shared development host. The two tests were selected
together, with the original 64 MiB extra-RSS threshold and decoded buffer cap.

| Workload | Baseline RSS | Peak VmHWM | Additional RSS | Client transfer | Parent test including setup |
| --- | ---: | ---: | ---: | ---: | ---: |
| 256 MiB | 25,044 KiB | 69,804 KiB | 44,760 KiB | 1,180 ms | 22.576 s |
| 1 GiB | 25,040 KiB | 79,672 KiB | 54,632 KiB | 8,426 ms | 208.100 s |

Both passed streamed byte identity and length verification. These are single
local samples, not hosted reproductions or production throughput measurements.
The local command additionally used `--offline`, explicit `+1.99.0`,
`CARGO_BUILD_JOBS=4`, `CARGO_PROFILE_DEV_DEBUG=0`,
`CARGO_PROFILE_TEST_DEBUG=0`, `RUSTC_WRAPPER=` and an existing
`CARGO_TARGET_DIR`. No allocator setting or memory bound was changed.

This gate remains unqualified on hosted CI until a current-branch run passes;
local results do not establish a cause for the historical failure or qualify
the remaining PostgreSQL/object-store and real-client matrix.

### Integrated cleanup checkpoint (2026-11-16)

An isolated checkout of `013fa01045196a0783e4fdc26a551d14a1d30d20`
passed the following local checkpoint after the SDK, cache, protocol, S3,
server-core, validation and rebuild cleanup. Uncommitted changes in the main
worktree were excluded. Code edits were held during the checkpoint.

| Check | Result |
| --- | --- |
| Combined tests for the seven crates below | 1,062 passed, none skipped |
| SDK/server E2E and Xorb interoperability | 34 passed, one explicitly ignored 1 GiB test skipped |
| Strict Clippy for the seven crates, library and tests | Passed with `-D warnings` |

The E2E run included full/ranged, sequential/unordered and grouped downloads,
metadata upload/reupload/deletion, server Xorb byte identity and the 256 MiB
streamed byte-identity/RSS gate. That memory child reported baseline RSS
25,348 KiB, peak VmHWM 80,864 KiB and additional RSS 55,516 KiB, below the
unchanged 65,536 KiB threshold. This is one local sample; it does not explain
the historical hosted failure above. The ignored 1 GiB test was not run here.

The shared Linux development host used warm artifacts, four build jobs,
disabled dev/test debug information, no compiler wrapper, Rust 1.99.0 for
tests and Rust 1.100.0 for Clippy. Docker 29.2.1 was available, with Redis
containers observed during the cache tests. The crate and E2E commands were
started together; this was correctness verification, not a controlled timing
or throughput comparison.

Reproduce with an existing target directory of your choice:

```bash
export RUSTC_WRAPPER=
export CARGO_BUILD_JOBS=4
export CARGO_PROFILE_DEV_DEBUG=0
export CARGO_PROFILE_TEST_DEBUG=0
cargo +1.99.0 nextest run --offline --locked \
  -p sdx -p shardline-cache -p shardline-protocol -p shardline-s3-adapter \
  -p shardline-server-core -p shardline-validation -p shardline-rebuild
cargo +1.99.0 nextest run --offline --locked --manifest-path e2e/Cargo.toml \
  --all-features --test sdk_client_e2e --test sdk_xorb_interop \
  --no-fail-fast --success-output final --test-threads 2
cargo +1.100.0 clippy --offline --locked \
  -p sdx -p shardline-cache -p shardline-protocol -p shardline-s3-adapter \
  -p shardline-server-core -p shardline-validation -p shardline-rebuild \
  --lib --tests -- -D warnings
```

This checkpoint does not cover the entire workspace, hosted CI, or the
PostgreSQL/object-store production topology. Those qualification gaps remain
open; the local 256 MiB pass is not a replacement for the hosted RSS gate.

A follow-up at `201699a1bf444b06eaa825d8a2c43024767772be` held SDK code
fixed and repeated the same E2E command after the cache-write, upload-buffer,
credential-resolution and session cleanup. All 34 tests passed in 119.477 s;
the ignored 1 GiB case remained skipped. The 256 MiB child reported baseline
RSS 25,608 KiB, peak VmHWM 79,164 KiB and additional RSS 53,556 KiB against
the unchanged 65,536 KiB threshold (1,083 ms transfer; 21.945 s parent test).
The same local build settings above were used. The SDK's 344 unit/mock tests
and SDK-only strict Clippy also passed; the other six crate suites were not
repeated for this follow-up. These single shared-host samples do not measure
the individual changes' memory savings or resolve hosted qualification.

A broader follow-up at `108e5669aeb21d20a8794b918f2c100a5ad438fd`
held code fixed and repeated all three commands above, adding
`--run-ignored all` to the E2E command to include the 1 GiB case. The seven
crate suites passed all 1,055 tests with none skipped, and strict Clippy
passed. All 35 SDK/server E2E and Xorb interoperability tests passed with
none skipped in 278.806 s. The same local build settings were used.

| Isolated client workload | Baseline RSS (KiB) | Peak VmHWM (KiB) | Additional RSS (KiB) | Client transfer (ms) |
| --- | ---: | ---: | ---: | ---: |
| 256 MiB | 24,620 | 68,432 | 43,812 | 1,126 |
| 1 GiB | 24,464 | 75,208 | 50,744 | 8,227 |

Both workloads checked every streamed byte and the total length, retaining
the unchanged 65,536 KiB additional-RSS threshold. The parent tests took
21.467 s and 206.160 s respectively, including fixture ingestion; these
elapsed times are not download-throughput measurements. These shared-host
samples do not isolate any individual optimization, explain the historical
hosted failure, or qualify the production PostgreSQL/object-store topology.

### Storage and cache checkpoint (2026-11-16)

Source `f120dc00f8e2beeac8f6c30ff79101d9b8e4dcd7` was held fixed for a local
follow-up after the storage and cache cleanup. The combined `shardline-storage`,
`shardline-cache`, `sdx` and `shardline-server-core` suites passed 1,072 tests;
three default-ignored storage tests were skipped. The server's 31 selected
`reconstruction_cache::tests::` tests also passed; its other 3,197 library tests
were filtered out. Strict Clippy passed for the four complete crate selections.

The run used the same shared Linux development host, four build jobs, an empty
`RUSTC_WRAPPER`, disabled dev/test debug information, existing target caches,
Rust/Cargo 1.99.0 for tests and 1.100.0 for strict Clippy. Docker prerequisites
were required for the storage and Redis integration fixtures. Reproduce the
selected checks from the repository root:

```bash
export RUSTC_WRAPPER= CARGO_BUILD_JOBS=4 \
  CARGO_PROFILE_DEV_DEBUG=0 CARGO_PROFILE_TEST_DEBUG=0
SHARDLINE_REQUIRE_NATIVE_CLIENTS=1 cargo +1.99.0 nextest run --offline --locked \
  -p shardline-storage -p shardline-cache -p sdx -p shardline-server-core
SHARDLINE_REQUIRE_NATIVE_CLIENTS=1 cargo +1.99.0 nextest run --offline --locked \
  -p shardline-server --lib -E 'test(reconstruction_cache::tests::)'
cargo +1.100.0 clippy --offline --locked \
  -p shardline-storage -p shardline-cache -p sdx -p shardline-server-core \
  --lib --tests -- -D warnings
SHARDLINE_REQUIRE_NATIVE_CLIENTS=1 cargo +1.99.0 nextest run --offline --locked \
  --manifest-path e2e/Cargo.toml --all-features \
  --test sdk_client_e2e --test sdk_xorb_interop --run-ignored all \
  --no-fail-fast --success-output final --test-threads 2
```

The SDK/server E2E and Xorb interoperability run passed all 35 tests with none
skipped in 286.421 s, including the ignored 1 GiB workload. Both isolated client
workloads checked byte identity and length, and met the unchanged 65,536 KiB
additional-RSS limit:

| Isolated client workload | Baseline RSS (KiB) | Peak VmHWM (KiB) | Additional RSS (KiB) | Client transfer (ms) |
| --- | ---: | ---: | ---: | ---: |
| 256 MiB | 24,900 | 68,408 | 43,508 | 1,238 |
| 1 GiB | 24,580 | 76,052 | 51,472 | 8,239 |

The parent tests took 22.166 s and 212.319 s, including fixture ingestion.
These are local regression checks on a shared development host, not controlled
measurements of an individual optimization or production throughput. The full
server suite, production PostgreSQL/object-store topology and hosted memory
qualification remain outside this checkpoint. The historical hosted RSS failure
is still unexplained by these local passes.

### SDK and cache follow-up checkpoint (2026-11-16)

Source `c7f478d0ec12a01a4428dcc12ca0e84442d0c9b3` was held fixed while
repeating the four-crate, server-cache and SDK/server E2E commands above after
the async storage bridge, range-copy, frontend-test and SDK cleanup. The same
shared Linux host, toolchains, build configuration and required Docker fixtures
were used. The four-crate selection passed 1,047 tests with three default-ignored
storage tests skipped. All 31 selected server cache tests passed (3,197 other
library tests filtered out), and strict Clippy passed for the four crates.

All 35 SDK/server E2E and Xorb interoperability tests passed with none skipped
in 283.931 s, including the ignored 1 GiB workload. Both isolated clients checked
byte identity and length and met the unchanged 65,536 KiB additional-RSS gate:

| Isolated client workload | Baseline RSS (KiB) | Peak VmHWM (KiB) | Additional RSS (KiB) | Client transfer (ms) |
| --- | ---: | ---: | ---: | ---: |
| 256 MiB | 24,640 | 76,432 | 51,792 | 1,244 |
| 1 GiB | 24,624 | 83,236 | 58,612 | 8,071 |

The parent tests took 22.320 s and 209.425 s, including fixture ingestion.
These shared-host samples establish a local regression checkpoint; they do not
isolate individual changes or establish production throughput. The full server
suite, production PostgreSQL/object-store qualification and historical hosted
RSS failure remain outside these passing checks.

### Xet core and SDK cleanup checkpoint (2026-11-16)

Source `30b2f585eee90a4cdfa6ff165a251fcece3ffeec` was held fixed after the
codec, metadata, cache and SDK upload cleanup, including bounded file hashing
with fixed-size merge buffers, direct single-chunk hashes and removal of the
extra BG4 slice-output copy. The combined `shardline-xet-core`, `sdx` and
`shardline-xet-adapter` suites passed 1,086 tests; the adapter's explicitly
ignored Linux normalization I/O diagnostic remained skipped. The lower test
count reflects consolidation of duplicated wrappers into the owning modules,
with complete-record, wire-size, truncation and error-payload assertions.
Strict Clippy passed for these three crates. The same shared-host build settings
and toolchains described above were used.

The SDK/server E2E command above, with `--run-ignored all`, passed all 35 tests
with none skipped in 282.131 s. Both isolated clients verified byte identity and
length and met the unchanged 65,536 KiB additional-RSS limit:

| Isolated client workload | Baseline RSS (KiB) | Peak VmHWM (KiB) | Additional RSS (KiB) | Client transfer (ms) |
| --- | ---: | ---: | ---: | ---: |
| 256 MiB | 25,396 | 76,656 | 51,260 | 1,163 |
| 1 GiB | 25,444 | 83,296 | 57,852 | 8,215 |

The parent tests took 22.897 s and 210.467 s, including fixture ingestion.
These local results do not isolate individual changes, establish production
throughput, or explain the historical hosted RSS failure. Full server and
production PostgreSQL/object-store qualification remain outside this checkpoint.

### SDK ownership and lifecycle recheck (2026-11-16)

Source `5088960c` was held fixed while
repeating the complete SDK/server E2E and Xorb interoperability command above,
including `--run-ignored all --no-fail-fast --success-output final` with two
test threads and required native fixtures. This rechecks cache ownership,
buffer permits, chunk placement, reader-failure contracts and direct metadata
response decoding together. Reconstruction normalization now consumes raw
descriptors once per hash and borrows its lookup keys from response terms,
avoiding duplicate raw metadata and repeated owned hash-key allocations. The all-features SDK suite also passed all 335
tests, and strict SDK library/test Clippy passed with `-D warnings`.

All 35 E2E tests passed with none skipped in 306.413 s. Both isolated clients
verified exact byte identity and length and passed the unchanged 65,536 KiB
additional-RSS limit:

| Isolated client workload | Baseline RSS (KiB) | Peak VmHWM (KiB) | Additional RSS (KiB) | Client transfer (ms) |
| --- | ---: | ---: | ---: | ---: |
| 256 MiB | 24,732 | 68,272 | 43,540 | 1,201 |
| 1 GiB | 24,448 | 71,912 | 47,464 | 8,842 |

The parent memory tests took 23.929 s and 228.603 s, including fixture ingestion.
The shared Linux host, Rust 1.99.0 test toolchain, Rust 1.100.0 Clippy toolchain
and unoptimized build settings with debug information disabled match the earlier
checkpoints. These samples do not isolate individual optimizations, establish
production throughput, or explain the historical hosted RSS failure. PostgreSQL
and remote-object-storage qualification are separate from this local SDK check.

This source contains 571,099 tracked Rust lines, down 32,550 (5.39%) from the
603,649-line baseline, counting comments, tests and blank lines. The remaining
closeout work is to finish the focused review of complex modules, qualify one
final source snapshot across the database and object-store gates, investigate
the hosted RSS failure, and measure optimized production-topology performance
and retained storage after retention expiry and GC. These remain open; the SDK
checkpoint does not establish whole-branch or production qualification.

### SDK wire dependency separation (2026-11-16)

The SDK now consumes Xet wire contracts from `shardline-protocol-adapters` with
its default `storage` feature disabled. The server Xet adapter re-exports the
same types, constants and V1-to-V2 conversion, preserving existing server imports
without maintaining duplicate wire definitions. Existing LFS/Bazel consumers
retain their default storage feature. The SDK dependency retains its former
Rust import name through a Cargo package alias.

Compared with source `09f2721d`, the standalone SDK normal dependency graph
(`cargo tree -p sdx --edges normal`) decreases from **338 to 218 unique packages**.
SQLx, SQLite, object_store, Prometheus and the Shardline index/server-core chain
are absent from that graph. This does not shrink server builds or remove any
server feature.

A sequential before/after sample used separate empty target directories,
Rust 1.99.0, `RUSTC_WRAPPER=`, `CARGO_BUILD_JOBS=4` and
`CARGO_PROFILE_DEV_DEBUG=0 CARGO_PROFILE_TEST_DEBUG=0` on the same shared Linux
host. Both ran `cargo test --offline --locked -p sdx --all-features --no-run`:
**50.850 s before, 22.456 s after** (55.8% less elapsed time). This is one sample,
with cached dependency sources and separate compilation artifacts; it is not a
production runtime measurement or a general build-time guarantee.

Validation passed 334 SDK tests, 310 adapter library tests (one default-ignored
test skipped), 19 selected real-server metadata/range/Xorb interoperability tests
(16 other E2E tests filtered out), the all-features CLI build, strict Clippy and
wire-only doctests. The publish-order checker accepted the updated graph.

### SDK/native-storage regression checkpoint (2026-11-16)

Frozen source `812fc7844b987d0c7774b41ad3d037ae9e6d03ac` passed the complete
SDK/server E2E and Xorb interoperability command above, including ignored tests,
required native fixtures and two test threads: **35 passed, none skipped**, in
297.014 s. This rerun covers the accumulated changes through this source,
including native Xet metadata routes with the Hub frontend enabled. It does not
run the entire E2E workspace or the separate PostgreSQL/MinIO gates.

Both isolated clients verified exact byte identity and length and passed the
unchanged 65,536 KiB additional-RSS gate:

| Isolated client workload | Baseline RSS (KiB) | Peak VmHWM (KiB) | Additional RSS (KiB) | Client transfer (ms) |
| --- | ---: | ---: | ---: | ---: |
| 256 MiB | 24,216 | 74,656 | 50,440 | 1,184 |
| 1 GiB | 24,236 | 82,656 | 58,420 | 7,959 |

The parent memory tests took 22.236 s and 212.140 s, including fixture ingestion.
The shared host, toolchains and unoptimized build settings match the preceding
SDK checkpoint. These are regression samples, not production capacity
measurements, and do not explain the historical hosted RSS failure. Database
and remote-object-storage qualification remain separate.

Earlier source `32bf52ae7adc55949afb81203e2f1868abd27cb9` also passed all 35 E2E
tests, 322 SDK library tests, 12 mock conformance tests and strict SDK
library/test Clippy. Its upload changes retain ingestion hashes for immutable
pending chunks and share one Xorb serializer between prehashed and public
inputs; repeated reconstruction terms avoid cloning fetch descriptors before
comparison. The current checkpoint reruns the E2E selection only.

### PostgreSQL cleanup checkpoint (2026-11-16)

Source `bf121d8cfaffa3e8fb0ed3d558d27faeb8cb58e6` passed `scripts/test-postgres.sh`
against a disposable PostgreSQL 16 Alpine container with local object storage.
Current migrations were applied using the CLI built from this source before
starting the gate. `DATABASE_URL`, `SHARDLINE_REQUIRE_NATIVE_CLIENTS=1` and both
pinned recovery executables were configured; the script sets
`SHARDLINE_REQUIRE_POSTGRES_TESTS=1` so missing PostgreSQL fixtures fail rather
than return early. The 1.12.1 and 1.11.3 release archives matched the checksums
in `scripts/shardline/fetch_compatibility_baseline.sh`.

Use the migration setup in `CONTRIBUTING.md`, then run:

```bash
SHARDLINE_REQUIRE_NATIVE_CLIENTS=1 RUSTUP_TOOLCHAIN=1.99.0 RUSTC_WRAPPER= \
  CARGO_PROFILE_DEV_DEBUG=0 CARGO_PROFILE_TEST_DEBUG=0 CARGO_BUILD_JOBS=4 \
  NEXTEST_TEST_THREADS=4 bash scripts/test-postgres.sh
```

| Gate stage | Passed | Test execution time |
| --- | ---: | ---: |
| All-features index library | 813 | 142.432 s |
| PostgreSQL provider-event integration | 2 | 0.123 s |
| All-features server library | 3,281 | 589.459 s |
| Explicitly ignored PostgreSQL copy-integrity and cache-revocation checks | 6 | 4.031 s |
| CLI PostgreSQL migration E2E | 1 | 0.347 s |

All 4,103 selected tests passed. Strict all-features server library/test Clippy
also passed with Rust 1.100.0 and `-D warnings`. These are shared-host,
unoptimized builds with debug information disabled, not throughput measurements.

The first database-backed server run at `b548f594` had 3,280 passes and one
failure: the corrected LFS PATCH returned HTTP 500 after a digest rejection.
That case passed alone against a fresh database. Its test name omitted
`postgres`, excluding it from nextest's existing shared-database coordination
group. Renaming it places it in `postgres-coordination` (confirmed with
`nextest show-config test-groups`); the full gate then passed. The assertion now
includes the error response body if the corrected PATCH fails again. This
supports fixture interference as the explanation without changing production
behavior or weakening the repair assertion.

The default stages still exclude ignored tests (six index and 45 server tests);
only the six explicitly selected server checks above were subsequently enabled.
The provider stage intentionally selects its two PostgreSQL tests. The server
stage also exercises MinIO copy-integrity cases; the standalone integration
targets were run separately below. Full-capacity drills, production throughput
and the historical hosted SDK RSS failure remain outside these checks.

### PostgreSQL cleanup recheck (2026-11-16)

Source `c20dd457` passed the complete
`scripts/test-postgres.sh` gate against a fresh, migrated PostgreSQL 16 Alpine
container. This rechecks the accumulated ingestion, deduplication, download,
cache and CAS cleanup together. It used the same required-fixture settings, cached
checksum-verified recovery executables and Rust 1.99.0 build settings as the
checkpoint above, with nextest's default test concurrency rather than an explicit
`NEXTEST_TEST_THREADS` override. The existing PostgreSQL coordination group still
serializes tests that share database-wide maintenance locks.

| Gate stage | Passed | Test execution time |
| --- | ---: | ---: |
| All-features index library | 813 | 112.070 s |
| PostgreSQL provider-event integration | 2 | 0.106 s |
| All-features server library | 3,223 | 537.775 s |
| Explicitly ignored PostgreSQL copy-integrity and cache-revocation checks | 6 | 3.450 s |
| CLI PostgreSQL migration E2E | 1 | 0.276 s |

All 4,045 selected tests passed. Strict all-features server and CLI library/test Clippy
also passed with Rust 1.100.0 and `-D warnings`. The default index and server
stages excluded six and 45 ignored tests respectively; the subsequent stage
enabled only the six specified server checks. The provider stage selected its
two PostgreSQL tests. These runs do not cover every ignored test or replace the
separate integration targets.

The snapshot contains 571,099 tracked Rust lines, down 32,550 (5.39%) from
the 603,649-line baseline. `git grep` counts were independently checked against
each tracked Rust blob. Counts include tests, comments and blank lines, and
exclude uncommitted files. Fewer tests after consolidation do not by themselves
establish equivalent coverage; the focused contracts and integration checks
remain necessary.

An explicit `cargo +1.99.0 build --offline --locked -p shardline --all-features`
also passed. Before this checkpoint, the same command at `b9c6cdd5` failed with
a compiler query-depth overflow in the concurrent-upload benchmark. Restoring
the boxed protocol-reuse future fixed that build without increasing compiler
limits or changing lookup behavior. The prior server tests and Clippy run had
not detected the downstream code-generation failure.

These are local functional checks on a shared development host. The timings
are not a controlled performance comparison. Production throughput, unit costs,
full-capacity drills and the historical hosted SDK RSS failure remain open.

### MinIO integration cleanup checkpoint (2026-11-16)

At source `439144a3`, the storage and server integration targets passed all
157 tests with zero skipped in 200.304 s:

| Integration target | Passed |
| --- | ---: |
| Server `postgres_s3_e2e_http` | 52 |
| Server `s3_integration` | 69 |
| Storage `s3_integration` | 36 |

```bash
SHARDLINE_REQUIRE_NATIVE_CLIENTS=1 RUSTC_WRAPPER= \
  CARGO_PROFILE_DEV_DEBUG=0 CARGO_PROFILE_TEST_DEBUG=0 CARGO_BUILD_JOBS=4 \
  cargo +1.99.0 nextest run --offline --locked \
  -p shardline-storage -p shardline-server --all-features \
  --test s3_integration --test postgres_s3_e2e_http \
  --no-fail-fast --success-output final --test-threads 4
```

The required-fixture setting prevents unavailable Docker services from silently
skipping tests. Fixtures created disposable PostgreSQL and pinned MinIO
containers, then removed them. These targets cover storage operations and
protocol HTTP behavior, including overlapping LFS ranges streamed from S3 and
OCI upload and retrieval.

A focused library run of
`test(copy_integrity::minio_) | test(copy_integrity::postgres_minio_)` also
passed all three selected tests in 13.624 s with one test thread. These check
source replacement during an in-flight copy and reconciliation of a disconnected
copy-part request through list-parts, including PostgreSQL plus MinIO. They are
regular tests, already included in the preceding all-features server checkpoint;
`--run-ignored only` does not select them.

These are local functional regression results on the same shared development
host, not production-scale latency, throughput, retention-expiry or cost
measurements. They do not resolve the historical hosted SDK RSS failure.

## Shared protocol chunk reuse qualification

The shared ingestion path now consults the existing scoped native chunk index,
verifies the source Xorb through the existing descriptor recovery code, and
records references to its members. It packs new chunks instead of repacking
verified existing members. Native dedup discovery and raw-protocol ingestion
share one source-selection implementation, including repository visibility and
pending-delete checks. Publication continues through the existing durable
content and transactional reference checks.

Reproduce the local storage qualification with `hf_xet==1.7.0` installed:

```bash
python scripts/shardline/benchmark_protocol_dedup.py \
  target/debug/shardline /tmp/shardline-dedup-new-output
```

Measured on 2026-11-14: 32 independently edited versions of one deterministic
4 MiB file, each with a distinct 4 KiB replacement, 64 KiB CDC target, fresh
metadata and storage per protocol. Total retained logical content: 134,217,728
bytes. Native uploads use one warm stock Xet session; basic LFS explicitly
negotiates the basic adapter. S3 uses its HTTP frontend with bearer auth.

| Frontend | Xorb bytes after GC | All object bytes after GC | Verified reads after GC |
| --- | ---: | ---: | ---: |
| Native Xet | 6,984,571 | 7,025,522 | 32 |
| S3 | 6,984,691 | 6,984,810 | 32 |
| Basic Git LFS | 6,984,691 | 6,984,810 | 32 |

Revalidated on 2026-11-15 at `df18558f` after enforcing explicit repository
reuse domains. The same repository-scoped HTTP benchmark reproduced every byte
count in the table and all 96 post-GC downloads. S3 and basic LFS also retained
a readable final version after deleting its source versions and running GC.

All object bytes include a 119-byte GC control object; native Xet additionally
retains 40,832 bytes of shard metadata. They exclude the metadata database,
filesystem allocation overhead and client caches. Native verification uses a
separate process and an empty download cache. For S3 and LFS, deleting the first
31 objects and running GC again also preserved a verified download of the last
version, which still references shared source containers. Whole-container
retention explains why this second GC did not reduce their physical footprint.

This qualifies physical reuse on this workload, not throughput, multi-replica
behavior, arbitrary workload savings or a paired historical performance gain.
Existing containers without native chunk-index entries need the existing index
rebuild/backfill machinery before lookup can discover them. Storage tests also
exercise the S3-compatible object-store fixture; these measurements use local
physical storage. Benchmark output includes inventories and per-lane logs.

### Complete local distributed-integrity gate (2026-11-15)

The existing `scripts/shardline/run_distributed_integrity_gate.sh` completed
successfully from clean commit `28c0f227e6d62b176b53f71c5aaf6dcf65091855`.
Every deployment and multi-node test, including ignored qualification cases,
executed. The script also verified the expected test counts and rejected runtime
prerequisite skips and panic markers.

| Stage | Result | Test elapsed time |
| --- | --- | ---: |
| Deployment faults and compatibility | 50 passed, 0 skipped | 482.716 s |
| Split-role traffic and probe contracts | 8 passed, 0 skipped | 22.583 s |

The complete command, including build and prerequisite preparation, took
531.290 seconds. These are local qualification elapsed times, not throughput
or service latency measurements.

The gate froze an all-features dev executable built with Rust
`1.99.0 (b940084d7 2026-09-28)`, four build jobs, no compiler wrapper, and dev
and test debug information disabled. Its SHA-256 was
`2ba732267f5766de8d196975d885de875281ccaaa5a8a847cf2759aa81062372`, unchanged
after the run. This is separate from the optimized release executable qualified
below. The adjacent release was checksum-pinned v1.12.1. Recorded clients were
Git 2.52.0, `huggingface_hub==2.2.0`, and `hf_xet==1.7.0`.

Deployment coverage includes PostgreSQL/MinIO/Redis outages, actual network
partitions and packet duplication/reordering, clock skew, mixed-version
rollout/rollback, durable resumable uploads, lost remote-delete acknowledgements,
GC takeover fencing, restricted grants, native source reclamation, Git atomic
publication, and recovery of maintenance evidence. Some compatibility cases
exercise local storage; the gate is not uniformly a remote-storage workload.

The eight split-role cases comprise five API/transfer traffic drills and three
probe contracts. Their servers run as in-process tasks sharing local SQLite and
filesystem storage, with proxy-level partition injection. A multi-host
PostgreSQL/S3 split-role topology still needs separate qualification. This run
also does not establish independent CI, production capacity, or customer unit
costs. The measured PostgreSQL/MinIO throughput and physical-reuse workloads
remain separate results below.

With Docker, Nextest, the pinned Python clients on `PATH`, and the clock library
available as described in [the distributed gate prerequisites](../CONTRIBUTING.md#distributed-integrity-qualification),
reproduce from that commit with:

```bash
env RUSTC_WRAPPER= CARGO_PROFILE_DEV_DEBUG=0 CARGO_PROFILE_TEST_DEBUG=0 \
  CARGO_BUILD_JOBS=4 SHARDLINE_FAKETIME_LIBRARY=/path/to/libfaketime.so.1 \
  bash scripts/shardline/run_distributed_integrity_gate.sh /private/evidence/distributed
```

The output retains frozen binaries, checksums, build records, client versions,
and complete stage logs. This gate remains pinned to its recorded source revision;
the source inventory above is refreshed independently.

### Distributed-integrity gate after shared parsing and cache refactors (2026-11-15)

Repeated the same gate at clean source commit
`7e3c77a5d85616e47b8017eecb51a9b804a0f415`, including the later shared Xorb
metadata, reconstruction-cache decoding, allocation-free JWT partitioning, and
consolidated test contracts. The script completed successfully and rejected no
runtime skips or panic markers:

| Stage | Result | Test elapsed time |
| --- | --- | ---: |
| Deployment faults and compatibility | 50 passed, 0 skipped | 470.710 s |
| Split-role traffic and probe contracts | 8 passed, 0 skipped | 22.549 s |

Total driver time, including build and released-baseline preparation, was
533.167 seconds. The frozen all-features dev executable had SHA-256
`e8540beea20f26bcf8a25021a4620f37a287f48e2feb4a573247d4281e433c5f`,
verified unchanged after the tests. The script checksum, compiler/profile settings,
Git version, Python clients, and v1.12.1 release baseline matched the earlier gate.
The retained evidence includes source revision, script and executable checksums,
client versions, compiler artifacts, and complete deployment and split-role logs.
Reproduce with the preceding command at this pinned revision.

This rerun qualifies the later refactors against the existing local fault gate.
It retains the earlier scope limits: the split-role servers share local SQLite
and filesystem storage, some compatibility cases use local storage, and the
result does not establish a multi-host PostgreSQL/S3 topology, optimized-release
performance, independent hosted CI, or production capacity.

### Distributed-integrity gate after protocol cleanup (2026-11-15)

Repeated the complete gate at clean commit `6823c999a2c09270e33d8cb254557cc1632ad8ae`,
including the shared protocol/PostgreSQL fixtures, bounded LFS stream handling,
S3 bucket dispatch, and OCI read/upload-response consolidation.

| Stage | Result | Test elapsed time |
| --- | --- | ---: |
| Deployment faults and compatibility | 50 passed, 0 skipped | 491.222 s |
| Split-role traffic and probe contracts | 8 passed, 0 skipped | 22.555 s |

Total driver time was 552.597 seconds. The all-features dev executable was
frozen before testing and its SHA-256 remained
`4695b202a047e49164aa5911ad60b757e6c46cdf294f41967bc59a8f1a0ec7c3`.
The gate script checksum remained
`3e417512287358e0a0db9614418de1e265206341aa18b3cbfb758e89fee9d312`.
The run used Rust 1.99.0, four build jobs, disabled dev/test debug information,
and no compiler wrapper. Source revision, build artifacts, executable checksums,
client versions, and complete logs were retained. Reproduce using the earlier
gate command at this pinned revision.

The gate rejected runtime skip and panic markers. Its scope remains the same:
local deployment faults include PostgreSQL/MinIO cases, while the multinode
suite uses in-process roles with local SQLite/filesystem storage. This does not
establish a multi-host PostgreSQL/S3 deployment, independent hosted CI,
optimized-release performance, or production capacity.

### Distributed-integrity gate after shared protocol fixtures (2026-11-15)

Repeated the complete local gate at clean commit
`c64bc0f847cc2081c2ca96bc058af5a068835bab`, after the LFS range-parser fix,
shared OID validation, shared Bazel/LFS HEAD responses, protocol fixture
consolidation and test layout changes.

| Stage | Result | Test elapsed time |
| --- | --- | ---: |
| Deployment faults and compatibility | 50 passed, 0 skipped | 472.911 s |
| Split-role traffic and probe contracts | 8 passed, 0 skipped | 22.560 s |

Total driver time was 537.467 seconds. The all-features dev executable was
frozen before testing; its SHA-256 remained
`27b7b29690946ba57f78185b0e5d55cd634d1a9cfb6055e386ba3994043221a7`.
The gate script checksum remained
`3e417512287358e0a0db9614418de1e265206341aa18b3cbfb758e89fee9d312`.
The run used Rust 1.99.0, four build jobs, disabled dev/test debug information,
and no compiler wrapper. Revision metadata, build artifacts, client versions,
checksums and complete logs were retained. Reproduce with the earlier gate
command at this pinned revision.

The gate checked exact test counts and rejected runtime skip and panic markers.
It covers local deployment faults, including PostgreSQL/MinIO recovery and
released-version rollback. The multinode suite uses in-process roles and local
SQLite/filesystem storage. This result does not establish a multi-host
PostgreSQL/S3 topology, independent hosted CI, optimized-release performance or
production capacity.

### Distributed-integrity gate after multipart buffering changes (2026-11-15)

The complete local gate passed at clean commit
`5b056cb60319bcf3941a2bf203665c6431c39450`, including the OCI multipart
prefix-removal change, S3 AWS-chunked split buffers, shared query parsing and
LFS error responses.

| Stage | Result | Test elapsed time |
| --- | --- | ---: |
| Deployment faults and compatibility | 50 passed, 0 skipped | 470.500 s |
| Split-role traffic and probe contracts | 8 passed, 0 skipped | 22.602 s |

Total driver time was 532.198 seconds. The frozen all-features dev executable
retained SHA-256
`93874312aa9e911c866073585863e8c5aec4684cdb4326a8855211f0e99dad4a`.
The gate script checksum and build settings match the preceding qualification:
Rust/Cargo 1.99.0, four build jobs, disabled dev/test debug information and no
compiler wrapper. Exact test counts were checked and runtime skip/panic markers
were rejected. Revision metadata, build/client versions and complete logs were
retained. Reproduce with the earlier gate command at this pinned revision.

This includes real local PostgreSQL/MinIO fault drills and released-version
upgrade/rollback checks. The multinode suite still uses in-process roles with
local SQLite/filesystem storage. It does not establish multi-host PostgreSQL/S3
qualification, independent hosted CI, optimized-release throughput or capacity.

### PostgreSQL/MinIO GC recovery qualification (2026-11-15)

Four existing deployment fault drills passed against a frozen binary built from
clean commit `45fd33b484df17ec439bb3d5606a9bee97d7b646`, using real local
PostgreSQL and MinIO containers. The acknowledgement drills also provision Redis.
The binary used Rust `1.99.0 (b940084d7 2026-09-28)`, the dev profile with debug
information disabled, and all CLI features. Its SHA-256 was
`efa91c53f87ceec68820bcfafb2b629a94e2d360120968e288da6cc23ba975a5`.

| Existing drill | Result | Test elapsed time |
| --- | --- | ---: |
| `native_source_gc_sigkill_preserves_live_bytes_and_expired_orphan_recovery` | Passed | 16.955 s |
| `drill_gc_applied_remote_delete_with_lost_acknowledgement_is_not_replayed` | Passed | 12.016 s |
| `drill_gc_delayed_delete_rejects_hold_after_takeover` | Passed | 16.511 s |
| `drill_gc_saved_reply_recovers_after_database_outage` | Passed | 42.889 s |

These cover process death during a source read, preservation of referenced
native content, reclamation of an expired orphan after restart, lost remote
delete acknowledgements, deletion takeover fencing, and recovery of a saved
reply after a database outage. Timings include fixture setup and deliberate
fault waits; they are not upload latency or throughput measurements.

To repeat from that clean commit, with Docker and cargo-nextest available:

```bash
export RUSTC_WRAPPER=
export CARGO_PROFILE_DEV_DEBUG=0 CARGO_PROFILE_TEST_DEBUG=0
export CARGO_BUILD_JOBS=4
cargo build --locked --all-features -p shardline
# Freeze the executable before compiling the server test harness.
qualification_output=$(mktemp -d)
cp target/debug/shardline "$qualification_output/shardline"
export CARGO_BIN_EXE_shardline="$qualification_output/shardline"
export SHARDLINE_REQUIRE_NATIVE_CLIENTS=1 SHARDLINE_CHAOS_DEPLOYMENT=1
cargo nextest run --locked -p shardline-server --all-features \
  --test deployment_chaos \
  -E 'test(native_source_gc_sigkill_preserves_live_bytes_and_expired_orphan_recovery) | test(drill_gc_applied_remote_delete_with_lost_acknowledgement_is_not_replayed) | test(drill_gc_delayed_delete_rejects_hold_after_takeover) | test(drill_gc_saved_reply_recovers_after_database_outage)' \
  --test-threads 1 --success-output immediate --failure-output immediate
```

If `CARGO_TARGET_DIR` is configured, copy the binary from that target directory
instead. The recorded run used a shared target directory and ran the source-GC
drill separately from the three acknowledgement drills. All four selected tests
executed; other deployment tests were excluded by the filter. No selected test
reported a missing-prerequisite skip.

This is targeted local fault qualification, not the complete
[distributed integrity gate](../CONTRIBUTING.md), independent CI evidence, or
production-scale qualification. Concurrent cross-protocol uploads, multi-tenant
isolation under load, and PostgreSQL/object-store throughput and read
amplification still require a separate measured run. The local physical-reuse
benchmark above remains a separate result.

### PostgreSQL/MinIO upload recovery qualification (2026-11-15)

Four more existing deployment drills passed against the same frozen `45fd33b4`
binary and real PostgreSQL/MinIO topology described above:

| Existing drill | Result | Test elapsed time |
| --- | --- | ---: |
| `drill_deploy_a_postgres_kill_mid_upload_no_lost_commits` | Passed | 36.478 s |
| `drill_deploy_b_minio_kill_mid_upload_durability` | Passed | 12.019 s |
| `drill_deploy_postgres_kill_mid_lfs_patch` | Passed | 14.425 s |
| `drill_deploy_postgres_kill_mid_s3_multipart` | Passed | 15.204 s |

The S3 upload drills verify that acknowledged content survives dependency
outages, in-flight failures are handled, and service recovers. The LFS PATCH
and S3 multipart drills verify durable resumable state and byte-exact content
after PostgreSQL recovery. These are fault-drill elapsed times, not performance
measurements.

After the build and environment setup in the previous subsection, reproduce
this selection with:

```bash
cargo nextest run --locked -p shardline-server --all-features \
  --test deployment_chaos \
  -E 'test(drill_deploy_a_postgres_kill_mid_upload_no_lost_commits) | test(drill_deploy_b_minio_kill_mid_upload_durability) | test(drill_deploy_postgres_kill_mid_lfs_patch) | test(drill_deploy_postgres_kill_mid_s3_multipart)' \
  --test-threads 1 --success-output immediate --failure-output immediate
```

All four selected tests executed and passed in 78.128 seconds overall; 46 other
deployment tests were excluded by the filter. No selected test reported a
missing-prerequisite skip. This extends the local recovery evidence; it does
not qualify the complete distributed integrity gate or concurrent throughput.

### Additional resumable-upload recovery checks (2026-11-15)

The frozen `128f7c5eea9d2807b97ef3299d333c9ddae05f72` ingestion candidate
(SHA-256 `f037e781827085069d6887a98849d7f413d9d0110b6b67f704ef30ba7c2079b4`)
was exercised against real local PostgreSQL and MinIO containers using the
existing deployment harness:

| Existing drill | Result | Test elapsed time |
| --- | --- | ---: |
| `drill_deploy_minio_kill_mid_lfs_patch_staging` | Passed | 15.393 s |
| `drill_deploy_postgres_kill_mid_oci_blob_upload` | Passed | 48.234 s |
| `drill_deploy_server_kill_during_s3_upload_part_copy` | Passed after fixing the test proxy | 16.160 s |

The first two checks verify resumable staging and byte-exact completion after
object-store or database recovery. The part-copy check kills the real server
while a source read is deliberately paused, verifies that no partial part was
published, then retries and checks the complete destination bytes.

The initial part-copy run timed out during multipart completion with both the
candidate and the earlier `45fd33b4` executable. The fault proxy serialized all
connections: a large response could block its only worker while the streaming
consumer needed another object through that same proxy. The shared proxy now
serves connections concurrently and joins its connection workers on shutdown.
The existing crash drill then passed with its original request timeout and
assertions. No server or ingestion code changed for this fixture correction.

Reproduce these checks after the build/environment setup above, pointing
`CARGO_BIN_EXE_shardline` at the frozen candidate:

```bash
cargo nextest run --locked -p shardline-server --all-features \
  --test deployment_chaos \
  -E 'test(drill_deploy_minio_kill_mid_lfs_patch_staging) | test(drill_deploy_postgres_kill_mid_oci_blob_upload) | test(drill_deploy_server_kill_during_s3_upload_part_copy)' \
  --test-threads 1 --success-output immediate --failure-output immediate
```

All three selected tests passed together in 79.788 seconds with the final proxy
implementation; 47 other deployment tests were excluded by the filter. No
selected test reported a runtime prerequisite skip. These elapsed times include
fixture setup and fault waits on a shared host running another qualification;
they are not latency or throughput measurements.

A fourth attempted check, `drill_deploy_partition_during_lfs_patch_repair`,
failed before fault injection because the required `nicolaka/netshoot:v0.13`
image was unavailable locally and Docker could not resolve its registry. The
subsequent release-mode qualification below resolved that prerequisite and
executed the partition drill successfully.

### Cleanup candidate deployment qualification (2026-11-16)

The follow-up PostgreSQL gate at
`96da1316f02a41fce15b9a647011ba68995f00dc` used a fresh disposable PostgreSQL 16 database,
the candidate migrations, required PostgreSQL/native-client test modes, and the
released v1.12.1 and v1.11.3 recovery fixtures. `scripts/test-postgres.sh` exited
successfully: 813 index library tests, two selected provider-event tests, 3,220
default server library tests, six explicitly selected ignored PostgreSQL
contracts, and one migration E2E test passed (4,042 executed tests total).
Default ignored tests and name-filter exclusions remain outside these counts;
this was not an all-ignored workspace run. The owned database was removed.

The OCI follow-up source `864d11621d5d97981c25dd3be60e973cc0ce7a6c` also
passed an all-features release build. Its frozen executable SHA-256 was
`93bd48c1575904f1d87c2afa149bf6d7651a544db975a54ff5c18ac1451454a0`.
All 13 selected storage-copy maintenance cases passed in 85.150 seconds, and
both selected OCI deployment cases passed in 18.139 seconds (PostgreSQL failure
during upload and lost GC deletion acknowledgement). No selected case reported
a runtime prerequisite skip; other tests were excluded by the filters.


Clean source commit `683916e8c4330363f711eaad236af917db0d46ca` passed an
all-features CLI release build using Rust `1.99.0 (b940084d7 2026-09-28)`,
four build jobs and the workspace's default release profile (optimization level
3, thin LTO, one codegen unit, panic abort). The build took 7m 17s on a shared
host; this is not a controlled build-time comparison. The frozen executable's
SHA-256 was
`b8f1126d02d32063e14c94a6030b51a638518d3d3c493c0ff98fbab1da9704e7`.

All 51 `deployment_chaos` cases passed, including nine ignored qualification
cases, in 544.928 seconds with zero skipped tests. The harness ran disposable
PostgreSQL/MinIO/Redis stacks and used the frozen release CLI, the checksum-pinned
v1.12.1 baseline, `libfaketime`, `huggingface_hub==2.2.0` and `hf_xet==1.7.0`.
Coverage includes upload interruption, network faults, GC acknowledgement and
takeover, mixed-version upgrade/rollback, native protocol history, atomic Git
publication, read-only maintenance and tracker replacement.

Separately, all eight `multinode_chaos` cases passed in 24.729 seconds with zero
skipped tests. That suite runs server roles in-process in the test profile; its
result does not establish optimized CLI throughput. Both logs passed explicit
checks for runtime prerequisite skips and task panics. The frozen CLI checksum
was unchanged after the run, and the disposable deployment stacks were removed.

Reproduction uses the prerequisites in
[the distributed-integrity gate](../CONTRIBUTING.md#distributed-integrity-qualification).
Set `CARGO_BIN_EXE_shardline` to the frozen all-features release executable,
`SHARDLINE_N_MINUS_ONE_BINARY` to the verified v1.12.1 executable,
`SHARDLINE_FAKETIME_LIBRARY` to the clock-skew library, and place the pinned
Python clients on `PATH`. Then run:

```bash
SHARDLINE_REQUIRE_NATIVE_CLIENTS=1 SHARDLINE_CHAOS_DEPLOYMENT=1 \
  cargo nextest run --locked -p shardline-server --all-features \
  --test deployment_chaos --run-ignored all --test-threads 1 --no-fail-fast \
  --success-output immediate --failure-output immediate
SHARDLINE_REQUIRE_NATIVE_CLIENTS=1 \
  cargo nextest run --locked -p shardline-server --all-features \
  --test multinode_chaos --run-ignored all --test-threads 1 --no-fail-fast \
  --success-output immediate --failure-output immediate
```

This is local deployment fault qualification, not a full workspace test run,
hosted CI qualification, a resolution of the historical hosted SDK RSS failure,
or a production-scale throughput or cost measurement.

### Release-mode maintenance and LFS partition qualification (2026-11-15)

An all-features CLI built from clean commit
`98ff78d4e7bcdb523da95fc06590c6468ab1b671` passed the workspace's default
release build (optimization level 3, thin LTO, one codegen unit, panic abort),
using Rust `1.99.0 (b940084d7 2026-09-28)` and four build jobs. The frozen
executable's SHA-256 was
`59f71f524235b758f5ef5cfa2e16fcc048d580cc574775ece3d09236a452b5e8`.

The maintenance-copy cases used that executable, the checksum-verified released
v1.12.1 executable, and the historical archive producer specified in
[the integration prerequisites](../CONTRIBUTING.md#full-docker-integration-prerequisites).
The archive producer was built from
`a2f343963f0105e6c89fad8c6c76d150211c648a` with dev debug information disabled;
its frozen executable's SHA-256 was
`146cf17c8eadbe3af8444ee4fb56ea34f9b450ab32685a2d31156dc08dfa75d2`.

| Existing selection | Result | Test elapsed time |
| --- | --- | ---: |
| All 13 `maintenance_profiles::storage_copy::` cases | Passed | 82.229 s total |
| `drill_deploy_partition_during_lfs_patch_repair` | Passed | 13.078 s |

The maintenance cases cover local-to-S3 and S3-to-S3 interruption, accepted PUT
and saved-report recovery, termination during source inventory, unsafe history
paths, unrelated PostgreSQL configuration, and inspection of historical and
released copy evidence without replay. They use disposable MinIO fixtures.
The partition drill uses PostgreSQL/MinIO and real packet loss: the overlapping
LFS PATCH fails while metadata is unreachable, then completion after healing
returns byte-exact content. Timings include setup and deliberate fault waits.

The initial broader consumer run had omitted its required CLI environment and
therefore failed all 13 maintenance-copy cases before exercising them. The
corrected selection above passed every case with no runtime prerequisite skips;
60 unrelated HTTP tests were excluded. The other selection excluded 49
deployment tests. These are targeted local results, not a passing full
integration suite, distributed-integrity gate, or independent CI result.

With the three executable variables from the linked prerequisites configured,
reproduce with:

```bash
cargo nextest run --locked -p shardline-server --all-features \
  --test s3_e2e_http -E 'test(maintenance_profiles::storage_copy::)' \
  --run-ignored all --test-threads 1 --success-output immediate --failure-output immediate
SHARDLINE_REQUIRE_NATIVE_CLIENTS=1 SHARDLINE_CHAOS_DEPLOYMENT=1 \
  cargo nextest run --locked -p shardline-server --all-features \
  --test deployment_chaos -E 'test(drill_deploy_partition_during_lfs_patch_repair)' \
  --test-threads 1 --success-output immediate --failure-output immediate
```

The missing `nicolaka/netshoot:v0.13` prerequisite was loaded using anonymous
Skopeo access to Docker Hub, with source digest
`sha256:a20c2531bf35436ed3766cd6cfe89d352b050ccc4d7005ce6400adf97503da1b`.
The existing drill then ran unchanged against the preloaded image.

### Concurrent S3 and GC measurements (2026-11-15)

The existing `validate_performance.py` harness completed 12 lanes against the
same frozen `45fd33b4` all-features dev binary used above. Each lane used fresh
PostgreSQL metadata and a MinIO bucket, 32 objects of 1 MiB, eight concurrent
clients, and one or two resource-limited API replicas (one CPU and 1 GiB each).
There were three repetitions per dataset/replica combination. Replica order and
mixed-workload/GC order alternate across repetitions. The unique dataset is
deterministic incompressible content; repeated content has four identical
copies of each of eight distinct objects.

All lanes passed cross-replica mixed-workload reads and final byte comparisons:
1,728 post-GC reads in total. Fourteen GC processes completed across the twelve
maintenance workloads; each workload had an overlapping completed collector.
MinIO trace counts were checked against independent server API counters.

Median throughput across three repetitions, in MiB/s:

| Data | Replicas | Initial PUT-only ingest | Mixed PUT/GET | Mixed PUT/GET with GC |
| --- | ---: | ---: | ---: | ---: |
| Unique | 1 | 16.24 | 41.86 | 37.68 |
| Unique | 2 | 28.79 | 77.81 | 64.66 |
| Repeated | 1 | 17.49 | 41.16 | 37.55 |
| Repeated | 2 | 31.24 | 66.41 | 64.87 |

Backend and PostgreSQL observations:

| Data | Replicas | Median initial S3 requests/decimal GB | Median initial SQL calls | Peak connections | Maximum sampled GC lock waiters | Initial stored/logical ratio range |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Unique | 1 | 4,768 | 2,950 | 15 | 1 | 1.001–1.001 |
| Unique | 2 | 4,768 | 2,950 | 26 | 8 | 1.001–1.001 |
| Repeated | 1 | 4,411 | 2,318 | 15 | 1 | 0.252–0.314 |
| Repeated | 2 | 5,543 | 2,385 | 25 | 6 | 0.381–0.442 |

Each unique initial-ingest lane issued 64 successful backend GETs for 32
uploaded objects. Median MinIO trace response bytes were 2.002 times the logical
upload bytes, including protocol overhead. This establishes a read-amplification
cost to investigate; it does not identify which integrity checks can safely be
removed. SQL calls include nested trigger/function statements and are not client
round trips. Connection and lock peaks are sampled every 0.5 seconds and can
miss shorter spikes.

Reproduce the matrix after freezing the binary as above:

```bash
python3 -B scripts/shardline/validate_performance.py \
  "$CARGO_BIN_EXE_shardline" /tmp/shardline-performance-new-output \
  --binary-source-revision 45fd33b484df17ec439bb3d5606a9bee97d7b646 \
  --replicas 1 2 --datasets unique repeated --objects 32 \
  --object-bytes 1048576 --clients 8 --repeats 3
```

Docker, boto3 and the MinIO `mc` client are required. The output directory must
be new and outside the checkout. The harness records binary provenance, host
metadata, direct-S3 comparisons, per-lane results, query samples, inventories,
and `summary.md`; retain those artifacts with access restricted because service
configuration contains disposable fixture credentials.

These short same-host bursts use a debug build and only 32 observations per
operation, so p99 is the slowest sample. They are not sustained-load, production
capacity, cloud-cost, multi-tenant isolation, or native Xet/LFS measurements.
PostgreSQL, MinIO and clients share the host. Stored/logical ratios include
reliability evidence and quarantined objects: the CLI enforces at least one hour
of retention, which did not expire during this run. Their variation does not
establish a final retained-footprint regression or a fixed customer savings
ratio. GC overlap measures process lifetime, including startup and ownership
waits; it does not prove every request overlapped an active scan. No historical
before/after speedup is claimed.

To measure the later retained footprint, add `--retention-expiry` to the same
matrix command. This optional phase leaves all lane databases and buckets intact
with API writers stopped, waits for the latest database-recorded quarantine
expiry and at least one hour even when quarantine is empty, then resumes each
lane with fresh credentials. It runs two more normal
GC passes, records before/after inventory and remaining quarantine, then checks
every object through every replica again. It neither backdates rows nor changes
the minimum retention policy. Lanes age together, so this adds approximately one
hour after the short matrix rather than one hour per lane.

`retention-expiry.json` records the pending deadline and completed results;
per-lane `result.json` and `summary.md` include the optional measurements after
completion. Initial request traces are preserved separately from expiry-phase
traces. All three upload phases remain live, so the final logical denominator
is three times the initial-ingest denominator. Compare retained physical bytes
across replica counts before attributing the initial ratio difference to either
transient quarantine or persistent packing/reference behavior. This phase does
not establish sustained throughput, cloud cost or a production margin.

Per-lane results also record referenced Xorb member accounting after initial GC
and after the mixed phases, outside measured upload intervals. Repeated latest
and version references count each physical member once. Distinct chunk hashes
count once across containers; the difference between used and distinct unpacked
bytes identifies live duplicate copies. Unused unpacked bytes instead identify
members retained alongside live members in the same immutable container. These
are descriptor-derived unpacked counts, exclude standalone fallback chunks, and
must not be substituted for the object-store inventory's physical byte count.
Ordinary object-level GC cannot remove a container while any member is live.

### Footprint after real retention expiry (2026-11-15)

The twelve-lane matrix was repeated with a frozen dev binary from
`ab4099636753259631e32f5c33cd1c9316376465`, built with Rust 1.99.0 and debug
information disabled. Its SHA-256 was
`08f30a6626a9997cd46a511b2952e5d23ed780d9f5ded0facb86b5ec6c9e5739`.
This is a fixed qualification candidate, not a binary of the latest cleanup
commit. The harness at that revision used PostgreSQL 16, MinIO, eight clients,
one or two API replicas capped at one CPU and 1 GiB each, 32 one-MiB objects,
and three repetitions per dataset/replica combination.

After the mixed upload/read phases and ordinary GC, API writers stopped for
3,600 real seconds. All twelve databases and buckets then resumed with fresh
credentials, ran two further normal GC passes, and passed all 1,728 full-body
download comparisons through every replica. No quarantine rows remained.
Physical payload bytes were unchanged in every lane:

| Data | Replicas | Retained payload bytes, range across three runs | Change after expiry GC |
| --- | ---: | ---: | ---: |
| Unique | 1 | 33,588,965 | 0 |
| Unique | 2 | 33,588,965 | 0 |
| Repeated | 1 | 10,642,606–15,983,814 | 0 |
| Repeated | 2 | 12,311,197–15,845,177 | 0 |

Initial logical data is 32 MiB; all three upload namespaces remain live at the
end, totaling 96 MiB per lane. Later phases deliberately upload the same content
under additional names. Thus a smaller final stored/logical ratio does not mean
GC reclaimed data. These inventory bytes include Xorbs and reliability evidence,
excluding database size, MinIO filesystem overhead, replication and versions.

The repeated-data lanes already had zero quarantined objects before the wait.
Their descriptor accounting found 135 distinct used chunk hashes (8 MiB of
unique unpacked data), but 177–251 live physical members across containers. Every
member was referenced; unused unpacked bytes were zero. This explains why normal
object GC cannot reclaim the surplus: it cannot delete containers required by
live file references. Retention expiry did not eliminate this footprint.

A separate three-run control changed ingestion to one client and one API replica
with the same binary, repeated dataset, object count and three upload phases.
Each run had exactly 135 used members for 135 distinct hashes, eight referenced
containers, and 8,397,245 final payload bytes. All 288 final downloads passed.
This control used normal short-run GC, not another hour-long observation. Its
harness source at `ee7f7d0f` is unchanged from `ab409963`.

The control supports concurrent ingestion affecting reuse/packing choices rather
than a chunk-boundary mismatch. The one- and two-replica ranges overlap, so this
does not isolate a replica-count effect or establish a historical regression.
Ingestion must avoid repacking members that become reusable during an upload;
existing surplus would need verified reference rewriting/compaction. Deleting
referenced containers is not a safe GC shortcut. The buffered-member fix below
addresses the demonstrated ingestion race.
These measurements do not compare concurrent native Xet/basic LFS workloads or
establish production throughput, cloud unit costs or a margin.

To repeat, first freeze a binary built from the recorded source revision, then
use a new output directory outside the checkout:

```bash
python3 -B scripts/shardline/validate_performance.py \
  "$FROZEN_SHARDLINE_BINARY" /path/to/new-expiry-run \
  --binary-source-revision ab4099636753259631e32f5c33cd1c9316376465 \
  --replicas 1 2 --datasets unique repeated --objects 32 \
  --object-bytes 1048576 --clients 8 --repeats 3 --retention-expiry
```

For the serial control, use another new directory with `--replicas 1`,
`--datasets repeated`, `--clients 1`, and omit `--retention-expiry`. Retain the
provenance, per-lane JSON, inventories and traces as described above; fixture
service files contain disposable credentials.

### Buffered-member reuse during concurrent ingestion (2026-11-15)

Candidate `b00a06e8708bb3f24a9c6f8358190839382c6abd` fixes a late-discovery race
in the shared S3/basic LFS packer. Chunks can miss discovery before another
upload publishes, then remain buffered when a later chunk discovers and fully
verifies that source. Before packing, the upload now reuses buffered members
already covered by its verified, domain-filtered cache. Only this bounded batch
is reordered for file offsets. This adds no metadata/object-store probes or
locks for buffered members; final publication retains its deletion fences.

The deterministic regression failed on the previous code: an identical upload
repacked 17 buffered chunks. It now writes none. Its mixed-content case also
checks that only the new prefix is packed, downloads match, response offsets
stay ordered, and buffer admission is released. All 153 ingestion tests passed.
Both PostgreSQL-required tests for source deletion/publication and slow
verification releasing discovery locks passed separately; strict Clippy passed.

A frozen Rust 1.99.0 dev binary, SHA-256
`e585fb82334738ad568f4cdee1bc23ce48b114e74c42f55984005e1336737760`, passed
the same twelve-lane PostgreSQL/MinIO matrix: 32 one-MiB objects, eight clients,
one/two one-CPU, 1-GiB API replicas, three repetitions. All 1,728 final downloads
matched, and traces reconciled with MinIO counters.

| Data | Replicas | Final payload bytes in every run | Used physical members / distinct used chunk hashes |
| --- | ---: | ---: | ---: |
| Unique | 1 or 2 | 33,588,965 | 546 / 546 |
| Repeated | 1 or 2 | 8,397,245 | 135 / 135 |

The repeated lanes now match the earlier serial control: eight referenced
containers, 8 MiB of distinct unpacked content, and no duplicate used members.
Initial and final payload bytes were identical in every lane. All final GC logs
reported zero active/new/retained quarantine candidates. This run used ordinary
GC without another hour-long wait; it measures prevention of the earlier live
surplus, not reclamation of existing duplicates. Unique ingestion still used
128 backend requests and 1,956 top-level SQL calls per lane, matching the frozen
baseline. Shared-host timings do not establish a production speedup or capacity.

Reproduce with the matrix command above, the recorded candidate binary/revision,
a new output directory, and omit `--retention-expiry`. Arbitrary overlapping
files, concurrent native Xet/LFS clients, and production throughput still need
qualification.

### Reusing validated upload descriptors (2026-11-15)

Candidate `128f7c5eea9d2807b97ef3299d333c9ddae05f72` removes the second full
object-store read during fresh packed-protocol registration. The existing Xorb
validator derives member metadata from the bounded packed input. Registration
uses it only after the existing storage integrity/read-back check succeeds.
Native source discovery still fully verifies retained containers; an encoding
conflict still recovers the installed encoding's descriptor and offsets.
Descriptor conversion is shared with native recovery rather than reimplemented.

Repeated the twelve-lane concurrent S3/GC matrix above with the same arguments
and toolchain, using a frozen all-features dev binary with SHA-256
`f037e781827085069d6887a98849d7f413d9d0110b6b67f704ef30ba7c2079b4`.
All twelve lanes passed, including 1,728 post-GC byte comparisons and independent
MinIO trace/counter validation. Every unique-data lane (both replica counts,
all three repetitions) showed:

| Initial ingestion of 32 unique 1 MiB objects | Baseline `45fd33b4` | Candidate `128f7c5e` |
| --- | ---: | ---: |
| Successful backend GETs | 64 | 32 |
| Total backend requests | 160 | 128 |
| Median traced response bytes / logical bytes | 2.002 | 1.001 |

This halves backend GETs and traced response bytes on this workload and reduces
initial backend request count by 20%. Read-back and complete decoded-content
validation remain mandatory. The existing PostgreSQL concurrency regression
now asserts one fresh-container GET before checking discovery lock release and
publication fencing against a competing deletion; it passed with PostgreSQL
required.

Candidate median MiB/s across three repetitions:

| Data | Replicas | Initial ingest | Mixed PUT/GET | Mixed PUT/GET with GC |
| --- | ---: | ---: | ---: | ---: |
| Unique | 1 | 16.49 | 41.36 | 37.50 |
| Unique | 2 | 29.61 | 79.11 | 57.56 |
| Repeated | 1 | 17.38 | 39.74 | 36.53 |
| Repeated | 2 | 30.96 | 73.02 | 62.83 |

Throughput varies in both directions relative to the earlier run; no general
speedup or production-capacity improvement is established. The same short-burst,
shared-host, debug-build and retention limitations described above apply.
Reproduce with the previous matrix command, supplying the frozen candidate
binary, a new output directory, and `--binary-source-revision 128f7c5e`.

The separate 32-version, 4 MiB physical-reuse benchmark was also rerun with
`hf_xet==1.7.0`. It reproduced the original table exactly: 6,984,571 native Xet
Xorb bytes and 6,984,691 bytes each for S3/basic LFS. All 96 post-GC downloads
passed, as did final S3/LFS reads after deleting source versions and running GC.
These local-storage results establish preserved partial-file physical reuse on
that workload; they are separate from the PostgreSQL/MinIO throughput matrix.

### Standalone index checks without inherited S3 dependencies (2026-11-15)

Compared `b38e851f` with `e83bdc5a`. Workspace storage dependencies no longer
inherit S3 by default; consumers of S3 types request `s3` explicitly. Direct
users of `shardline-storage` still receive its unchanged default `s3` feature.
The standalone index and CAS normal dependency graphs each lose 35 package
versions, including `object_store`, its HTTP client stack, and AWS-LC bindings.
Server and other S3 consumers retain their explicit S3 dependency.

Fresh standalone index checks used Linux x86_64, rustc/Cargo 1.99.0, two jobs,
and repository dev defaults (`debug = 2`, incremental compilation disabled).
Every sample used a new target directory on `/tmp` tmpfs, an empty
`RUSTC_WRAPPER`, and no profile or Rust-flag overrides. Registry and OS caches
were shared. Runs were sequential in baseline, candidate, candidate, baseline,
baseline, candidate order, with three samples per revision:

```sh
RUSTC_WRAPPER= CARGO_INCREMENTAL=0 CARGO_TARGET_DIR=/path/to/fresh-target \
  cargo check --offline --locked -j2 -p shardline-index --lib \
  --message-format=json-render-diagnostics
```

| Metric | Before | After |
| --- | ---: | ---: |
| Wall time, median (range) | 50.3 s (49.9–58.8 s) | 23.0 s (22.3–23.0 s) |
| Compiled package IDs, including build dependencies | 248 | 209 |
| Compiler artifacts | 275 | 232 |

Wall-time samples were 58.840/50.315/49.924 seconds before and
23.010/22.951/22.299 seconds after. Every compiler artifact was fresh in all
six checks. Median check time decreased approximately 54%; this is a focused
standalone index result, not a server, SDK, release-build, or container timing.
Local-only index/CAS/storage tests, default S3 storage tests, a real MinIO
round trip, and server/storage Clippy checks also passed.

### Native Hugging Face split roles with PostgreSQL/MinIO (2026-11-15)

The existing
`native_huggingface_frontends::native_huggingface_cli_flows_with_split_roles_postgres_minio`
E2E test passed at source snapshot `d6f873cd`, with the accompanying one-line
E2E lockfile correction. Cargo initially rejected `--locked` because the separate
E2E lockfile still listed Axum under the Xet adapter. Removing that obsolete edge
preserved every package version and checksum; the locked offline rerun passed
one test in 34.90 seconds (45 other tests filtered out).

Used the existing CI client pins: `huggingface_hub==2.2.0`, `hf_xet==1.7.0`,
`httpx==0.28.1`, `duckdb==1.5.5`, and `pyarrow==25.0.0`, in a separate environment
on `PATH`. The first runtime attempt with an incomplete environment stopped at
its missing `httpx` import; it did not qualify the deployment. The complete-client
rerun exercised the stock CLI flow, including a 9 MiB Xet upload, and asserted
that a native download traversed the transfer role with HTTP 206.

```bash
SHARDLINE_REQUIRE_NATIVE_CLIENTS=1 cargo test --offline --locked \
  --manifest-path e2e/Cargo.toml --test native_huggingface_cli_e2e \
  native_huggingface_frontends::native_huggingface_cli_flows_with_split_roles_postgres_minio \
  -- --ignored --exact
```

This adds remote-storage split-role client evidence to the local fault gate.
Both role servers are Tokio tasks in one test process; Docker supplies the real
PostgreSQL and MinIO services. It does not establish independent server-process
failure recovery, multi-host isolation, or production capacity.


### FSCK MinIO regression qualification (2026-11-16)

At cleanup commit `74337505`, all 114 FSCK library tests passed in 4.396 s
with none skipped, including the three normally ignored Docker MinIO tests.
The run used Rust 1.99.0 on the shared Linux development host.
Reproduce from the repository root:

```bash
SHARDLINE_REQUIRE_NATIVE_CLIENTS=1 RUSTC_WRAPPER= \
  cargo +1.99.0 nextest run --offline --locked -p shardline-fsck --lib \
  --all-features --run-ignored all --no-fail-fast --test-threads 4
```

The tests check bounded ordinary-chunk reads, native-container corruption and
missing-member diagnostics, and multi-member snapshot turnover with asserted
GET/HEAD counts. The turnover case checks 17, 16, 17 and 1 GETs across initial,
repeated, changed-source and corrupted-source scans, with zero HEADs throughout.
The complete library target was selected. Fixtures were removed after the run. This qualifies
these local MinIO regression scenarios, not production throughput or scale.

### Complete CLI library cleanup checkpoint (2026-11-16)

Source `d6b390ea` passed all 558 CLI library tests with none skipped in
30.717 s. The run used a fresh, migrated PostgreSQL 16 Alpine database,
`SHARDLINE_REQUIRE_POSTGRES_TESTS=1`, `SHARDLINE_REQUIRE_NATIVE_CLIENTS=1`,
Rust 1.99.0 and the same unoptimized, debug-information-disabled build settings
as the checkpoints above. The disposable database was removed afterward.

```bash
# DATABASE_URL identifies a disposable database with current migrations applied.
SHARDLINE_REQUIRE_POSTGRES_TESTS=1 SHARDLINE_REQUIRE_NATIVE_CLIENTS=1 \
  cargo +1.99.0 nextest run --offline --locked -p shardline --all-features \
  --lib --no-fail-fast --success-output final --test-threads 4
```

The all-features CLI executable build also passed. This checks the accumulated
maintenance, inspection, backup, retention-hold and migration cleanup together.
The snapshot contains 570,633 tracked Rust lines, down 33,016 (5.47%) from the
603,649-line baseline, including comments, tests and blank lines. These are local
functional results; the historical hosted SDK RSS failure and production
performance qualification remain open.

### Incremental development recompilation

On November 16, 2026, source `b9820832049726a53818dd6bcf07f40709e6e478`
was measured with Rust/Cargo 1.99.0 on the shared x86_64 Linux development host.
Removing the workspace's `profile.dev.incremental = false` restores Cargo's
incremental development/test default. Release settings are unchanged.

The controlled workload appended a distinct comment to the S3 adapter's
`src/multipart.rs`, then ran `cargo +1.99.0 test --no-run --lib --offline --locked
-p shardline-s3-adapter`. Each mode had a preparation build and three edited-source
samples, with source restored afterward. Both modes used the same existing target
directory and dependency caches, four jobs, no compiler wrapper, and disabled
dev/test debug information. `CARGO_INCREMENTAL=0` and `1` selected the modes.

| Edited-source compilation | Disabled | Enabled |
| --- | ---: | ---: |
| Median of three samples | 1.816 s | 0.817 s |
| Range | 1.814–1.834 s | 0.809–0.822 s |

This is about 55% less elapsed time for this small, comment-only adapter rebuild.
It does not measure fresh builds, semantic edits, the full server/CLI build, or
production throughput. Incremental compilation uses additional cache space and
its preparation cost is excluded from the table. The repository's normal debug
information setting was not measured here.

### Hub cleanup package checkpoint (2026-11-16)

Frozen source `0474dc34e375bc900541f0852fd5585b610438c9` passed the
all-features Hub package suite on the shared development host with Rust 1.99.0,
four build jobs, four test threads, cached dependencies, no compiler wrapper,
and disabled dev/test debug information. The current all-features CLI built in
18.72 seconds and applied migrations to a fresh PostgreSQL 16 Alpine database.
Both native-client and PostgreSQL fixture requirements were enabled; all seven
PostgreSQL fixture variables pointed at that disposable database.

```bash
# Set DATABASE_URL and each SHARDLINE_*_TEST_DATABASE_URL used by the Hub tests
# to the migrated disposable database before running this command.
SHARDLINE_REQUIRE_POSTGRES_TESTS=1 SHARDLINE_REQUIRE_NATIVE_CLIENTS=1 \
  cargo +1.99.0 nextest run --offline --locked -p shardline-hub-api \
  --all-features --no-fail-fast --test-threads 4
```

All 742 selected unit and integration tests passed in 45.657 seconds. The four
normally ignored tests were explicitly selected in a separate run against the
same frozen source and current CLI. The two runs ran sequentially on the shared host;
the durations are observations, not isolated performance comparisons.

```bash
SHARDLINE_REQUIRE_NATIVE_CLIENTS=1 SHARDLINE_BIN="$CARGO_TARGET_DIR/debug/shardline" \
  cargo +1.99.0 nextest run --offline --locked -p shardline-hub-api \
  --all-features --run-ignored only --no-fail-fast --success-output final \
  --test-threads 1
```

All four passed in 35.291 seconds. The clone/fetch and protocol-v2 matrices used
stock Git with disposable PostgreSQL/MinIO; the snapshot-token fixture checked
confinement on PostgreSQL/MinIO; and the publication fixture checked PostgreSQL
conflicts, deleted branches, concurrent reads, and corrupt journal rejection.
The fixture containers were cleaned up; the running-container inventory matched
the pre-run inventory.

Across the two runs, all 746 Hub tests passed, including the four normally
ignored tests. This updates the earlier `73d23cc4`/`740eb15e` checkpoint with
coverage of shared path-history revisions, recursive tree construction,
Parquet predicate preparation and aggregation, range-buffer ownership,
authorized default dataset loading, and webhook payload/response ownership.
The lower test count reflects consolidated cases, including explicit dataset
layout/format precedence and repository response timestamps. Strict
all-features Hub library/test Clippy passed during the changes. This is local functional
qualification; it does not qualify production throughput, establish
a measured speedup from these changes, or resolve the historical hosted SDK
memory failure.

### Release-build cross-protocol reuse checkpoint (2026-11-16)

Frozen all-features release source
`864d11621d5d97981c25dd3be60e973cc0ce7a6c` repeated the 32-version
benchmark using `scripts/shardline/benchmark_protocol_dedup.py`, Rust 1.99.0
and `hf_xet` 1.7.0. The executable SHA-256 was
`93bd48c1575904f1d87c2afa149bf6d7651a544db975a54ff5c18ac1451454a0`.
Each version is 4 MiB with a distinct 4 KiB edit; the CDC target is 64 KiB,
the seed is 20261114, and the logical versioned total is 134,217,728 bytes.

| Frontend | Retained Xorb bytes after GC | Total physical object bytes after GC | Verified downloads |
| --- | ---: | ---: | ---: |
| Native Xet | 6,984,571 | 7,025,522 | 32/32 |
| S3 | 6,984,691 | 6,984,810 | 32/32 |
| Basic Git LFS | 6,984,691 | 6,984,810 | 32/32 |

Native Xet's total additionally includes 40,832 shard bytes; each lane includes
119 GC metadata bytes. Database and filesystem overhead are excluded. These
Xorb counts reproduce the earlier scoped-reuse result. S3 and basic LFS also
passed the surviving-version read after deleting their first 31 versions and
running GC. This checks reference safety, not reclamation after retention expiry
or container repacking. The benchmark uses local storage and does not establish
PostgreSQL/S3 throughput, concurrent-GC performance, or general customer savings.

### Release PostgreSQL/MinIO retention observation (2026-11-16)

Frozen all-features release source
`683916e8c4330363f711eaad236af917db0d46ca` completed the performance
matrix with executable SHA-256
`b8f1126d02d32063e14c94a6030b51a638518d3d3c493c0ff98fbab1da9704e7`.
The harness source was `d5d699b08cc104b7c9a8cc04c901a346a121295f`.
It used disposable PostgreSQL/MinIO, one or two S3 API replicas limited to
one CPU and 1 GiB each, eight clients, 32 objects of 1 MiB per phase, unique
and repeated datasets, and three repetitions: 12 lanes in total.

```bash
python3 -B scripts/shardline/validate_performance.py /path/to/release/shardline \
  /path/to/results --binary-source-revision 683916e8c4330363f711eaad236af917db0d46ca \
  --replicas 1 2 --datasets unique repeated --objects 32 \
  --object-bytes 1048576 --clients 8 --repeats 3 --retention-expiry
```

Median observed throughput across the three repetitions:

| Data | Replicas | Initial PUT MiB/s | Mixed PUT/GET MiB/s | Mixed PUT/GET with GC MiB/s |
| --- | ---: | ---: | ---: | ---: |
| Unique | 1 | 103.67 | 326.57 | 327.05 |
| Unique | 2 | 112.54 | 452.73 | 436.16 |
| Repeated | 1 | 126.75 | 348.66 | 330.44 |
| Repeated | 2 | 133.09 | 445.71 | 456.78 |

Each maintenance phase completed one GC process during the workload; process
overlap does not prove active collection during every request. All 1,728
post-workload read checks passed. API writers then stopped for a real one-hour
retention observation, followed by two GC passes per lane and another 1,728
successful reads through the resumed replicas. Backend trace validation passed.

After initial GC, stored object bytes were 33,588,967 for every unique-data lane
and 8,397,247 for every repeated-data lane, independent of replica count. These
counts include 119 metadata bytes per lane. At that checkpoint, used physical
member counts equaled distinct used chunk hashes in every lane. After the
retention observation and final GC, all lanes retained those same byte counts.
Quarantine was empty both before and after the wait: this demonstrates stable
footprint and readable references, not reclamation of expired quarantine entries.
All three upload phases remained logically live. Fixture containers were removed.

These are short bursts on a shared development host, not production-scale
throughput or cost measurements. The modest initial-ingest increase with two
replicas does not establish efficient scale-out. Release-profile results cannot
be compared with the earlier development-profile samples as a cleanup speedup.
The output retains per-phase latency, backend requests/bytes, database query
counts, and connection/lock observations for follow-up analysis.


### Frozen cleanup qualification checkpoint (2026-11-16)

Source `3417c244c32cedecd1f1ded64292d8380c90d970` was held fixed for a
fresh all-features release build and integrated correctness checks. The optimized
CLI used Rust 1.99.0 and the repository's release profile (optimization level 3,
thin LTO, one codegen unit, abort on panic). Its frozen executable SHA-256 was
`3ca4255174564e4cbf845a3869d32fa3a741d599dd89ba5700a888737cce8d84`,
unchanged after both gates. Uncommitted main-worktree changes were excluded.

The PostgreSQL gate used `scripts/test-postgres.sh`, a fresh PostgreSQL 16 Alpine
database migrated by the frozen CLI, required PostgreSQL/native-client fixture
settings, and the pinned 1.12.1 and 1.11.3 recovery executables. The distributed
checks used the same frozen CLI, the pinned 1.12.1 executable, `libfaketime`,
`huggingface_hub==2.2.0` and `hf_xet==1.7.0`. Every deployment and multi-node
case was enabled with `--run-ignored all --test-threads 1`; their logs contained
no runtime skips or task panics.

| Gate stage | Passed | Test execution time |
| --- | ---: | ---: |
| All-features index library | 813 | 125.084 s |
| PostgreSQL provider-event integration | 2 | 0.114 s |
| All-features server library | 3,220 | 468.121 s |
| Explicit PostgreSQL copy-integrity and cache-revocation contracts | 6 | 3.264 s |
| CLI PostgreSQL migration E2E | 1 | 0.115 s |
| Deployment faults and released-binary compatibility | 51 | 448.087 s |
| Multi-node role faults | 8 | 22.738 s |

All 4,101 selected tests passed. The PostgreSQL gate's default stages still
exclude six normally ignored index cases and 45 normally ignored server cases;
only its six explicitly selected PostgreSQL contracts were subsequently enabled.
This checkpoint does not claim every ignored workspace test was qualified.

The first disposable PostgreSQL setup attempt returned a connection reset during
migration, before any tests ran. A fresh fixture using TCP readiness completed
the gate; no production code was changed for that setup retry. Owned test
fixtures were cleaned up. Tests used unoptimized builds with debug information
disabled and four build jobs; the two gates ran concurrently on the shared Linux
host. Their execution times are not throughput or before/after performance
measurements.

The source inventory above was refreshed for this snapshot. Every tracked Rust
blob was counted independently and checked against `git grep -I -c '^'` for both
snapshots: 603,649 baseline lines and 568,434 candidate lines, a net decrease of
35,215 (5.83%), including comments, tests and blank lines.

The historical hosted SDK RSS failure remains unexplained. This checkpoint does
not establish hosted-CI success, production-scale capacity, cloud costs or unit
economics. Existing versioned performance and cross-protocol deduplication
measurements retain their original source and workload limitations.

### Contributor CI qualification checkpoint (2026-11-17)

Source `75b73dcf73bca0a7d981de252ed4ddf562247c99` completed the documented
`cargo make ci` pipeline locally with Rust 1.99.0, four build jobs, cached
dependencies, no compiler wrapper, and dev/test debug information disabled.
Release tests retained the repository's optimized release profile. The isolated
checkout excluded uncommitted main-worktree changes.

The first attempt stopped at a Hub webhook formatting discrepancy. The next
attempt found two forbidden `expect()` calls in the lifecycle classification
fuzz target. Formatting was corrected; the fuzz oracle now checks both calls
against the expected action without discarding errors or weakening assertions.
The complete pipeline then passed, including workspace formatting and strict
Clippy, dependency exceptions, both workspace dependency policies, release CLI
help/manpage/completion smoke checks, and parity across 44 database migrations.
Formatting was also checked independently with Rust 1.100.0.

| Test stage | Passed | Normally ignored tests excluded |
| --- | ---: | ---: |
| Workspace library tests | 8,153 | 45 |
| Reliability contracts | 39 | 0 |
| Release-mode CLI API and maintenance contracts | 41 | 5 |
| Separate Python script contracts | 55 | 0 |

The release executable was frozen with SHA-256
`ddf875ff19e01148bd2742d9493dfe3d887887df51295baf5976028c9b091443`.
This contributor gate does not qualify excluded tests or external-fixture tests
that return early without their infrastructure. Infrastructure qualification retains its separately recorded source revisions;
the PostgreSQL follow-up below uses this same candidate. This is local evidence, not hosted-CI success, a controlled build-speed
comparison, or resolution of the historical hosted SDK RSS failure.

#### PostgreSQL follow-up

The same frozen candidate completed `scripts/test-postgres.sh` against a fresh
PostgreSQL 16 Alpine database migrated by that executable, with PostgreSQL and
native-client prerequisites required and the pinned 1.12.1/1.11.3 recovery
executables available. All **4,040 selected tests passed**: 813 index library,
two provider-event integration, 3,218 server library, six explicitly enabled
PostgreSQL copy-integrity/cache-revocation contracts, and one live migration E2E.
The default library stages excluded six normally ignored index tests and 45
normally ignored server tests; the six explicit contracts were enabled separately.

The frozen executable's checksum was unchanged afterward, and the owned database
container was removed. This used Rust 1.99.0, four test/build workers, cached
dependencies and disabled test debug information on the shared development host.
It is correctness evidence for this gate, not a production-topology or throughput
qualification. Distributed and remote-object-store results remain tied to their
previously recorded revisions.

### Contributor CI refresh after maintenance simplification (2026-11-17)

Source `6c8f0d58d4fe68c82c1e5f326cf97096eff824b6` completed `cargo make ci`
locally after the subsequent index, SDK, upload, rebuild and fsck cleanup.
The isolated checkout excluded unrelated uncommitted main-worktree changes.
The run used Rust 1.99.0, four build jobs, cached dependencies, no compiler
wrapper and disabled dev/test debug information; release checks retained the
optimized repository profile.

| Test stage | Passed | Normally ignored tests excluded |
| --- | ---: | ---: |
| Workspace library tests | 8,138 | 45 |
| Reliability contracts | 39 | 0 |
| Release CLI API and maintenance contracts | 41 | 5 |

Workspace formatting, strict Clippy, dependency exceptions, both workspace
cargo-deny policies, release help/manpage/completion checks and parity across
44 database migrations passed. The full command exited successfully in 550.82
seconds on the shared development host. This is a correctness checkpoint,
not a controlled build-speed measurement.

External fixtures were not required by this contributor run: tests that return
early without their infrastructure do not constitute infrastructure
qualification. PostgreSQL and distributed qualifications retain their separately
recorded source revisions. This run does not resolve the historical hosted SDK
RSS failure or establish hosted-CI success or production capacity.

#### PostgreSQL refresh and deadline regression

Revision `d2d48dff` completed `scripts/test-postgres.sh` against a fresh
PostgreSQL 16 Alpine database with required PostgreSQL and native-client
prerequisites, pinned 1.12.1/1.11.3 compatibility binaries and local object
storage. The schema bootstrap used the frozen release executable from
`6c8f0d58`, SHA-256
`45645d17d63d353ebd8b0a0c29a386347b3fa0b467ce7b4e6d77864c58168cf0`.
Only documentation and the deadline regression tests changed between those
revisions; production code was identical.

| Test stage | Passed |
| --- | ---: |
| Index library | 813 |
| PostgreSQL provider events | 2 |
| Server library | 3,215 |
| Explicit PostgreSQL copy/reference integrity contracts | 6 |
| CLI migration application/status/reversal | 1 |

All 4,037 selected tests passed. The default library stages excluded six
normally ignored index tests and 45 normally ignored server tests; the six
explicit integrity contracts were selected separately.

The preceding database run failed one publication-timeout assertion: it
required the client deadline to beat the equally bounded database statement
deadline. The corrected tests preserve either specific timeout cause, reject
unrelated errors, and exercise a forced 100 ms statement timeout. Original
evidence and retirement-marker preservation, successful retry, and connection
acquisition diagnostics remain checked. All four deadline tests passed both
in a focused fresh-database run and in this complete rerun.

The frozen executable's checksum was unchanged after qualification and the
owned database container was removed. The restored isolated checkout and
verification fixtures were kept outside the host's cache-cleanup directory.
This remains local PostgreSQL/local-object-storage correctness evidence;
it does not qualify MinIO, hosted CI, production capacity or the historical
hosted SDK RSS failure.

### Contributor CI checkpoint after GC and CLI test cleanup (2026-11-17)

Source `8f648825d65454bd0b30d6bfd9b9582edbbf63a7` completed `cargo make ci`
in the isolated cleanup checkout. The run used Rust 1.99.0, four build jobs,
four Nextest workers, disabled dev/test debug information and no compiler
wrapper. Release checks retained the repository's optimized profile, including thin LTO and one
code-generation unit. The target cache had no release artifacts at the start.

| Test stage | Passed | Normally ignored tests excluded |
| --- | ---: | ---: |
| Workspace library tests | 8,126 | 45 |
| Reliability contracts | 39 | 0 |
| Release CLI API and maintenance contracts | 41 | 5 |

All 8,206 selected tests passed. Workspace formatting, strict Clippy,
dependency-exception checks, root and E2E cargo-deny policies, release
help/manpage/completion checks and parity across 44 migrations passed.
The command exited successfully in 757.43 seconds on the shared development
host; this is correctness evidence, not a controlled build-speed comparison.

The preceding run at `1ab1f26f` stopped on the webhook TLS test's assertion
that a negative result must be certificate validation. Its underlying cause
was not included in the original diagnostic. The follow-up adds that cause
to assertion failures without changing delivery code or relaxing the test.
The test passed in 22 focused executions (including 20 bounded repetitions)
and in this complete rerun. The original intermittent failure remains
unexplained; these passes do not establish that it is fixed.

The verified release executable was frozen for subsequent qualifications.
Its SHA-256 is
`65f56834cd9b5fddad6961ec46a0f56f406d46830206b476ffaed9bc6ce26ba9`.
At this source revision the tracked Rust inventory is 567,686 lines, down
35,963 lines (5.96%) from the 603,649-line baseline. This includes tests,
comments and blank lines and excludes unrelated uncommitted changes.

External fixture requirements were not enabled for this contributor gate.
Infrastructure-dependent tests that return early do not qualify their
backends. Required PostgreSQL/object-storage topology, hosted CI, production
capacity and the historical hosted SDK RSS failure remain separate gates.

### Contributor CI refresh after ingestion and rebuild cleanup (2026-11-17)

Frozen source `4c95fa7215e793c4067f275f60ee7779928a078f` completed
`cargo make ci` successfully in 504.71 seconds in the isolated cleanup checkout.
Rust 1.99.0 used four build jobs, four Nextest workers, disabled dev/test debug
information, offline dependencies and an explicitly disabled compiler wrapper.
Release checks retained thin LTO and one code-generation unit. Existing build
artifacts were available; this is not a cold-build timing or a controlled speed
comparison with earlier checkpoints.

| Test stage | Passed | Normally ignored tests excluded |
| --- | ---: | ---: |
| Workspace library tests | 8,121 | 45 |
| Reliability contracts | 39 | 0 |
| Release CLI API and maintenance contracts | 41 | 5 |

All 8,201 selected tests passed. Workspace formatting, strict Clippy, dependency
exceptions, root and E2E cargo-deny policies, release help/manpage/completion
checks and parity across 44 migrations passed. This covers the combined GC,
maintenance-error, rebuild and ingestion changes since `8f648825`, including
the consolidated test cases and shared durable-chunk identity comparison.

The frozen release executable has SHA-256
`1ae5353ad0f6291e9731b2e7aefb4c130d70ac9cd9848f917e62305c1fc94818`.
Tracked Rust inventory at this source is 567,534 lines, down 36,115 (5.98%)
from the 603,649-line baseline, including comments, tests and blank lines.
Unrelated uncommitted changes were excluded.

Required external-fixture flags were not enabled. Tests returning early do not
qualify PostgreSQL or object-storage topology. The earlier intermittent webhook
TLS failure and historical hosted SDK RSS failure remain unexplained; this
successful local gate does not establish either issue is fixed, production
capacity, or hosted qualification.

#### Required PostgreSQL refresh after ingestion and rebuild cleanup

The same frozen `4c95fa72` release executable bootstrapped a fresh PostgreSQL
16 Alpine container. The test harness source was
`1bd714228d60a45cb654c16785e0c60de2d8aa27`, whose only changes from the executable
source were documentation. `scripts/test-postgres.sh` exited successfully in
644.91 seconds with PostgreSQL and native-client requirements enabled, four
build jobs and four Nextest workers. Compatibility executables remained pinned
to 1.12.1 and 1.11.3.

| Required selection | Passed |
| --- | ---: |
| Complete index library, all features | 813 |
| PostgreSQL provider-event integration | 2 |
| Complete server library, all features | 3,211 |
| Explicitly enabled PostgreSQL integrity contracts | 6 |
| Live migration apply/status/revert E2E | 1 |

All 4,033 selected tests passed. This includes the history-publication deadline
regression, source-deletion and reference-lock contracts, recovery queries and
router readiness during held file verification. Normally ignored or filtered
checks outside these selections remain excluded. The explicit integrity
selection covers local object storage, not PostgreSQL/MinIO publication.

The frozen executable checksum remained unchanged, and the owned database
container was removed after the terminal result. This refresh qualifies the
selected PostgreSQL contracts; it does not establish production throughput,
the complete remote-storage deployment matrix, hosted CI qualification or a
resolution of the earlier webhook TLS and hosted SDK RSS failures.

#### PostgreSQL/MinIO integration refresh after ingestion cleanup

At `ba1b9ad1256e70dd3bbdad4c669111a60d77f9ae` (documentation-only changes
since the qualified `4c95fa72` executable source), the existing required-fixture
integration selection exercised these targets against disposable services:

| Target | Cases with passing evidence |
| --- | ---: |
| Server `postgres_s3_e2e_http` | 52 |
| Server `s3_integration` | 69 |
| Storage `s3_integration` | 36 |

The first complete invocation exited 100 in 187.19 seconds: 156 tests passed,
one failed, none skipped. The failure was the DuckDB client's prerequisite
check: the selected Python environment lacked DuckDB and PyArrow. After installing
the repository E2E workflow pins (`duckdb==1.5.5`, `pyarrow==25.0.0`), that single
failed test passed in a focused rerun (22.34 seconds including Cargo preparation).
No source or assertions changed. Thus all 157 cases have passing evidence
across the two invocations; this was not one uninterrupted green full run.

A separate required-fixture library selection also passed all three
`copy_integrity::minio_` / `copy_integrity::postgres_minio_` cases in 11.80 seconds
with one test worker. These exercise source replacement during an in-flight copy
and reconciliation of disconnected copy-part acknowledgement through list-parts,
including PostgreSQL plus MinIO.

Runs used Rust 1.99.0, disabled compiler wrapping and dev/test debug information,
four build jobs, and `SHARDLINE_REQUIRE_NATIVE_CLIENTS=1`; integration execution
used four test workers. These are local remote-storage correctness checks,
not production throughput, capacity, cost, or hosted SDK memory qualification.

#### Metadata-backlog phase timing (2026-11-17)

At `1ae584d7`, the existing 1,026-run metadata fixture was measured with its
phase diagnostics exposed (`--success-output final`). The single selected
`larger_metadata_backlog_preserves_pagination_and_safe_retention` test passed,
with all retention, deleted-cursor, unfinished/corrupt-history and payload
preservation assertions intact.

| Existing timer | Observed wall time |
| --- | ---: |
| Entire test | 102.54 s |
| Full paginated inspection | 13.27 s |
| 17 retention calls combined | 57.20 s |
| Slowest retention call | 4.51 s |

The untimed remainder includes fixture construction and additional assertions;
it cannot be attributed to setup alone. This is one shared-host debug-profile
sample (Rust 1.99.0, debug information disabled, one selected test worker), not a
production latency estimate or before/after speedup. No source changes, test
removals or relaxed limits were used. Retention is the largest explicitly timed
phase; further optimization must preserve verification before retirement,
oldest-first selection, resumable markers and the existing artifact budgets.

#### Optimized development signature arithmetic

A sampled rerun of the same backlog fixture at `a67bc3c3` passed and showed CPU
cost in SQLite parsing and unoptimized Curve25519/vector arithmetic. The sampled
run retained similar phase timings (inspection 13.42 s, retention 57.30 s).
An initial override supplied to the outer Cargo invocation was not forwarded to
Nextest's build and did not rebuild dependencies; it is not optimized evidence.

Passing the override through Nextest's `--config` rebuilt both locked
`curve25519-dalek` versions with `opt-level=3`. With the source, inputs and
assertions unchanged, the selected test passed with these existing timers:

| Timer | Original sample | Optimized-curve sample |
| --- | ---: | ---: |
| Entire test | 102.54 s | 61.61 s |
| Paginated inspection | 13.27 s | 6.39 s |
| 17 retention calls | 57.20 s | 32.67 s |
| Slowest retention call | 4.51 s | 2.35 s |

The dependency override is retained in the development profile, which tests
inherit. Overflow checks and all verification remain enabled; the optimized
release profile is unchanged. The first affected rebuild took 52.59 s, so its
compilation cost must be considered separately from the approximately 40% lower
test execution time in this sample. These sequential shared-host observations
are a targeted development-feedback result, not a cold-build speedup,
production throughput estimate or general CI timing guarantee.

The retained profile candidate atop `a67bc3c3` subsequently passed full
`cargo make ci`: 8,121 library tests, 39 reliability contracts and 41 release
CLI/maintenance tests, with formatting, strict workspace Clippy, dependency
policies, release smoke checks and 44-version migration parity passing.
Normally ignored tests remained excluded (45 library and five release tests).
The command exited zero in 363.80 s with existing artifacts and rebuilds;
that elapsed time is not a controlled whole-CI comparison. The exact candidate
patch was held unchanged throughout this gate. No test cases were removed.

### SDK qualification after cache and CLI report cleanup (2026-11-17)

At `91dbd4a5`, the full SDK library suite passed with all features enabled:

```sh
cargo +1.99.0 nextest run --offline --locked -p sdx --all-features --lib --no-fail-fast
```

All 321 selected tests passed, with zero skipped, in 1.336 s of test execution.
The run used four Cargo build jobs, existing build artifacts, disabled debug
information and no compiler wrapper on the shared development host. This checks
SDK unit and mock-protocol behavior; it does not run the separate real-server E2E
workspace or resolve the outstanding hosted memory qualification.

The preceding focused runs passed all 69 cache/stream tests and all 18 CLI
report-output tests. Strict Clippy passed for each affected package's library
and tests. Cache removal accounting is now shared by corrupt reads and both
eviction paths. Cache serialization hashes the already serialized offset table
in one call instead of hashing each offset separately; a fixed-byte fixture
checks compatibility with the existing cache format. No end-to-end throughput
improvement is claimed from that change.

Tracked Rust inventory is 567,575 lines, including tests, comments and blank
lines: 36,074 fewer (5.98%) than the 603,649-line baseline. This is 41 more lines
than the preceding 567,534-line checkpoint: stronger output and byte-format
assertions outweigh the small production reductions in this batch. These changes
improve shared ownership and verification; they are not a net source reduction.

### Integrated SDK and CLI cleanup checkpoint (2026-11-17)

At `e1096951654cbea0756d3e56b23fd36598a27e16`, `cargo +1.99.0 make ci`
completed successfully with the tracked source held unchanged throughout the run.
The isolated checkout used four Cargo jobs and Nextest workers, disabled dev/test
debug information, no compiler wrapper, offline dependencies and existing build
artifacts.

- All 8,117 selected workspace library tests passed in 251.699 s; 45 normally
  ignored tests remained excluded.
- All 39 reliability contracts and 41 release CLI/maintenance tests passed;
  five normally ignored release tests remained excluded.
- Formatting, strict workspace Clippy, dependency exceptions, root and E2E
  dependency policies, release help/manpage/completion checks and 44-version
  migration parity passed.

The 8,197 selected tests cover the recent CLI report, SDK cache, reconstruction,
transfer and shard-constant cleanup together with the existing workspace
contracts. The SDK's separate all-feature library run also passed all 319 tests
at this source. Consolidating three planner functions into one retained their
three scenarios and all original descriptors and terms; the new assertions check
complete fetch ranges and term indexes.

Total gate elapsed time was 421.73 s, including a 2m 18s release rebuild. This is
not a controlled cold-build or before/after performance measurement. External
PostgreSQL/MinIO qualification and the hosted SDK memory gap are separate from
this contributor gate; another passing local run does not resolve the historical
intermittent TLS failure's cause.

Tracked Rust inventory is 567,554 lines, including tests, comments and blanks:
36,095 fewer (5.98%) than the 603,649-line baseline and 21 fewer than the preceding
SDK checkpoint.

### Configuration cleanup checkpoint (2026-11-17)

At `8ef6fa354fbac73b8f4da7cb13131cfb43a3417f`, the complete non-ignored
server library selection passed: 3,107 tests in 174.317 s, with 28 normally
ignored tests excluded. Command:

```sh
RUSTC_WRAPPER='' CARGO_BUILD_JOBS=4 CARGO_PROFILE_DEV_DEBUG=0 \
CARGO_PROFILE_TEST_DEBUG=0 NEXTEST_TEST_THREADS=4 \
cargo +1.99.0 nextest run --offline --locked -p shardline-server --lib
```

The isolated checkout used the existing external target directory. Each source
change also passed the selected configuration tests, formatting and strict
`cargo +1.99.0 clippy --offline --locked -p shardline-server --lib --tests -- -D warnings`.
This is server-library qualification, not a fresh required PostgreSQL/MinIO,
hosted memory, complete workspace or production-scale run.

Relative to `cba8ddc5`, this batch removes 267 tracked Rust lines: 15 from
production code and 252 from tests and their comments. In-flight limits share
existing numeric parsing and clamping, the secret loader owns its uniform source
conflict error, and secret-read preparation has fewer redundant branches.
Consolidated tests preserve all distinct input/error cases; one exact duplicate
was removed. Direct secret newline rejection now checks precise errors through
the full configuration loader. No memory bounds or verification checks were
relaxed.

Tracked Rust inventory is 567,287 lines, 36,362 fewer (6.02%) than the
603,649-line baseline. These counts include tests, comments and blank lines;
they are not a measured build-time or throughput improvement.

### Hub ownership and fixture cleanup checkpoint (2026-11-17)

Source `a8c81020754f89e498d9616c689776356aec2bac` passed all 711 selected Hub
library and integration tests in 41.518 s; four normally ignored integration
tests remained excluded. The isolated checkout used Rust 1.99.0, four Cargo jobs
and Nextest workers, disabled dev/test debug information, no compiler wrapper,
offline dependencies and the existing external target directory:

```sh
cargo +1.99.0 nextest run --offline --locked -p shardline-hub-api --lib --tests
cargo +1.99.0 clippy --offline --locked -p shardline-hub-api --lib --tests -- -D warnings
```

Formatting and strict Clippy passed. The final test selection includes the
cross-tenant authorization contracts, repository search/creation, Git clients,
webhook security and README metadata parsing. It is not a fresh required
PostgreSQL/MinIO deployment qualification: tests that conditionally require
external services do not establish those guarantees without the required gate.

Compared with `94063b33`, Hub cleanup removes 193 Rust lines: three production
lines and 190 test lines. Both authorization entrypoints now share optional
provider dispatch. Response conversion consumes owned repository IDs, and
webhook delivery moves owned URLs rather than cloning them. No end-to-end
performance gain is claimed from those ownership changes.

Fixture and table consolidation retains distinct address-classification,
URL-redaction, repository-type and front-matter cases. Deletion coverage keeps
empty, revision-only and webhook-only states and adds a combined state; all four
check cleanup after repeated deletion. Exact front-matter objects replace weaker partial assertions.

Reqwest JSON helpers are now a Hub dev-dependency feature. A production-only
`cargo tree -p shardline-hub-api -e features,no-dev -i reqwest@0.12.28` no longer
shows Hub enabling JSON. The production library check without that feature and
all 13 dataset/webhook integration tests passed. This narrows the package feature
request; feature unification in the complete server may still enable JSON through
other consumers. It is not a measured cold/warm build improvement.

Tracked Rust inventory is 567,094 lines: 36,555 fewer (6.06%) than the
603,649-line baseline. Hosted SDK memory and production-scale qualification
remain open.

## Configuration, Hub and S3 integrated checkpoint (2026-11-17)

Frozen source: `a3b20bd32a56d274a38e95ae466c09e5b520f808`.
`cargo +1.99.0 make ci` passed in 501.440 seconds with four build jobs,
four Nextest threads, dev/test debug info disabled, `RUSTC_WRAPPER` empty,
offline dependency resolution and the existing shared target directory.
This is a warm developer-gate sample, not a controlled build-speed comparison.

- Workspace library suite: 8,064 passed in 249.718 seconds; 45 normally
  ignored tests excluded.
- Reliability contract suites: 39 passed.
- Release CLI and maintenance suites: 41 passed; five ignored tests excluded.
- Total selected tests: 8,144 passed. Formatting, strict workspace Clippy
  (the gate's existing Xet-core exclusion), dependency exception checks, root
  and E2E dependency policy checks, release help/manpage/completion smoke checks
  and all 44 migration-version parity checks passed.

Local artifacts: `.shardline-cleanup-state/ci-a3b20bd3/gate.log` and
`result.json` in the parent projects directory.

The lower library test count reflects the recent table-driven consolidation;
case coverage is documented in the individual changes. Persisted S3 checksum
coverage now explicitly checks absence, composite omission, valid full-object
metadata, duplicate keys, malformed JSON, invalid Base64, incorrect digest length
and noncanonical encoding.

Tracked Rust inventory is 567,084 lines, including tests, comments and blank
lines: 36,565 fewer (6.06%) than the 603,649-line baseline. This gate does not
include a fresh required PostgreSQL/MinIO deployment qualification or resolve
the historical hosted SDK memory failure. Those remain open.

## Index adapter and checksum cleanup checkpoint (2026-11-17)

Frozen source: `4a0377182731bd892030eb8e420c29beca77e356`. Compared with
`13b12372`, the batch removes 79 production Rust lines and adds three test
lines, for 76 fewer Rust lines overall. SQLite upload-intent row decoding and
batch evidence verification now each have one implementation. PostgreSQL tuple
decoding is shared by listing and lookup. S3 manifest readers share parsing,
and multipart composite checksums consume decoded parts directly rather than
allocating an aggregate checksum buffer. The existing multipart regression test
now uses two parts and an independently computed fixed CRC32 result.

All 813 selected index library tests passed against a disposable PostgreSQL 16
Alpine database with `SHARDLINE_REQUIRE_POSTGRES_TESTS=1`, four build jobs and
four Nextest threads. Six normally ignored tests were excluded. Nextest reported
125.126 seconds; the Cargo invocation took 126.023 seconds. The container was
removed after the run. Base migrations were applied with the previously qualified
`4c95fa72` binary; both migration directories are unchanged since that source.
The tested index code was built from the frozen source above.

Command: `cargo +1.99.0 nextest run --locked -p shardline-index --lib --no-fail-fast`.
Local artifacts are in the parent projects directory at
`.shardline-cleanup-state/postgres-index-4a037718/{migration.log,tests.log,result.json}`.
The earlier isolated 39-test PostgreSQL adapter run also passed after correcting
a missing base-schema setup; its initial fixture failure is retained separately.
All 179 selected S3 library tests, strict index/server Clippy and formatting
passed for the corresponding source changes.

The shared CI action also drops unused LLVM/libclang development package
requests and path discovery (20 fewer YAML lines). Clang remains for fuzzing;
coverage still requests Rust's `llvm-tools-preview`. YAML parsing, Bash syntax
and both lockfiles were checked; no hosted timing improvement is established.

Tracked Rust inventory is 567,008 lines, including tests, comments and blank
lines: 36,641 fewer (6.07%) than the 603,649-line baseline. This checkpoint
qualifies index behavior with PostgreSQL; fresh server/MinIO deployment
qualification and the historical hosted SDK memory issue remain open.

## Full server release-build comparison (2026-11-17)

Compared cleanup baseline `401dcac4f95c61a41104df3ee6e222d93c0b18fb` with
`b367232d0ed6cc02f9c12c9ab52f0014d88595e5`. Both used Rust 1.99.0, four
build jobs, CPU affinity restricted to cores 0–3, incremental compilation
disabled, an empty `RUSTC_WRAPPER`, offline dependency resolution and separate
initially nonexistent Cargo target directories on the same host. Command:

```text
cargo +1.99.0 build --offline --locked --release -p shardline --bin shardline
```

| Sample | Baseline | Current |
| --- | ---: | ---: |
| Empty Cargo target directory | 243.923 s | 234.337 s |
| Immediate unchanged warm rebuild | 0.414 s | 0.319 s |

Both release builds and both warm rebuilds passed. Both generated binaries
also passed `--version` and `--help` smoke checks. The current empty-target
sample took 9.587 seconds less (3.93%). This single sequential pair is not a
statistically established speedup: dependency sources and OS caches were warm,
the baseline ran first, and shared-host contention was not eliminated. Warm
samples measure unchanged-build overhead, not compilation after a source edit.
This does not establish the aspirational 30% full-build reduction, container
build performance or a cold-machine result. Earlier SDK iteration measurements
remain a separate, narrower benefit.

Commands, CPU affinity, source hashes, exit codes and elapsed times are saved
in the parent projects directory at
`.shardline-cleanup-state/build-comparison-b367232d/result.json`; individual
build/smoke logs and binary hashes/sizes are alongside it. The orchestrator is
`.shardline-cleanup-state/build-comparison-b367232d.py`.

## Current PostgreSQL/MinIO qualification (2026-11-17)

Frozen source: `711de39c468099f8c77e08b50baa2bbc00e4a967`. The complete
157-case integration selection passed in one uninterrupted invocation, with
zero skipped tests: server `postgres_s3_e2e_http` (52), server `s3_integration`
(69), storage `s3_integration` (36). Nextest execution took 159.407 seconds;
including Cargo preparation the command took 186.228 seconds.

```text
cargo +1.99.0 nextest run --locked -p shardline-server -p shardline-storage \
  --features docker --test postgres_s3_e2e_http --test s3_integration --no-fail-fast
```

The three additional server-library copy-integrity cases also passed in a
separate run (11.415 seconds test execution, 52.603 seconds including Cargo).
Selection: `test(copy_integrity::minio_) or test(copy_integrity::postgres_minio_)`,
with `--features docker --lib --run-ignored all --no-fail-fast` and one test worker.
These cover source replacement and uncertain copy-part acknowledgements that
can be reconciled through list-parts, including PostgreSQL-backed metadata.

Both runs required native clients (`SHARDLINE_REQUIRE_NATIVE_CLIENTS=1`) and
used the suites' disposable Docker service fixtures. DuckDB 1.5.5 and PyArrow
25.0.0 were checked before execution. Integration execution used four workers.
Builds used Rust 1.99.0, four build jobs, dev/test debug info disabled, an empty
compiler wrapper and the existing shared target directory. No source changes
or assertion relaxations were needed. No Docker containers remained afterward.
Logs, exact commands, source hash and exit codes are in the parent projects
directory at `.shardline-cleanup-state/minio-711de39c/`.

This refresh replaces the older split-run evidence for the same integration
selection. It qualifies these local remote-storage correctness paths after the
configuration, Hub, checksum and index changes; it does not establish production
throughput/cost or close the historical hosted SDK memory issue.

## Maintenance and S3 shared-boundary checkpoint (2026-11-17)

Frozen source: `d4d6b2d6b218356b9f447185380b273487cd2179`.
`cargo +1.99.0 make ci` passed in 517.849 seconds with four build jobs,
four Nextest threads, dev/test debug info disabled, an empty compiler wrapper,
offline dependency resolution and the existing shared target directory.

- Workspace library suite: 8,062 passed in 249.526 seconds; 45 normally
  ignored tests excluded.
- Reliability contract suites: 39 passed.
- Release CLI and maintenance suites: 41 passed; five ignored tests excluded.
- Total selected tests: 8,142 passed. Formatting, strict workspace Clippy
  (with the gate's existing Xet-core exclusion), dependency exception checks,
  root and E2E dependency policy checks, release help/manpage/completion smoke
  checks and all 44 migration-version parity checks passed.

This checkpoint includes the recent SQLite/PostgreSQL upload-intent decoding,
shared maintenance file hashing, CLI test consolidation and S3 metadata/attributes
validation cleanup. The S3 regressions explicitly exercise reserved form metadata
and unsupported encryption options on attributes requests. Source inventory is
566,953 tracked Rust lines: 36,696 fewer (6.08%) than the 603,649-line baseline,
including tests, comments and blank lines.

Artifacts in the parent projects directory:
`.shardline-cleanup-state/ci-d4d6b2d6/{gate.log,result.json,inventory.json}`.
This is a local contributor-gate result, not a build-speed comparison, required
PostgreSQL/MinIO qualification or resolution of the historical hosted SDK memory
failure. The separately recorded database/object-storage checkpoints retain their
own frozen sources and coverage limits.

## Release-mode CLI edit comparison (2026-11-17)

Compared baseline `401dcac4f95c61a41104df3ee6e222d93c0b18fb` with
`d49752c358ff6f7cf9a75f68c5092d31b078246b`. This measures a small CLI
source edit, not an unchanged rebuild or a clean build. Both revisions used
Rust 1.99.0, cores 0–3, four build jobs, incremental compilation disabled,
an empty `RUSTC_WRAPPER`, offline resolution and separate warmed Cargo targets:

```text
cargo +1.99.0 build --offline --locked --release -p shardline --bin shardline
```

First build each unmodified revision to prepare its target; exclude that time.
For samples 1–3, replace the top-level `about` string in
`crates/shardline/src/command/definition.rs` with the original text followed by
` Build iteration N.`. Change N for each sample so each build processes a new
source edit. Run baseline/current, current/baseline, baseline/current in order.
After every timed build, run the executable with `-h` and assert that the
changed text appears. Restore the original source files after the sequence.

| Edited-source sample | Baseline | Current |
| --- | ---: | ---: |
| 1 | 126.614 s | 122.763 s |
| 2 | 130.910 s | 128.704 s |
| 3 | 129.033 s | 127.761 s |
| Median | 129.033 s | 127.761 s |

All six builds and changed-help assertions passed; both source files were
restored. The current median was 1.272 s (0.99%) shorter. With three samples
per revision on a shared host, this does not establish a statistically reliable
speedup. It does show that this release-mode edit still costs roughly two
minutes. Do not generalize this result to development-profile incremental
builds, server-core edits, container builds or the 30% contributor critical-path
target. Preparation builds took 221.627 s and 182.516 s respectively; their
cache invalidation differed and they are not clean-build comparison samples.

Raw source hashes, settings, per-sample times, build logs and changed-help
outputs are in `.shardline-cleanup-state/build-edit-d49752c3/` in the parent
projects directory. The restoring orchestrator is
`.shardline-cleanup-state/build-edit-d49752c3.py`.

## Container input-cache qualification (2026-11-17)

On source `ff414cd114fab382872cfdbf526466419f34cf99`, replaced the Docker
builder's whole-context copy with explicit copies of `Cargo.toml`, `Cargo.lock`,
`README.md`, `.cargo/`, `crates/` and `migrations/`. Changes to root developer
files such as `Makefile.toml` therefore no longer invalidate the Cargo RUN
layer. Source changes still rebuild through the existing Cargo cache mounts.

Validation used the pinned Rust and Debian images in the Dockerfile. The first
full build used a temporary Dockerfile with `CARGO_BUILD_JOBS=4` to limit shared-host
resource use. A subsequent full build used the checked-in Dockerfile with its
normal defaults and the warmed Cargo cache. Both produced a runnable image.
`docker buildx build --check .` passed without warnings. The resulting image,
configured as UID/GID `10001:10001`, passed `--version` and `--help`.

After the checked-in build, appended a temporary comment to `Makefile.toml`
and rebuilt with the same Dockerfile. BuildKit reported the Cargo RUN layer
`CACHED`. The image configuration digest stayed
`sha256:ad5233ea6be7bcf8cebc775c7fa67271aba197731b45e08e4a7b0c0308129595`;
provenance manifest digests can differ between builds. Restored the Makefile
byte-for-byte afterward. This demonstrates avoided layer invalidation for an
unrelated input, not a measured cold-container or edited-Rust speedup.

Logs are in the parent projects directory at
`.shardline-cleanup-state/container-inputs-{build,default-build,cache,version,help,final-check}.log`.

## Full contributor checkpoint at `89d8801f` (2026-11-17)

Frozen source: `89d8801f5a9a778ca9b558ab670cced2346686c3`.
`cargo +1.99.0 make ci` passed in 550.958 s with an empty `RUSTC_WRAPPER`,
four build jobs, four Nextest workers, dev/test debug information disabled,
offline dependency resolution and the existing warmed cleanup target directory.
This is a qualification run, not a build-speed comparison.

- All 8,022 selected workspace library tests passed in 249.642 s; 45 tests
  configured as ignored were excluded.
- All 39 reliability contracts passed across the six selected integration targets.
- All 41 selected release CLI/maintenance contracts passed; five configured
  ignored maintenance tests were excluded.
- Formatting, strict workspace Clippy (with its existing Xet-core exclusion),
  dependency exceptions, root/E2E dependency policy, release help/manpage/completion
  checks and parity across all 44 migrations passed.

The total is 8,102 passing selected tests. This run does not freshly qualify
required PostgreSQL/MinIO fixtures, production capacity or the historical hosted
SDK memory failure. Existing infrastructure-specific checkpoints remain separate.
Tracked Rust inventory is 566,513 lines including comments, blank lines and tests:
37,136 fewer (6.15%) than the 603,649-line baseline.

Raw gate output, exit status, elapsed time and per-area inventory are in the
parent projects directory at `.shardline-cleanup-state/ci-89d8801f/`.

## PostgreSQL/MinIO refresh at `b080738d` (2026-11-17)

Frozen source: `b080738dbf49e918cc589c68d108c91952f43fae`. Repeated the
complete integration and copy-integrity selections from the earlier
PostgreSQL/MinIO checkpoint, with the same commands and required native clients
(`SHARDLINE_REQUIRE_NATIVE_CLIENTS=1`). DuckDB 1.5.5 and PyArrow 25.0.0 were
available. Disposable Docker fixtures supplied the actual backing services.

All 157 integration cases passed in one uninterrupted invocation, zero skipped:
52 server PostgreSQL/S3 HTTP cases, 69 server S3 cases and 36 storage S3 cases.
Nextest execution took 172.039 s; total invocation time was 197.169 s.
All three explicitly selected copy-integrity cases also passed in a separate
single-worker run (51.190 s including compilation). These exercise source
replacement and uncertain copy-part acknowledgement reconciliation, including
PostgreSQL-backed metadata. The library selection excludes unrelated tests.

Both runs used Rust 1.99.0, four build jobs, dev/test debug information disabled,
an empty compiler wrapper, offline dependency resolution and the existing target
directory; integration used four test workers. No source or assertion changes
were required. No Docker containers were running before or after the runs.
This refresh qualifies the selected remote-storage correctness paths at the
frozen source; it does not prove production capacity, replace the standalone
required PostgreSQL index suite or resolve the hosted SDK memory failure.

Commands, versions, source hashes, exit codes, durations and raw logs are in the
parent projects directory at `.shardline-cleanup-state/minio-b080738d/`.

## Required PostgreSQL index refresh at `e5d4f3af` (2026-11-17)

Frozen source: `e5d4f3afe96255a5cc474c2d1503f95c6acc85d4`.
All 813 selected `shardline-index` library tests passed with
`SHARDLINE_REQUIRE_POSTGRES_TESTS=1` and a real disposable PostgreSQL 16 Alpine
database. Six configured ignored tests were excluded. Command:

```text
cargo +1.99.0 nextest run --locked -p shardline-index --lib --no-fail-fast
```

Total invocation time was 125.338 s. Builds used Rust 1.99.0, four build jobs,
four test workers, dev/test debug information disabled, an empty compiler wrapper,
offline resolution and the existing target directory. PostgreSQL tests used the
suite's isolated-schema fixtures and configured coordination rules.

The first fixture attempt failed during migration startup with a connection
reset, before any tests ran. Its local-socket readiness probe could observe the
initialization server before external TCP service was ready. Removed that
container, started a fresh fixture and waited using `pg_isready -h 127.0.0.1`;
migration and the complete subsequent test invocation passed. No product code,
test assertions or retry settings changed. The final fixture was removed.

The migration executable's SHA-256 was verified as
`1ae5353ad0f6291e9731b2e7aefb4c130d70ac9cd9848f917e62305c1fc94818`;
both migration trees were checked unchanged from its source. Tests compiled and
ran the frozen current index code. This qualifies the selected PostgreSQL index
contracts, not production throughput or the historical hosted SDK memory issue.
Logs, command, source hash, duration, result and fixture runner are in the parent
projects directory at `.shardline-cleanup-state/postgres-index-e5d4f3af/`.

### Development CLI source-edit checkpoint (2026-11-17)

Compared baseline `401dcac4f95c61a41104df3ee6e222d93c0b18fb` with
`5433f0325cdd18a9e6c896a186f311805752b7a8` on the shared Linux host using
Rust/Cargo 1.99.0, four jobs pinned to CPU cores 0–3, no compiler wrapper,
offline locked dependencies, and separate initially empty target directories.
Both revisions used their checked-in development profiles, including full debug
information and runtime checks. No `CARGO_PROFILE_*` or `CARGO_INCREMENTAL`
override was set. This measures the accumulated branch changes, including the
restored default incremental compilation, rather than isolating one optimization.

After a preparation build for each revision, three samples changed the CLI's
actual help description in `crates/shardline/src/command/definition.rs` to a
unique string and ran:

```bash
cargo +1.99.0 build --offline --locked -p shardline --bin shardline
```

Each rebuilt executable's `-h` output was checked for its new string. Execution
order alternated baseline/current, current/baseline, baseline/current. Original
source bytes were restored afterward. All eight builds and six changed-help
checks passed.

| Development CLI edit | Baseline | Cleanup branch |
| --- | ---: | ---: |
| Sample 1 | 8.498 s | 5.480 s |
| Sample 2 | 7.811 s | 3.735 s |
| Sample 3 | 7.380 s | 3.656 s |
| Median | 7.811 s | 3.735 s |

The median was approximately 52.2% shorter for this narrow source-edit workload.
Preparation builds took 98.267 s and 100.614 s respectively and are excluded
from those medians; they do not establish a fresh-build improvement. Dependencies
and host filesystem caches were warm. This result does not establish an overall
30% contributor critical-path improvement, a server-library edit speedup, a
container build improvement, or production throughput. The release-mode CLI edit
comparison above remains approximately unchanged.

Local raw results, build logs and changed-help output are retained outside the
repository in `.shardline-cleanup-state/build-dev-edit-5433f032/`, under the parent
projects directory; the reproducible orchestration script is
`.shardline-cleanup-state/build-dev-edit-5433f032.py`.

### Full contributor checkpoint at 99bde68e (2026-11-17)

Frozen source `99bde68ea3eadf0f37c37b3ff9b1029da109f25d` passed
`cargo +1.99.0 make ci` in 548.852 seconds on the shared development host.
The run used four build jobs and four Nextest workers, cached dependencies,
no compiler wrapper, offline dependencies, and disabled dev/test debug
information. This is a functional checkpoint, not a build-speed comparison.

The uninterrupted gate passed formatting, strict workspace Clippy with its
existing Xet-core exclusion, dependency exception checks, root and standalone-E2E
Cargo deny checks, 8,018 selected workspace library tests, 39 reliability contract
tests, and 41 release CLI maintenance contract tests: 8,098 selected tests total.
The library stage took 249.783 seconds. Its 45 configured ignored tests and the
maintenance suite's five ignored tests were excluded. Release help, manual-page
and completion generation passed, as did SQLite/PostgreSQL migration parity
across all 44 versions.

This checkpoint includes the shared SQLite appended-evidence persistence and
quarantine/OCI tag callers. It does not repeat required PostgreSQL/MinIO fixtures,
standalone E2E suites, or hosted SDK memory qualification. Conditional PostgreSQL
unit tests in the contributor suite are not new database qualification.
The historical hosted SDK memory failure remains unresolved.

The source contains 566,249 tracked Rust lines, including tests, comments and
blank lines: 37,400 fewer (6.20%) than the 603,649-line baseline. Local gate logs,
exit status, timings and source inventory are retained in
`.shardline-cleanup-state/ci-99bde68e/`, under the parent projects directory.

### PostgreSQL and MinIO checkpoint at df0d63fd (2026-11-17)

Frozen source `df0d63fdc7137258ef921881ee88957327d4a856` passed the
required PostgreSQL index gate and PostgreSQL/MinIO integration gates. Its Rust
sources and manifests are identical to the full contributor checkpoint at
`99bde68e`; the intervening commit only documents that checkpoint.

A fresh PostgreSQL 16 Alpine database received all current migrations using the
release executable built by that contributor gate. Readiness was checked over
TCP before migration. With `SHARDLINE_REQUIRE_POSTGRES_TESTS=1`, the full index
library suite passed all 813 selected tests in 136.647 seconds (137.179 seconds
including compilation and runner setup); six configured ignored tests were
excluded. The owned database container was removed afterward.

```bash
# DATABASE_URL points to that disposable, migrated database.
SHARDLINE_REQUIRE_POSTGRES_TESTS=1 cargo +1.99.0 nextest run --locked \
  -p shardline-index --lib --no-fail-fast
```

In one uninterrupted run, all 157 PostgreSQL/S3 integration cases passed with
zero skipped: 52 server PostgreSQL HTTP cases, 69 server S3 cases and 36 storage
S3 cases. Test execution took 183.937 seconds, or 212.021 seconds including
compilation and runner setup. All three copy-integrity fault cases then passed
with one worker in 12.048 seconds, or 61.086 seconds including compilation and
runner setup. These preserve source-replacement snapshot bytes and reconcile
disconnected copy-part responses through ListParts, including PostgreSQL.

```bash
SHARDLINE_REQUIRE_NATIVE_CLIENTS=1 cargo +1.99.0 nextest run --locked \
  -p shardline-server -p shardline-storage --features docker \
  --test postgres_s3_e2e_http --test s3_integration --no-fail-fast
SHARDLINE_REQUIRE_NATIVE_CLIENTS=1 cargo +1.99.0 nextest run --locked \
  -p shardline-server --features docker --lib --run-ignored all --no-fail-fast \
  -E 'test(copy_integrity::minio_) or test(copy_integrity::postgres_minio_)' \
  --test-threads 1
```

The shared-host runs used Rust 1.99.0, four build jobs, four Nextest workers
except the fault gate, cached dependencies, offline mode, no compiler wrapper,
and disabled dev/test debug information. Native clients were required; DuckDB
1.5.5 and PyArrow 25.0.0 were available. No test containers remained afterward.
These are functional qualification results, not throughput or production-scale
measurements. Hosted SDK memory qualification remains unresolved.

Local logs, exact commands, exit statuses and timings are retained under the
parent projects directory in `.shardline-cleanup-state/postgres-index-df0d63fd/`
and `.shardline-cleanup-state/minio-df0d63fd/`. Their orchestration scripts are
`.shardline-cleanup-state/postgres-index-df0d63fd.py` and
`.shardline-cleanup-state/minio-df0d63fd.py`.

### Standalone data-integrity checkpoint at d2d9df5f (2026-11-17)

Frozen source `d2d9df5ff78a0d0a6cc4b24da4724b6e4ebcaa40` passed all
284 standalone data-integrity tests, with zero skipped, in 26.917 seconds:

```bash
cargo +1.99.0 nextest run --manifest-path e2e/Cargo.toml --locked \
  --test data_integrity --no-fail-fast --test-threads 4
```

The shared-host run used four build jobs, cached dependencies, offline mode,
no compiler wrapper and disabled dev/test debug information. It covers the
fixture storage-lifetime regression, consolidated range cases and actual CDC
boundary upload/download cases together with the suite's other protocol cases.
Strict Clippy for this E2E target also passed after the final test change.
This is not a required PostgreSQL qualification or a production performance
measurement. The separate required backend checkpoints above remain applicable
to unchanged production code. Hosted SDK memory qualification remains open.
The local log is `.shardline-cleanup-state/data-integrity-d2d9df5f.log` under
the parent projects directory.

### Development server-library edit checkpoint (2026-11-17)

Compared baseline `401dcac4f95c61a41104df3ee6e222d93c0b18fb` with
`1b02136b7eedfa3f99629b70ca7f725cf2ac4a3b` using Rust/Cargo 1.99.0,
four jobs pinned to CPU cores 0–3, no compiler wrapper, offline locked
dependencies and each revision's checked-in development profile. Full debug
information, runtime checks and repository-default incremental settings remained
enabled as configured; no profile or incremental environment overrides were set.

The benchmark reused the separate targets from the development CLI experiment,
primed both revisions, then changed the `InvalidContentHash` display message in
`crates/shardline-server/src/error/server.rs` for each sample. It rebuilt the
complete CLI with `cargo +1.99.0 build --offline --locked -p shardline --bin
shardline`, alternating baseline/current, current/baseline, baseline/current.
Every edited executable contained the distinct message and passed `--version`.
All eight builds and six marker/version checks passed; source bytes were restored.

| Server-library edit | Baseline | Cleanup branch |
| --- | ---: | ---: |
| Sample 1 | 22.933 s | 7.442 s |
| Sample 2 | 21.733 s | 6.547 s |
| Sample 3 | 21.636 s | 7.914 s |
| Median | 21.733 s | 7.442 s |

The median was approximately 65.8% shorter for this narrow error-message edit,
which recompiles the server library and CLI. This measures accumulated branch
changes, including restored incremental compilation, rather than attributing
all savings to code removal. Preparation builds took 8.475 s and 16.041 s and
are excluded from the medians; warm targets and unequal invalidation make them
unsuitable for a fresh-build comparison. This does not establish an overall
contributor critical-path improvement, a large structural-edit speedup, or a
container build improvement. The rebuilt diagnostic was checked in the binary,
not triggered through an HTTP request.

Local logs and raw results are in
`.shardline-cleanup-state/build-server-edit-1b02136b/`, under the parent projects
directory. The orchestration script is
`.shardline-cleanup-state/build-server-edit-1b02136b.py`.

### Container Rust-edit checkpoint (2026-11-17)

Compared baseline `401dcac4f95c61a41104df3ee6e222d93c0b18fb` with
`b67809217cce2c05af856bf256e76d35d8af86a6` using Docker BuildKit on the
shared development host. Both used their checked-in Dockerfile build inputs,
identical pinned Rust 1.99.0 and Debian image digests, and release profiles.
Temporary benchmark Dockerfiles added `CARGO_BUILD_JOBS=4` and distinct initially
empty target-cache identifiers. Registry/git caches and base images were warm;
repository Dockerfiles were unchanged. The two revisions have different locked
dependencies, so this measures the accumulated branch rather than one change.

Each revision received a preparation image build. A subsequent real Rust edit
appended a distinct sentence to the CLI help description in
`crates/shardline/src/command/definition.rs`, then rebuilt and loaded the image.
All four images ran `-h`; both edited images were required to display the changed
sentence. All builds and runtime help checks passed. Source bytes were restored.

| Container build, one sample per revision | Baseline | Cleanup branch |
| --- | ---: | ---: |
| Preparation, excluded from edit comparison | 266.364 s | 273.602 s |
| Rust source edit, retained compiler cache | 146.197 s | 135.355 s |

The edited build was approximately 7.4% shorter in this pair. One sequential
baseline/current pair on a shared host does not establish a repeatable speedup.
Preparation timings do not show an improvement and are not cold-machine results.
The Rust compilation step executed for both edits; this is distinct from the
previous tooling-only edit that reused the entire compiled image layer. This
measurement does not establish the overall 30% contributor critical-path target.

The exact benchmark Dockerfiles, logs, source hashes and elapsed times are in
`.shardline-cleanup-state/container-edit-b6780921/`, under the parent projects
directory. Its orchestration script is
`.shardline-cleanup-state/container-edit-b6780921.py`. Local benchmark image tags
`shardline-cleanup-container-{baseline,current}:b6780921` contain the temporary
help text and are measurement artifacts, not release candidates.


### Hosted cleanup qualification in progress (2026-11-17)

Manual workflow dispatches test frozen source
`39c86a9e5134b54f43a3f6410d9160f652a632f5`, without a pull request:
[CI run 44065549505](https://github.com/STEXS-Technologies/shardline/actions/runs/44065549505)
and [E2E run 44065552584](https://github.com/STEXS-Technologies/shardline/actions/runs/44065552584).
At this checkpoint, the owned PostgreSQL process-cut job passed. The distributed
integrity job passed 51 deployment-fault/mixed-version tests and eight multi-node
role tests: 59 passed, zero skipped. Its downloaded current and released 1.12.1
binaries match the artifact's recorded SHA-256 checksums.

The contributor job failed at `cargo deny check`: `RUSTSEC-2026-0542`
(`humantime` 2.3.0) and `RUSTSEC-2026-0543` (`chrono` 0.4.44) mark all versions
unmaintained and list no patched version. Both direct and transitive usage are
present; removing direct Shardline usage alone would not clear this gate. No
advisory exception or dependency-policy relaxation was applied. This result does
not replace the earlier passing local contributor checkpoint.

Configured PostgreSQL contracts and the E2E job were still running when this
checkpoint was recorded. Their outcome, including the dedicated SDK memory step,
is unresolved here. Passing individual steps does not qualify the complete branch.
The later workflow-only commit `3d23a446` removes the duplicate 256 MiB SDK memory
test from the broad E2E step; both memory sizes remain in the dedicated step.
Nextest listing confirmed that exactly one of 30 SDK cases changes selection.
The running workflows continue to test their original source, not that later
workflow change.

Logs, upstream advisory snapshots, dependency trees, downloaded distributed
artifacts and binary-checksum verification are retained in
`.shardline-cleanup-state/hosted-39c86a9e/`, under the parent projects directory.

### Hosted cleanup qualification completed with failures (2026-11-17)

The dispatches above finished on frozen source `39c86a9e`. All three CI
PostgreSQL jobs passed: owned process cuts, configured PostgreSQL, and
distributed integrity. The configured gate required PostgreSQL and passed
813 index library cases, two provider-event cases, 3,161 server library cases,
six explicitly ignored PostgreSQL integrity cases, and one CLI migration case.
These are separate selections, not a deduplicated coverage total. The earlier
59-test distributed result and process-cut result remain valid. CI nevertheless
failed because of the dependency-policy findings described above.

The E2E workflow failed in its dedicated SDK memory qualification. The 256 MiB
case passed byte identity and the unchanged 65,536 KiB streaming-memory bound:
baseline RSS 25,392 KiB, peak high-water RSS 86,976 KiB, delta 61,584 KiB;
client transfer took 3,488 ms and the complete case took 41.976 seconds. This
sample did not reproduce the earlier 256 MiB memory-bound failure.

The 1 GiB case reached Nextest's 300-second timeout. Its captured output contains
only the parent test's startup, with no isolated-child startup or memory report.
The evidence therefore does not establish either its streaming RSS or successful
byte identity. Fixture preparation occurs before the isolated client starts;
further investigation must distinguish preparation cost from download behavior.
Neither the timeout nor the memory bound was relaxed.

Earlier E2E steps passed, including actual object-store disk exhaustion for
SQLite and PostgreSQL with stock Xet, restart and byte-identity checks. Later
steps, including large native transfers/process recovery, official JavaScript
delta edits and native Bazel flows, were skipped after the memory-step failure.
The workflow is not a passing release qualification, and does not qualify later
Hub source changes. Final job status and the complete E2E log are retained as
`e2e-final-status.json` and `e2e-job.log` in the evidence directory above.

### SQLite record-membership parsing checkpoint (2026-11-17)

Investigated the hosted 1 GiB SDK timeout above on source `16a1da06`.
An unchanged local reproduction passed in 210.20 seconds: isolated client
transfer 8,232 ms, baseline RSS 24,572 KiB, peak high-water RSS 77,096 KiB,
streaming delta 52,524 KiB. An eight-second CPU sample during fixture preparation
attributed 75.22% of samples to SQLite `jsonTranslateTextToBlob`. The domain
membership trigger extracted the same record-level domain inside the per-chunk
projection, repeatedly parsing the complete file record.

The additive `20261117000000_record_membership_domain_once` migration moves
that expression into an uncorrelated scalar subquery. Insert/update triggers
retain the same domain fallback, member validation, distinct membership rows,
replay guard and transaction boundaries. Historical migrations are unchanged;
the down migration restores the prior triggers. PostgreSQL already passes the
domain as one expansion parameter, so its paired migration is a no-op.

With this patch, both SDK sizes passed together under the same local Rust 1.99.0,
four-build-job, debug-information-disabled test configuration:

| File size | Complete case | Client transfer | Added client RSS |
| --- | ---: | ---: | ---: |
| 256 MiB | 13.106 s | 1,068 ms | 49,804 KiB |
| 1 GiB | 56.812 s | 8,468 ms | 46,964 KiB |

Both cases verify every byte and total length, and retain the 65,536 KiB bound
and 300-second Nextest timeout. The before/after 1 GiB samples suggest reduced
fixture-publication cost, not faster downloads. They are single samples on a
shared host with different competing work; they do not establish production
throughput or resolve the hosted timeout without a new hosted run.

The patch passed 350 selected SQLite library tests, 44 server migration tests,
strict all-target/all-feature index/server Clippy, formatting and migration
parity (45 versions). Conditional PostgreSQL cases in the migration selection
are not a new required-PostgreSQL qualification. The new regression exercises
upgrade/downgrade, malformed records, legacy fallback, explicit domains, key and
scope updates, exact replay, authoritative payload retention and rollback.
Logs, the CPU profile and preliminary SQL experiments are retained in the
`hosted-39c86a9e` evidence directory above under `domain-once-*`,
`gib-timeout-local-reproduction.log`, and `gib-setup*`.

## Selective serialized Xorb reads on MinIO (2026-12-15)

The harness at `ea31161` was run three times on one Linux cloud development
machine using Rust 1.100.1 and the test profile without debug info. Each run
started disposable MinIO and a counting proxy, wrote the same seeded 4 MiB
payload in 64 KiB members, then read the full 4,198,008-byte serialized object
as a correctness reference. Each row below used 100 deterministic offsets
per run, including reads across member boundaries. Every response matched the
corresponding serialized bytes. Timing covers the authenticated stream from
creation through body consumption, excluding the final comparison. It excludes
public HTTP routing and client network latency.

```bash
for sample in 1 2 3; do
  CARGO_PROFILE_TEST_DEBUG=0 cargo test --locked -p shardline-server \
    --features docker --lib measure_serialized_ranges_on_minio \
    -- --ignored --nocapture || exit 1
done
```

GETs and response body bytes are per 100 reads, identical across the three
runs. Latencies are medians of the three per-run nearest-rank percentiles.

| Range | In flight | GETs | Backend bytes | p50 ms | p95 ms | p99 ms |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 4 KiB | 1 | 309 | 7,464,296 | 18.944 | 34.178 | 62.030 |
| 4 KiB | 4 | 309 | 7,464,296 | 19.128 | 30.905 | 34.685 |
| 256 KiB | 1 | 699 | 33,026,456 | 38.972 | 68.709 | 160.445 |
| 256 KiB | 4 | 699 | 33,026,456 | 48.075 | 67.881 | 70.587 |

A whole-object read per request would transfer 419,800,800 bytes per row
with 100 GETs. Selective reads trade extra requests for fewer bytes. The
single-reader 256 KiB p99 varied from 68.765 to 324.116 ms. These small samples
cannot establish a concurrency speedup, production latency or a price saving.

### SDK queue and wire allocation follow-up, 2026-12-15

[Hosted E2E at 251ea70](https://github.com/STEXS-Technologies/shardline/actions/runs/49458240463)
measured 65,544 KiB of additional client RSS at 256 MiB, exceeding the
65,536 KiB threshold by 8 KiB. The 1 GiB case passed at 53,312 KiB.
The SDK now queues 64 output terms independently of its 128-term coalescing
limit. Single-range reads reserve the requested size up to 1 MiB before
streaming, with the original response byte checks. The 512 one-byte term
fixture still takes four fetches.

Run from the checkout root with Rust 1.100.1 on Linux x86_64.

```bash
CARGO_TARGET_DIR="$PWD/target" CARGO_PROFILE_TEST_DEBUG=0 CARGO_PROFILE_DEV_DEBUG=0 \
  cargo test --locked --manifest-path e2e/Cargo.toml --test sdk_client_e2e \
  -- memory_bounded_cat --include-ignored --nocapture --test-threads=1
```

The revised client passed the byte and RSS checks at 256 MiB (53,868 KiB)
and 1 GiB (47,868 KiB). Three more runs filtering on
`stream_large_file_memory_bounded_cat` passed at 54,308, 50,616 and
44,956 KiB. These local observations qualify the tested workloads only.
A concurrent rebuild replaced the original test executable before it could
start its child process, so there is no paired local baseline.
