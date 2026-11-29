# Kafka Tiered Storage

A guide to tiered storage in Apache Kafka 4.x (KRaft mode): moving old log segments to cheap remote storage while consumers still read one continuous log.

Companion documents: [README.md](README.md) (Kafka fundamentals), [security.md](security.md) and [kraft.md](kraft.md).

## Contents

1. [The problem it solves](#1-the-problem-it-solves)
2. [The two tiers](#2-the-two-tiers)
3. [The plugins: RemoteStorageManager and RemoteLogMetadataManager](#3-the-plugins-remotestoragemanager-and-remotelogmetadatamanager)
4. [Copying segments to remote storage](#4-copying-segments-to-remote-storage)
5. [Retention: local vs total](#5-retention-local-vs-total)
6. [Reading from remote storage](#6-reading-from-remote-storage)
7. [Followers and leader changes](#7-followers-and-leader-changes)
8. [Configuration reference](#8-configuration-reference)
9. [Hands-on quick start](#9-hands-on-quick-start)
10. [Disabling tiered storage](#10-disabling-tiered-storage)
11. [Limitations and gotchas](#11-limitations-and-gotchas)
12. [Monitoring](#12-monitoring)
13. [Where it lives in the code](#13-where-it-lives-in-the-code)

---

## 1. The problem it solves

Without tiered storage, every byte of a topic's retention lives on the brokers' local disks. Keeping 30 days of data means buying 30 days of fast disk on every replica, three times over.

That creates three problems:

- **Cost.** Broker disks are expensive compared with object storage like S3, GCS, Azure Blob, or HDFS.
- **Elasticity.** Adding a broker or replacing a failed one means copying all the partition data it will host. With weeks of data per partition, that can take hours.
- **Coupling.** Storage capacity and compute capacity grow together. You add brokers because you ran out of disk, not because you need more CPU.

Most reads are **tail reads**: consumers are near the end of the log and are served from the OS page cache. Old data is read rarely, for backfills, replays, or recovery. Tiered storage (KIP-405) keeps the hot tail on local disk and puts the cold history in remote storage, while consumers still see one continuous log.

## 2. The two tiers

```mermaid
flowchart LR
    subgraph Broker["Broker (leader of orders-0)"]
        direction LR
        subgraph Local["Local tier: broker disk"]
            S3["segment 300-399"] --- S4["active segment 400-..."]
        end
    end
    subgraph Remote["Remote tier: object store"]
        R0["segment 0-99"] --- R1["segment 100-199"] --- R2["segment 200-299"] --- R3c["segment 300-399 (copy)"]
    end
    S3 -. "RLMCopyTask uploads closed segments" .-> R3c
```

One partition now spans two places:

```
offset:  0 ─────────────── 299 │ 300 ───── 399 │ 400 ────────── LEO
         remote only           │ both tiers    │ local only (active segment)
         ▲                     │               │
   log start offset     local log start offset
```

- **Remote tier:** only *closed* segments, never the active one. Segments are immutable once rolled, so they can be copied safely.
- **Local tier:** the most recent segments, including the active one. A local segment is deleted only *after* it has been copied to remote storage and local retention has passed.
- **Log start offset** is now the start of the *remote* log. **Local log start offset** is where local data begins.

Producers are not affected at all. Writes still go to the leader's active segment exactly as before.

## 3. The plugins: RemoteStorageManager and RemoteLogMetadataManager

Kafka does not know how to talk to S3 or HDFS. It defines two plugin interfaces in `storage/api` and leaves the remote I/O to an implementation you install.

```mermaid
flowchart TB
    RLM["RemoteLogManager<br/>(inside every broker)"]
    RSM["RemoteStorageManager<br/>moves bytes"]
    RLMM["RemoteLogMetadataManager<br/>tracks which segments exist"]
    Store[("Object store<br/>S3 / GCS / HDFS ...")]
    Topic[("__remote_log_metadata<br/>internal topic")]
    RLM --> RSM
    RLM --> RLMM
    RSM -- "copy / fetch / delete" --> Store
    RLMM -- "publish + consume<br/>segment metadata events" --> Topic
```

### RemoteStorageManager (RSM): the data

Interface: `storage/api/src/main/java/org/apache/kafka/server/log/remote/storage/RemoteStorageManager.java`

| Method | Purpose |
|---|---|
| `copyLogSegmentData(metadata, LogSegmentData)` | Upload one segment plus its auxiliary files. Can return small custom metadata (e.g. the object key) that Kafka stores for you. |
| `fetchLogSegment(metadata, startPosition[, endPosition])` | Stream bytes of a remote segment. |
| `fetchIndex(metadata, IndexType)` | Fetch one of the segment's index files. |
| `deleteLogSegmentData(metadata)` | Delete a segment and its files. |

`LogSegmentData` bundles everything needed to rebuild that segment's state later. `IndexType` lists the files:

| IndexType | File | Why it is needed remotely |
|---|---|---|
| `OFFSET` | `.index` | Find a byte position for an offset |
| `TIMESTAMP` | `.timeindex` | Find an offset for a timestamp (`offsetsForTimes`) |
| `TRANSACTION` | `.txnindex` | Find aborted transactions for `read_committed` reads |
| `PRODUCER_SNAPSHOT` | `.snapshot` | Rebuild idempotent/transactional producer state |
| `LEADER_EPOCH` | leader-epoch checkpoint | Rebuild epoch history for truncation decisions |

**Kafka ships no production RSM.** You use one from a vendor or the community (for example Aiven's or Confluent-compatible open-source S3/GCS/Azure plugins). The test implementation `LocalTieredStorage` (in `storage/src/testFixtures/...`) writes to a local directory and is good for learning.

### RemoteLogMetadataManager (RLMM): the metadata

Interface: `storage/api/.../RemoteLogMetadataManager.java`

The RLMM keeps a strongly consistent record of every remote segment: its id, offset range, leader epochs, size, and state. The default implementation, `TopicBasedRemoteLogMetadataManager`, stores this in an internal Kafka topic, **`__remote_log_metadata`** (50 partitions, replication factor 3, min ISR 2, infinite retention by default). Each broker consumes the metadata partitions for the user partitions it hosts and keeps an in-memory cache.

Each remote segment moves through these states (`RemoteLogSegmentState`):

```mermaid
stateDiagram-v2
    direction LR
    [*] --> COPY_SEGMENT_STARTED: leader begins upload
    COPY_SEGMENT_STARTED --> COPY_SEGMENT_FINISHED: upload succeeded
    COPY_SEGMENT_STARTED --> DELETE_SEGMENT_STARTED: upload failed, clean up
    COPY_SEGMENT_FINISHED --> DELETE_SEGMENT_STARTED: retention expired
    DELETE_SEGMENT_STARTED --> DELETE_SEGMENT_FINISHED: objects deleted
    DELETE_SEGMENT_FINISHED --> [*]
```

Only `COPY_SEGMENT_FINISHED` segments are visible to readers. Writing `COPY_SEGMENT_STARTED` *before* uploading means a crash mid-upload leaves a record of the orphaned objects so they can be cleaned up.

Whole-partition deletion (when a topic is deleted) has its own states (`RemotePartitionDeleteState`): `DELETE_PARTITION_MARKED` → `DELETE_PARTITION_STARTED` → `DELETE_PARTITION_FINISHED`.

> **Pattern to notice:** this is the same idea as the group coordinator and KRaft. State changes are written to a Kafka log first, and anyone can rebuild the state by reading that log.

## 4. Copying segments to remote storage

`RemoteLogManager` (in `storage/src/main/java/org/apache/kafka/server/log/remote/storage/RemoteLogManager.java`) runs three kinds of scheduled tasks per partition:

| Task | Runs on | Thread pool config (default) | Job |
|---|---|---|---|
| `RLMCopyTask` | Leader | `remote.log.manager.copier.thread.pool.size` (10) | Upload eligible segments |
| `RLMExpirationTask` | Leader | `remote.log.manager.expiration.thread.pool.size` (10) | Delete remote segments past total retention |
| `RLMFollowerTask` | Followers | `remote.log.manager.follower.thread.pool.size` (2) | Track the highest copied offset so followers can delete local data too |

Each task runs every `remote.log.manager.task.interval.ms` (30 s), with exponential backoff on failure.

**Only the leader uploads.** Followers never write to remote storage, so each segment is uploaded once, not once per replica.

A segment is eligible for upload when **all** of these hold:

1. It is not the active segment (it has been rolled, by `segment.bytes` or `segment.ms`).
2. Its end offset is below the **last stable offset**, so it contains no data from open transactions and nothing above the high watermark.
3. It has not already been copied (the task tracks the highest copied offset).

```mermaid
sequenceDiagram
    participant T as RLMCopyTask (leader)
    participant M as RLMM (__remote_log_metadata)
    participant S as RSM (object store)
    T->>T: find closed segments below last stable offset
    T->>M: addRemoteLogSegmentMetadata(COPY_SEGMENT_STARTED)
    T->>S: copyLogSegmentData(segment, indexes, producer snapshot, epochs)
    S-->>T: ok (+ optional custom metadata)
    T->>M: updateRemoteLogSegmentMetadata(COPY_SEGMENT_FINISHED)
    T->>T: advance highest copied offset
    Note over T: the local copy may now be deleted<br/>once local retention allows
```

Upload speed can be capped with `remote.log.manager.copy.max.bytes.per.second` so uploads do not saturate the network. Failed tasks retry with exponential backoff from `remote.log.manager.task.retry.backoff.ms` (500 ms) up to `remote.log.manager.task.retry.backoff.max.ms` (30 s), with 20% jitter.

**Delaying uploads on purpose.** By default a closed segment is uploaded as soon as the next copy task runs (`log.remote.copy.lag.ms=0`). Two broker settings, with topic-level overrides `remote.copy.lag.ms` and `remote.copy.lag.bytes`, let a segment stay local-only for a while. A segment is eligible when **either** check passes:

| Setting | Default | Segment becomes eligible when… |
|---|---|---|
| `log.remote.copy.lag.ms` | `0` (upload at once) | its newest record is at least this old. `-1` derives the value from the effective local retention time. |
| `log.remote.copy.lag.bytes` | `-1` (derived from local retention size) | at least this many bytes of newer data sit after it in the local log |

Why delay? Data that is read heavily for a short time after it is written (replays, late consumers) is then served from local disk, and short-lived topics may expire before ever paying for remote PUT requests. The value should not exceed local retention, or data would have to stay local longer than local retention allows.

### The life of one segment

```
time ───────────────────────────────────────────────────────────────────────────────────────►
      active          rolled          below LSO, copy-lag    copied               local retention   total retention
      (local only)    (segment.ms /   satisfied              (COPY_SEGMENT_       passed            passed
                       segment.bytes)                         FINISHED)
  ────┬───────────────┬───────────────┬──────────────────────┬────────────────────┬─────────────────┬──────────►
      │ written to    │ immutable,    │ RLMCopyTask uploads  │ on both tiers,     │ deleted locally │ RLMExpirationTask
      │ page cache    │ still local   │ it (leader only)     │ reads served       │ (followers too, │ deletes it remotely
      │               │               │                      │ locally            │ via RLMFollower │ (DELETE_SEGMENT_*)
      │               │               │                      │                    │ Task)           │
  local tier: ███████████████████████████████████████████████████████████████████████
  remote tier:                                               █████████████████████████████████████████████
```

## 5. Retention: local vs total

With tiered storage a topic has **two retention budgets**:

| Config | Applies to | Meaning |
|---|---|---|
| `retention.ms` / `retention.bytes` | Whole log (remote + local) | When data is gone for good |
| `local.retention.ms` / `local.retention.bytes` | Local tier only | How long data stays on broker disk |

Special values for the `local.*` settings:

- **`-2`** (the default): use the same value as `retention.*`. Data stays local for the full retention, which defeats the purpose, so set this explicitly.
- **`-1`**: unlimited.

The local value must be ≤ the total value.

```
retention.ms        = 30 days   ├─────────────── whole log ─────────────────┤
local.retention.ms  =  1 day                                    ├── local ──┤
```

Important rule: **a local segment is never deleted until it has been copied to remote storage**, regardless of local retention. If uploads stall (the object store is down or credentials expire), local disk keeps growing. Watch for that.

Broker-wide defaults use the `log.` prefix: `log.local.retention.ms`, `log.local.retention.bytes`.

## 6. Reading from remote storage

When a consumer asks for an offset below the local log start offset, the leader reads from remote storage. It does this asynchronously so the request-handler threads are never blocked on slow object-store I/O.

```mermaid
sequenceDiagram
    participant C as Consumer
    participant H as Request handler thread
    participant RLM as RemoteLogReader pool
    participant IC as RemoteIndexCache
    participant S as RSM (object store)
    C->>H: Fetch(orders-0, offset=120)
    H->>H: 120 < local log start offset (300)
    H->>RLM: submit remote read task
    H->>H: park request in DelayedRemoteFetch purgatory
    RLM->>IC: offset index for the segment holding 120
    alt index not cached
        IC->>S: fetchIndex(OFFSET)
    end
    IC-->>RLM: byte position
    RLM->>S: fetchLogSegment(segment, position)
    S-->>RLM: record batches
    RLM-->>H: complete DelayedRemoteFetch
    H-->>C: records 120..., up to fetch.max.bytes
```

Details worth knowing:

- **Reader threads:** `remote.log.reader.threads` (10), with a queue of `remote.log.reader.max.pending.tasks` (100). When the queue is full, remote fetches fail fast.
- **Wait time:** `remote.fetch.max.wait.ms` (500 ms) bounds how long a remote fetch can be parked.
- **Index cache:** `RemoteIndexCache` keeps downloaded indexes on local disk, up to `remote.log.index.file.cache.total.size.bytes` (1 GiB), so repeated lookups do not re-download them.
- **Fetch quota:** `remote.log.manager.fetch.max.bytes.per.second` caps remote read bandwidth per broker.
- **Other APIs also go remote:** `ListOffsets` by timestamp (`offsetsForTimes`) may need the remote time index, bounded by `remote.list.offsets.request.timeout.ms` (30 s).
- **Latency:** the first read of a cold segment pays object-store latency (tens to hundreds of ms). Sequential reads after that are fast. Tail consumers are unaffected.

## 7. Followers and leader changes

**Followers do not re-download history.** A new or lagging follower that asks the leader for an offset below the leader's local log start gets the error `OFFSET_MOVED_TO_TIERED_STORAGE`. The follower then:

1. Asks the leader for its local log start offset.
2. Reads the **auxiliary state** for that point from remote storage: the leader-epoch checkpoint and the producer snapshot.
3. Starts its local log at the leader's local log start offset and replicates only the local tail.

This is done by `TierStateMachine` (`core/src/main/java/kafka/server/TierStateMachine.java`). It is why replacing a broker is fast with tiered storage: a new replica copies only hours of local data, not weeks.

Since Kafka 4.3 (KIP-1023) a new follower can skip even more. With the dynamic broker config `follower.fetch.last.tiered.offset.enable=true` (default `false`), a follower with no local data starts at the leader's **earliest pending upload offset** instead of its local log start offset, so it does not fetch segments that are on local disk but already uploaded. `ListOffsets` can return that offset too (timestamp type `EARLIEST_PENDING_UPLOAD_TIMESTAMP`, -6).

**On leader change,** the new leader reads `__remote_log_metadata` to learn the highest copied offset and continues uploading from there. Leader epochs in the segment metadata make sure that segments from a log lineage that was truncated away are never served.

## 8. Configuration reference

### Broker (cluster-wide)

| Config | Default | Purpose |
|---|---|---|
| `remote.log.storage.system.enable` | `false` | Master switch. Must be `true` on every broker. |
| `remote.log.storage.manager.class.name` | none (required) | Your RSM class |
| `remote.log.storage.manager.class.path` | none | Classpath for the RSM, loaded in an isolated classloader |
| `remote.log.storage.manager.impl.prefix` | `rsm.config.` | Configs with this prefix are passed to the RSM |
| `remote.log.metadata.manager.class.name` | `TopicBasedRemoteLogMetadataManager` | RLMM class |
| `remote.log.metadata.manager.impl.prefix` | `rlmm.config.` | Configs with this prefix are passed to the RLMM |
| `remote.log.metadata.manager.listener.name` | none | Listener the default RLMM's internal clients use. **Required** with the default RLMM. |
| `remote.log.manager.task.interval.ms` | 30000 | How often copy/expire tasks run |
| `remote.log.manager.task.retry.backoff.ms` / `.max.ms` | 500 / 30000 | Backoff after a failed task (with 20% jitter) |
| `log.remote.copy.lag.ms` / `.bytes` | 0 / -1 | Keep closed segments local-only for a while before uploading (section 4) |
| `remote.log.manager.copier.thread.pool.size` | 10 | Upload threads |
| `remote.log.manager.expiration.thread.pool.size` | 10 | Remote deletion threads |
| `remote.log.manager.follower.thread.pool.size` | 2 | Follower tracking threads |
| `remote.log.reader.threads` | 10 | Remote read threads |
| `remote.log.reader.max.pending.tasks` | 100 | Remote read queue size |
| `remote.log.index.file.cache.total.size.bytes` | 1 GiB | Local cache for remote indexes |
| `remote.log.index.file.cache.ttl.ms` | 900000 | Cached remote indexes unused this long are evicted |
| `remote.log.metadata.custom.metadata.max.bytes` | 128 | Largest custom metadata an RSM may return per segment |
| `remote.log.manager.copy.max.bytes.per.second` | unlimited | Upload throttle |
| `remote.log.manager.fetch.max.bytes.per.second` | unlimited | Remote read throttle |
| `remote.fetch.max.wait.ms` | 500 | Max time a remote fetch is parked |
| `log.local.retention.ms` / `.bytes` | -2 | Broker default for local retention |

RLMM topic settings (set via the `rlmm.config.` prefix):

| Config | Default |
|---|---|
| `rlmm.config.remote.log.metadata.topic.num.partitions` | 50 |
| `rlmm.config.remote.log.metadata.topic.replication.factor` | 3 |
| `rlmm.config.remote.log.metadata.topic.min.isr` | 2 |
| `rlmm.config.remote.log.metadata.topic.retention.ms` | -1 (forever) |

### Topic

| Config | Default | Purpose |
|---|---|---|
| `remote.storage.enable` | `false` | Turn tiering on for this topic |
| `local.retention.ms` / `local.retention.bytes` | -2 | Local tier budget |
| `retention.ms` / `retention.bytes` | 7 days / -1 | Total budget |
| `remote.copy.lag.ms` / `remote.copy.lag.bytes` | broker value | Keep closed segments local-only for a while (section 4) |
| `remote.log.copy.disable` | `false` | Stop uploading; remote data becomes read-only |
| `remote.log.delete.on.disable` | `false` | Delete remote data when tiering is turned off |
| `segment.bytes` / `segment.ms` | 1 GiB / 7 days | Segment size and age. Only closed segments upload, so these control how soon data can tier. |

## 9. Hands-on quick start

This uses the test `LocalTieredStorage` plugin to simulate a remote store with a local directory.

**1. Get the jar that contains the plugin.** `LocalTieredStorage` now lives in the storage module's **test fixtures**, not its tests, so the `-test.jar` that older guides (including `docs/operations/tiered-storage.md`) mention no longer contains it. Either download the published one:

```bash
curl -O https://repo1.maven.org/maven2/org/apache/kafka/kafka-storage/4.4.0/kafka-storage-4.4.0-test-fixtures.jar
```

or build it from a source tree:

```bash
./gradlew :storage:testFixturesJar
# produces storage/build/libs/kafka-storage-<version>-test-fixtures.jar
```

**2. Add to the broker's `server.properties`:**

```properties
remote.log.storage.system.enable=true
remote.log.metadata.manager.listener.name=PLAINTEXT

remote.log.storage.manager.class.name=org.apache.kafka.server.log.remote.storage.LocalTieredStorage
remote.log.storage.manager.class.path=/path/to/kafka-storage-<version>-test-fixtures.jar
# required here: without it the plugin needs test helpers from another jar to make a temp dir
rsm.config.dir=/tmp/kafka-remote-storage

# single-broker test cluster only
rlmm.config.remote.log.metadata.topic.replication.factor=1
rlmm.config.remote.log.metadata.topic.min.isr=1

# make things happen quickly while testing
log.retention.check.interval.ms=1000
```

**3. Create a tiered topic with tiny segments and short local retention:**

```bash
bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --topic tieredTopic \
  --config remote.storage.enable=true \
  --config local.retention.ms=1000 \
  --config retention.ms=3600000 \
  --config segment.bytes=1048576 \
  --config file.delete.delay.ms=1000
```

**4. Produce enough to roll segments:**

```bash
bin/kafka-producer-perf-test.sh --bootstrap-server localhost:9092 --topic tieredTopic \
  --num-records 1200 --record-size 1024 --throughput -1
```

**5. Look at the "remote" store.** Each segment is uploaded with all its auxiliary files:

```bash
ls /tmp/kafka-remote-storage/kafka-tiered-storage/tieredTopic-0-<topicId>/
# 00000000000000000000-<segmentId>.log
# 00000000000000000000-<segmentId>.index
# 00000000000000000000-<segmentId>.timeindex
# 00000000000000000000-<segmentId>.snapshot
# 00000000000000000000-<segmentId>.leader_epoch_checkpoint
```

**6. Read from offset 0.** That data is no longer on local disk, so it is served from the remote tier:

```bash
bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic tieredTopic \
  --from-beginning --max-messages 1 --formatter-property print.offset=true
```

## 10. Disabling tiered storage

| Goal | Topic configs |
|---|---|
| Stop uploading, keep remote data readable | `remote.storage.enable=true,remote.log.copy.disable=true,local.retention.ms=-2,local.retention.bytes=-2` |
| Turn tiering off and delete remote data | `remote.storage.enable=false,remote.log.delete.on.disable=true` |
| Turn tiering off cluster-wide | Delete or untier every tiered topic first, then set `remote.log.storage.system.enable=false` |

These combinations are enforced by `LogConfig` validation:

- Setting `remote.storage.enable=false` on a tiered topic **without** `remote.log.delete.on.disable=true` is rejected. Kafka will not silently orphan remote data. To keep it, use the read-only option instead.
- With `remote.log.copy.disable=true`, `local.retention.*` must be `-2` or equal to `retention.*`. Nothing is uploaded any more, so local retention has to cover the full retention or disks would fill.

```bash
bin/kafka-configs.sh --bootstrap-server localhost:9092 --alter \
  --entity-type topics --entity-name tieredTopic \
  --add-config 'remote.storage.enable=false,remote.log.delete.on.disable=true'
```

A broker refuses to start with `remote.log.storage.system.enable=false` while tiered topics still exist.

## 11. Limitations and gotchas

- **No compacted topics.** Tiering requires `cleanup.policy=delete` (or an empty policy). `compact` and `compact,delete` are rejected.
- **No production plugin ships with Kafka.** Choose and operate an RSM yourself.
- **Uploads lag behind writes.** Only closed segments below the last stable offset are tiered. A huge `segment.bytes` or a long-open transaction delays tiering.
- **Local disk is still the safety buffer.** If the remote store is unreachable, local segments are kept and disks fill. Size local disk for the longest remote outage you want to survive.
- **Old topics.** Segments without a producer snapshot file (topics created before 2.8) are not supported.
- **Admin clients** need version 3.0 or later for tiered-storage admin operations.
- **Cost model changes.** Object stores charge per request. Small segments mean many PUT and GET calls. Prefer normal segment sizes in production.
- **Security of the remote store** is your plugin's responsibility. See [security.md, section 11](security.md#11-security-and-tiered-storage-together).

## 12. Monitoring

Remote-storage metrics are defined in `storage/api/.../RemoteStorageMetrics.java`. Most are under `kafka.server:type=BrokerTopicMetrics` (per topic and for all topics); the thread-pool and retention metrics are under `kafka.log.remote`, as the MBean column shows. Watch these:

| Metric | MBean | What to look for |
|---|---|---|
| `RemoteCopyBytesPerSec`, `RemoteCopyRequestsPerSec` | `kafka.server:type=BrokerTopicMetrics` | Upload throughput |
| `RemoteCopyErrorsPerSec` | `BrokerTopicMetrics` | Any sustained value means local disk will start growing |
| `RemoteCopyLagBytes`, `RemoteCopyLagSegments` | `BrokerTopicMetrics` | How much eligible data has not been uploaded yet |
| `RemoteFetchBytesPerSec`, `RemoteFetchRequestsPerSec`, `RemoteFetchErrorsPerSec` | `BrokerTopicMetrics` | Remote read activity and failures |
| `RemoteDeleteLagBytes`, `RemoteDeleteLagSegments`, `RemoteDeleteErrorsPerSec` | `BrokerTopicMetrics` | Remote retention keeping up |
| `LocalRetentionSizeInPercent`, `RetentionSizeInPercent` | `kafka.log.remote:type=RemoteLogManager` | How full each retention budget is |
| `RemoteLogManagerTasksAvgIdlePercent` | `kafka.log.remote:type=RemoteLogManager` | Copy/expiration thread pool saturation |
| `RemoteLogSizeBytes`, `RemoteLogMetadataCount` | `BrokerTopicMetrics` | Total size and segment count in the remote tier |
| `BuildRemoteLogAuxStateRequestsPerSec` | `BrokerTopicMetrics` | Followers bootstrapping from remote state |
| `RemoteLogReaderTaskQueueSize`, `RemoteLogReaderAvgIdlePercent` | `kafka.log.remote:type=RemoteStorageThreadPool` (the old `org.apache.kafka.storage.internals.log` group is deprecated since 4.2) | Remote read thread pool saturation |

## 13. Where it lives in the code

| Area | Path |
|---|---|
| RSM / RLMM interfaces, segment states | `storage/api/src/main/java/org/apache/kafka/server/log/remote/storage/` |
| `RemoteLogManager` (copy, expire, follower tasks) | `storage/src/main/java/org/apache/kafka/server/log/remote/storage/RemoteLogManager.java` |
| Tiered storage configs | `storage/.../remote/storage/RemoteLogManagerConfig.java` |
| Remote reads and index cache | `storage/.../remote/storage/RemoteLogReader.java`, `storage/src/main/java/org/apache/kafka/storage/internals/log/RemoteIndexCache.java` |
| Default RLMM (`__remote_log_metadata`) | `storage/src/main/java/org/apache/kafka/server/log/remote/metadata/storage/TopicBasedRemoteLogMetadataManager.java` |
| Follower bootstrap from remote | `core/src/main/java/kafka/server/TierStateMachine.java` |
| Remote fetch purgatory | `storage/src/main/java/org/apache/kafka/server/purgatory/DelayedRemoteFetch.java` |
| Test RSM | `storage/src/testFixtures/java/org/apache/kafka/server/log/remote/storage/LocalTieredStorage.java` |
| Official docs | `docs/operations/tiered-storage.md`, `docs/configuration/tiered-storage-configs.md` |
