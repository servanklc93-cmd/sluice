# sluice

[![tests](https://github.com/servanklc93-cmd/sluice/actions/workflows/tests.yml/badge.svg)](https://github.com/servanklc93-cmd/sluice/actions/workflows/tests.yml)

**A single-node message broker that speaks the Kafka wire protocol, written
in TypeScript with no runtime dependencies.**

Point an unmodified Kafka client at it (kafkajs, librdkafka and everything
built on it, kafka-python) and produce, consume in groups, commit offsets,
create and delete topics. Underneath is a segmented, checksummed log on
disk, idempotent producers, and the classic consumer-group rebalance
protocol. About 3,000 lines.

```bash
npx github:servanklc93-cmd/sluice -d ./data
```

Or clone it, `npm install`, and run `node dist/cli.js`. Node 20 or newer. It
listens on `127.0.0.1:9092`; then, from any Kafka client:

```js
const kafka = new Kafka({ brokers: ["127.0.0.1:9092"] });
const producer = kafka.producer({ idempotent: true });
await producer.connect();
await producer.send({ topic: "orders", messages: [{ key: "user-1", value: "..." }] });
```

## What "acknowledged" means

By default (`--flush always`) sluice answers a produce request only after the
data is on disk: the batch is written, `fdatasync`ed, and only then is it
visible to consumers and acknowledged. Producers writing at the same time
share one sync, so this costs less than it sounds (see [Speed](#speed)).
`--flush 100` syncs every 100 ms instead and acknowledges as soon as data is
written, like Kafka's own default; a power cut can then take back up to the
last interval.

After a crash, the log is checked from the last point known to be synced:
each batch's CRC-32C is verified and the log is cut at the first torn or
corrupted batch. The indexes of those segments are rebuilt from the log as
it's checked; segments before that point are trusted as they are.

The crash test runs the real CLI with eight idempotent producers writing
numbered messages (`acks=all`), sends it `SIGKILL` at random moments and
starts it again on the same data directory, eight times per run. Then it
reads everything back and checks, per partition:

- every acknowledged message is there,
- nothing appears twice, even though producers resent batches that had
  been written just before the kill and never acknowledged,
- the order is the order they were written in,
- every producer made progress after the last restart.

To check that the test can fail, it was run against a broker with duplicate
detection turned off. Resent batches were refused as out of order and the
producers stalled; the last check caught it every time.

## Idempotent producers

A producer with `enable.idempotence` gets a producer id and numbers its
batches. sluice remembers the last five batches per producer and partition:

- a batch it has already written (a retry after a lost ack) is answered
  with the offset it got the first time, and not written again,
- a gap in the numbering is `OUT_OF_ORDER_SEQUENCE_NUMBER`,
- an older epoch of the same producer id is fenced (`INVALID_PRODUCER_EPOCH`).

This state is saved every minute and on shutdown, and after a crash it's
rebuilt by reading the log from the snapshot on, so it always matches
what's on disk.

## Consumer groups

The classic protocol (JoinGroup, SyncGroup, Heartbeat, LeaveGroup), so
clients' own assignors (range, round-robin, sticky) work unchanged. Groups
go through the same states as in Kafka: `Empty`, `PreparingRebalance`,
`CompletingRebalance`, `Stable`. Members that stop heartbeating are dropped
after their session timeout and the rest rebalance. A new group waits
briefly (`--rebalance-delay`) for more members, so a consumer fleet that
starts together doesn't rebalance once per member.

Committed offsets are records in an internal topic, `__consumer_offsets`,
the same way Kafka keeps them; on start the latest value per group and
partition is rebuilt from it.

## How it works

```
 client ──TCP──▶ connection: int32 size-prefixed frames, answered in order
                   │
                   ▼
                 header (v1/v2) ─▶ schema interpreter ─▶ handler
                   ▲  one description per API, every version, classic and
                   │  flexible (compact lengths, tagged fields)
                   │
   Produce ─▶ validate batch (CRC-32C, offsets, codec) ─▶ producer state ─┐
                                                                         ▼
   Fetch ◀── long poll, woken on new data ◀── Log ── segments: .log + .index
   ListOffsets ◀── time index in .index ◀──┘   │  group-commit fdatasync
                                                │  retention by age and size
   JoinGroup/SyncGroup/Heartbeat ─▶ group coordinator
   OffsetCommit/OffsetFetch ─▶ offset store ─▶ __consumer_offsets (a Log too)
```

- **One description, every version.** Each API is a list of fields with the
  versions they exist in and are nullable in, the way Kafka's own JSON
  message definitions do it. One small interpreter reads and writes all of
  it; there is no per-version code.
- **The log stores batches as the producer sent them.** On append, sluice
  validates a batch and writes its offset and leader epoch into the header;
  those two fields are outside the CRC, so the checksum still holds and the
  data isn't recompressed. A fetch sends file bytes back as they are.
- **Segments** roll at `--segment-bytes`. Each has a sparse index of
  (relative offset, position, max timestamp so far) every 4 KB, used for
  both offset and time lookups.
- **Long polls.** A fetch with nothing to return waits until any of its
  partitions gets data, or its `maxWaitMs` runs out (capped at
  `--max-fetch-wait`).

## Supported APIs

| API | versions |
|---|---|
| Produce | 3–9 |
| Fetch | 4–12 |
| ListOffsets | 1–7 |
| Metadata | 0–12 |
| OffsetCommit / OffsetFetch | 0–8 / 0–7 |
| FindCoordinator | 0–4 |
| JoinGroup / SyncGroup / Heartbeat / LeaveGroup | 0–7 / 0–5 / 0–4 / 0–4 |
| DescribeGroups / ListGroups | 0–5 / 0–4 |
| CreateTopics / DeleteTopics | 0–5 / 0–4 |
| InitProducerId | 0–4 |
| ApiVersions | 0–3 |

Topic configs accepted on create: `retention.ms`, `retention.bytes`,
`segment.bytes`. Anything else is `INVALID_CONFIG` rather than silently
ignored.

## Tested against real clients

- **kafkajs** (JavaScript): produce and consume with gzip and per-key order,
  a three-member group splitting six partitions and rebalancing when one
  leaves, offsets surviving a restart, admin operations, idempotent retries
  and fencing, corrupt and oversized batches refused.
- **librdkafka** through confluent-kafka (C): idempotent gzip produce, a
  two-member group, commits, watermarks, offsets by time, admin.
- **kafka-python** (pure Python): produce, consume, list and describe groups,
  committed offsets.

librdkafka logs a response it can't parse and carries on, so the Python
check also fails on any protocol error librdkafka logs. That found two
things the JavaScript tests had missed: an empty fetch answered with a null
record set (Kafka always sends an empty one), and offsets-by-time answered
with the start of a batch rather than the exact record.

## Hostile input

A fuzz test takes valid requests for 14 APIs and damages them: one field set
to an edge value (null, −1, 2³¹−1, an empty or 300-byte string, a doubled
array), bytes flipped, frames cut short, lengths replaced, trailing junk,
wrong versions, noise. Each goes on its own connection, followed by a valid
request. sluice must either answer that request or close the connection.
It must never hang, and never hit an internal error. 50,000 cases:

| outcome | cases |
|---:|---|
| 25,932 | the damaged request was answered (with an error code where due) |
| 18,519 | the connection was closed as malformed |
| 5,549 | the mutation couldn't be encoded (e.g. a string in an int field) |
| **0** | internal errors or hangs |

It found one: a fetch asking to wait 2³¹ ms parked its connection for
weeks. Waits are capped now. Checked the other way round too: with a null
check removed from the produce path, or null strings let through the
decoder, the 3,000-case run that CI does on every push fails.

## Speed

On an Apple M3, librdkafka (confluent-kafka) on the same machine, 1,000,000
messages of 100 bytes, 4 partitions, `acks=all`, idempotent
(`npm run build && python bench/bench.py`):

| flush | compression | produce | | consume | |
|---|---|---:|---:|---:|---:|
| always (fsync before ack) | none | 450,000 msg/s | 45 MB/s | 1,170,000 msg/s | 117 MB/s |
| every 100 ms | none | 860,000 msg/s | 86 MB/s | 1,900,000 msg/s | 190 MB/s |
| always | gzip | 460,000 msg/s | 46 MB/s | 2,500,000 msg/s | 250 MB/s |

Syncing before every acknowledgement costs about half the produce
throughput, not orders of magnitude, because concurrent produce requests
share one `fdatasync`. The consumer number varies most between runs; the
broker itself sits mostly idle during it.

## Not there

- replication, more than one broker, KRaft or ZooKeeper
- transactions (transactional batches are refused), exactly-once reads
- SASL and TLS
- log compaction (`cleanup.policy=compact` is refused)
- opening snappy, lz4 and zstd batches: they're stored and served as they
  are, but offsets-by-time inside them is answered per batch
- incremental fetch sessions (KIP-227); clients fall back to full fetches
- the new consumer-group protocol (KIP-848), quotas, ACLs, admin APIs
  beyond create and delete

## Development

```bash
npm install
npm test                                     # ~50 tests, about 10 s
FUZZ_CASES=50000 npx vitest run tests/fuzz.test.ts
CRASH_KILLS=30 npx vitest run tests/crash.test.ts

python3 -m venv .venv && .venv/bin/pip install -r tests/clients/requirements.txt
npm run build && .venv/bin/python tests/clients/check_clients.py
.venv/bin/python bench/bench.py
```

## License

MIT
