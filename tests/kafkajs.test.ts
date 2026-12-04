import { CompressionTypes, Kafka, logLevel, type Consumer } from "kafkajs";
import { afterEach, describe, expect, it } from "vitest";
import type { Broker } from "../src/broker/broker.js";
import { buildBatch } from "../src/log/batch.js";
import { ERR, KEY } from "../src/protocol/apis.js";
import { RawClient, sleep, startBroker, until } from "./helpers.js";

const cleanup: (() => Promise<unknown>)[] = [];
afterEach(async () => {
  // clients first, all at once (each may be waiting out a long poll), then brokers
  const fns = cleanup.splice(0).reverse();
  const brokers = fns.filter((f) => (f as any).broker);
  await Promise.all(fns.filter((f) => !(f as any).broker).map((f) => f().catch(() => {})));
  for (const f of brokers) await f().catch(() => {});
});
const brokerCleanup = (b: Broker) => Object.assign(() => b.close(), { broker: true });

async function setup(opts = {}) {
  const broker = await startBroker(opts);
  cleanup.push(brokerCleanup(broker));
  const kafka = new Kafka({ brokers: [`127.0.0.1:${broker.port}`], logLevel: logLevel.NOTHING, retry: { retries: 3 } });
  return { broker, kafka };
}

async function connected<T extends { connect(): Promise<void>; disconnect(): Promise<void> }>(c: T): Promise<T> {
  await c.connect();
  cleanup.push(() => c.disconnect());
  return c;
}

describe("with kafkajs", () => {
  it("produces and consumes, keeping per-key order, plain and gzip", async () => {
    const { kafka } = await setup();
    const admin = await connected(kafka.admin());
    await admin.createTopics({ topics: [{ topic: "orders", numPartitions: 4 }] });
    const producer = await connected(kafka.producer());
    for (let i = 0; i < 40; i++) {
      await producer.send({
        topic: "orders",
        compression: i % 2 ? CompressionTypes.GZIP : CompressionTypes.None,
        messages: Array.from({ length: 25 }, (_, k) => ({ key: `user-${k % 9}`, value: `${i * 25 + k}`, headers: { n: String(k) } })),
      });
    }
    const consumer = await connected(kafka.consumer({ groupId: "readers", maxWaitTimeInMs: 500 }));
    await consumer.subscribe({ topic: "orders", fromBeginning: true });
    const seen = new Map<string, number[]>();
    let count = 0;
    await consumer.run({
      eachMessage: async ({ message }) => {
        const key = message.key!.toString();
        if (!seen.has(key)) seen.set(key, []);
        seen.get(key)!.push(Number(message.value!.toString()));
        expect(message.headers!.n).toBeDefined();
        count++;
      },
    });
    await until(() => count === 1000, 15000, "1000 messages");
    for (const values of seen.values()) expect(values).toEqual([...values].sort((a, b) => a - b));
  });

  it("splits partitions across a group and rebalances when a member leaves", async () => {
    const { kafka } = await setup();
    const admin = await connected(kafka.admin());
    await admin.createTopics({ topics: [{ topic: "jobs", numPartitions: 6 }] });
    const producer = await connected(kafka.producer());
    const got = new Map<string, Set<number>>(); // consumer -> partitions it read from
    const values: string[] = [];
    const consumers: Consumer[] = [];
    for (const name of ["a", "b", "c"]) {
      const c = await connected(kafka.consumer({ groupId: "workers", heartbeatInterval: 300, sessionTimeout: 6000, maxWaitTimeInMs: 500 }));
      await c.subscribe({ topic: "jobs", fromBeginning: true });
      got.set(name, new Set());
      await c.run({
        eachMessage: async ({ partition, message }) => {
          got.get(name)!.add(partition);
          values.push(message.value!.toString());
        },
      });
      consumers.push(c);
    }
    // wait until all three are in one generation
    await until(async () => {
      const d = await admin.describeGroups(["workers"]).catch(() => null);
      return d?.groups[0].members.length === 3 && d.groups[0].state === "Stable";
    }, 20000, "a stable group of three");
    await sleep(500);
    await producer.send({ topic: "jobs", messages: Array.from({ length: 600 }, (_, i) => ({ key: `${i}`, value: `v${i}` })) });
    await until(() => values.length === 600, 15000, "600 messages");
    const all = [...got.values()].flatMap((s) => [...s]);
    expect(new Set(all).size).toBe(6); // every partition read
    expect(all.length).toBe(6); // by exactly one member each
    expect(new Set(values).size).toBe(600);

    await consumers[0].disconnect();
    await sleep(200);
    values.length = 0;
    for (const s of got.values()) s.clear();
    await until(async () => {
      const d = await admin.describeGroups(["workers"]).catch(() => null);
      return d?.groups[0].members.length === 2 && d.groups[0].state === "Stable";
    }, 20000, "a stable group of two");
    await producer.send({ topic: "jobs", messages: Array.from({ length: 300 }, (_, i) => ({ key: `${i}`, value: `w${i}` })) });
    await until(() => values.length >= 300, 15000, "300 more messages");
    expect(got.get("a")!.size).toBe(0);
    expect(new Set([...got.get("b")!, ...got.get("c")!]).size).toBe(6);
  }, 60000);

  it("keeps committed offsets across a restart", async () => {
    const { broker, kafka } = await setup();
    const dir = broker.opts.dataDir, port = broker.port;
    const producer = await connected(kafka.producer());
    await producer.send({ topic: "log", messages: Array.from({ length: 100 }, (_, i) => ({ value: `${i}` })) });
    let consumer = await connected(kafka.consumer({ groupId: "g", maxWaitTimeInMs: 500 }));
    await consumer.subscribe({ topic: "log", fromBeginning: true });
    let n = 0;
    await consumer.run({ eachMessage: async () => { n++; } });
    await until(() => n === 100, 10000, "first 100");
    await consumer.disconnect();
    await producer.disconnect();
    await broker.close();

    const again = await startBroker({ dataDir: dir, port });
    cleanup.push(brokerCleanup(again));
    const producer2 = await connected(kafka.producer());
    await producer2.send({ topic: "log", messages: Array.from({ length: 50 }, (_, i) => ({ value: `${100 + i}` })) });
    consumer = await connected(kafka.consumer({ groupId: "g", maxWaitTimeInMs: 500 }));
    await consumer.subscribe({ topic: "log", fromBeginning: true });
    const second: number[] = [];
    await consumer.run({ eachMessage: async ({ message }) => { second.push(Number(message.value!.toString())); } });
    await until(() => second.length >= 50, 10000, "next 50");
    await sleep(300);
    expect(second).toEqual(Array.from({ length: 50 }, (_, i) => 100 + i)); // nothing old re-read
  }, 30000);

  it("admin: create with configs, refuse duplicates, list offsets, delete", async () => {
    const { kafka } = await setup();
    const admin = await connected(kafka.admin());
    expect(await admin.createTopics({ topics: [{ topic: "a", numPartitions: 2, configEntries: [{ name: "retention.ms", value: "60000" }] }] })).toBe(true);
    expect(await admin.createTopics({ topics: [{ topic: "a" }] })).toBe(false);
    const errorType = (p: Promise<unknown>) => p.then(() => "ok", (e) => e.errors?.[0]?.type ?? e.type ?? String(e));
    expect(await errorType(admin.createTopics({ topics: [{ topic: "b", replicationFactor: 3 }] }))).toBe("INVALID_REPLICATION_FACTOR");
    expect(await errorType(admin.createTopics({ topics: [{ topic: "c", configEntries: [{ name: "cleanup.policy", value: "compact" }] }] }))).toBe("INVALID_CONFIG");
    const producer = await connected(kafka.producer());
    const t0 = Date.now();
    await producer.send({ topic: "a", messages: [{ value: "1", partition: 0, timestamp: String(t0 - 5000) }, { value: "2", partition: 0, timestamp: String(t0) }] });
    const offsets = await admin.fetchTopicOffsets("a");
    expect(offsets.find((o) => o.partition === 0)).toMatchObject({ low: "0", high: "2" });
    const byTime = await admin.fetchTopicOffsetsByTimestamp("a", t0 - 1000);
    expect(byTime.find((o) => o.partition === 0)!.offset).toBe("1"); // the record, though both share a batch
    expect((await admin.listTopics()).sort()).toEqual(["__consumer_offsets", "a"]);
    await admin.deleteTopics({ topics: ["a"] });
    expect(await admin.listTopics()).toEqual(["__consumer_offsets"]);
  });
});

describe("protocol edges", () => {
  async function raw() {
    const { broker } = await setup();
    const c = await RawClient.connect(broker.port);
    cleanup.push(async () => c.close());
    return { broker, c };
  }
  const produce = (c: RawClient, records: Buffer, acks = -1, version = 7) =>
    c.request(KEY.Produce, version, { transactionalId: null, acks, timeoutMs: 1000, topics: [{ name: "t", partitions: [{ index: 0, records }] }] }, 3000);

  it("an idempotent producer's retry is written once and gets its first offset", async () => {
    const { broker, c } = await raw();
    await c.request(KEY.Metadata, 9, { topics: [{ name: "t" }], allowAutoTopicCreation: true });
    const pid = await c.request(KEY.InitProducerId, 4, { transactionalId: null, transactionTimeoutMs: 1000, producerId: -1, producerEpoch: -1 });
    expect(pid.errorCode).toBe(0);
    const mk = (seq: number, epoch = 0) => buildBatch([{ value: `s${seq}` }, { value: `s${seq}b` }], { producerId: pid.producerId, producerEpoch: epoch, baseSequence: seq });
    const first = await produce(c, mk(0));
    const again = await produce(c, mk(0));
    expect(first.responses[0].partitions[0]).toMatchObject({ errorCode: 0, baseOffset: 0 });
    expect(again.responses[0].partitions[0]).toMatchObject({ errorCode: 0, baseOffset: 0 });
    expect((await produce(c, mk(2))).responses[0].partitions[0]).toMatchObject({ errorCode: 0, baseOffset: 2 });
    expect((await produce(c, mk(7))).responses[0].partitions[0].errorCode).toBe(ERR.OUT_OF_ORDER_SEQUENCE_NUMBER);
    // a new epoch starts again at 0; the old one is fenced off
    const bumped = await c.request(KEY.InitProducerId, 4, { transactionalId: null, transactionTimeoutMs: 1000, producerId: pid.producerId, producerEpoch: 0 });
    expect(bumped).toMatchObject({ producerId: pid.producerId, producerEpoch: 1 });
    expect((await produce(c, mk(0, 1))).responses[0].partitions[0]).toMatchObject({ errorCode: 0, baseOffset: 4 });
    expect((await produce(c, mk(4, 0))).responses[0].partitions[0].errorCode).toBe(ERR.INVALID_PRODUCER_EPOCH);
    expect(broker.topics.partition("t", 0)!.logEndOffset).toBe(6);
  });

  it("refuses corrupt, oversized and transactional batches", async () => {
    const { c } = await raw();
    await c.request(KEY.Metadata, 9, { topics: [{ name: "t" }], allowAutoTopicCreation: true });
    const good = buildBatch([{ value: "x" }]);
    const bad = Buffer.from(good);
    bad[bad.length - 1] ^= 1;
    expect((await produce(c, bad)).responses[0].partitions[0].errorCode).toBe(ERR.CORRUPT_MESSAGE);
    const big = buildBatch([{ value: Buffer.alloc(2 * 1024 * 1024, 7) }]);
    expect((await produce(c, big)).responses[0].partitions[0].errorCode).toBe(ERR.MESSAGE_TOO_LARGE);
    const txn = await c.request(KEY.Produce, 7, { transactionalId: "tx", acks: -1, timeoutMs: 1000, topics: [{ name: "t", partitions: [{ index: 0, records: good }] }] });
    expect(txn.responses[0].partitions[0].errorCode).toBe(ERR.TRANSACTIONAL_ID_AUTHORIZATION_FAILED);
    expect((await produce(c, good)).responses[0].partitions[0]).toMatchObject({ errorCode: 0, baseOffset: 0 });
  });

  it("acks=0 gets no answer, but the data is written", async () => {
    const { broker, c } = await raw();
    await c.request(KEY.Metadata, 9, { topics: [{ name: "t" }], allowAutoTopicCreation: true });
    await expect(produce(c, buildBatch([{ value: "fire" }]), 0)).rejects.toThrow("no reply");
    await until(() => broker.topics.partition("t", 0)!.highWatermark === 1, 2000, "the write");
  });

  it("a fetch waits for data, and returns as soon as some arrives", async () => {
    const { c, broker } = await raw();
    await c.request(KEY.Metadata, 9, { topics: [{ name: "t" }], allowAutoTopicCreation: true });
    const fetch = (wait: number) => c.request(KEY.Fetch, 11, {
      replicaId: -1, maxWaitMs: wait, minBytes: 1, maxBytes: 1 << 20, isolationLevel: 0, sessionId: 0, sessionEpoch: -1,
      topics: [{ topic: "t", partitions: [{ partition: 0, currentLeaderEpoch: -1, fetchOffset: 0, logStartOffset: -1, partitionMaxBytes: 1 << 20 }] }],
      forgottenTopics: [], rackId: "",
    }, 5000);
    let t = Date.now();
    const empty = await fetch(400);
    expect(Date.now() - t).toBeGreaterThanOrEqual(380);
    // an empty record set, not a null one (librdkafka refuses a null one)
    expect(empty.responses[0].partitions[0].records).toEqual(Buffer.alloc(0));

    t = Date.now();
    const waiting = fetch(3000);
    await sleep(150);
    const other = await RawClient.connect(broker.port);
    cleanup.push(async () => other.close());
    await other.request(KEY.Produce, 7, { transactionalId: null, acks: 1, timeoutMs: 1000, topics: [{ name: "t", partitions: [{ index: 0, records: buildBatch([{ value: "wake" }]) }] }] });
    const full = await waiting;
    expect(Date.now() - t).toBeLessThan(1500);
    expect(full.responses[0].partitions[0].records.length).toBeGreaterThan(0);
  });

  it("answers an ApiVersions version it doesn't know with what it does", async () => {
    const { c } = await raw();
    const res = await c.request(KEY.ApiVersions, 3, { clientSoftwareName: "x", clientSoftwareVersion: "1" });
    expect(res.errorCode).toBe(0);
    expect(res.apiKeys.find((k: any) => k.apiKey === 0)).toEqual({ apiKey: 0, minVersion: 3, maxVersion: 9 });
  });
});
