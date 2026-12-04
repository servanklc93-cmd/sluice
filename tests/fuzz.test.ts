// Hostile input: valid requests with bytes flipped, cut short, lengths
// changed, or replaced by noise. The broker may answer, refuse, or close the
// connection, but it must never hit an internal error or stop serving.
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import type { Broker } from "../src/broker/broker.js";
import { buildBatch } from "../src/log/batch.js";
import { API_BY_KEY, KEY } from "../src/protocol/apis.js";
import { Writer } from "../src/protocol/bytes.js";
import { encode, type Field } from "../src/protocol/schema.js";
import net from "node:net";
import { RawClient, startBroker } from "./helpers.js";

// Sends one frame and then a valid ApiVersions request on a fresh connection;
// done when the broker either answers the ApiVersions or closes the connection.
const PROBE = (() => {
  const w = new Writer();
  w.int32(0).int16(KEY.ApiVersions).int16(0).int32(424242).nullableString("probe");
  w.int32At(0, w.pos - 4);
  return Buffer.from(w.finish());
})();
// 50k short connections run the machine out of ephemeral ports (TIME_WAIT);
// that's the test's limit, not the broker's, so wait and try again.
async function probe(port: number, f: Buffer): Promise<"answered" | "closed"> {
  for (let tries = 0; ; tries++) {
    try {
      return await probeOnce(port, f);
    } catch (e: any) {
      if (e.code !== "EADDRNOTAVAIL" || tries > 100) throw e;
      await new Promise((r) => setTimeout(r, 200));
    }
  }
}
function probeOnce(port: number, f: Buffer): Promise<"answered" | "closed"> {
  return new Promise((resolve, reject) => {
    let connected = false;
    const s = net.connect(port, "127.0.0.1");
    let buf = Buffer.alloc(0);
    const timer = setTimeout(() => { s.destroy(); reject(new Error(`broker neither answered nor closed: api ${f.length >= 8 ? f.readInt16BE(4) : "?"} v${f.length >= 8 ? f.readInt16BE(6) : "?"}`)); }, 5000);
    // reset rather than close, so neither end sits in TIME_WAIT holding the port
    const done = (r: "answered" | "closed") => { clearTimeout(timer); s.resetAndDestroy(); resolve(r); };
    s.on("connect", () => { connected = true; s.write(f); s.write(PROBE); });
    s.on("data", (d) => {
      buf = Buffer.concat([buf, d]);
      // walk the responses; ours is the one with the probe's correlation id
      let p = 0;
      while (buf.length - p >= 8) {
        const n = buf.readInt32BE(p);
        if (buf.length - p - 4 < n) break;
        if (buf.readInt32BE(p + 4) === 424242) return done("answered");
        p += 4 + n;
      }
    });
    s.on("error", (e: any) => {
      if (!connected) { clearTimeout(timer); s.destroy(); reject(e); }
    });
    s.on("end", () => done("closed"));
    s.on("close", () => { if (connected) done("closed"); });
  });
}

const CASES = Number(process.env.FUZZ_CASES ?? 3000);
let broker: Broker;
const internal: string[] = [];

beforeAll(async () => {
  broker = await startBroker({ maxFetchWaitMs: 1000, log: (m) => { if (m.includes("internal error")) internal.push(m); } });
});
afterAll(() => broker.close());

// mulberry32: a seeded generator whose low bits aren't periodic, so
// combinations of choices aren't silently out of reach
let seed = Number(process.env.FUZZ_SEED ?? 12345);
function rnd(n: number): number {
  seed = (seed + 0x6d2b79f5) | 0;
  let t = Math.imul(seed ^ (seed >>> 15), 1 | seed);
  t = (t + Math.imul(t ^ (t >>> 7), 61 | t)) ^ t;
  return Math.floor((((t ^ (t >>> 14)) >>> 0) / 4294967296) * n);
}

// the same layout, but every field may be null, so mutations can put nulls anywhere
const loose = (fields: Field[]): Field[] =>
  fields.map((f) => ({ ...f, nullable: "0+", type: Array.isArray(f.type) ? loose(f.type) : f.type }));

function frame(apiKey: number, version: number, body: object, anyNull = false): Buffer {
  const api = API_BY_KEY.get(apiKey)!;
  const flex = version >= api.flexible;
  const w = new Writer();
  w.int32(0).int16(apiKey).int16(version).int32(rnd(1000)).nullableString("fuzz");
  if (flex) w.uvarint(0);
  encode(anyNull ? loose(api.request) : api.request, body, w, version, flex);
  w.int32At(0, w.pos - 4);
  return Buffer.from(w.finish());
}

// Structure-aware: change one field of a decoded request to an edge value.
const EDGES: unknown[] = [null, -1, 0, 1, -2, 0x7fffffff, -0x80000000, 2 ** 53, "", "x".repeat(300), [], Buffer.alloc(0), Buffer.from([1, 2, 3])];
function mutateField(body: any): any {
  const copy = structuredCloneBody(body);
  const paths: { obj: any; key: string | number }[] = [];
  const walk = (o: any) => {
    if (Buffer.isBuffer(o) || o === null || typeof o !== "object") return;
    for (const k of Object.keys(o)) {
      paths.push({ obj: o, key: Array.isArray(o) ? Number(k) : k });
      walk(o[k]);
    }
  };
  walk(copy);
  const pick = paths[rnd(paths.length)];
  const old = pick.obj[pick.key];
  let edge = EDGES[rnd(EDGES.length)];
  // keep the type mostly plausible, so the mutation gets past the first check
  if (rnd(3) > 0) {
    if (typeof old === "number") edge = [-1, 0, 0x7fffffff, -0x80000000, 2 ** 40, old + 1][rnd(6)];
    else if (typeof old === "string") edge = ["", "a b", "x".repeat(250), "__consumer_offsets", null][rnd(5)];
    else if (Array.isArray(old)) edge = rnd(2) ? [] : [...old, ...old];
    else if (Buffer.isBuffer(old)) edge = rnd(2) ? null : Buffer.concat([old, old]);
  }
  pick.obj[pick.key] = edge;
  return copy;
}
function structuredCloneBody(o: any): any {
  if (Buffer.isBuffer(o)) return Buffer.from(o);
  if (Array.isArray(o)) return o.map(structuredCloneBody);
  if (o && typeof o === "object") return Object.fromEntries(Object.entries(o).map(([k, v]) => [k, structuredCloneBody(v)]));
  return o;
}

// one valid request of each kind, to mutate
function seeds(): [number, number, object][] {
  const records = buildBatch([{ key: "k", value: "v" }, { value: "w" }], { gzip: rnd(2) === 1 });
  const part = { partition: 0, currentLeaderEpoch: -1, fetchOffset: 0, logStartOffset: -1, partitionMaxBytes: 1 << 16 };
  return [
    [KEY.ApiVersions, 3, { clientSoftwareName: "f", clientSoftwareVersion: "1" }],
    [KEY.Metadata, 12, { topics: [{ topicId: null, name: "fz" }], allowAutoTopicCreation: true }],
    [KEY.Metadata, 1, { topics: null }],
    [KEY.Produce, 9, { transactionalId: null, acks: 1, timeoutMs: 100, topics: [{ name: "fz", partitions: [{ index: 0, records }] }] }],
    [KEY.Produce, 3, { transactionalId: null, acks: -1, timeoutMs: 100, topics: [{ name: "fz", partitions: [{ index: 0, records }] }] }],
    [KEY.Fetch, 12, { replicaId: -1, maxWaitMs: 0, minBytes: 0, maxBytes: 1 << 16, isolationLevel: 0, sessionId: 0, sessionEpoch: -1, topics: [{ topic: "fz", partitions: [part] }], forgottenTopics: [], rackId: "" }],
    [KEY.ListOffsets, 7, { replicaId: -1, isolationLevel: 0, topics: [{ name: "fz", partitions: [{ partitionIndex: 0, currentLeaderEpoch: -1, timestamp: -3 }] }] }],
    [KEY.JoinGroup, 7, { groupId: "fg", sessionTimeoutMs: 10000, rebalanceTimeoutMs: 100, memberId: "", groupInstanceId: null, protocolType: "consumer", protocols: [{ name: "range", metadata: Buffer.from([0, 1]) }] }],
    [KEY.OffsetCommit, 8, { groupId: "fg", generationId: -1, memberId: "", groupInstanceId: null, topics: [{ name: "fz", partitions: [{ partitionIndex: 0, committedOffset: 1, committedLeaderEpoch: -1, committedMetadata: "m" }] }] }],
    [KEY.OffsetFetch, 7, { groupId: "fg", topics: null, requireStable: false }],
    [KEY.CreateTopics, 5, { topics: [{ name: "fz2", numPartitions: 2, replicationFactor: 1, assignments: [], configs: [{ name: "retention.ms", value: "1000" }] }], timeoutMs: 100, validateOnly: true }],
    [KEY.InitProducerId, 4, { transactionalId: null, transactionTimeoutMs: 100, producerId: -1, producerEpoch: -1 }],
    [KEY.DescribeGroups, 5, { groups: ["fg", "nope"], includeAuthorizedOperations: false }],
    [KEY.FindCoordinator, 4, { keyType: 0, coordinatorKeys: ["fg"] }],
  ];
}

function mutate(f: Buffer): Buffer {
  const b = Buffer.from(f);
  switch (rnd(6)) {
    case 0: // flip a few bytes in the body
      for (let i = rnd(4) + 1; i > 0; i--) b[4 + rnd(b.length - 4)] = rnd(256);
      return b;
    case 1: { // cut it short, with the size fixed to match
      const cut = b.subarray(0, 12 + rnd(Math.max(1, b.length - 12)));
      cut.writeInt32BE(cut.length - 4, 0);
      return cut;
    }
    case 2: // extreme values in a 4-byte slot (counts, lengths)
      if (b.length > 16) b.writeInt32BE([0x7fffffff, -1, -2, 0x10000, 0][rnd(5)], 12 + rnd(b.length - 16));
      return b;
    case 3: { // trailing junk
      const out = Buffer.concat([b, Buffer.from(Array.from({ length: rnd(20) + 1 }, () => rnd(256)))]);
      out.writeInt32BE(out.length - 4, 0);
      return out;
    }
    case 4: // wrong version of the same api
      b.writeInt16BE(rnd(20) - 2, 6);
      return b;
    default: { // noise with a plausible size prefix
      const n = rnd(64) + 8;
      const out = Buffer.from(Array.from({ length: n + 4 }, () => rnd(256)));
      out.writeInt32BE(n, 0);
      return out;
    }
  }
}

describe("fuzzing the request decoder", () => {
  it(`${CASES} mutated requests: no internal errors, still serving`, async () => {
    const base = seeds();
    const frames = base.map(([k, v, b]) => frame(k, v, b));
    const outcomes = { answered: 0, closed: 0 };
    for (let i = 0; i < CASES; i++) {
      const which = rnd(base.length);
      let f: Buffer;
      if (rnd(2)) {
        const [k, v, b] = base[which];
        try { f = frame(k, v, mutateField(b), true); } catch { continue; }
      } else f = mutate(frames[which]);
      outcomes[await probe(broker.port, f)]++;
      if (internal.length) break;
    }
    expect(internal).toEqual([]);
    // and a well-behaved client still gets proper answers
    const ok = await RawClient.connect(broker.port);
    const v = await ok.request(KEY.ApiVersions, 3, { clientSoftwareName: "ok", clientSoftwareVersion: "1" });
    expect(v.errorCode).toBe(0);
    const md = await ok.request(KEY.Metadata, 12, { topics: null, allowAutoTopicCreation: false, includeTopicAuthorizedOperations: false });
    expect(md.brokers).toHaveLength(1);
    ok.close();
    // both kinds of outcome happened: mutations got refused and got through
    expect(outcomes.closed).toBeGreaterThan(CASES / 20);
    expect(outcomes.answered).toBeGreaterThan(CASES / 20);
  }, 120_000);

  it("a fetch asking to wait for weeks is answered after the broker's cap", async () => {
    const c = await RawClient.connect(broker.port);
    await c.request(KEY.Metadata, 12, { topics: [{ topicId: null, name: "idle" }], allowAutoTopicCreation: true, includeTopicAuthorizedOperations: false });
    const part = { partition: 0, currentLeaderEpoch: -1, fetchOffset: 0, logStartOffset: -1, partitionMaxBytes: 1 << 16 };
    const t0 = Date.now();
    const r = await c.request(KEY.Fetch, 12, { replicaId: -1, maxWaitMs: 0x7fffffff, minBytes: 1, maxBytes: 1 << 16, isolationLevel: 0, sessionId: 0, sessionEpoch: -1, topics: [{ topic: "idle", partitions: [part] }], forgottenTopics: [], rackId: "" }, 5000);
    const took = Date.now() - t0;
    expect(r.errorCode).toBe(0);
    expect(took).toBeGreaterThanOrEqual(900);
    expect(took).toBeLessThan(3000);
    c.close();
  });
});
