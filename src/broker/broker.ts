// The broker: a TCP server speaking the Kafka protocol, in front of the logs.
//
// Each connection is a stream of size-prefixed requests, answered strictly
// in order: like Kafka, the broker reads the next request only after the
// previous one is answered, which is also what makes long-polling fetches
// simple. Anything malformed closes the connection.

import crypto from "node:crypto";
import fs from "node:fs";
import net from "node:net";
import path from "node:path";
import { BatchError, peekBatch, validateProduced, type BatchInfo } from "../log/batch.js";
import { OffsetOutOfRange, type Log, type LogConfig } from "../log/log.js";
import { API_BY_KEY, APIS, ERR, KEY, type Api } from "../protocol/apis.js";
import { ProtocolError, Reader, Writer } from "../protocol/bytes.js";
import { decode, encode } from "../protocol/schema.js";
import { GroupCoordinator } from "./groups.js";
import { OffsetStore } from "./offsets.js";
import { ProducerIds, ProducerState } from "./producers.js";
import { parseTopicConfigs, Topics, validTopicName } from "./topics.js";

export interface BrokerOptions {
  port: number;
  host: string;
  dataDir: string;
  advertisedHost: string;
  advertisedPort: number;
  nodeId: number;
  defaultPartitions: number;
  autoCreateTopics: boolean;
  flush: "always" | number;
  segmentBytes: number;
  retentionMs: number;
  retentionBytes: number;
  retentionCheckMs: number;
  maxRequestBytes: number;
  maxMessageBytes: number;
  initialRebalanceDelayMs: number;
  minSessionTimeoutMs: number;
  maxSessionTimeoutMs: number;
  // a fetch long-poll waits at most this long, whatever maxWaitMs the client asks
  // for; requests on a connection are answered in order, so one fetch parked for
  // days would wedge the connection
  maxFetchWaitMs: number;
  log: (msg: string) => void;
}

export const DEFAULTS: BrokerOptions = {
  port: 9092,
  host: "127.0.0.1",
  dataDir: "./data",
  advertisedHost: "",
  advertisedPort: 0,
  nodeId: 0,
  defaultPartitions: 1,
  autoCreateTopics: true,
  flush: "always",
  segmentBytes: 128 * 1024 * 1024,
  retentionMs: 7 * 24 * 3600 * 1000,
  retentionBytes: -1,
  retentionCheckMs: 60_000,
  maxRequestBytes: 100 * 1024 * 1024,
  maxMessageBytes: 1024 * 1024 + 12,
  initialRebalanceDelayMs: 3000,
  minSessionTimeoutMs: 6000,
  maxSessionTimeoutMs: 1_800_000,
  maxFetchWaitMs: 30_000,
  log: () => {},
};

const OFFSETS_TOPIC = "__consumer_offsets";
const NO_AUTH_OPS = -2147483648;
// Kafka answers "no data" with an empty record set, never a null one, and
// librdkafka refuses a null (size -1) one
const NO_RECORDS: Buffer = Buffer.alloc(0);

type Handler = (body: any, version: number, conn: Conn) => Promise<object | null> | object | null;

interface Conn {
  socket: net.Socket;
  clientId: string;
}

export class Broker {
  readonly opts: BrokerOptions;
  readonly topics: Topics;
  readonly groups: GroupCoordinator;
  readonly offsets: OffsetStore;
  readonly clusterId: string;
  private producers = new Map<Log, ProducerState>();
  private producerIds: ProducerIds;
  private server: net.Server | null = null;
  private sockets = new Set<net.Socket>();
  private timers: NodeJS.Timeout[] = [];
  private handlers: Record<number, Handler>;
  private closing = false;
  private parked = new Set<() => void>(); // fetches waiting for data

  constructor(options: Partial<BrokerOptions> = {}) {
    this.opts = { ...DEFAULTS, ...options };
    const dir = this.opts.dataDir;
    fs.mkdirSync(dir, { recursive: true });
    const metaFile = path.join(dir, "meta.json");
    let meta: { clusterId?: string } = {};
    try { meta = JSON.parse(fs.readFileSync(metaFile, "utf8")); } catch {}
    if (!meta.clusterId) {
      meta.clusterId = crypto.randomBytes(16).toString("base64url").slice(0, 22);
      fs.writeFileSync(metaFile, JSON.stringify(meta));
    }
    this.clusterId = meta.clusterId;

    const logCfg: Partial<LogConfig> = {
      flush: this.opts.flush,
      segmentBytes: this.opts.segmentBytes,
      retentionMs: this.opts.retentionMs,
      retentionBytes: this.opts.retentionBytes,
    };
    this.topics = new Topics(dir, logCfg);
    const offsetsTopic = this.topics.get(OFFSETS_TOPIC)
      ?? this.topics.create(OFFSETS_TOPIC, 1, { segmentBytes: 1024 * 1024, retentionMs: -1, retentionBytes: -1 }, true);
    this.offsets = new OffsetStore(offsetsTopic.partitions[0]);
    this.groups = new GroupCoordinator({
      initialRebalanceDelayMs: this.opts.initialRebalanceDelayMs,
      minSessionTimeoutMs: this.opts.minSessionTimeoutMs,
      maxSessionTimeoutMs: this.opts.maxSessionTimeoutMs,
    });
    this.producerIds = new ProducerIds(path.join(dir, "producer-id"));

    this.handlers = {
      [KEY.ApiVersions]: () => this.apiVersions(),
      [KEY.Metadata]: (b, v) => this.metadata(b, v),
      [KEY.Produce]: (b, v) => this.produce(b, v),
      [KEY.Fetch]: (b, v) => this.fetch(b, v),
      [KEY.ListOffsets]: (b) => this.listOffsets(b),
      [KEY.CreateTopics]: (b, v) => this.createTopics(b, v),
      [KEY.DeleteTopics]: (b) => this.deleteTopics(b),
      [KEY.InitProducerId]: (b, v) => this.initProducerId(b, v),
      [KEY.FindCoordinator]: (b, v) => this.findCoordinator(b, v),
      [KEY.JoinGroup]: (b, v, c) => this.joinGroup(b, v, c),
      [KEY.SyncGroup]: (b) => this.syncGroup(b),
      [KEY.Heartbeat]: (b) => ({ errorCode: this.groups.get(b.groupId, false)?.heartbeat(b.memberId, b.generationId) ?? ERR.UNKNOWN_MEMBER_ID }),
      [KEY.LeaveGroup]: (b, v) => this.leaveGroup(b, v),
      [KEY.OffsetCommit]: (b, v) => this.offsetCommit(b, v),
      [KEY.OffsetFetch]: (b) => this.offsetFetch(b),
      [KEY.DescribeGroups]: (b) => ({
        throttleTimeMs: 0,
        groups: (b.groups as string[]).map((id) => this.groups.get(id, false)?.describe()
          ?? { errorCode: ERR.NONE, groupId: id, groupState: "Dead", protocolType: "", protocolData: "", members: [], authorizedOperations: NO_AUTH_OPS }),
      }),
      [KEY.ListGroups]: (b, v) => ({
        throttleTimeMs: 0,
        errorCode: ERR.NONE,
        groups: [...this.groups.groups.values()]
          .map((g) => ({ groupId: g.id, protocolType: g.protocolType ?? "", groupState: g.describe().groupState }))
          .filter((g) => v < 4 || b.statesFilter.length === 0 || b.statesFilter.includes(g.groupState)),
      }),
    };
  }

  get port(): number {
    const a = this.server?.address();
    return a && typeof a === "object" ? a.port : this.opts.port;
  }
  private get advertised(): { host: string; port: number } {
    return { host: this.opts.advertisedHost || this.opts.host, port: this.opts.advertisedPort || this.port };
  }

  async start(): Promise<void> {
    this.server = net.createServer((s) => this.accept(s));
    await new Promise<void>((resolve, reject) => {
      this.server!.once("error", reject);
      this.server!.listen(this.opts.port, this.opts.host, () => resolve());
    });
    const every = (ms: number, fn: () => void) => {
      const t = setInterval(fn, ms);
      t.unref();
      this.timers.push(t);
    };
    every(this.opts.retentionCheckMs, () => {
      const n = this.topics.enforceRetention();
      if (n) this.opts.log(`retention removed ${n} segment(s)`);
    });
    every(60_000, () => { for (const p of this.producers.values()) p.snapshot(); });
  }

  async close(): Promise<void> {
    if (this.closing) return;
    this.closing = true;
    for (const t of this.timers) clearInterval(t);
    // server.close waits for every connection to end, so end them first
    const stopped = new Promise<void>((r) => (this.server ? this.server.close(() => r()) : r()));
    for (const s of this.sockets) s.destroy();
    for (const wake of this.parked) wake();
    await stopped;
    this.groups.shutdown();
    for (const p of this.producers.values()) p.snapshot();
    await this.topics.close();
  }

  // ---- connections ----

  private accept(socket: net.Socket): void {
    this.sockets.add(socket);
    socket.setNoDelay(true);
    const conn: Conn = { socket, clientId: "" };
    let chunks: Buffer[] = [];
    let buffered = 0;
    const queue: Buffer[] = [];
    let busy = false;

    const drop = (why: string) => {
      this.opts.log(`closing ${socket.remoteAddress}:${socket.remotePort}: ${why}`);
      socket.destroy();
    };

    const pump = async () => {
      if (busy) return;
      busy = true;
      while (queue.length && !socket.destroyed) {
        const frame = queue.shift()!;
        try {
          const out = await this.handle(frame, conn);
          if (out && !socket.destroyed) {
            if (!socket.write(out)) await new Promise((r) => socket.once("drain", r));
          }
        } catch (e) {
          drop(e instanceof ProtocolError ? e.message : `internal error: ${(e as Error).stack}`);
        }
        if (queue.length < 8 && socket.isPaused()) socket.resume();
      }
      busy = false;
    };

    socket.on("data", (chunk) => {
      chunks.push(chunk);
      buffered += chunk.length;
      if (buffered < 4) return;
      let buf = chunks.length === 1 ? chunks[0] : Buffer.concat(chunks);
      let pos = 0;
      while (buf.length - pos >= 4) {
        const size = buf.readInt32BE(pos);
        if (size < 8 || size > this.opts.maxRequestBytes) return drop(`bad request size ${size}`);
        if (buf.length - pos - 4 < size) break;
        queue.push(buf.subarray(pos + 4, pos + 4 + size));
        pos += 4 + size;
      }
      buf = buf.subarray(pos);
      chunks = buf.length ? [buf] : [];
      buffered = buf.length;
      if (queue.length >= 32) socket.pause(); // a client pipelining faster than we answer
      void pump();
    });
    socket.on("error", () => {});
    socket.on("close", () => this.sockets.delete(socket));
  }

  private async handle(frame: Buffer, conn: Conn): Promise<Buffer | null> {
    const r = new Reader(frame);
    const apiKey = r.int16();
    const version = r.int16();
    const correlationId = r.int32();
    const api = API_BY_KEY.get(apiKey);
    if (!api) throw new ProtocolError(`unknown api key ${apiKey}`);
    if (apiKey === KEY.ApiVersions && version > api.max) {
      // a client newer than us asks first; tell it what we have, in v0 terms
      const w = new Writer();
      w.int32(0).int32(correlationId);
      encode(api.response, { ...this.apiVersions(), errorCode: ERR.UNSUPPORTED_VERSION }, w, 0, false);
      w.int32At(0, w.pos - 4);
      return w.finish();
    }
    if (version < api.min || version > api.max) throw new ProtocolError(`${api.name} v${version} isn't supported`);
    const flex = version >= api.flexible;
    conn.clientId = r.nullableString() ?? "";
    if (flex) r.skipTags();
    const body = decode(api.request, r, version, flex);
    const result = await this.handlers[apiKey](body, version, conn);
    if (result === null) return null; // acks=0
    return this.respond(api, version, correlationId, result);
  }

  private respond(api: Api, version: number, correlationId: number, body: object): Buffer {
    const flex = version >= api.flexible;
    const w = new Writer(512);
    w.int32(0).int32(correlationId);
    if (flex && api.key !== KEY.ApiVersions) w.uvarint(0); // response header v1
    encode(api.response, body, w, version, flex);
    w.int32At(0, w.pos - 4);
    return w.finish();
  }

  // ---- metadata ----

  private apiVersions() {
    return { errorCode: ERR.NONE, apiKeys: APIS.map((a) => ({ apiKey: a.key, minVersion: a.min, maxVersion: a.max })), throttleTimeMs: 0 };
  }

  private describeTopic(name: string, errorCode = ERR.NONE) {
    const t = this.topics.get(name);
    const n = this.opts.nodeId;
    return {
      errorCode,
      name,
      topicId: t?.id ?? null,
      isInternal: t?.internal ?? false,
      partitions: (t?.partitions ?? []).map((_, i) => ({
        errorCode: ERR.NONE, partitionIndex: i, leaderId: n, leaderEpoch: 0, replicaNodes: [n], isrNodes: [n], offlineReplicas: [],
      })),
      topicAuthorizedOperations: NO_AUTH_OPS,
    };
  }

  private metadata(b: any, v: number) {
    let names: (string | null)[];
    const wanted: { topicId?: Buffer; name: string | null }[] | null = b.topics;
    if (wanted === null || (v === 0 && wanted.length === 0)) names = [...this.topics.byName.keys()];
    else {
      names = wanted.map((t) => t.name ?? [...this.topics.byName.values()].find((x) => t.topicId && x.id.equals(t.topicId))?.name ?? null);
    }
    const allowAuto = this.opts.autoCreateTopics && (v < 4 || b.allowAutoTopicCreation);
    const topics = names.map((name) => {
      if (name === null) return { ...this.describeTopic(""), name: null, errorCode: ERR.UNKNOWN_TOPIC_OR_PARTITION };
      if (this.topics.get(name)) return this.describeTopic(name);
      if (!validTopicName(name)) return { ...this.describeTopic(name), errorCode: ERR.INVALID_TOPIC_EXCEPTION };
      if (!allowAuto) return { ...this.describeTopic(name), errorCode: ERR.UNKNOWN_TOPIC_OR_PARTITION };
      this.topics.create(name, this.opts.defaultPartitions);
      this.opts.log(`auto-created topic ${name}`);
      return this.describeTopic(name);
    });
    const { host, port } = this.advertised;
    return {
      throttleTimeMs: 0,
      brokers: [{ nodeId: this.opts.nodeId, host, port, rack: null }],
      clusterId: this.clusterId,
      controllerId: this.opts.nodeId,
      topics,
      clusterAuthorizedOperations: NO_AUTH_OPS,
    };
  }

  private async createTopics(b: any, v: number) {
    const seen = new Map<string, number>();
    for (const t of b.topics) seen.set(t.name, (seen.get(t.name) ?? 0) + 1);
    const results = [];
    for (const t of b.topics) {
      const fail = (errorCode: number, errorMessage: string) => ({ name: t.name, errorCode, errorMessage, numPartitions: -1, replicationFactor: -1, configs: null });
      if (seen.get(t.name)! > 1) { results.push(fail(ERR.INVALID_REQUEST, "topic listed twice")); continue; }
      if (!validTopicName(t.name)) { results.push(fail(ERR.INVALID_TOPIC_EXCEPTION, "invalid topic name")); continue; }
      if (this.topics.get(t.name)) { results.push(fail(ERR.TOPIC_ALREADY_EXISTS, `topic '${t.name}' already exists`)); continue; }
      let count = t.numPartitions === -1 ? this.opts.defaultPartitions : t.numPartitions;
      if (t.assignments.length) {
        if (t.numPartitions !== -1 || t.replicationFactor !== -1) { results.push(fail(ERR.INVALID_REQUEST, "both assignments and counts given")); continue; }
        if (t.assignments.some((a: any) => a.brokerIds.length !== 1 || a.brokerIds[0] !== this.opts.nodeId)) {
          results.push(fail(ERR.INVALID_REPLICATION_FACTOR, "there is one broker")); continue;
        }
        count = t.assignments.length;
      }
      if (count <= 0 || count > 10000) { results.push(fail(ERR.INVALID_PARTITIONS, "partition count must be 1..10000")); continue; }
      if (t.replicationFactor !== -1 && t.replicationFactor !== 1) {
        results.push(fail(ERR.INVALID_REPLICATION_FACTOR, "replication factor can only be 1: there is one broker")); continue;
      }
      const config = parseTopicConfigs(t.configs);
      if (typeof config === "string") { results.push(fail(ERR.INVALID_CONFIG, config)); continue; }
      if (!b.validateOnly) {
        this.topics.create(t.name, count, config);
        this.opts.log(`created topic ${t.name} (${count} partition${count === 1 ? "" : "s"})`);
      }
      results.push({ name: t.name, errorCode: ERR.NONE, errorMessage: null, numPartitions: count, replicationFactor: 1, configs: v >= 5 ? [] : null });
    }
    return { throttleTimeMs: 0, topics: results };
  }

  private async deleteTopics(b: any) {
    const responses = [];
    for (const name of b.topicNames as string[]) {
      const t = this.topics.get(name);
      if (!t) { responses.push({ name, errorCode: ERR.UNKNOWN_TOPIC_OR_PARTITION }); continue; }
      if (t.internal) { responses.push({ name, errorCode: ERR.INVALID_TOPIC_EXCEPTION }); continue; }
      for (const p of t.partitions) this.producers.delete(p);
      await this.topics.delete(name);
      await this.offsets.dropTopic(name);
      this.opts.log(`deleted topic ${name}`);
      responses.push({ name, errorCode: ERR.NONE });
    }
    return { throttleTimeMs: 0, responses };
  }

  // ---- produce ----

  private producerState(log: Log): ProducerState {
    let s = this.producers.get(log);
    if (!s) this.producers.set(log, (s = new ProducerState(log)));
    return s;
  }

  private async produce(b: any, v: number): Promise<object | null> {
    const acks: number = b.acks;
    const results: any[] = [];
    const waits: Promise<void>[] = [];
    for (const t of b.topics) {
      const parts: any[] = [];
      results.push({ name: t.name, partitions: parts });
      for (const p of t.partitions) {
        const res = { index: p.index, errorCode: ERR.NONE as number, baseOffset: -1, logAppendTimeMs: -1, logStartOffset: -1, recordErrors: [], errorMessage: null as string | null };
        parts.push(res);
        const fail = (code: number, msg: string) => { res.errorCode = code; res.errorMessage = msg; };
        if (b.transactionalId !== null) { fail(ERR.TRANSACTIONAL_ID_AUTHORIZATION_FAILED, "transactions aren't supported"); continue; }
        if (acks !== 0 && acks !== 1 && acks !== -1) { fail(ERR.INVALID_REQUIRED_ACKS, "acks must be 0, 1 or -1"); continue; }
        const topic = this.topics.get(t.name);
        const log = topic?.partitions[p.index];
        if (!log) { fail(ERR.UNKNOWN_TOPIC_OR_PARTITION, "unknown topic or partition"); continue; }
        if (topic.internal) { fail(ERR.INVALID_TOPIC_EXCEPTION, "internal topic"); continue; }
        const records: Buffer | null = p.records;
        if (!records || records.length === 0) { fail(ERR.CORRUPT_MESSAGE, "no records"); continue; }

        const batches: { buf: Buffer; info: BatchInfo }[] = [];
        try {
          let pos = 0;
          while (pos < records.length) {
            const info = peekBatch(records, pos);
            if (!info) throw new BatchError("batch cut short", "corrupt");
            if (info.size > this.opts.maxMessageBytes) {
              throw Object.assign(new BatchError(`batch of ${info.size} bytes is over the ${this.opts.maxMessageBytes} limit`, "corrupt"), { tooLarge: true });
            }
            validateProduced(records, info);
            batches.push({ buf: records, info });
            pos += info.size;
          }
        } catch (e) {
          if (!(e instanceof BatchError)) throw e;
          const code = (e as any).tooLarge ? ERR.MESSAGE_TOO_LARGE
            : e.code === "format" ? ERR.UNSUPPORTED_FOR_MESSAGE_FORMAT
            : e.code === "compression" ? ERR.UNSUPPORTED_COMPRESSION_TYPE
            : e.code === "record" && v >= 8 ? ERR.INVALID_RECORD
            : ERR.CORRUPT_MESSAGE;
          fail(code, e.message);
          continue;
        }

        // idempotent producers: a retried batch gets the offset it already has
        const idem = batches.some((x) => x.info.producerId >= 0);
        const state = idem ? this.producerState(log) : null;
        if (state) {
          if (batches.length !== 1) { fail(ERR.INVALID_REQUEST, "an idempotent producer sends one batch per partition"); continue; }
          const c = state.check(batches[0].info);
          if ("duplicate" in c) { res.baseOffset = c.duplicate; res.logStartOffset = log.logStartOffset; continue; }
          if ("error" in c) {
            fail(c.error === "fenced" ? ERR.INVALID_PRODUCER_EPOCH : ERR.OUT_OF_ORDER_SEQUENCE_NUMBER, `sequence ${batches[0].info.baseSequence} is ${c.error.replace("_", " ")}`);
            continue;
          }
        }
        const base = log.append(batches);
        if (state) state.record(batches[0].info, base);
        res.baseOffset = base;
        res.logStartOffset = log.logStartOffset;
        if (log.config.flush === "always") waits.push(log.flush());
      }
    }
    if (acks === 0) {
      // nobody waits for the answer, but the data still has to become visible
      void Promise.all(waits).catch((e) => this.opts.log(`flush failed: ${e}`));
      return null;
    }
    await Promise.all(waits);
    return { responses: results, throttleTimeMs: 0 };
  }

  // ---- fetch ----

  private async fetch(b: any, v: number): Promise<object> {
    const deadline = Date.now() + Math.min(Math.max(0, b.maxWaitMs), this.opts.maxFetchWaitMs);
    if (v >= 7 && b.sessionId !== 0) {
      // fetch sessions aren't kept, so an incremental fetch has nothing to refer to
      return { throttleTimeMs: 0, errorCode: 70, sessionId: 0, responses: [] };
    }
    for (;;) {
      const { responses, bytes, logs, failed } = this.readPartitions(b);
      if (bytes >= b.minBytes || failed || Date.now() >= deadline || logs.length === 0) {
        return { throttleTimeMs: 0, errorCode: ERR.NONE, sessionId: 0, responses };
      }
      // long poll: wait until any of these partitions gets new data, or time runs out
      await new Promise<void>((resolve) => {
        const offs: (() => void)[] = [];
        const done = () => { clearTimeout(timer); offs.forEach((f) => f()); this.parked.delete(done); resolve(); };
        const timer = setTimeout(done, deadline - Date.now());
        for (const l of logs) offs.push(l.onAdvance(done));
        this.parked.add(done);
      });
      if (this.closing) return { throttleTimeMs: 0, errorCode: ERR.NONE, sessionId: 0, responses: [] };
    }
  }

  private readPartitions(b: any) {
    let budget = b.maxBytes > 0 ? b.maxBytes : 0x7fffffff;
    let bytes = 0;
    let failed = false;
    const logs: Log[] = [];
    const responses = b.topics.map((t: any) => ({
      topic: t.topic,
      partitions: t.partitions.map((p: any) => {
        const out = {
          partitionIndex: p.partition, errorCode: ERR.NONE as number, highWatermark: -1, lastStableOffset: -1, logStartOffset: -1,
          abortedTransactions: null, preferredReadReplica: -1, records: NO_RECORDS,
        };
        const log = this.topics.partition(t.topic, p.partition);
        if (!log) { out.errorCode = ERR.UNKNOWN_TOPIC_OR_PARTITION; failed = true; return out; }
        logs.push(log);
        try {
          // the first partition with data may go over the budget, so a big batch can't block a consumer
          const room = bytes === 0 ? p.partitionMaxBytes : Math.min(p.partitionMaxBytes, budget);
          const r = room > 0 ? log.read(p.fetchOffset, room) : { data: null, highWatermark: log.highWatermark, logStartOffset: log.logStartOffset };
          if (r.data && bytes > 0 && r.data.length > room) r.data = null;
          out.records = r.data ?? NO_RECORDS;
          out.highWatermark = out.lastStableOffset = r.highWatermark;
          out.logStartOffset = r.logStartOffset;
          if (r.data) { bytes += r.data.length; budget -= r.data.length; }
        } catch (e) {
          if (!(e instanceof OffsetOutOfRange)) throw e;
          out.errorCode = ERR.OFFSET_OUT_OF_RANGE;
          out.highWatermark = out.lastStableOffset = log.highWatermark;
          out.logStartOffset = log.logStartOffset;
          failed = true;
        }
        return out;
      }),
    }));
    return { responses, bytes, logs, failed };
  }

  private listOffsets(b: any) {
    return {
      throttleTimeMs: 0,
      topics: b.topics.map((t: any) => ({
        name: t.name,
        partitions: t.partitions.map((p: any) => {
          const out = { partitionIndex: p.partitionIndex, errorCode: ERR.NONE as number, timestamp: -1, offset: -1, leaderEpoch: 0 };
          const log = this.topics.partition(t.name, p.partitionIndex);
          if (!log) return { ...out, errorCode: ERR.UNKNOWN_TOPIC_OR_PARTITION, leaderEpoch: -1 };
          if (p.timestamp === -1) out.offset = log.highWatermark;
          else if (p.timestamp === -2) out.offset = log.logStartOffset;
          else if (p.timestamp === -3) {
            const m = log.maxTimestampOffset();
            if (m) { out.offset = m.offset; out.timestamp = m.timestamp; }
          } else {
            const m = log.offsetForTime(p.timestamp);
            if (m) { out.offset = m.offset; out.timestamp = m.timestamp; }
          }
          return out;
        }),
      })),
    };
  }

  private initProducerId(b: any, v: number) {
    if (b.transactionalId !== null) return { throttleTimeMs: 0, errorCode: ERR.TRANSACTIONAL_ID_AUTHORIZATION_FAILED, producerId: -1, producerEpoch: -1 };
    // v3+: a producer that hit a fatal sequence error asks for its epoch to be bumped
    if (v >= 3 && b.producerId >= 0 && b.producerEpoch >= 0 && b.producerEpoch < 32767) {
      return { throttleTimeMs: 0, errorCode: ERR.NONE, producerId: b.producerId, producerEpoch: b.producerEpoch + 1 };
    }
    return { throttleTimeMs: 0, errorCode: ERR.NONE, producerId: this.producerIds.allocate(), producerEpoch: 0 };
  }

  // ---- groups ----

  private findCoordinator(b: any, v: number) {
    const { host, port } = this.advertised;
    const supported = (b.keyType ?? 0) === 0;
    const err = supported ? ERR.NONE : ERR.COORDINATOR_NOT_AVAILABLE;
    const msg = supported ? null : "transactions aren't supported";
    if (v >= 4) {
      return {
        throttleTimeMs: 0,
        coordinators: (b.coordinatorKeys as string[]).map((key) => ({ key, nodeId: supported ? this.opts.nodeId : -1, host: supported ? host : "", port: supported ? port : -1, errorCode: err, errorMessage: msg })),
      };
    }
    return { throttleTimeMs: 0, errorCode: err, errorMessage: msg, nodeId: supported ? this.opts.nodeId : -1, host: supported ? host : "", port: supported ? port : -1 };
  }

  private async joinGroup(b: any, v: number, conn: Conn) {
    if (!b.groupId) return { errorCode: ERR.INVALID_GROUP_ID, generationId: -1, leader: "", memberId: b.memberId, members: [] };
    const g = this.groups.get(b.groupId, true)!;
    const r = await g.join({
      groupId: b.groupId,
      memberId: b.memberId,
      groupInstanceId: b.groupInstanceId ?? null,
      sessionTimeoutMs: b.sessionTimeoutMs,
      rebalanceTimeoutMs: v >= 1 ? b.rebalanceTimeoutMs : b.sessionTimeoutMs,
      protocolType: b.protocolType,
      protocols: b.protocols,
      requireKnownMemberId: v >= 4,
      clientId: conn.clientId,
      clientHost: `/${conn.socket.remoteAddress ?? ""}`,
    });
    return { throttleTimeMs: 0, ...r };
  }

  private async syncGroup(b: any) {
    const g = this.groups.get(b.groupId, false);
    const r = g ? await g.sync(b.memberId, b.generationId, b.assignments) : { errorCode: ERR.UNKNOWN_MEMBER_ID, assignment: Buffer.alloc(0) };
    return { throttleTimeMs: 0, errorCode: r.errorCode, protocolType: g?.protocolType ?? null, protocolName: g?.protocolName ?? null, assignment: r.assignment };
  }

  private leaveGroup(b: any, v: number) {
    const g = this.groups.get(b.groupId, false);
    if (v < 3) return { throttleTimeMs: 0, errorCode: g ? g.leave(b.memberId) : ERR.UNKNOWN_MEMBER_ID };
    const members = (b.members as { memberId: string; groupInstanceId: string | null }[]).map((m) => ({
      memberId: m.memberId, groupInstanceId: m.groupInstanceId, errorCode: g ? g.leave(m.memberId) : ERR.UNKNOWN_MEMBER_ID,
    }));
    return { throttleTimeMs: 0, errorCode: ERR.NONE, members };
  }

  private async offsetCommit(b: any, v: number) {
    const g = this.groups.get(b.groupId, false);
    let groupError: number = ERR.NONE;
    if (!b.groupId) groupError = ERR.INVALID_GROUP_ID;
    else if (v >= 1) {
      if (g) groupError = g.canCommit(b.memberId, b.generationId);
      else if (b.generationId >= 0) groupError = ERR.ILLEGAL_GENERATION;
    }
    const entries: { topic: string; partition: number; committed: { offset: number; metadata: string | null; leaderEpoch: number } }[] = [];
    const topics = b.topics.map((t: any) => ({
      name: t.name,
      partitions: t.partitions.map((p: any) => {
        let errorCode = groupError;
        if (errorCode === ERR.NONE && !this.topics.partition(t.name, p.partitionIndex)) errorCode = ERR.UNKNOWN_TOPIC_OR_PARTITION;
        if (errorCode === ERR.NONE && (p.committedMetadata?.length ?? 0) > 4096) errorCode = 12; // OFFSET_METADATA_TOO_LARGE
        if (errorCode === ERR.NONE) {
          entries.push({ topic: t.name, partition: p.partitionIndex, committed: { offset: p.committedOffset, metadata: p.committedMetadata ?? null, leaderEpoch: p.committedLeaderEpoch ?? -1 } });
        }
        return { partitionIndex: p.partitionIndex, errorCode };
      }),
    }));
    await this.offsets.commit(b.groupId, entries);
    return { throttleTimeMs: 0, topics };
  }

  private offsetFetch(b: any) {
    const entry = (p: number, c: { offset: number; metadata: string | null; leaderEpoch: number } | undefined) => ({
      partitionIndex: p, committedOffset: c?.offset ?? -1, committedLeaderEpoch: c?.leaderEpoch ?? -1, metadata: c?.metadata ?? "", errorCode: ERR.NONE,
    });
    let topics;
    if (b.topics === null) {
      topics = [...this.offsets.all(b.groupId)].map(([name, parts]) => ({ name, partitions: [...parts].map(([p, c]) => entry(p, c)) }));
    } else {
      topics = b.topics.map((t: any) => ({ name: t.name, partitions: t.partitionIndexes.map((p: number) => entry(p, this.offsets.get(b.groupId, t.name, p))) }));
    }
    return { throttleTimeMs: 0, topics, errorCode: ERR.NONE };
  }
}
