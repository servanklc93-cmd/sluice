// Record batches, format v2 (magic 2): the unit that's produced, stored and
// fetched. The broker stores a batch exactly as the producer sent it, apart
// from the base offset and leader epoch, which aren't covered by the CRC.
//
//  0  baseOffset            int64
//  8  batchLength           int32   bytes after this field
// 12  partitionLeaderEpoch  int32
// 16  magic                 int8
// 17  crc                   uint32  CRC-32C of everything from attributes on
// 21  attributes            int16   compression (bits 0-2), timestamp type, txn, control
// 23  lastOffsetDelta       int32
// 27  baseTimestamp         int64
// 35  maxTimestamp          int64
// 43  producerId            int64
// 51  producerEpoch         int16
// 53  baseSequence          int32
// 57  recordCount           int32
// 61  records...

import { gunzipSync, gzipSync } from "node:zlib";
import { Reader, Writer } from "../protocol/bytes.js";
import { crc32c } from "../protocol/crc32c.js";

export const HEADER = 61;
export const LOG_OVERHEAD = 12; // baseOffset + batchLength

export class BatchError extends Error {
  constructor(message: string, readonly code: "corrupt" | "format" | "compression" | "record") {
    super(message);
  }
}

export interface BatchInfo {
  start: number; // position of the batch in the buffer it was read from
  size: number;
  baseOffset: number;
  lastOffsetDelta: number;
  attributes: number;
  baseTimestamp: number;
  maxTimestamp: number;
  producerId: number;
  producerEpoch: number;
  baseSequence: number;
  recordCount: number;
}

export const compressionOf = (attributes: number) => attributes & 7;
export const isControl = (attributes: number) => (attributes & 0x20) !== 0;
export const isTransactional = (attributes: number) => (attributes & 0x10) !== 0;

// Reads a batch header; needs only the first 61 bytes of the batch.
export function readHeader(buf: Buffer, pos: number): BatchInfo {
  const length = buf.readInt32BE(pos + 8);
  if (length < HEADER - LOG_OVERHEAD) throw new BatchError(`batch length ${length} is too small`, "corrupt");
  const magic = buf.readInt8(pos + 16);
  if (magic !== 2) throw new BatchError(`message format v${magic} isn't supported, only v2`, "format");
  return {
    start: pos,
    size: LOG_OVERHEAD + length,
    baseOffset: Number(buf.readBigInt64BE(pos)),
    lastOffsetDelta: buf.readInt32BE(pos + 23),
    attributes: buf.readInt16BE(pos + 21),
    baseTimestamp: Number(buf.readBigInt64BE(pos + 27)),
    maxTimestamp: Number(buf.readBigInt64BE(pos + 35)),
    producerId: Number(buf.readBigInt64BE(pos + 43)),
    producerEpoch: buf.readInt16BE(pos + 51),
    baseSequence: buf.readInt32BE(pos + 53),
    recordCount: buf.readInt32BE(pos + 57),
  };
}

// The batch at `pos`, or null if the buffer ends before the whole batch does
// (a torn write at the end of a segment, or a fetch cut off by max bytes).
export function peekBatch(buf: Buffer, pos: number, end = buf.length): BatchInfo | null {
  if (end - pos < HEADER) return null;
  const b = readHeader(buf, pos);
  return end - pos < b.size ? null : b;
}

export function crcOk(buf: Buffer, b: BatchInfo): boolean {
  return buf.readUInt32BE(b.start + 17) === crc32c(buf, b.start + 21, b.start + b.size);
}

export function setBaseOffset(buf: Buffer, start: number, offset: number): void {
  buf.writeBigInt64BE(BigInt(offset), start);
  buf.writeInt32BE(0, start + 12); // partition leader epoch: one broker, one epoch
}

export interface Rec {
  offset: number;
  timestamp: number;
  key: Buffer | null;
  value: Buffer | null;
  headers: [string, Buffer | null][];
}

// The records inside a batch. Uncompressed and gzip batches can be opened;
// snappy, lz4 and zstd ones are stored and served as they are, but the
// broker can't look inside them.
export function recordsOf(buf: Buffer, b: BatchInfo): Rec[] {
  let body = buf.subarray(b.start + HEADER, b.start + b.size);
  const codec = compressionOf(b.attributes);
  if (codec === 1) {
    try { body = gunzipSync(body); } catch { throw new BatchError("gzip data doesn't inflate", "compression"); }
  } else if (codec !== 0) {
    throw new BatchError(`can't open compression type ${codec}`, "compression");
  }
  const r = new Reader(body);
  const out: Rec[] = [];
  try {
    for (let i = 0; i < b.recordCount; i++) {
      const len = r.varint();
      const end = r.pos + len;
      if (len < 0 || end > r.end) throw new Error("record runs past the batch");
      r.int8(); // attributes, unused
      const timestamp = b.baseTimestamp + r.varlong();
      const offsetDelta = r.varint();
      const kl = r.varint();
      const key = kl < 0 ? null : Buffer.from(r.bytes(kl));
      const vl = r.varint();
      const value = vl < 0 ? null : Buffer.from(r.bytes(vl));
      const headers: [string, Buffer | null][] = [];
      const hc = r.varint();
      if (hc < 0 || hc > end - r.pos) throw new Error("bad header count");
      for (let h = 0; h < hc; h++) {
        const hk = r.bytes(r.varint()).toString("utf8");
        const hl = r.varint();
        headers.push([hk, hl < 0 ? null : Buffer.from(r.bytes(hl))]);
      }
      if (r.pos !== end) throw new Error("record length doesn't match its contents");
      out.push({ offset: b.baseOffset + offsetDelta, timestamp, key, value, headers });
    }
    if (r.remaining !== 0) throw new Error("bytes left over after the last record");
  } catch (e) {
    if (e instanceof BatchError) throw e;
    throw new BatchError(`malformed record: ${(e as Error).message}`, "record");
  }
  return out;
}

// What a produced batch must satisfy before it goes on disk. Offsets inside
// the batch have to be 0..n-1, since the broker hands out offsets by batch.
export function validateProduced(buf: Buffer, b: BatchInfo): void {
  if (!crcOk(buf, b)) throw new BatchError("CRC mismatch", "corrupt");
  if (b.recordCount <= 0) throw new BatchError("empty batch", "record");
  if (b.lastOffsetDelta !== b.recordCount - 1) throw new BatchError("last offset delta doesn't match the record count", "record");
  if (isControl(b.attributes) || isTransactional(b.attributes)) throw new BatchError("transactions aren't supported", "format");
  const codec = compressionOf(b.attributes);
  if (codec > 4) throw new BatchError(`unknown compression type ${codec}`, "compression");
  if (codec === 0 || codec === 1) {
    const recs = recordsOf(buf, b);
    for (let i = 0; i < recs.length; i++) {
      if (recs[i].offset !== b.baseOffset + i) throw new BatchError("record offsets aren't consecutive", "record");
    }
  }
}

// Builds a batch, for the broker's own internal topics and for tests.
export function buildBatch(
  records: { key?: Buffer | string | null; value: Buffer | string | null; timestamp?: number; headers?: [string, Buffer | string][] }[],
  opts: { baseOffset?: number; producerId?: number; producerEpoch?: number; baseSequence?: number; gzip?: boolean } = {},
): Buffer {
  const now = Date.now();
  const base = records[0]?.timestamp ?? now;
  let maxTs = base;
  const body = new Writer(256);
  records.forEach((rec, i) => {
    const ts = rec.timestamp ?? now;
    maxTs = Math.max(maxTs, ts);
    const r = new Writer(64);
    r.int8(0).varlong(ts - base).varint(i);
    const key = rec.key == null ? null : Buffer.from(rec.key);
    const value = rec.value == null ? null : Buffer.from(rec.value);
    key ? r.varint(key.length).raw(key) : r.varint(-1);
    value ? r.varint(value.length).raw(value) : r.varint(-1);
    r.varint(rec.headers?.length ?? 0);
    for (const [hk, hv] of rec.headers ?? []) {
      const k = Buffer.from(hk), v = Buffer.from(hv);
      r.varint(k.length).raw(k).varint(v.length).raw(v);
    }
    const bytes = r.finish();
    body.varint(bytes.length).raw(bytes);
  });
  const payload = opts.gzip ? gzipSync(body.finish()) : body.finish();
  const w = new Writer(HEADER + payload.length);
  w.int64(opts.baseOffset ?? 0).int32(HEADER - LOG_OVERHEAD + payload.length).int32(0).int8(2).uint32(0);
  w.int16(opts.gzip ? 1 : 0).int32(records.length - 1).int64(base).int64(maxTs);
  w.int64(opts.producerId ?? -1).int16(opts.producerEpoch ?? -1).int32(opts.baseSequence ?? -1).int32(records.length);
  w.raw(payload);
  const out = Buffer.from(w.finish());
  out.writeUInt32BE(crc32c(out, 21), 17);
  return out;
}
