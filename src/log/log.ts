// One partition's log on disk: a directory of segments, each a pair of files.
//
//   00000000000000000000.log    record batches, back to back, as produced
//   00000000000000000000.index  every ~4 KB: offset, file position, and the
//                               highest timestamp so far (16 bytes an entry)
//
// A segment is named after the first offset in it. Appends go to the last
// one, which rolls over to a new segment when full. Writes land in the page
// cache right away; how they reach the disk depends on the flush policy:
//
//   "always"  produce requests are answered after an fdatasync that covers
//             them, and consumers only see what has been synced, so nothing
//             a consumer has read can be lost in a crash. fsyncs are shared:
//             appends that arrive while one is running all ride the next.
//   ms        a timer syncs every so often; data is visible at once
//
// After a crash, segments past the last sync point are read back batch by
// batch, CRCs checked, and cut at the first torn or corrupt batch.

import fs from "node:fs";
import fsp from "node:fs/promises";
import path from "node:path";
import { BatchError, crcOk, HEADER, peekBatch, readHeader, recordsOf, setBaseOffset, type BatchInfo } from "./batch.js";

export interface LogConfig {
  segmentBytes: number;
  indexIntervalBytes: number;
  retentionMs: number; // -1: keep forever
  retentionBytes: number; // -1: no size limit
  flush: "always" | number;
}

export const DEFAULT_LOG_CONFIG: LogConfig = {
  segmentBytes: 128 * 1024 * 1024,
  indexIntervalBytes: 4096,
  retentionMs: 7 * 24 * 3600 * 1000,
  retentionBytes: -1,
  flush: "always",
};

const ENTRY = 16;
const name = (base: number) => String(base).padStart(20, "0");

class Segment {
  fd: number;
  idxFd: number;
  size = 0;
  nextOffset: number;
  maxTimestamp = -1;
  // sparse index, in memory: [offset, position, max timestamp so far] per entry
  idx: number[] = [];
  sinceIndex = 0;

  constructor(readonly dir: string, readonly base: number) {
    this.fd = fs.openSync(this.file("log"), "a+");
    this.idxFd = fs.openSync(this.file("index"), "a+");
    this.nextOffset = base;
  }

  file(ext: string): string {
    return path.join(this.dir, `${name(this.base)}.${ext}`);
  }

  get entries(): number { return this.idx.length / 3; }

  addIndex(offset: number, position: number, persist: boolean): void {
    this.idx.push(offset, position, this.maxTimestamp);
    if (persist) {
      const e = Buffer.alloc(ENTRY);
      e.writeInt32BE(offset - this.base, 0);
      e.writeInt32BE(position, 4);
      e.writeBigInt64BE(BigInt(this.maxTimestamp), 8);
      fs.writeSync(this.idxFd, e);
    }
  }

  cfgInterval = 4096;

  // track one batch that now sits at `position`
  account(b: BatchInfo, position: number): void {
    this.maxTimestamp = Math.max(this.maxTimestamp, b.maxTimestamp);
    if (this.entries === 0 || this.sinceIndex >= this.cfgInterval) {
      this.addIndex(b.baseOffset, position, true);
      this.sinceIndex = 0;
    }
    this.sinceIndex += b.size;
    this.size = position + b.size;
    this.nextOffset = b.baseOffset + b.lastOffsetDelta + 1;
  }

  // Loads the index of a segment that was on disk intact, then re-reads it
  // from its last index entry on (the tail written after that entry).
  loadTrusted(): void {
    const raw = fs.readFileSync(this.file("index"));
    const n = Math.floor(raw.length / ENTRY);
    this.idx = [];
    for (let i = 0; i < n; i++) {
      this.idx.push(this.base + raw.readInt32BE(i * ENTRY), raw.readInt32BE(i * ENTRY + 4), Number(raw.readBigInt64BE(i * ENTRY + 8)));
    }
    // the last entry is re-added when its batch is walked again
    let from = 0;
    if (n > 0) {
      from = this.idx[(n - 1) * 3 + 1];
      this.nextOffset = this.idx[(n - 1) * 3];
      // max timestamp up to and including that batch; walking it again changes nothing
      this.maxTimestamp = this.idx[(n - 1) * 3 + 2];
      this.idx.length = (n - 1) * 3;
    }
    fs.ftruncateSync(this.idxFd, Math.max(0, n - 1) * ENTRY);
    this.size = from;
    this.sinceIndex = this.cfgInterval;
    this.walk(from, false);
  }

  // Reads batches from `from` to the end of the file, cutting the file at the
  // first one that is torn (or fails its CRC, if checked). Returns whether it cut.
  walk(from: number, checkCrc: boolean, expectOffset = -1): boolean {
    const fileSize = fs.fstatSync(this.fd).size;
    let pos = from;
    for (const b of this.scan(from, fileSize, checkCrc)) {
      if (expectOffset >= 0 && b.baseOffset < expectOffset) break; // offsets went backwards: garbage
      this.account(b, pos);
      expectOffset = this.nextOffset;
      pos += b.size;
    }
    if (pos < fileSize) {
      fs.ftruncateSync(this.fd, pos);
      this.size = pos;
      return true;
    }
    return false;
  }

  resetIndex(): void {
    this.idx = [];
    this.sinceIndex = 0;
    this.size = 0;
    this.nextOffset = this.base;
    this.maxTimestamp = -1;
    fs.ftruncateSync(this.idxFd, 0);
  }

  // position of the index entry at or before `offset`
  floor(offset: number): number {
    let lo = 0, hi = this.entries - 1, pos = 0;
    while (lo <= hi) {
      const mid = (lo + hi) >> 1;
      if (this.idx[mid * 3] <= offset) { pos = this.idx[mid * 3 + 1]; lo = mid + 1; } else hi = mid - 1;
    }
    return pos;
  }

  readAt(position: number, length: number): Buffer {
    const buf = Buffer.allocUnsafe(length);
    let got = 0;
    while (got < length) {
      const n = fs.readSync(this.fd, buf, got, length - got, position + got);
      if (n === 0) break;
      got += n;
    }
    return got === length ? buf : buf.subarray(0, got);
  }

  // batch headers from `position` on; stops at `limit` or the first bad batch
  *scan(position: number, limit: number, checkCrc: boolean): Generator<BatchInfo> {
    while (position + HEADER <= limit) {
      let b: BatchInfo;
      try {
        b = readHeader(this.readAt(position, HEADER), 0);
      } catch {
        return;
      }
      if (position + b.size > limit) return;
      if (checkCrc && !crcOk(this.readAt(position, b.size), { ...b, start: 0 })) return;
      yield { ...b, start: position };
      position += b.size;
    }
  }

  close(): void {
    fs.closeSync(this.fd);
    fs.closeSync(this.idxFd);
  }
}

export interface ReadResult {
  data: Buffer | null;
  highWatermark: number;
  logStartOffset: number;
}

export class OffsetOutOfRange extends Error {}

export class Log {
  readonly segments: Segment[] = [];
  private cfg: LogConfig;
  // what consumers may see: everything below this offset, which ends at
  // (hwSegment, hwPosition) on disk
  highWatermark = 0;
  private hwSegment: Segment | null = null;
  private hwPosition = 0;
  private dirty = new Set<Segment>();
  private flushing: Promise<void> | null = null;
  private again: Promise<void> | null = null;
  private timer: NodeJS.Timeout | null = null;
  private listeners = new Set<() => void>();
  closed = false;

  private constructor(readonly dir: string, cfg: LogConfig) {
    this.cfg = cfg;
  }

  static open(dir: string, cfg: Partial<LogConfig> = {}): Log {
    fs.mkdirSync(dir, { recursive: true });
    const log = new Log(dir, { ...DEFAULT_LOG_CONFIG, ...cfg });
    log.load();
    return log;
  }

  get config(): LogConfig { return this.cfg; }
  get active(): Segment { return this.segments[this.segments.length - 1]; }
  get logEndOffset(): number { return this.active.nextOffset; }
  get logStartOffset(): number { return this.segments[0].base; }
  get size(): number { return this.segments.reduce((n, s) => n + s.size, 0); }

  private newSegment(base: number): Segment {
    const s = new Segment(this.dir, base);
    s.cfgInterval = this.cfg.indexIntervalBytes;
    return s;
  }

  private load(): void {
    const clean = path.join(this.dir, ".clean");
    const wasClean = fs.existsSync(clean);
    if (wasClean) fs.rmSync(clean);
    const recoveryPoint = readNumber(path.join(this.dir, "recovery-point"), 0);
    const bases = fs.readdirSync(this.dir)
      .filter((f) => /^\d{20}\.log$/.test(f))
      .map((f) => Number(f.slice(0, 20)))
      .sort((a, b) => a - b);
    for (const f of fs.readdirSync(this.dir)) {
      if (/^\d{20}\.(index)$/.test(f) && !bases.includes(Number(f.slice(0, 20)))) fs.rmSync(path.join(this.dir, f));
    }
    if (bases.length === 0) bases.push(0);
    for (let i = 0; i < bases.length; i++) {
      const s = this.newSegment(bases[i]);
      let cut: boolean;
      if (wasClean || s.base < recoveryPoint) {
        s.loadTrusted();
        cut = false;
      } else {
        // not known to be intact: read it all back, checking every CRC
        s.resetIndex();
        cut = s.walk(0, true, i > 0 ? this.segments[i - 1].nextOffset : -1);
      }
      this.segments.push(s);
      if (cut && i < bases.length - 1) {
        // the log ends inside this segment, so the ones after it can't follow on
        for (const later of bases.slice(i + 1)) {
          for (const ext of ["log", "index"]) fs.rmSync(path.join(this.dir, `${name(later)}.${ext}`), { force: true });
        }
        break;
      }
    }
    this.hwSegment = this.active;
    this.hwPosition = this.active.size;
    this.highWatermark = this.logEndOffset;
    if (typeof this.cfg.flush === "number" && this.cfg.flush > 0) {
      this.timer = setInterval(() => void this.flush(), this.cfg.flush);
      this.timer.unref();
    }
  }

  // Appends batches (already validated) and gives each its base offset.
  // Returns the base offset of the first.
  append(batches: { buf: Buffer; info: BatchInfo }[]): number {
    if (this.closed) throw new Error("log is closed");
    const first = this.logEndOffset;
    for (const { buf, info } of batches) {
      if (this.active.size > 0 && this.active.size + info.size > this.cfg.segmentBytes) this.roll();
      const s = this.active;
      const offset = s.nextOffset;
      setBaseOffset(buf, info.start, offset);
      const at = s.size;
      writeAll(s.fd, buf.subarray(info.start, info.start + info.size));
      s.account({ ...info, baseOffset: offset }, at);
      this.dirty.add(s);
    }
    if (this.cfg.flush !== "always") this.advance(this.active, this.active.size, this.logEndOffset);
    return first;
  }

  private roll(): void {
    const old = this.active;
    fs.fdatasyncSync(old.fd);
    fs.fdatasyncSync(old.idxFd);
    this.dirty.delete(old);
    const s = this.newSegment(old.nextOffset);
    s.nextOffset = old.nextOffset;
    this.segments.push(s);
    // everything before the new segment is on disk: a crash only needs to look from here
    writeNumber(path.join(this.dir, "recovery-point"), s.base);
  }

  // Resolves once everything appended before the call is on disk.
  flush(): Promise<void> {
    if (this.flushing) {
      // one sync is running; the next one will cover this caller
      if (!this.again) this.again = this.flushing.catch(() => {}).then(() => { this.again = null; return this.flush(); });
      return this.again;
    }
    const seg = this.active, pos = seg.size, end = this.logEndOffset;
    const segs = [...this.dirty];
    this.dirty.clear();
    const run = (async () => {
      for (const s of segs) {
        await new Promise<void>((res, rej) => fs.fdatasync(s.fd, (e) => (e ? rej(e) : res())));
      }
      this.advance(seg, pos, end);
    })();
    // cleared once settled; set first, since `run` may already be done
    this.flushing = run;
    const clear = () => { if (this.flushing === run) this.flushing = null; };
    run.then(clear, clear);
    return run;
  }

  // waits for any sync in progress, and the one queued after it
  private async settle(): Promise<void> {
    while (this.flushing || this.again) {
      await (this.again ?? this.flushing)!.catch(() => {});
    }
  }

  private advance(seg: Segment, pos: number, end: number): void {
    if (end <= this.highWatermark && this.hwSegment === seg) return;
    this.hwSegment = seg;
    this.hwPosition = pos;
    this.highWatermark = Math.max(this.highWatermark, end);
    for (const l of this.listeners) l();
  }

  onAdvance(fn: () => void): () => void {
    this.listeners.add(fn);
    return () => this.listeners.delete(fn);
  }

  // Whole batches starting with the one that holds `offset`, up to maxBytes
  // (but always at least one batch, so a consumer can't get stuck on a big one).
  read(offset: number, maxBytes: number): ReadResult {
    const result = (data: Buffer | null): ReadResult => ({ data, highWatermark: this.highWatermark, logStartOffset: this.logStartOffset });
    if (offset < this.logStartOffset || offset > this.logEndOffset) throw new OffsetOutOfRange();
    if (offset >= this.highWatermark) return result(null);
    let i = this.findSegment(offset);
    for (; i < this.segments.length; i++) {
      const s = this.segments[i];
      const limit = s === this.hwSegment ? this.hwPosition : s.size;
      let start = -1, first: BatchInfo | null = null;
      for (const b of s.scan(s.floor(offset), limit, false)) {
        if (b.baseOffset + b.lastOffsetDelta >= offset) { start = b.start; first = b; break; }
      }
      if (start >= 0 && first) {
        const len = Math.min(limit - start, Math.max(maxBytes, first.size));
        let data = s.readAt(start, len);
        // drop a batch cut in half at the end
        let p = 0;
        while (p < data.length) {
          const b = peekBatch(data, p);
          if (!b) break;
          p += b.size;
        }
        return result(p === 0 ? null : data.subarray(0, p));
      }
      if (s === this.hwSegment) break;
    }
    return result(null);
  }

  private findSegment(offset: number): number {
    let lo = 0, hi = this.segments.length - 1, at = 0;
    while (lo <= hi) {
      const mid = (lo + hi) >> 1;
      if (this.segments[mid].base <= offset) { at = mid; lo = mid + 1; } else hi = mid - 1;
    }
    return at;
  }

  // Offset of the first batch with a timestamp at or after `ts`, or null.
  offsetForTime(ts: number): { offset: number; timestamp: number } | null {
    for (const s of this.segments) {
      if (s.maxTimestamp < ts) continue;
      let from = 0;
      for (let e = 0; e < s.entries; e++) {
        if (s.idx[e * 3 + 2] >= ts) break;
        from = s.idx[e * 3 + 1];
      }
      const limit = s === this.hwSegment ? this.hwPosition : s.size;
      for (const b of s.scan(from, limit, false)) {
        if (b.maxTimestamp >= ts) return firstAtOrAfter(s, b, ts);
      }
      if (s === this.hwSegment) break;
    }
    return null;
  }

  // the record with the highest timestamp (ListOffsets with timestamp -3)
  maxTimestampOffset(): { offset: number; timestamp: number } | null {
    let bestSeg: Segment | null = null;
    for (const s of this.segments) if (!bestSeg || s.maxTimestamp > bestSeg.maxTimestamp) bestSeg = s;
    if (!bestSeg || bestSeg.maxTimestamp < 0) return null;
    const limit = bestSeg === this.hwSegment ? this.hwPosition : bestSeg.size;
    let best: BatchInfo | null = null;
    for (const b of bestSeg.scan(0, limit, false)) if (!best || b.maxTimestamp > best.maxTimestamp) best = b;
    return best && firstAtOrAfter(bestSeg, best, best.maxTimestamp);
  }

  // Every batch from `from` on, for rebuilding state (producer ids, group offsets).
  *batches(from = this.logStartOffset): Generator<{ buf: Buffer; info: BatchInfo }> {
    for (const s of this.segments) {
      if (s.nextOffset <= from) continue;
      for (const b of s.scan(s.floor(from), s.size, false)) {
        if (b.baseOffset + b.lastOffsetDelta < from) continue;
        const buf = s.readAt(b.start, b.size);
        yield { buf, info: { ...b, start: 0 } };
      }
    }
  }

  // Drops whole segments that end before `offset` (never the active one).
  dropBefore(offset: number): number {
    let removed = 0;
    while (this.segments.length > 1 && this.segments[0].nextOffset <= offset && this.hwSegment !== this.segments[0]) {
      const s = this.segments.shift()!;
      s.close();
      for (const ext of ["log", "index"]) fs.rmSync(s.file(ext), { force: true });
      removed++;
    }
    return removed;
  }

  // Retention: whole segments go, oldest first, never the active one.
  enforceRetention(now = Date.now()): number {
    let removed = 0;
    let total = this.size;
    while (this.segments.length > 1) {
      const s = this.segments[0];
      const tooOld = this.cfg.retentionMs >= 0 && s.maxTimestamp >= 0 && now - s.maxTimestamp > this.cfg.retentionMs;
      const tooBig = this.cfg.retentionBytes >= 0 && total - s.size >= this.cfg.retentionBytes;
      if (!tooOld && !tooBig) break;
      if (this.hwSegment === s) break;
      this.segments.shift();
      total -= s.size;
      s.close();
      for (const ext of ["log", "index"]) fs.rmSync(s.file(ext), { force: true });
      removed++;
    }
    return removed;
  }

  async close(): Promise<void> {
    if (this.closed) return;
    if (this.timer) clearInterval(this.timer);
    await this.flush();
    await this.settle();
    this.closed = true;
    for (const s of this.segments) {
      fs.fsyncSync(s.idxFd);
      s.close();
    }
    fs.writeFileSync(path.join(this.dir, ".clean"), "");
  }

  // drop the log without the shutdown niceties (deleted topics)
  async destroy(): Promise<void> {
    if (this.timer) clearInterval(this.timer);
    await this.settle();
    this.closed = true;
    for (const s of this.segments) s.close();
    await fsp.rm(this.dir, { recursive: true, force: true });
  }
}

function writeAll(fd: number, buf: Buffer): void {
  let done = 0;
  while (done < buf.length) done += fs.writeSync(fd, buf, done, buf.length - done);
}

function readNumber(file: string, fallback: number): number {
  try {
    const n = Number(fs.readFileSync(file, "utf8").trim());
    return Number.isFinite(n) ? n : fallback;
  } catch {
    return fallback;
  }
}

function writeNumber(file: string, n: number): void {
  const tmp = file + ".tmp";
  fs.writeFileSync(tmp, String(n));
  fs.renameSync(tmp, file);
}

export { BatchError };

// The first record of a batch stamped at or after `ts`. A batch stamped with
// log-append time has one timestamp for all of its records; one we can't
// open (snappy, lz4, zstd) is answered at batch granularity.
function firstAtOrAfter(s: Segment, b: BatchInfo, ts: number): { offset: number; timestamp: number } {
  if ((b.attributes & 0x08) === 0) {
    try {
      for (const r of recordsOf(s.readAt(b.start, b.size), { ...b, start: 0 })) {
        if (r.timestamp >= ts) return { offset: r.offset, timestamp: r.timestamp };
      }
    } catch (e) {
      if (!(e instanceof BatchError)) throw e;
    }
  }
  return { offset: b.baseOffset, timestamp: b.maxTimestamp };
}
