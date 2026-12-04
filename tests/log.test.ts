import fs from "node:fs";
import path from "node:path";
import { describe, expect, it } from "vitest";
import { buildBatch, peekBatch, recordsOf } from "../src/log/batch.js";
import { Log, OffsetOutOfRange } from "../src/log/log.js";
import { tmpDir } from "./helpers.js";

const batch = (n: number, tag: string, ts?: number) =>
  buildBatch(Array.from({ length: n }, (_, i) => ({ key: `k${i}`, value: `${tag}-${i}`, timestamp: ts })));
const add = (log: Log, b: Buffer) => log.append([{ buf: b, info: peekBatch(b, 0)! }]);

function readAll(log: Log, from = log.logStartOffset): string[] {
  const out: string[] = [];
  let offset = from;
  while (offset < log.highWatermark) {
    const { data } = log.read(offset, 1000);
    if (!data) break;
    for (let p = 0; p < data.length;) {
      const b = peekBatch(data, p)!;
      for (const r of recordsOf(data, b)) if (r.offset >= offset) out.push(`${r.offset}:${r.value}`);
      offset = b.baseOffset + b.lastOffsetDelta + 1;
      p += b.size;
    }
  }
  return out;
}

describe("log", () => {
  it("hands out offsets by batch and reads them back", async () => {
    const log = Log.open(tmpDir());
    expect(add(log, batch(3, "a"))).toBe(0);
    expect(add(log, batch(2, "b"))).toBe(3);
    await log.flush();
    expect(log.highWatermark).toBe(5);
    expect(readAll(log)).toEqual(["0:a-0", "1:a-1", "2:a-2", "3:b-0", "4:b-1"]);
    // reading from the middle of a batch returns the whole batch
    expect(readAll(log, 1)).toEqual(["1:a-1", "2:a-2", "3:b-0", "4:b-1"]);
    expect(() => log.read(6, 100)).toThrow(OffsetOutOfRange);
    await log.close();
  });

  it("with flush=always, readers only see what has been synced", async () => {
    const log = Log.open(tmpDir(), { flush: "always" });
    add(log, batch(1, "x"));
    expect(log.logEndOffset).toBe(1);
    expect(log.highWatermark).toBe(0);
    expect(log.read(0, 100).data).toBeNull();
    await log.flush();
    expect(log.highWatermark).toBe(1);
    await log.close();
  });

  it("many concurrent flushes share fsyncs and all resolve", async () => {
    const log = Log.open(tmpDir());
    const waits = [];
    for (let i = 0; i < 200; i++) {
      add(log, batch(1, `m${i}`));
      waits.push(log.flush());
    }
    await Promise.all(waits);
    expect(log.highWatermark).toBe(200);
    await log.close();
  });

  it("rolls segments, finds offsets through the index, and reopens the same", async () => {
    const dir = tmpDir();
    let log = Log.open(dir, { segmentBytes: 4096, indexIntervalBytes: 512 });
    for (let i = 0; i < 300; i++) add(log, batch(1 + (i % 4), `r${i}`));
    await log.flush();
    expect(log.segments.length).toBeGreaterThan(5);
    const before = readAll(log);
    const end = log.logEndOffset;
    for (const o of [0, 1, 77, 400, end - 1]) expect(readAll(log, o)[0].startsWith(`${o}:`)).toBe(true);
    await log.close();
    log = Log.open(dir, { segmentBytes: 4096, indexIntervalBytes: 512 });
    expect(log.logEndOffset).toBe(end);
    expect(readAll(log)).toEqual(before);
    add(log, batch(1, "after"));
    await log.flush();
    expect(readAll(log, end)).toEqual([`${end}:after-0`]);
    await log.close();
  });

  it("after a crash, cuts a torn batch at the end and keeps everything before it", async () => {
    for (const cut of [1, 13, 61, 70]) {
      const dir = tmpDir();
      const log = Log.open(dir);
      for (let i = 0; i < 20; i++) add(log, batch(2, `c${i}`));
      await log.flush();
      // no clean shutdown: just a torn write at the end of the file
      const file = path.join(dir, "00000000000000000000.log");
      const full = fs.readFileSync(file);
      const lastStart = full.length - peekBatchSizeAtEnd(full);
      fs.truncateSync(file, lastStart + cut);
      const reopened = Log.open(dir);
      expect(reopened.logEndOffset).toBe(38);
      expect(fs.statSync(file).size).toBe(lastStart);
      expect(readAll(reopened).at(-1)).toBe("37:c18-1");
      await reopened.close();
    }
  });

  it("after a crash, a corrupted byte truncates the log at that batch", async () => {
    const dir = tmpDir();
    const log = Log.open(dir);
    const sizes: number[] = [];
    for (let i = 0; i < 10; i++) { const b = batch(1, `z${i}`); sizes.push(b.length); add(log, b); }
    await log.flush();
    const file = path.join(dir, "00000000000000000000.log");
    const data = fs.readFileSync(file);
    const sixth = sizes.slice(0, 6).reduce((a, b) => a + b, 0);
    data[sixth + 70] ^= 0xff; // inside batch 6's records: only the CRC can tell
    fs.writeFileSync(file, data);
    const reopened = Log.open(dir);
    expect(reopened.logEndOffset).toBe(6);
    expect(readAll(reopened)).toHaveLength(6);
    await reopened.close();
  });

  it("finds offsets by time", async () => {
    const log = Log.open(tmpDir(), { indexIntervalBytes: 100 });
    for (let i = 0; i < 50; i++) add(log, batch(1, `t${i}`, 1000 + i * 10));
    await log.flush();
    expect(log.offsetForTime(0)!.offset).toBe(0);
    expect(log.offsetForTime(1205)!.offset).toBe(21);
    expect(log.offsetForTime(1210)!.offset).toBe(21);
    expect(log.offsetForTime(99999)).toBeNull();
    expect(log.maxTimestampOffset()).toEqual({ offset: 49, timestamp: 1490 });
    await log.close();
  });

  it("finds the record, not just the batch, when one batch spans the time", async () => {
    const log = Log.open(tmpDir());
    // ten records a second apart in one batch, plain and gzipped, and the
    // biggest timestamp in the middle
    const stamps = [0, 1, 2, 3, 4, 5, 9, 6, 7, 8].map((s) => 5000 + s * 1000);
    for (const gzip of [false, true]) {
      add(log, buildBatch(stamps.map((timestamp, i) => ({ value: `v${i}`, timestamp })), { gzip }));
    }
    await log.flush();
    expect(log.offsetForTime(9500)).toEqual({ offset: 5, timestamp: 10000 });
    expect(log.offsetForTime(10001)).toEqual({ offset: 6, timestamp: 14000 });
    expect(log.offsetForTime(14000)).toEqual({ offset: 6, timestamp: 14000 });
    expect(log.maxTimestampOffset()).toEqual({ offset: 6, timestamp: 14000 });
    await log.close();
  });

  it("retention drops whole old segments, never the active one", async () => {
    const log = Log.open(tmpDir(), { segmentBytes: 2048, retentionBytes: 4096, retentionMs: -1 });
    for (let i = 0; i < 100; i++) add(log, batch(2, `q${i}`));
    await log.flush();
    const removed = log.enforceRetention();
    expect(removed).toBeGreaterThan(0);
    expect(log.size).toBeLessThan(4096 + 2048);
    expect(log.logStartOffset).toBeGreaterThan(0);
    expect(() => log.read(0, 100)).toThrow(OffsetOutOfRange);
    expect(readAll(log).at(-1)).toBe("199:q99-1");
    await log.close();
  });
});

function peekBatchSizeAtEnd(buf: Buffer): number {
  let p = 0, last = 0;
  while (p < buf.length) { last = peekBatch(buf, p)!.size; p += last; }
  return last;
}
