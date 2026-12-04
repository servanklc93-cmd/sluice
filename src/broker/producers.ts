// Idempotent producers. A producer that asks for an id (InitProducerId)
// numbers its batches per partition; when a request times out and it sends
// the same batch again, the broker recognises the sequence numbers and
// answers with the offset it already gave, instead of writing it twice.
// Like Kafka, the last five batches of each producer are remembered.
//
// The state is rebuilt from the log on start: from a snapshot written every
// so often (and at shutdown), plus the batches after it.

import fs from "node:fs";
import path from "node:path";
import type { BatchInfo } from "../log/batch.js";
import type { Log } from "../log/log.js";

const KEEP = 5;
const MAX_SEQ = 0x7fffffff;

interface Entry { first: number; last: number; offset: number }
interface Producer { epoch: number; batches: Entry[] }

export type SeqCheck =
  | { ok: true }
  | { duplicate: number } // offset the batch was written at
  | { error: "out_of_order" | "fenced" };

const nextSeq = (s: number) => (s === MAX_SEQ ? 0 : s + 1);
const lastSeqOf = (b: BatchInfo) => (b.baseSequence + b.lastOffsetDelta) % (MAX_SEQ + 1);

export class ProducerState {
  private producers = new Map<number, Producer>();
  private file: string;

  constructor(readonly log: Log) {
    this.file = path.join(log.dir, "producers.json");
    this.load();
  }

  check(b: BatchInfo): SeqCheck {
    if (b.producerId < 0) return { ok: true };
    const p = this.producers.get(b.producerId);
    if (!p) return b.baseSequence === 0 ? { ok: true } : { error: "out_of_order" };
    if (b.producerEpoch < p.epoch) return { error: "fenced" };
    if (b.producerEpoch > p.epoch) return b.baseSequence === 0 ? { ok: true } : { error: "out_of_order" };
    const last = lastSeqOf(b);
    for (const e of p.batches) if (e.first === b.baseSequence && e.last === last) return { duplicate: e.offset };
    const latest = p.batches[p.batches.length - 1];
    if (latest && b.baseSequence !== nextSeq(latest.last)) return { error: "out_of_order" };
    return { ok: true };
  }

  // after the batch is in the log at `offset`
  record(b: BatchInfo, offset: number): void {
    if (b.producerId < 0) return;
    let p = this.producers.get(b.producerId);
    if (!p || b.producerEpoch > p.epoch) {
      p = { epoch: b.producerEpoch, batches: [] };
      this.producers.set(b.producerId, p);
    }
    p.batches.push({ first: b.baseSequence, last: lastSeqOf(b), offset });
    if (p.batches.length > KEEP) p.batches.shift();
  }

  snapshot(): void {
    const data = { offset: this.log.logEndOffset, producers: [...this.producers] };
    const tmp = this.file + ".tmp";
    fs.writeFileSync(tmp, JSON.stringify(data));
    fs.renameSync(tmp, this.file);
  }

  private load(): void {
    let from = this.log.logStartOffset;
    try {
      const data = JSON.parse(fs.readFileSync(this.file, "utf8"));
      // a snapshot past the end of the log belongs to data a crash took back
      if (data.offset <= this.log.logEndOffset && data.offset >= this.log.logStartOffset) {
        this.producers = new Map(data.producers);
        from = data.offset;
      }
    } catch {}
    for (const { info } of this.log.batches(from)) {
      if (info.baseOffset >= from) this.record(info, info.baseOffset);
    }
  }
}

// Producer ids come from a counter kept on disk.
export class ProducerIds {
  private next: number;
  constructor(private file: string) {
    let n = 1000;
    try { n = Number(fs.readFileSync(file, "utf8")) || n; } catch {}
    this.next = n;
  }
  allocate(): number {
    const id = this.next++;
    const tmp = this.file + ".tmp";
    fs.writeFileSync(tmp, String(this.next));
    fs.renameSync(tmp, this.file);
    return id;
  }
}
