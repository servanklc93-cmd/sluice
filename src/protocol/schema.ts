// A small interpreter for Kafka message layouts. Each API is described the
// way Kafka's own JSON message definitions describe it: a list of fields,
// each present in a range of versions and maybe nullable in some of them.
// The same description encodes and decodes every version, classic or
// "flexible" (compact lengths and tagged fields, KIP-482).

import { ProtocolError, Reader, Writer } from "./bytes.js";

type Prim = "int8" | "int16" | "int32" | "int64" | "float64" | "bool" | "string" | "bytes" | "records" | "uuid" | "int32[]" | "string[]";

export interface Field {
  name: string;
  type: Prim | Field[]; // a Field[] is an array of structs
  versions?: string; // "0+", "3-7"; absent means every version
  nullable?: string; // versions in which it may be null
}

export function f(name: string, type: Field["type"], versions?: string, nullable?: string): Field {
  return { name, type, versions, nullable };
}

const rangeCache = new Map<string, [number, number]>();
function range(spec: string): [number, number] {
  let r = rangeCache.get(spec);
  if (!r) {
    const m = /^(\d+)(\+|-(\d+))?$/.exec(spec);
    if (!m) throw new Error(`bad version range ${spec}`);
    const lo = Number(m[1]);
    r = [lo, m[2] === "+" ? Infinity : m[3] !== undefined ? Number(m[3]) : lo];
    rangeCache.set(spec, r);
  }
  return r;
}
export function inRange(spec: string | undefined, v: number): boolean {
  if (spec === undefined) return true;
  const [lo, hi] = range(spec);
  return v >= lo && v <= hi;
}

type Obj = Record<string, any>;

export function decode(fields: Field[], r: Reader, v: number, flex: boolean): Obj {
  const out: Obj = {};
  for (const fd of fields) {
    if (!inRange(fd.versions, v)) continue;
    out[fd.name] = readValue(fd, r, v, flex);
  }
  if (flex) r.skipTags();
  return out;
}

function readLen(r: Reader, flex: boolean): number {
  const n = flex ? r.uvarint() - 1 : r.int32();
  // every element takes at least a byte, so a count past what's left is a lie
  if (n > r.remaining) throw new ProtocolError(`array of ${n} in ${r.remaining} bytes`);
  return n;
}

function readValue(fd: Field, r: Reader, v: number, flex: boolean): any {
  const nullable = fd.nullable !== undefined && inRange(fd.nullable, v);
  const t = fd.type;
  if (Array.isArray(t) || t === "int32[]" || t === "string[]") {
    const n = readLen(r, flex);
    if (n < 0) {
      if (!nullable) throw new ProtocolError(`${fd.name} is null`);
      return null;
    }
    const items = new Array(n);
    for (let i = 0; i < n; i++) {
      if (t === "int32[]") items[i] = r.int32();
      else if (t === "string[]") items[i] = flex ? r.compactString() : r.string();
      else items[i] = decode(t, r, v, flex);
    }
    return items;
  }
  switch (t) {
    case "int8": return r.int8();
    case "int16": return r.int16();
    case "int32": return r.int32();
    case "int64": return r.int64();
    case "float64": return r.float64();
    case "bool": return r.bool();
    case "uuid": return r.uuid();
    case "string": {
      const s = flex ? r.compactNullableString() : r.nullableString();
      if (s === null && !nullable) throw new ProtocolError(`${fd.name} is null`);
      return s;
    }
    case "bytes":
    case "records": {
      const b = flex ? r.compactNullableBytes() : r.nullableBytes();
      if (b === null && !nullable && t === "bytes") throw new ProtocolError(`${fd.name} is null`);
      return b;
    }
  }
}

export function encode(fields: Field[], obj: Obj, w: Writer, v: number, flex: boolean): void {
  for (const fd of fields) {
    if (!inRange(fd.versions, v)) continue;
    writeValue(fd, obj[fd.name], w, v, flex);
  }
  if (flex) w.uvarint(0);
}

function writeValue(fd: Field, val: any, w: Writer, v: number, flex: boolean): void {
  const nullable = fd.nullable !== undefined && inRange(fd.nullable, v);
  const t = fd.type;
  if (Array.isArray(t) || t === "int32[]" || t === "string[]") {
    if (val == null) {
      if (nullable) { flex ? w.uvarint(0) : w.int32(-1); return; }
      val = [];
    }
    flex ? w.uvarint(val.length + 1) : w.int32(val.length);
    for (const item of val) {
      if (t === "int32[]") w.int32(item);
      else if (t === "string[]") flex ? w.compactString(item) : w.string(item);
      else encode(t, item, w, v, flex);
    }
    return;
  }
  switch (t) {
    case "int8": w.int8(val ?? 0); return;
    case "int16": w.int16(val ?? 0); return;
    case "int32": w.int32(val ?? 0); return;
    case "int64": w.int64(val ?? 0); return;
    case "float64": w.float64(val ?? 0); return;
    case "bool": w.bool(!!val); return;
    case "uuid": w.uuid(val ?? null); return;
    case "string": {
      const s = val ?? (nullable ? null : "");
      flex ? w.compactNullableString(s) : w.nullableString(s);
      return;
    }
    case "bytes":
    case "records": {
      const b = val ?? (nullable || t === "records" ? null : Buffer.alloc(0));
      flex ? w.compactNullableBytes(b) : w.nullableBytes(b);
      return;
    }
  }
}
