// Readers and writers for the primitive types of the Kafka protocol.
// Every read is bounds-checked: a short or lying frame throws a
// ProtocolError, which the server answers by closing the connection.

export class ProtocolError extends Error {}

export class Reader {
  pos = 0;
  constructor(readonly buf: Buffer, start = 0, readonly end = buf.length) {
    this.pos = start;
  }

  get remaining(): number {
    return this.end - this.pos;
  }

  private need(n: number): number {
    if (n < 0 || this.pos + n > this.end) throw new ProtocolError(`frame too short: wanted ${n} bytes at ${this.pos}`);
    const at = this.pos;
    this.pos += n;
    return at;
  }

  int8(): number { return this.buf.readInt8(this.need(1)); }
  int16(): number { return this.buf.readInt16BE(this.need(2)); }
  int32(): number { return this.buf.readInt32BE(this.need(4)); }
  uint32(): number { return this.buf.readUInt32BE(this.need(4)); }
  int64(): number { return Number(this.buf.readBigInt64BE(this.need(8))); }
  float64(): number { return this.buf.readDoubleBE(this.need(8)); }
  bool(): boolean { return this.int8() !== 0; }

  bytes(n: number): Buffer {
    const at = this.need(n);
    return this.buf.subarray(at, at + n);
  }

  uvarint(): number {
    let value = 0, shift = 0;
    for (;;) {
      const b = this.buf[this.need(1)];
      if (shift === 28 && b > 0x0f) throw new ProtocolError("varint too long");
      value += (b & 0x7f) * 2 ** shift;
      if (b < 0x80) return value;
      shift += 7;
    }
  }

  varint(): number {
    const u = this.uvarint();
    return u % 2 === 0 ? u / 2 : -(u + 1) / 2;
  }

  uvarlong(): bigint {
    let value = 0n, shift = 0n;
    for (;;) {
      const b = this.buf[this.need(1)];
      if (shift > 63n) throw new ProtocolError("varlong too long");
      value |= BigInt(b & 0x7f) << shift;
      if (b < 0x80) return value;
      shift += 7n;
    }
  }

  varlong(): number {
    const u = this.uvarlong();
    return Number((u >> 1n) ^ -(u & 1n));
  }

  uuid(): Buffer { return Buffer.from(this.bytes(16)); }

  // strings and byte arrays, classic (int16/int32 length) and compact (uvarint length + 1)
  string(): string {
    const n = this.int16();
    if (n < 0) throw new ProtocolError("null where a string is required");
    return this.bytes(n).toString("utf8");
  }
  nullableString(): string | null {
    const n = this.int16();
    return n < 0 ? null : this.bytes(n).toString("utf8");
  }
  compactString(): string {
    const n = this.uvarint() - 1;
    if (n < 0) throw new ProtocolError("null where a string is required");
    return this.bytes(n).toString("utf8");
  }
  compactNullableString(): string | null {
    const n = this.uvarint() - 1;
    return n < 0 ? null : this.bytes(n).toString("utf8");
  }
  nullableBytes(): Buffer | null {
    const n = this.int32();
    return n < 0 ? null : this.bytes(n);
  }
  compactNullableBytes(): Buffer | null {
    const n = this.uvarint() - 1;
    return n < 0 ? null : this.bytes(n);
  }

  // tagged fields: none of the ones this broker reads are needed, so they're skipped
  skipTags(): void {
    const count = this.uvarint();
    for (let i = 0; i < count; i++) {
      this.uvarint();
      this.bytes(this.uvarint());
    }
  }
}

export class Writer {
  private buf: Buffer;
  pos = 0;
  constructor(size = 256) {
    this.buf = Buffer.allocUnsafe(size);
  }

  private room(n: number): number {
    if (this.pos + n > this.buf.length) {
      let size = this.buf.length * 2;
      while (size < this.pos + n) size *= 2;
      const next = Buffer.allocUnsafe(size);
      this.buf.copy(next, 0, 0, this.pos);
      this.buf = next;
    }
    const at = this.pos;
    this.pos += n;
    return at;
  }

  int8(v: number): this { const at = this.room(1); this.buf.writeInt8(v, at); return this; }
  int16(v: number): this { const at = this.room(2); this.buf.writeInt16BE(v, at); return this; }
  int32(v: number): this { const at = this.room(4); this.buf.writeInt32BE(v, at); return this; }
  uint32(v: number): this { const at = this.room(4); this.buf.writeUInt32BE(v >>> 0, at); return this; }
  int64(v: number | bigint): this { const at = this.room(8); this.buf.writeBigInt64BE(BigInt(v), at); return this; }
  float64(v: number): this { const at = this.room(8); this.buf.writeDoubleBE(v, at); return this; }
  bool(v: boolean): this { return this.int8(v ? 1 : 0); }

  raw(b: Uint8Array): this {
    const at = this.room(b.length);
    this.buf.set(b, at);
    return this;
  }

  uvarint(v: number): this {
    while (v >= 0x80) {
      const at = this.room(1);
      this.buf[at] = (v % 0x80) | 0x80;
      v = Math.floor(v / 0x80);
    }
    const end = this.room(1);
    this.buf[end] = v;
    return this;
  }
  varint(v: number): this { return this.uvarint(v >= 0 ? v * 2 : -v * 2 - 1); }
  varlong(v: number): this {
    let u = (BigInt(v) << 1n) ^ (BigInt(v) >> 63n);
    u &= 0xffffffffffffffffn;
    while (u >= 0x80n) {
      const at = this.room(1);
      this.buf[at] = Number(u & 0x7fn) | 0x80;
      u >>= 7n;
    }
    const end = this.room(1);
    this.buf[end] = Number(u);
    return this;
  }

  uuid(v: Uint8Array | null): this { return this.raw(v ?? Buffer.alloc(16)); }

  string(v: string): this {
    const b = Buffer.from(v, "utf8");
    return this.int16(b.length).raw(b);
  }
  nullableString(v: string | null): this { return v === null ? this.int16(-1) : this.string(v); }
  compactString(v: string): this {
    const b = Buffer.from(v, "utf8");
    return this.uvarint(b.length + 1).raw(b);
  }
  compactNullableString(v: string | null): this { return v === null ? this.uvarint(0) : this.compactString(v); }
  nullableBytes(v: Uint8Array | null): this { return v === null ? this.int32(-1) : this.int32(v.length).raw(v); }
  compactNullableBytes(v: Uint8Array | null): this { return v === null ? this.uvarint(0) : this.uvarint(v.length + 1).raw(v); }

  // fill in a length or checksum once what follows it is written
  int32At(at: number, v: number): void { this.buf.writeInt32BE(v, at); }
  uint32At(at: number, v: number): void { this.buf.writeUInt32BE(v >>> 0, at); }

  view(from = 0, to = this.pos): Buffer { return this.buf.subarray(from, to); }
  finish(): Buffer { return this.buf.subarray(0, this.pos); }
}
