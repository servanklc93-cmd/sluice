import { describe, expect, it } from "vitest";
import { ProtocolError, Reader, Writer } from "../src/protocol/bytes.js";
import { crc32c } from "../src/protocol/crc32c.js";

describe("varints", () => {
  const ints = [0, 1, -1, 63, -64, 64, 127, 128, 300, -300, 2 ** 31 - 1, -(2 ** 31)];
  it("round-trip zigzag ints", () => {
    for (const v of ints) {
      const w = new Writer(1);
      w.varint(v);
      expect(new Reader(w.finish()).varint()).toBe(v);
    }
  });
  it("round-trip zigzag longs", () => {
    for (const v of [...ints, 2 ** 40, -(2 ** 40), Number.MAX_SAFE_INTEGER, Number.MIN_SAFE_INTEGER]) {
      const w = new Writer(1);
      w.varlong(v);
      expect(new Reader(w.finish()).varlong()).toBe(v);
    }
  });
  it("matches Kafka's encoding", () => {
    // values from Kafka's ByteUtilsTest
    const enc = (v: number) => new Writer(1).varint(v).finish().toString("hex");
    expect(enc(0)).toBe("00");
    expect(enc(-1)).toBe("01");
    expect(enc(1)).toBe("02");
    expect(enc(63)).toBe("7e");
    expect(enc(-64)).toBe("7f");
    expect(enc(64)).toBe("8001");
    expect(enc(2 ** 31 - 1)).toBe("feffffff0f");
    expect(enc(-(2 ** 31))).toBe("ffffffff0f");
  });
  it("refuses one that never ends", () => {
    expect(() => new Reader(Buffer.from("ffffffffffffff", "hex")).varint()).toThrow(ProtocolError);
    expect(() => new Reader(Buffer.from("ff", "hex")).uvarint()).toThrow(ProtocolError);
  });
});

describe("strings and bounds", () => {
  it("compact and classic", () => {
    const w = new Writer(1);
    w.string("héllo").nullableString(null).compactString("x").compactNullableString(null).compactNullableBytes(Buffer.from([1, 2]));
    const r = new Reader(w.finish());
    expect(r.string()).toBe("héllo");
    expect(r.nullableString()).toBeNull();
    expect(r.compactString()).toBe("x");
    expect(r.compactNullableString()).toBeNull();
    expect([...r.compactNullableBytes()!]).toEqual([1, 2]);
    expect(r.remaining).toBe(0);
  });
  it("a length past the end throws instead of reading garbage", () => {
    const w = new Writer(1).int16(50).raw(Buffer.from("short"));
    expect(() => new Reader(w.finish()).string()).toThrow(ProtocolError);
    expect(() => new Reader(Buffer.alloc(3)).int32()).toThrow(ProtocolError);
  });
});

describe("crc32c", () => {
  it("check value", () => {
    expect(crc32c(Buffer.from("123456789"))).toBe(0xe3069283);
  });
  it("slicing-by-8 agrees with the bytewise loop at every length and offset", () => {
    const slow = (b: Uint8Array) => {
      let c = ~0;
      for (const x of b) {
        c ^= x;
        for (let k = 0; k < 8; k++) c = c & 1 ? 0x82f63b78 ^ (c >>> 1) : c >>> 1;
      }
      return ~c >>> 0;
    };
    const data = Buffer.from(Array.from({ length: 300 }, (_, i) => (i * 131 + 7) & 255));
    for (let start = 0; start < 9; start++) {
      for (let end = start; end < 300; end += 13) expect(crc32c(data, start, end)).toBe(slow(data.subarray(start, end)));
    }
  });
});
