import { describe, expect, it } from "vitest";
import { APIS } from "../src/protocol/apis.js";
import { Reader, Writer } from "../src/protocol/bytes.js";
import { decode, encode, inRange, type Field } from "../src/protocol/schema.js";

// a random value for every field present in this version
let seed = 1;
const rnd = () => ((seed = (seed * 1103515245 + 12345) & 0x7fffffff) / 0x7fffffff);
function sample(fields: Field[], v: number): any {
  const out: any = {};
  for (const f of fields) {
    if (!inRange(f.versions, v)) continue;
    const nullable = f.nullable !== undefined && inRange(f.nullable, v);
    if (nullable && rnd() < 0.2) { out[f.name] = null; continue; }
    const t = f.type;
    if (Array.isArray(t)) out[f.name] = Array.from({ length: Math.floor(rnd() * 3) }, () => sample(t, v));
    else switch (t) {
      case "int8": out[f.name] = Math.floor(rnd() * 255) - 128; break;
      case "int16": out[f.name] = Math.floor(rnd() * 65535) - 32768; break;
      case "int32": out[f.name] = Math.floor(rnd() * 2 ** 32) - 2 ** 31; break;
      case "int64": out[f.name] = Math.floor(rnd() * 2 ** 50) - 2 ** 49; break;
      case "float64": out[f.name] = rnd(); break;
      case "bool": out[f.name] = rnd() < 0.5; break;
      case "string": out[f.name] = "tópic-" + Math.floor(rnd() * 1000); break;
      case "bytes": case "records": out[f.name] = Buffer.from([1, 2, 3].slice(0, Math.floor(rnd() * 4))); break;
      case "uuid": out[f.name] = Buffer.alloc(16, Math.floor(rnd() * 255)); break;
      case "int32[]": out[f.name] = [1, -2, 3].slice(0, Math.floor(rnd() * 4)); break;
      case "string[]": out[f.name] = ["a", "bc"].slice(0, Math.floor(rnd() * 3)); break;
    }
  }
  return out;
}

describe("every request and response of every version round-trips", () => {
  for (const api of APIS) {
    it(api.name, () => {
      for (let v = api.min; v <= api.max; v++) {
        const flex = v >= api.flexible;
        for (const part of ["request", "response"] as const) {
          for (let i = 0; i < 20; i++) {
            const value = sample(api[part], v);
            const w = new Writer(8);
            encode(api[part], value, w, v, flex);
            const r = new Reader(w.finish());
            expect(decode(api[part], r, v, flex), `${api.name} v${v} ${part}`).toEqual(value);
            expect(r.remaining).toBe(0);
          }
        }
      }
    });
  }
});

describe("layouts match bytes written by Kafka's own client", () => {
  it("ApiVersions v3 request from the Java client", () => {
    // body of ApiVersionsRequest v3: compact "apache-kafka-java", compact "3.7.0", no tags
    const body = Buffer.concat([Buffer.from([18]), Buffer.from("apache-kafka-java"), Buffer.from([6]), Buffer.from("3.7.0"), Buffer.from([0])]);
    const api = APIS.find((a) => a.name === "ApiVersions")!;
    expect(decode(api.request, new Reader(body), 3, true)).toEqual({ clientSoftwareName: "apache-kafka-java", clientSoftwareVersion: "3.7.0" });
  });
  it("Metadata v1 with null topics means all topics", () => {
    const api = APIS.find((a) => a.name === "Metadata")!;
    expect(decode(api.request, new Reader(Buffer.from("ffffffff", "hex")), 1, false)).toEqual({ topics: null });
    expect(() => decode(api.request, new Reader(Buffer.from("ffffffff", "hex")), 0, false)).toThrow();
  });
  it("a count larger than the frame is refused before allocating", () => {
    const api = APIS.find((a) => a.name === "Produce")!;
    const w = new Writer();
    w.nullableString(null).int16(1).int32(1000).int32(0x7ffffff0);
    expect(() => decode(api.request, new Reader(w.finish()), 3, false)).toThrow(/array/);
  });
});
