import fs from "node:fs";
import net from "node:net";
import os from "node:os";
import path from "node:path";
import { Broker, type BrokerOptions } from "../src/broker/broker.js";
import { API_BY_KEY } from "../src/protocol/apis.js";
import { Reader, Writer } from "../src/protocol/bytes.js";
import { decode, encode } from "../src/protocol/schema.js";

export function tmpDir(name = "sluice"): string {
  return fs.mkdtempSync(path.join(os.tmpdir(), `${name}-`));
}

export async function startBroker(opts: Partial<BrokerOptions> = {}): Promise<Broker> {
  const b = new Broker({ port: 0, dataDir: tmpDir(), initialRebalanceDelayMs: 50, ...opts });
  await b.start();
  return b;
}

// A bare-bones client that sends one request at a time, using the same
// message descriptions as the broker.
export class RawClient {
  private socket!: net.Socket;
  private buf = Buffer.alloc(0);
  private waiting: ((b: Buffer) => void) | null = null;
  private corr = 1;
  closed = false;

  static async connect(port: number): Promise<RawClient> {
    const c = new RawClient();
    await new Promise<void>((resolve, reject) => {
      c.socket = net.connect(port, "127.0.0.1", () => resolve());
      c.socket.once("error", reject);
    });
    c.socket.on("data", (d) => {
      c.buf = Buffer.concat([c.buf, d]);
      if (c.buf.length >= 4) {
        const n = c.buf.readInt32BE(0);
        if (c.buf.length >= 4 + n && c.waiting) {
          const frame = c.buf.subarray(4, 4 + n);
          c.buf = c.buf.subarray(4 + n);
          const w = c.waiting;
          c.waiting = null;
          w(frame);
        }
      }
    });
    c.socket.on("close", () => { c.closed = true; });
    c.socket.on("error", () => {});
    return c;
  }

  sendRaw(frame: Buffer): void {
    this.socket.write(frame);
  }

  async request(apiKey: number, version: number, body: object, timeoutMs = 5000): Promise<any> {
    const api = API_BY_KEY.get(apiKey)!;
    const flex = version >= api.flexible;
    const w = new Writer();
    const id = this.corr++;
    w.int32(0).int16(apiKey).int16(version).int32(id).nullableString("raw-test");
    if (flex) w.uvarint(0);
    encode(api.request, body, w, version, flex);
    w.int32At(0, w.pos - 4);
    const reply = new Promise<Buffer>((resolve, reject) => {
      this.waiting = resolve;
      setTimeout(() => reject(new Error("no reply")), timeoutMs).unref();
    });
    this.socket.write(w.finish());
    const frame = await reply;
    const r = new Reader(frame);
    if (r.int32() !== id) throw new Error("correlation id mismatch");
    if (flex && apiKey !== 18) r.skipTags();
    const out = decode(api.response, r, version, flex);
    if (r.remaining !== 0) throw new Error(`${r.remaining} bytes left over in ${api.name} v${version} response`);
    return out;
  }

  close(): void {
    this.socket.destroy();
  }
}

export const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));

export async function until(fn: () => boolean | Promise<boolean>, timeoutMs = 10000, what = "condition"): Promise<void> {
  const end = Date.now() + timeoutMs;
  while (!(await fn())) {
    if (Date.now() > end) throw new Error(`timed out waiting for ${what}`);
    await sleep(25);
  }
}
