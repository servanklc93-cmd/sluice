// Pull the plug: run the real CLI, produce numbered messages with an
// idempotent producer (acks=all), SIGKILL the broker at random moments and
// start it again on the same data. Every message the broker acknowledged must
// be there exactly once, in order; retries of unacknowledged ones must not
// turn into duplicates.
import { execFileSync, spawn, type ChildProcess } from "node:child_process";
import net from "node:net";
import path from "node:path";
import { Kafka, logLevel } from "kafkajs";
import { beforeAll, expect, it } from "vitest";
import { tmpDir } from "./helpers.js";

const root = path.resolve(import.meta.dirname, "..");
const KILLS = Number(process.env.CRASH_KILLS ?? 8);
const WRITERS = 8;

beforeAll(() => {
  execFileSync(process.execPath, [path.join(root, "node_modules/typescript/bin/tsc"), "-p", "tsconfig.build.json"], { cwd: root });
}, 60_000);

function freePort(): Promise<number> {
  return new Promise((resolve) => {
    const s = net.createServer().listen(0, "127.0.0.1", () => {
      const { port } = s.address() as net.AddressInfo;
      s.close(() => resolve(port));
    });
  });
}

async function start(port: number, dir: string): Promise<ChildProcess> {
  const child = spawn(process.execPath, [path.join(root, "dist/cli.js"), "-p", String(port), "-d", dir, "-q"], { stdio: "ignore" });
  for (let i = 0; i < 200; i++) {
    const up = await new Promise<boolean>((r) => {
      const s = net.connect(port, "127.0.0.1", () => { s.destroy(); r(true); });
      s.on("error", () => r(false));
    });
    if (up) return child;
    await new Promise((r) => setTimeout(r, 25));
  }
  throw new Error("broker didn't come up");
}

const killed = (c: ChildProcess) => new Promise<void>((r) => { c.once("exit", () => r()); c.kill("SIGKILL"); });

let seed = Number(process.env.CRASH_SEED ?? 4242);
const rnd = (n: number) => { seed = (seed * 16807) % 2147483647; return seed % n; };

it(`survives ${KILLS} SIGKILLs without losing or duplicating acknowledged messages`, async () => {
  const port = await freePort();
  const dir = tmpDir("sluice-crash");
  let broker = await start(port, dir);

  const kafka = new Kafka({ brokers: [`127.0.0.1:${port}`], clientId: "crash", logLevel: logLevel.NOTHING, retry: { retries: 30, initialRetryTime: 50, maxRetryTime: 500 } });
  const admin = kafka.admin();
  await admin.connect();
  await admin.createTopics({ topics: [{ topic: "ledger", numPartitions: WRITERS }] });
  await admin.disconnect();

  // several producers at once, so that whenever the kill lands some batch is
  // likely between "written" and "acknowledged"
  const acked: number[][] = Array.from({ length: WRITERS }, () => []);
  let stop = false;
  const writers = acked.map(async (mine, partition) => {
    const producer = kafka.producer({ idempotent: true, maxInFlightRequests: 1 });
    await producer.connect();
    let next = 0;
    while (!stop) {
      const batch = Array.from({ length: 1 + rnd(50) }, (_, i) => next + i);
      // the idempotent producer resends with the same sequence numbers, so a
      // batch written just before the crash comes back as a duplicate, not a
      // second copy; if the client gives up, send the same messages again
      for (;;) {
        try {
          await producer.send({ topic: "ledger", acks: -1, messages: batch.map((n) => ({ partition, value: String(n) })) });
          break;
        } catch {
          if (stop) return producer.disconnect();
          await new Promise((r) => setTimeout(r, 50));
        }
      }
      mine.push(...batch);
      next += batch.length;
    }
    await producer.disconnect();
  });

  for (let k = 0; k < KILLS; k++) {
    await new Promise((r) => setTimeout(r, 150 + rnd(500)));
    await killed(broker);
    await new Promise((r) => setTimeout(r, rnd(200)));
    broker = await start(port, dir);
  }
  // every writer must get going again after the last restart: a broker
  // that refuses the retried batch would stall it without losing anything
  const atLastStart = acked.map((a) => a.length);
  await new Promise((r) => setTimeout(r, 1500));
  stop = true;
  await Promise.all(writers);

  // read everything back
  const seen: number[][] = acked.map(() => []);
  const consumer = kafka.consumer({ groupId: "audit", maxWaitTimeInMs: 200 });
  await consumer.connect();
  await consumer.subscribe({ topic: "ledger", fromBeginning: true });
  await consumer.run({ eachMessage: async ({ partition, message }) => { seen[partition].push(Number(message.value!.toString())); } });
  const deadline = Date.now() + 20_000;
  const count = (xs: number[][]) => xs.reduce((n, x) => n + x.length, 0);
  while (seen.some((s, p) => s.length < acked[p].length) && Date.now() < deadline) await new Promise((r) => setTimeout(r, 100));
  await consumer.disconnect();
  await killed(broker);

  expect(count(acked)).toBeGreaterThan(1000);
  expect(acked.map((a, p) => a.length > atLastStart[p])).toEqual(acked.map(() => true));
  for (let p = 0; p < WRITERS; p++) {
    // nothing appears twice, and each partition is in the order it was written
    expect(new Set(seen[p]).size, `partition ${p} has duplicates`).toBe(seen[p].length);
    expect(seen[p]).toEqual([...seen[p]].sort((a, b) => a - b));
    // every acknowledged message is there: acks come in order, so the acked
    // messages are exactly a prefix of the partition
    expect(seen[p].slice(0, acked[p].length)).toEqual(acked[p]);
  }
}, 120_000);
