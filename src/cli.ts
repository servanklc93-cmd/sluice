#!/usr/bin/env node
import { Broker, DEFAULTS, type BrokerOptions } from "./broker/broker.js";

const HELP = `sluice: a single-node message log that speaks the Kafka protocol

usage: sluice [options]

  -p, --port <n>            port to listen on (default 9092)
  -H, --host <addr>         address to bind (default 127.0.0.1)
  -d, --data <dir>          where the logs live (default ./data)
      --advertise <h:p>     address clients are told to connect to
      --flush <mode>        "always" (default): answer produce requests once
                            the data is fsynced; or a number of ms between syncs
      --partitions <n>      partitions for auto-created topics (default 1)
      --no-auto-create      don't create topics on first use
      --segment-bytes <n>   roll segments at this size (default 128 MiB)
      --retention-ms <n>    delete segments older than this (default 7 days, -1 = never)
      --retention-bytes <n> keep each partition under this size (default -1 = no limit)
      --rebalance-delay <n> ms to wait for more members when a group forms (default 3000)
      --max-fetch-wait <n>  longest a fetch long-poll may wait, in ms (default 30000)
  -q, --quiet               no log lines
  -h, --help
`;

function fail(msg: string): never {
  process.stderr.write(`sluice: ${msg}\n`);
  process.exit(2);
}

function parse(argv: string[]): Partial<BrokerOptions> {
  const o: Partial<BrokerOptions> = { log: (m) => process.stderr.write(`${new Date().toISOString()} ${m}\n`) };
  const int = (v: string | undefined, name: string, min = 0): number => {
    const n = Number(v);
    if (v === undefined || !Number.isInteger(n) || n < min) fail(`${name} needs a whole number${min > 0 ? ` of at least ${min}` : ""}`);
    return n;
  };
  for (let i = 0; i < argv.length; i++) {
    const a = argv[i];
    const next = () => argv[++i];
    switch (a) {
      case "-p": case "--port": o.port = int(next(), "--port"); break;
      case "-H": case "--host": o.host = next() ?? fail("--host needs an address"); break;
      case "-d": case "--data": o.dataDir = next() ?? fail("--data needs a directory"); break;
      case "--advertise": {
        const m = /^(.+):(\d+)$/.exec(next() ?? "");
        if (!m) fail("--advertise wants host:port");
        o.advertisedHost = m[1];
        o.advertisedPort = Number(m[2]);
        break;
      }
      case "--flush": {
        const v = next();
        o.flush = v === "always" ? "always" : int(v, "--flush", 1);
        break;
      }
      case "--partitions": o.defaultPartitions = int(next(), "--partitions", 1); break;
      case "--no-auto-create": o.autoCreateTopics = false; break;
      case "--segment-bytes": o.segmentBytes = int(next(), "--segment-bytes", 1024); break;
      case "--retention-ms": o.retentionMs = int(next(), "--retention-ms", -1); break;
      case "--retention-bytes": o.retentionBytes = int(next(), "--retention-bytes", -1); break;
      case "--rebalance-delay": o.initialRebalanceDelayMs = int(next(), "--rebalance-delay"); break;
      case "--max-fetch-wait": o.maxFetchWaitMs = int(next(), "--max-fetch-wait"); break;
      case "-q": case "--quiet": o.log = () => {}; break;
      case "-h": case "--help": process.stdout.write(HELP); process.exit(0);
      default: fail(`unknown option ${a} (see --help)`);
    }
  }
  return o;
}

const opts = parse(process.argv.slice(2));
const broker = new Broker(opts);
broker.start().then(
  () => {
    const o = broker.opts;
    o.log(`sluice listening on ${o.host}:${broker.port}, data in ${o.dataDir}, flush ${o.flush === "always" ? "always" : `every ${o.flush} ms`}`);
  },
  (e) => fail(`can't listen on ${opts.host ?? DEFAULTS.host}:${opts.port ?? DEFAULTS.port}: ${e.message}`),
);

let stopping = false;
for (const sig of ["SIGINT", "SIGTERM"] as const) {
  process.on(sig, () => {
    if (stopping) process.exit(1);
    stopping = true;
    broker.opts.log("shutting down");
    broker.close().then(() => process.exit(0), (e) => fail(`shutdown: ${e.message}`));
  });
}
