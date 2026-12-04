"""Throughput with librdkafka as the client: produce N messages with
acks=all, then read them all back, once with the broker fsyncing before every
acknowledgement and once syncing every 100 ms.

    npm run build && python bench/bench.py [messages] [size]
"""

import os
import platform
import sys
import time

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "tests", "clients"))
from check_clients import broker  # noqa: E402

from confluent_kafka import Consumer, Producer  # noqa: E402
from confluent_kafka.admin import AdminClient, NewTopic  # noqa: E402

N = int(sys.argv[1]) if len(sys.argv) > 1 else 1_000_000
SIZE = int(sys.argv[2]) if len(sys.argv) > 2 else 100
PARTITIONS = 4


def produce(bootstrap, compression):
    p = Producer({
        "bootstrap.servers": bootstrap,
        "acks": "all",
        "enable.idempotence": True,
        "linger.ms": 5,
        "batch.size": 256 * 1024,
        "compression.type": compression,
    })
    payload = os.urandom(SIZE // 2).hex().encode()[:SIZE]
    errors = []
    cb = lambda e, m: e and errors.append(e)  # noqa: E731
    t = time.perf_counter()
    for i in range(N):
        while True:
            try:
                p.produce("bench", value=payload, on_delivery=cb)
                break
            except BufferError:
                p.poll(0.01)
        if i % 10000 == 0:
            p.poll(0)
    p.flush(120)
    took = time.perf_counter() - t
    assert not errors, errors[:3]
    return took


def consume(bootstrap):
    c = Consumer({
        "bootstrap.servers": bootstrap,
        "group.id": "bench",
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False,
        "fetch.max.bytes": 16 * 1024 * 1024,
        # once 100k messages are queued locally, librdkafka stops fetching for
        # a second by default; that measures the client's pacing, not the broker
        "fetch.queue.backoff.ms": 0,
    })
    c.subscribe(["bench"])
    got = 0
    t = None
    while got < N:
        msgs = c.consume(10000, 1.0)
        if msgs and t is None:
            t = time.perf_counter()  # don't count the group join
        got += sum(1 for m in msgs if not m.error())
    took = time.perf_counter() - t
    c.close()
    return took


def run(flush, compression):
    extra = [] if flush == "always" else ["--flush", flush]
    with broker(*extra) as bootstrap:
        admin = AdminClient({"bootstrap.servers": bootstrap})
        admin.create_topics([NewTopic("bench", PARTITIONS, 1)])["bench"].result(10)
        p = produce(bootstrap, compression)
        c = consume(bootstrap)
    mb = N * SIZE / 1e6
    print(f"| {flush:>6} | {compression:>5} | {N / p:>10,.0f} msg/s | {mb / p:>6.1f} MB/s | {N / c:>10,.0f} msg/s | {mb / c:>6.1f} MB/s |")


def main():
    print(f"{N:,} messages of {SIZE} bytes, {PARTITIONS} partitions, acks=all, idempotent; "
          f"{platform.machine()}, {os.cpu_count()} cores, Python {platform.python_version()}")
    print("| flush  | codec | produce          |            | consume          |            |")
    print("|--------|-------|------------------|------------|------------------|------------|")
    for flush, codec in [("always", "none"), ("100", "none"), ("always", "gzip")]:
        run(flush, codec)


if __name__ == "__main__":
    main()
