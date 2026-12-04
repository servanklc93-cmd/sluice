"""Two other Kafka clients against sluice: confluent-kafka (librdkafka, C)
and kafka-python (pure Python). Each scenario starts its own broker on a free
port with a fresh data directory, so a failure points at one scenario.

    python tests/clients/check_clients.py      (after `npm run build`)
"""

import logging
import os
import socket
import subprocess
import sys
import tempfile
import threading
import time

from contextlib import contextmanager

ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
CLI = os.path.join(ROOT, "dist", "cli.js")


def free_port():
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


@contextmanager
def broker(*extra):
    port = free_port()
    data = tempfile.mkdtemp(prefix="sluice-py-")
    proc = subprocess.Popen(
        ["node", CLI, "-p", str(port), "-d", data, "--rebalance-delay", "100", "-q", *extra],
        stdout=subprocess.DEVNULL,
    )
    try:
        for _ in range(200):
            try:
                socket.create_connection(("127.0.0.1", port), timeout=0.2).close()
                break
            except OSError:
                time.sleep(0.025)
        else:
            raise RuntimeError("broker didn't come up")
        yield f"127.0.0.1:{port}"
    finally:
        proc.terminate()
        if proc.wait(timeout=10) != 0:
            raise RuntimeError(f"broker exited with {proc.returncode}")


# librdkafka shrugs off a response it can't parse (logs it, retries), so a
# scenario can pass while the broker speaks the protocol wrong; collect what
# it logs and fail on protocol errors
class _Collect(logging.Handler):
    def __init__(self):
        super().__init__()
        self.lines = []

    def emit(self, record):
        self.lines.append(record.getMessage())


RD_LOG = _Collect()
RD_LOGGER = logging.getLogger("rdkafka")
RD_LOGGER.addHandler(RD_LOG)
RD_LOGGER.propagate = False


def rd(conf):
    return {**conf, "logger": RD_LOGGER}


def check(cond, what):
    if not cond:
        raise AssertionError(what)


# ---- confluent-kafka (librdkafka) ----

def rdkafka_produce_consume(bootstrap):
    from confluent_kafka import Consumer, Producer
    from confluent_kafka.admin import AdminClient, NewTopic

    admin = AdminClient(rd({"bootstrap.servers": bootstrap}))
    admin.create_topics([NewTopic("orders", num_partitions=3, replication_factor=1)])["orders"].result(10)

    p = Producer(rd({
        "bootstrap.servers": bootstrap,
        "enable.idempotence": True,
        "acks": "all",
        "compression.type": "gzip",
        "linger.ms": 5,
    }))
    failed = []
    n = 6000
    for i in range(n):
        key = f"user-{i % 40}"
        p.produce("orders", key=key, value=f"{key}:{i}", on_delivery=lambda e, m: e and failed.append(e))
        if i % 1000 == 0:
            p.poll(0)
    check(p.flush(30) == 0, "producer didn't drain")
    check(not failed, f"delivery failures: {failed[:3]}")

    # two members of one group split the partitions and see everything once
    seen, lock, stop = [], threading.Lock(), threading.Event()

    def member():
        c = Consumer(rd({
            "bootstrap.servers": bootstrap,
            "group.id": "billing",
            "auto.offset.reset": "earliest",
            "enable.auto.commit": False,
            "partition.assignment.strategy": "range",
        }))
        from confluent_kafka import KafkaException
        c.subscribe(["orders"])
        mine = 0
        while not stop.is_set():
            m = c.poll(0.2)
            if m is None or m.error():
                continue
            with lock:
                seen.append((m.partition(), m.key().decode(), int(m.value().decode().split(":")[1])))
            mine += 1
            if mine % 500 == 0:
                c.commit(asynchronous=False)
        try:
            c.commit(asynchronous=False)
        except KafkaException:
            pass  # nothing new to commit
        c.close()

    threads = [threading.Thread(target=member) for _ in range(2)]
    for t in threads:
        t.start()
    deadline = time.time() + 60
    # count distinct messages: after a rebalance a member re-reads from the
    # last commit, and those repeats mustn't end the wait early
    def distinct():
        with lock:
            return len({i for _, _, i in seen})

    while distinct() < n and time.time() < deadline:
        time.sleep(0.1)
    stop.set()
    for t in threads:
        t.join()

    numbers = [i for _, _, i in seen]
    check(len(seen) >= n, f"consumed {len(seen)} of {n}")
    check(sorted(set(numbers)) == list(range(n)), "some messages missing")
    # per key, order is kept (a key always lands in the same partition)
    by_key = {}
    for part, key, i in seen:
        by_key.setdefault(key, []).append((part, i))
    for key, xs in by_key.items():
        check(len({part for part, _ in xs}) == 1, f"{key} spread over partitions")
        firsts = list(dict.fromkeys(i for _, i in xs))
        check(firsts == sorted(firsts), f"{key} out of order")

    # committed offsets hold: a new member of the group gets only new messages
    p.produce("orders", key="late", value="late:-1")
    p.flush(10)
    c = Consumer(rd({"bootstrap.servers": bootstrap, "group.id": "billing", "auto.offset.reset": "earliest"}))
    c.subscribe(["orders"])
    got, deadline = [], time.time() + 20
    while time.time() < deadline and not got:
        m = c.poll(0.5)
        if m is not None and not m.error():
            got.append(m.value().decode())
    c.close()
    check(got == ["late:-1"], f"after commit, expected only the new message, got {got[:3]}")


def rdkafka_admin_and_offsets(bootstrap):
    from confluent_kafka import Consumer, Producer, TopicPartition
    from confluent_kafka.admin import AdminClient, NewTopic

    admin = AdminClient(rd({"bootstrap.servers": bootstrap}))
    fs = admin.create_topics([NewTopic("a", 2, 1), NewTopic("b", 1, 1, config={"retention.ms": "60000"})])
    for f in fs.values():
        f.result(10)
    dup = admin.create_topics([NewTopic("a", 2, 1)])["a"]
    try:
        dup.result(10)
        raise AssertionError("duplicate topic was created")
    except Exception as e:
        check("TOPIC_ALREADY_EXISTS" in str(e) or "already exists" in str(e), f"wrong error: {e}")
    md = admin.list_topics(timeout=10)
    check({"a", "b"} <= set(md.topics), f"topics: {list(md.topics)}")
    check(len(md.topics["a"].partitions) == 2, "partition count")

    p = Producer(rd({"bootstrap.servers": bootstrap}))
    t0 = int(time.time() * 1000)
    for i in range(10):
        p.produce("b", value=str(i), timestamp=t0 + i * 1000)
    p.flush(10)
    c = Consumer(rd({"bootstrap.servers": bootstrap, "group.id": "x"}))
    lo, hi = c.get_watermark_offsets(TopicPartition("b", 0), timeout=10)
    check((lo, hi) == (0, 10), f"watermarks {lo},{hi}")
    [tp] = c.offsets_for_times([TopicPartition("b", 0, t0 + 4500)], timeout=10)
    check(tp.offset == 5, f"offset for time: {tp.offset}")
    c.close()

    admin.delete_topics(["a"])["a"].result(10)
    time.sleep(0.2)
    check("a" not in admin.list_topics(timeout=10).topics, "topic not deleted")


# ---- kafka-python ----

def kafkapython_roundtrip(bootstrap):
    from kafka import KafkaAdminClient, KafkaConsumer, KafkaProducer
    from kafka.admin import NewTopic

    admin = KafkaAdminClient(bootstrap_servers=bootstrap)
    admin.create_topics([NewTopic("events", 2, 1)])
    check("events" in admin.list_topics(), "topic missing")

    p = KafkaProducer(bootstrap_servers=bootstrap, acks="all", compression_type="gzip", linger_ms=5)
    futures = [p.send("events", key=f"k{i % 7}".encode(), value=str(i).encode()) for i in range(2000)]
    p.flush()
    offsets = [f.get(timeout=10).offset for f in futures]
    check(all(o >= 0 for o in offsets), "bad offsets")
    p.close()

    c = KafkaConsumer(
        "events",
        bootstrap_servers=bootstrap,
        group_id="py",
        auto_offset_reset="earliest",
        enable_auto_commit=False,
        consumer_timeout_ms=5000,
    )
    got = []
    for m in c:
        got.append(int(m.value))
        if len(got) == 2000:
            break
    c.commit()
    c.close()
    check(sorted(got) == list(range(2000)), f"got {len(got)} of 2000")

    # (kafka-python 3 names: list_groups, describe_groups, list_group_offsets)
    groups = {g["group_id"]: g for g in admin.list_groups()}
    check("py" in groups, f"groups: {list(groups)}")
    desc = admin.describe_groups(["py"])["py"]
    check(desc["group_state"] == "Empty" and desc["error"] is None, f"group: {desc}")
    committed = admin.list_group_offsets({"py": None})["py"]
    check(len(committed) == 2, f"committed partitions: {committed}")
    check(sum(o.offset for o in committed.values()) == 2000, f"committed {committed}")
    admin.delete_topics(["events"])
    admin.close()


SCENARIOS = [
    ("librdkafka: idempotent gzip produce, group consume, commits", rdkafka_produce_consume),
    ("librdkafka: admin, watermarks, offsets by time", rdkafka_admin_and_offsets),
    ("kafka-python: produce, consume, groups, committed offsets", kafkapython_roundtrip),
]


def main():
    failed = 0
    for name, fn in SCENARIOS:
        t = time.time()
        try:
            RD_LOG.lines.clear()
            with broker() as bootstrap:
                fn(bootstrap)
                bad = [l for l in RD_LOG.lines if "PROTOERR" in l or "parse" in l.lower()]
                check(not bad, f"librdkafka protocol errors: {bad[:2]}")
            print(f"ok    {name} ({time.time() - t:.1f}s)")
        except Exception as e:
            failed += 1
            print(f"FAIL  {name}: {type(e).__name__}: {e}")
    sys.exit(1 if failed else 0)


if __name__ == "__main__":
    main()
