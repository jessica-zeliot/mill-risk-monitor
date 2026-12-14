"""Shared Kafka plumbing for every pipeline stage.

Each stage is a small, stateless-by-default process configured only through
environment variables, which is the same contract a Condense custom
application uses (ENVs panel -> runtime config). Point KAFKA_* at a Condense
workspace's brokers and the same images run there unchanged.
"""
import json
import os
import signal
import socket
import threading
import time

from confluent_kafka import Consumer, Producer, KafkaException
from confluent_kafka.admin import AdminClient, NewTopic

BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "kafka:9092")
METRICS_TOPIC = os.getenv("METRICS_TOPIC", "condense.metrics")


def kafka_conf():
    conf = {"bootstrap.servers": BOOTSTRAP, "client.id": socket.gethostname()}
    proto = os.getenv("KAFKA_SECURITY_PROTOCOL")
    if proto:
        conf["security.protocol"] = proto
    if os.getenv("KAFKA_SASL_MECHANISM"):
        conf["sasl.mechanism"] = os.getenv("KAFKA_SASL_MECHANISM")
        conf["sasl.username"] = os.getenv("KAFKA_SASL_USERNAME", "")
        conf["sasl.password"] = os.getenv("KAFKA_SASL_PASSWORD", "")
    return conf


def wait_for_kafka(timeout=120):
    admin = AdminClient(kafka_conf())
    t0 = time.time()
    while True:
        try:
            admin.list_topics(timeout=5)
            return admin
        except KafkaException:
            if time.time() - t0 > timeout:
                raise
            print("waiting for kafka...", flush=True)
            time.sleep(2)


def ensure_topics(names, partitions=3):
    admin = wait_for_kafka()
    existing = set(admin.list_topics(timeout=10).topics)
    new = [NewTopic(n, num_partitions=partitions, replication_factor=1,
                    config={"retention.ms": str(6 * 3600 * 1000)})
           for n in names if n not in existing]
    if new:
        for _, f in admin.create_topics(new).items():
            try:
                f.result()
            except KafkaException:
                pass  # created concurrently by another stage


def producer():
    c = kafka_conf()
    c.update({"linger.ms": 5, "compression.type": "lz4", "acks": "1"})
    return Producer(c)


def consumer(group, topics, from_latest=True):
    c = kafka_conf()
    c.update({"group.id": group,
              "auto.offset.reset": "latest" if from_latest else "earliest",
              "enable.auto.commit": True, "fetch.wait.max.ms": 10})
    cons = Consumer(c)
    cons.subscribe(topics)
    return cons


def dumps(obj):
    return json.dumps(obj, separators=(",", ":")).encode()


class Metrics:
    """Every stage reports msgs in/out per second to condense.metrics so the
    dashboard can draw the pipeline live, the way Condense's observability
    view shows per-connector and per-transform throughput."""

    def __init__(self, stage, prod, every=2.0):
        self.stage, self.prod, self.every = stage, prod, every
        self.inp = self.out = 0
        self.extra = {}
        self.t = time.time()
        self.lock = threading.Lock()

    def tick(self, inp=0, out=0):
        now = time.time()
        with self.lock:
            self.inp += inp
            self.out += out
            if now - self.t < self.every:
                return
            dt = now - self.t
            msg = {"stage": self.stage, "ts": int(now * 1000),
                   "in_rate": round(self.inp / dt, 1),
                   "out_rate": round(self.out / dt, 1), **self.extra}
            self.inp = self.out = 0
            self.t = now
        self.prod.produce(METRICS_TOPIC, dumps(msg), key=self.stage)
        self.prod.poll(0)


_stop = threading.Event()


def running():
    return not _stop.is_set()


def _handle(*_):
    _stop.set()


signal.signal(signal.SIGTERM, _handle)
signal.signal(signal.SIGINT, _handle)


def run_transform(stage, group, in_topics, out_topics, fn, idle=None, from_latest=True):
    """Generic consume -> fn(record) -> produce loop.

    fn returns an iterable of (topic, key, value_dict). `idle` (optional) is
    called about once a second and may return records too (used by windowed
    and duration-based stages). from_latest=False makes a new consumer group
    start at the oldest retained record, so slow feeds and backfills that
    arrived before the stage started are not skipped."""
    ensure_topics(list(in_topics) + list(out_topics) + [METRICS_TOPIC])
    prod = producer()
    cons = consumer(group, list(in_topics), from_latest)
    m = Metrics(stage, prod)
    last_idle = time.time()
    print(f"[{stage}] {in_topics} -> {out_topics}", flush=True)
    try:
        while running():
            batch = cons.consume(500, timeout=0.05)
            n_in = n_out = 0
            for msg in batch:
                if msg.error():
                    continue
                n_in += 1
                try:
                    rec = json.loads(msg.value())
                except ValueError:
                    continue
                for topic, key, val in fn(rec) or ():
                    prod.produce(topic, dumps(val), key=key)
                    n_out += 1
            if idle and time.time() - last_idle >= 1.0:
                last_idle = time.time()
                for topic, key, val in idle() or ():
                    prod.produce(topic, dumps(val), key=key)
                    n_out += 1
            prod.poll(0)
            m.tick(n_in, n_out)
    finally:
        prod.flush(5)
        cons.close()
