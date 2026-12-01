"""Matrix driver for confluent-kafka-python (librdkafka).

Usage: driver.py <op> '<json args>'. Prints "RESULT <json>"; the runner asserts.
"""
import json
import sys
import time

from confluent_kafka import (OFFSET_BEGINNING, OFFSET_END, Consumer, KafkaException,
                             Producer, TopicPartition)
from confluent_kafka.admin import AdminClient, NewTopic

op, a = sys.argv[1], json.loads(sys.argv[2])
base = {"bootstrap.servers": a["bootstrap"], "client.id": "hw-confluent-kafka-python"}


def result(d):
    print("RESULT " + json.dumps(d))
    sys.exit(0)


def fail(msg):
    print("ERROR " + str(msg))
    sys.exit(1)


def produce(first, count):
    conf = dict(base)
    conf.update({"acks": a.get("acks", -1), "enable.idempotence": False,
                 "compression.type": a.get("codec") or "none"})
    p = Producer(conf)
    acked, errs = [0], []

    def cb(err, _msg):
        if err:
            errs.append(str(err))
        else:
            acked[0] += 1
    pad = "x" * a.get("pad", 0)
    for i in range(first, first + count):
        p.produce(a["topic"], key=f"k-{i}".encode(), value=f"{a['topic']}-{i}-{pad}".encode(),
                  on_delivery=cb)
        p.poll(0)
    left = p.flush(60)
    if errs or left:
        fail(f"produce errors={errs[:1]} unflushed={left}")
    return acked[0]


if op == "create-topic":
    adm = AdminClient(base)
    new = NewTopic(a["topic"], num_partitions=a["partitions"], replication_factor=1)
    adm.create_topics([new])[a["topic"]].result(30)
    second = ""
    try:
        adm.create_topics([new])[a["topic"]].result(30)
    except KafkaException as e:
        second = e.args[0].name()
    result({"second_error": second})
elif op == "describe-topic":
    md = AdminClient(base).list_topics(topic=a["topic"], timeout=30)
    t = md.topics[a["topic"]]
    if t.error is not None:
        fail(t.error)
    result({"partitions": [{"partition": p.id, "leader": p.leader}
                           for p in sorted(t.partitions.values(), key=lambda p: p.id)]})
elif op == "delete-topic":
    adm = AdminClient(base)  # keep a reference: the future dies with the client
    adm.delete_topics([a["topic"]])[a["topic"]].result(30)
    result({})
elif op == "produce":
    result({"acked": produce(a.get("first", 0), a["count"])})
elif op == "fetch":
    conf = dict(base)
    # librdkafka requires a group.id to construct a consumer; with assign() and no
    # commits it is never used to join a group.
    conf.update({"group.id": "hw-unused-" + a["topic"], "enable.auto.commit": False})
    c = Consumer(conf)
    start = a["start"]
    off = OFFSET_BEGINNING if start == "earliest" else OFFSET_END if start == "latest" else int(start)
    c.assign([TopicPartition(a["topic"], 0, off)])
    got = []

    def poll_for(seconds):
        end = time.time() + seconds
        while time.time() < end and len(got) < a["count"]:
            m = c.poll(0.5)
            if m is None:
                continue
            if m.error():
                fail(m.error())
            got.append({"o": m.offset(), "k": m.key().decode(), "v": m.value().decode()})

    if a.get("produce_after"):
        end = time.time() + 3
        while time.time() < end:
            m = c.poll(0.5)
            if m is not None and not m.error():
                fail("read a record before any were produced")
        produce(a["first"], a["produce_after"])
    poll_for(30)
    c.close()
    result({"records": got})
elif op == "offset-for-timestamp":
    conf = dict(base)
    conf.update({"group.id": "hw-unused-" + a["topic"], "enable.auto.commit": False})
    c = Consumer(conf)
    offs = []
    for ts in a["timestamps"]:
        r = c.offsets_for_times([TopicPartition(a["topic"], 0, ts)], timeout=30)
        if r[0].error:
            fail(r[0].error)
        offs.append(r[0].offset)
    c.close()
    result({"offsets": offs})
else:
    fail("unknown op " + op)
