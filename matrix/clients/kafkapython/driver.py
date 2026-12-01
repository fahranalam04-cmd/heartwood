"""Matrix driver for kafka-python.

Usage: driver.py <op> '<json args>'. Prints "RESULT <json>"; the runner asserts.
"""
import json
import sys
import time

from kafka import KafkaConsumer, KafkaProducer, TopicPartition
from kafka.admin import KafkaAdminClient, NewTopic
from kafka.errors import TopicAlreadyExistsError

op, a = sys.argv[1], json.loads(sys.argv[2])
base = {"bootstrap_servers": a["bootstrap"], "client_id": "hw-kafka-python"}


def result(d):
    print("RESULT " + json.dumps(d))
    sys.exit(0)


def fail(msg):
    print("ERROR " + str(msg))
    sys.exit(1)


def produce(first, count):
    acks = a.get("acks", -1)
    p = KafkaProducer(acks="all" if acks == -1 else acks, enable_idempotence=False,
                      compression_type=a.get("codec") or None, **base)
    pad = "x" * a.get("pad", 0)
    futures = [p.send(a["topic"], key=f"k-{i}".encode(), value=f"{a['topic']}-{i}-{pad}".encode())
               for i in range(first, first + count)]
    p.flush(60)
    acked = 0
    for f in futures:
        f.get(timeout=30)
        acked += 1
    p.close()
    return acked


if op == "create-topic":
    adm = KafkaAdminClient(**base)
    new = NewTopic(name=a["topic"], num_partitions=a["partitions"], replication_factor=1)
    adm.create_topics([new])
    second = ""
    try:
        adm.create_topics([new])
    except TopicAlreadyExistsError:
        second = "TOPIC_ALREADY_EXISTS"
    result({"second_error": second})
elif op == "describe-topic":
    t = KafkaAdminClient(**base).describe_topics([a["topic"]])[0]
    if t.get("error_code"):
        fail(t)
    # kafka-python 3 names the fields after the protocol definition.
    result({"partitions": [{"partition": p["partition_index"], "leader": p["leader_id"]}
                           for p in sorted(t["partitions"], key=lambda p: p["partition_index"])]})
elif op == "delete-topic":
    KafkaAdminClient(**base).delete_topics([a["topic"]])
    result({})
elif op == "produce":
    result({"acked": produce(a.get("first", 0), a["count"])})
elif op == "fetch":
    c = KafkaConsumer(group_id=None, enable_auto_commit=False, **base)
    tp = TopicPartition(a["topic"], 0)
    c.assign([tp])
    start = a["start"]
    if start == "earliest":
        c.seek_to_beginning(tp)
    elif start == "latest":
        c.seek_to_end(tp)
    else:
        c.seek(tp, int(start))
    got = []

    def poll_once():
        for msgs in c.poll(timeout_ms=500).values():
            for m in msgs:
                got.append({"o": m.offset, "k": m.key.decode(), "v": m.value.decode()})

    if a.get("produce_after"):
        end = time.time() + 3
        while time.time() < end:
            poll_once()
        if got:
            fail("read a record before any were produced")
        produce(a["first"], a["produce_after"])
    end = time.time() + 30
    while time.time() < end and len(got) < a["count"]:
        poll_once()
    c.close()
    result({"records": got})
elif op == "offset-for-timestamp":
    c = KafkaConsumer(group_id=None, enable_auto_commit=False, **base)
    tp = TopicPartition(a["topic"], 0)
    offs = []
    for ts in a["timestamps"]:
        r = c.offsets_for_times({tp: ts})[tp]
        offs.append(r.offset if r is not None else -1)
    c.close()
    result({"offsets": offs})
else:
    fail("unknown op " + op)
