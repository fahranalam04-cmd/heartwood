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
    conf.update({"acks": a.get("acks", -1), "enable.idempotence": bool(a.get("idempotent")),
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
elif op == "failover-produce":
    # One record at a time with librdkafka's idempotent producer while the harness
    # kills the partition's leader. A record the client gives up on is sent again by
    # the application, and reported as such.
    conf = dict(base)
    conf.update({"acks": -1, "enable.idempotence": True, "message.timeout.ms": 15000})
    p = Producer(conf)
    acked, resent = [], []
    deadline = time.time() + 90
    for i in range(a["count"]):
        while True:
            errs = []
            p.produce(a["topic"], key=f"k-{i}".encode(), value=f"{a['topic']}-{i}-".encode(),
                      on_delivery=lambda err, _m, errs=errs: errs.append(err) if err else None)
            left = p.flush(30)
            if not errs and not left:
                break
            if time.time() > deadline:
                fail(f"record {i} could not be produced: {errs[:1]} unflushed={left}")
            resent.append(i)
            time.sleep(0.2)
        acked.append(i)
        time.sleep(a.get("pace_ms", 0) / 1000)
    result({"acked_ids": acked, "resent": resent})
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
elif op == "group-rebalance":
    # Three members of one group in this process: A and B join, then C, then A
    # leaves. After each change, wait for the assignment to settle and record it.
    topic, parts = a["topic"], a["partitions"]
    owned, consumers, consumed, phases = {}, {}, set(), []

    def join(name):
        owned[name] = set()

        def on_assign(_c, tps, name=name):
            owned[name] |= {tp.partition for tp in tps}

        def on_revoke(_c, tps, name=name):
            owned[name] -= {tp.partition for tp in tps}
        conf = dict(base)
        conf.update({"group.id": a["group"], "auto.offset.reset": "earliest", "enable.auto.commit": False,
                     "session.timeout.ms": 10000, "heartbeat.interval.ms": 1000, "max.poll.interval.ms": 30000})
        c = Consumer(conf)
        c.subscribe([topic], on_assign=on_assign, on_revoke=on_revoke, on_lost=on_revoke)
        consumers[name] = c

    def pump(seconds):
        end = time.time() + seconds
        while time.time() < end:
            for c in list(consumers.values()):
                m = c.poll(0.05)
                if m is not None and not m.error():
                    consumed.add((m.partition(), m.offset()))

    def settle(*live):
        deadline, stable = time.time() + 60, None
        while True:
            pump(0.2)
            sets = [owned[n] for n in live]
            total = sum(len(s) for s in sets)
            ok = all(sets) and total == parts and len(set().union(*sets)) == parts
            if ok and stable is None:
                stable = time.time()
            elif ok and time.time() - stable > 1.5:
                phases.append({n: sorted(owned[n]) for n in live})
                return
            elif not ok:
                stable = None
            if time.time() > deadline:
                fail(f"assignment did not settle for {live}: {owned}")

    join("A")
    join("B")
    settle("A", "B")
    join("C")
    settle("A", "B", "C")
    consumers.pop("A").close()
    settle("B", "C")
    end = time.time() + 30
    while len(consumed) < a["count"] and time.time() < end:
        pump(0.2)
    for c in consumers.values():
        c.close()
    result({"phases": phases, "consumed": len(consumed)})
elif op in ("commit-part", "resume"):
    conf = dict(base)
    conf.update({"group.id": a["group"], "auto.offset.reset": "earliest", "enable.auto.commit": False,
                 "session.timeout.ms": 10000})
    c = Consumer(conf)
    c.subscribe([a["topic"]])
    want = a["upto"] if op == "commit-part" else a["count"]
    got, end = [], time.time() + 60
    while len(got) < want and time.time() < end:
        m = c.poll(0.5)
        if m is None:
            continue
        if m.error():
            fail(m.error())
        got.append({"o": m.offset(), "k": m.key().decode(), "v": m.value().decode()})
    if len(got) < want:
        fail(f"read only {len(got)} of {want} records")
    if op == "commit-part":
        # Commit exactly the requested offset, synchronously.
        done = c.commit(offsets=[TopicPartition(a["topic"], 0, a["upto"])], asynchronous=False)
        if done[0].error:
            fail(done[0].error)
        c.close()
        result({"committed": a["upto"]})
    c.close()
    result({"records": got})
else:
    fail("unknown op " + op)
