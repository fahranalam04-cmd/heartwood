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
    p = KafkaProducer(acks="all" if acks == -1 else acks, enable_idempotence=bool(a.get("idempotent")),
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
elif op == "failover-produce":
    # One record at a time with kafka-python's idempotent producer while the harness
    # kills the partition's leader. A record the client gives up on is sent again by
    # the application, and reported as such.
    p = KafkaProducer(acks="all", enable_idempotence=True, delivery_timeout_ms=15000, request_timeout_ms=5000, **base)
    acked, resent = [], []
    deadline = time.time() + 90
    for i in range(a["count"]):
        while True:
            try:
                p.send(a["topic"], key=f"k-{i}".encode(), value=f"{a['topic']}-{i}-".encode()).get(timeout=30)
                break
            except Exception as e:  # noqa: BLE001 - whatever the client raises, the record is sent again
                if time.time() > deadline:
                    fail(f"record {i} could not be produced: {e!r}")
                resent.append(i)
                time.sleep(0.2)
        acked.append(i)
        time.sleep(a.get("pace_ms", 0) / 1000)
    p.close()
    result({"acked_ids": acked, "resent": resent})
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
elif op == "group-rebalance":
    # Three members of one group in this process: A and B join, then C, then A
    # leaves. After each change, wait for the assignment to settle and record it.
    # Each member polls on its own thread, which is how kafka-python is meant to
    # be used: a rebalance only makes progress inside poll().
    import threading
    from kafka import ConsumerRebalanceListener
    topic, parts = a["topic"], a["partitions"]
    lock = threading.Lock()
    owned, stops, threads, consumed, phases, errors = {}, {}, {}, set(), [], []

    class Listener(ConsumerRebalanceListener):
        def __init__(self, name):
            self.name = name

        def on_partitions_assigned(self, assigned):
            with lock:
                owned[self.name] = {tp.partition for tp in assigned}

        def on_partitions_revoked(self, revoked):
            with lock:
                owned[self.name] = set()

    def member(name, stop):
        try:
            c = KafkaConsumer(group_id=a["group"], auto_offset_reset="earliest", enable_auto_commit=False,
                              session_timeout_ms=10000, heartbeat_interval_ms=1000,
                              max_poll_interval_ms=30000, **base)
            c.subscribe([topic], listener=Listener(name))
            while not stop.is_set():
                for tp, msgs in c.poll(timeout_ms=300).items():
                    with lock:
                        consumed.update((tp.partition, m.offset) for m in msgs)
            c.close()
        except Exception as e:  # reported by the main thread
            errors.append(f"{name}: {e!r}")

    def join(name):
        owned[name] = set()
        stops[name] = threading.Event()
        threads[name] = threading.Thread(target=member, args=(name, stops[name]), daemon=True)
        threads[name].start()

    def settle(*live):
        deadline, stable = time.time() + 90, None
        while True:
            time.sleep(0.1)
            if errors:
                fail(errors[0])
            with lock:
                sets = [set(owned[n]) for n in live]
            total = sum(len(s) for s in sets)
            ok = all(sets) and total == parts and len(set().union(*sets)) == parts
            if ok and stable is None:
                stable = time.time()
            elif ok and time.time() - stable > 1.5:
                phases.append({n: sorted(s) for n, s in zip(live, sets)})
                return
            elif not ok:
                stable = None
            if time.time() > deadline:
                fail(f"assignment did not settle for {live}: {[sorted(x) for x in sets]}")

    join("A")
    join("B")
    settle("A", "B")
    join("C")
    settle("A", "B", "C")
    stops["A"].set()
    threads["A"].join(30)
    settle("B", "C")
    end = time.time() + 30
    while time.time() < end:
        with lock:
            if len(consumed) >= a["count"]:
                break
        time.sleep(0.1)
    for name in ("B", "C"):
        stops[name].set()
    for name in ("B", "C"):
        threads[name].join(30)
    with lock:
        result({"phases": phases, "consumed": len(consumed)})
elif op in ("commit-part", "resume"):
    c = KafkaConsumer(a["topic"], group_id=a["group"], auto_offset_reset="earliest", enable_auto_commit=False,
                      session_timeout_ms=10000, **base)
    want = a["upto"] if op == "commit-part" else a["count"]
    got, end = [], time.time() + 60
    while len(got) < want and time.time() < end:
        for msgs in c.poll(timeout_ms=500).values():
            for m in msgs:
                if len(got) < want:
                    got.append({"o": m.offset, "k": m.key.decode(), "v": m.value.decode()})
    if len(got) < want:
        fail(f"read only {len(got)} of {want} records")
    if op == "commit-part":
        from kafka.structs import OffsetAndMetadata
        c.commit({TopicPartition(a["topic"], 0): OffsetAndMetadata(a["upto"], "", -1)})
        c.close()
        result({"committed": a["upto"]})
    c.close()
    result({"records": got})
else:
    fail("unknown op " + op)
