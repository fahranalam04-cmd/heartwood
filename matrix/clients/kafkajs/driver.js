// Matrix driver for KafkaJS. Usage: node driver.js <op> '<json args>'.
// Prints "RESULT <json>"; the runner makes the assertions.
const { Kafka, CompressionTypes, logLevel } = require('kafkajs');

const op = process.argv[2];
const a = JSON.parse(process.argv[3]);
const kafka = new Kafka({ clientId: 'hw-kafkajs', brokers: a.bootstrap.split(','), logLevel: logLevel.NOTHING });

const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
const result = (d) => { console.log('RESULT ' + JSON.stringify(d)); process.exit(0); };
const fail = (e) => { console.log('ERROR ' + (e && e.message ? e.message : String(e))); process.exit(1); };

async function produce(first, count) {
  // KafkaJS requires at most one in-flight request for an idempotent producer.
  const producer = a.idempotent
    ? kafka.producer({ idempotent: true, maxInFlightRequests: 1, retry: { retries: 10 } })
    : kafka.producer();
  await producer.connect();
  const pad = 'x'.repeat(a.pad || 0);
  const messages = [];
  for (let i = first; i < first + count; i++) {
    messages.push({ key: `k-${i}`, value: `${a.topic}-${i}-${pad}` });
  }
  const compression = a.codec === 'gzip' ? CompressionTypes.GZIP : CompressionTypes.None;
  await producer.send({ topic: a.topic, messages, acks: a.acks === undefined ? -1 : a.acks, compression });
  await producer.disconnect();
  return count;
}

(async () => {
  if (op === 'create-topic') {
    const admin = kafka.admin();
    await admin.connect();
    const topics = [{ topic: a.topic, numPartitions: a.partitions, replicationFactor: 1 }];
    const first = await admin.createTopics({ topics, waitForLeaders: true });
    if (!first) fail('first create returned false');
    // KafkaJS reports "already exists" by resolving createTopics to false.
    const second = await admin.createTopics({ topics });
    await admin.disconnect();
    result({ second_error: second === false ? 'TOPIC_ALREADY_EXISTS' : '' });
  } else if (op === 'describe-topic') {
    const admin = kafka.admin();
    await admin.connect();
    const md = await admin.fetchTopicMetadata({ topics: [a.topic] });
    await admin.disconnect();
    const parts = md.topics[0].partitions
      .map((p) => ({ partition: p.partitionId, leader: p.leader }))
      .sort((x, y) => x.partition - y.partition);
    result({ partitions: parts });
  } else if (op === 'delete-topic') {
    const admin = kafka.admin();
    await admin.connect();
    await admin.deleteTopics({ topics: [a.topic] });
    await admin.disconnect();
    result({});
  } else if (op === 'failover-produce') {
    // One record at a time with KafkaJS's idempotent producer while the harness
    // kills the partition's leader. A record the client gives up on is sent again
    // by the application (with a fresh producer), and reported as such.
    const make = async () => {
      const p = kafka.producer({ idempotent: true, maxInFlightRequests: 1, retry: { retries: 12, initialRetryTime: 200 } });
      await p.connect();
      return p;
    };
    let producer = await make();
    const acked = [];
    const resent = [];
    const deadline = Date.now() + 90000;
    for (let i = 0; i < a.count; i++) {
      for (;;) {
        try {
          await producer.send({ topic: a.topic, acks: -1, messages: [{ key: `k-${i}`, value: `${a.topic}-${i}-` }] });
          break;
        } catch (e) {
          if (Date.now() > deadline) fail(e);
          resent.push(i);
          try { await producer.disconnect(); } catch (_) { /* it is being replaced */ }
          await sleep(200);
          producer = await make();
        }
      }
      acked.push(i);
      await sleep(a.pace_ms || 0);
    }
    await producer.disconnect();
    result({ acked_ids: acked, resent });
  } else if (op === 'produce') {
    result({ acked: await produce(a.first || 0, a.count) });
  } else if (op === 'offset-for-timestamp') {
    const admin = kafka.admin();
    await admin.connect();
    const offsets = [];
    for (const ts of a.timestamps) {
      const r = await admin.fetchTopicOffsetsByTimestamp(a.topic, ts);
      offsets.push(Number(r.find((p) => p.partition === 0).offset));
    }
    await admin.disconnect();
    result({ offsets });
  } else if (op === 'fetch') {
    // KafkaJS has no consumer without a group, so these cells use a fresh one.
    const consumer = kafka.consumer({ groupId: a.group, sessionTimeout: 10000, heartbeatInterval: 1000 });
    await consumer.connect();
    await consumer.subscribe({ topic: a.topic, fromBeginning: a.start !== 'latest' });
    const got = [];
    let joined;
    const ready = new Promise((r) => { joined = r; });
    consumer.on(consumer.events.GROUP_JOIN, () => joined());
    await consumer.run({
      autoCommit: false,
      eachMessage: async ({ message }) => {
        if (got.length < a.count) got.push({ o: Number(message.offset), k: message.key.toString(), v: message.value.toString() });
      },
    });
    if (a.start !== 'earliest' && a.start !== 'latest') {
      consumer.seek({ topic: a.topic, partition: 0, offset: String(a.start) });
    }
    await ready;
    if (a.produce_after) {
      // Joined and positioned at the end; give the first fetch time to go out.
      await sleep(3000);
      if (got.length) fail('read a record before any were produced');
      await produce(a.first, a.produce_after);
    }
    const end = Date.now() + 30000;
    while (got.length < a.count && Date.now() < end) await sleep(100);
    await consumer.disconnect();
    result({ records: got });
  } else if (op === 'group-rebalance') {
    // Three members of one group in this process: A and B join, then C, then A
    // leaves. After each change, wait for the assignment to settle and record it.
    const owned = {}, consumers = {}, consumed = new Set(), phases = [];
    const join = async (name) => {
      owned[name] = [];
      const c = kafka.consumer({ groupId: a.group, sessionTimeout: 10000, heartbeatInterval: 1000, rebalanceTimeout: 20000 });
      consumers[name] = c;
      c.on(c.events.GROUP_JOIN, (e) => { owned[name] = (e.payload.memberAssignment[a.topic] || []).slice().sort((x, y) => x - y); });
      c.on(c.events.REBALANCING, () => { owned[name] = []; });
      await c.connect();
      await c.subscribe({ topic: a.topic, fromBeginning: true });
      await c.run({ autoCommit: false, eachMessage: async ({ partition, message }) => { consumed.add(partition + '/' + message.offset); } });
    };
    const settle = async (...live) => {
      const deadline = Date.now() + 60000;
      let stable = null;
      for (;;) {
        const all = live.flatMap((n) => owned[n]);
        const ok = live.every((n) => owned[n].length > 0) && all.length === a.partitions && new Set(all).size === a.partitions;
        if (ok && stable === null) stable = Date.now();
        else if (ok && Date.now() - stable > 1500) {
          phases.push(Object.fromEntries(live.map((n) => [n, owned[n]])));
          return;
        } else if (!ok) stable = null;
        if (Date.now() > deadline) fail('assignment did not settle for ' + live + ': ' + JSON.stringify(owned));
        await sleep(100);
      }
    };
    await join('A');
    await join('B');
    await settle('A', 'B');
    await join('C');
    await settle('A', 'B', 'C');
    await consumers.A.disconnect();
    delete consumers.A;
    await settle('B', 'C');
    const end = Date.now() + 30000;
    while (consumed.size < a.count && Date.now() < end) await sleep(100);
    for (const c of Object.values(consumers)) await c.disconnect();
    result({ phases, consumed: consumed.size });
  } else if (op === 'commit-part' || op === 'resume') {
    const consumer = kafka.consumer({ groupId: a.group, sessionTimeout: 10000, heartbeatInterval: 1000 });
    await consumer.connect();
    await consumer.subscribe({ topic: a.topic, fromBeginning: true });
    const want = op === 'commit-part' ? a.upto : a.count;
    const got = [];
    await consumer.run({
      autoCommit: false,
      eachMessage: async ({ message }) => {
        if (got.length < want) got.push({ o: Number(message.offset), k: message.key.toString(), v: message.value.toString() });
      },
    });
    const end = Date.now() + 60000;
    while (got.length < want && Date.now() < end) await sleep(100);
    if (got.length < want) fail('read only ' + got.length + ' of ' + want + ' records');
    if (op === 'commit-part') {
      await consumer.commitOffsets([{ topic: a.topic, partition: 0, offset: String(a.upto) }]);
      await consumer.disconnect();
      result({ committed: a.upto });
    }
    await consumer.disconnect();
    result({ records: got });
  } else {
    fail('unknown op ' + op);
  }
})().catch(fail);
