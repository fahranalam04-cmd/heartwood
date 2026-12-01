// Matrix driver for KafkaJS. Usage: node driver.js <op> '<json args>'.
// Prints "RESULT <json>"; the runner makes the assertions.
const { Kafka, CompressionTypes, logLevel } = require('kafkajs');

const op = process.argv[2];
const a = JSON.parse(process.argv[3]);
const kafka = new Kafka({ clientId: 'hw-kafkajs', brokers: [a.bootstrap], logLevel: logLevel.NOTHING });

const result = (d) => { console.log('RESULT ' + JSON.stringify(d)); process.exit(0); };
const fail = (e) => { console.log('ERROR ' + (e && e.message ? e.message : String(e))); process.exit(1); };

async function produce(first, count) {
  const producer = kafka.producer();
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
  } else {
    fail('unknown op ' + op);
  }
})().catch(fail);
