// setup.js — topics para el patrón retry + DLQ y para transacciones.
const { Kafka } = require('kafkajs');

const kafka = new Kafka({ clientId: 'modulo-04-setup', brokers: ['localhost:9092'] });

async function main() {
  const admin = kafka.admin();
  await admin.connect();

  await admin.createTopics({
    topics: [
      { topic: 'pagos', numPartitions: 3, replicationFactor: 1 },
      { topic: 'pagos.retry', numPartitions: 3, replicationFactor: 1 },
      { topic: 'pagos.dlq', numPartitions: 1, replicationFactor: 1 },
      { topic: 'movimientos', numPartitions: 3, replicationFactor: 1 },
      { topic: 'saldos', numPartitions: 3, replicationFactor: 1 },
    ],
  });

  console.log('Topics listos ✅');
  await admin.disconnect();
}

main().catch((err) => { console.error(err); process.exit(1); });
