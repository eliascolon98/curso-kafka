// setup.js — crea los topics del proyecto. Ejecútalo una vez: npm run setup
const { crearKafka, TOPICS } = require('./lib/kafka');

async function main() {
  const admin = crearKafka('pedidos-setup').admin();
  await admin.connect();

  await admin.createTopics({
    topics: [
      { topic: TOPICS.PEDIDOS_CREADOS, numPartitions: 3, replicationFactor: 1 },
      { topic: TOPICS.PEDIDOS_CONFIRMADOS, numPartitions: 3, replicationFactor: 1 },
      { topic: TOPICS.PEDIDOS_RECHAZADOS, numPartitions: 1, replicationFactor: 1 },
    ],
  });

  console.log('Topics listos:', Object.values(TOPICS).join(', '));
  await admin.disconnect();
}

main().catch((err) => {
  console.error(err);
  process.exit(1);
});
