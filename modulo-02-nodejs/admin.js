// admin.js — crea el topic del módulo de forma programática.
// En producción los topics se crean así (o por IaC), nunca con auto-create.
const { Kafka } = require('kafkajs');

const kafka = new Kafka({
  clientId: 'modulo-02-admin',
  brokers: ['localhost:9092'],
});

async function main() {
  const admin = kafka.admin();
  await admin.connect();

  const created = await admin.createTopics({
    topics: [
      {
        topic: 'eventos.usuarios',
        numPartitions: 3,
        replicationFactor: 1,
        configEntries: [
          // retención de 1 día para este topic (default del broker: 7 días)
          { name: 'retention.ms', value: String(24 * 60 * 60 * 1000) },
        ],
      },
    ],
  });

  console.log(created ? 'Topic creado ✅' : 'El topic ya existía');

  const metadata = await admin.fetchTopicMetadata({ topics: ['eventos.usuarios'] });
  console.log(JSON.stringify(metadata.topics[0], null, 2));

  await admin.disconnect();
}

main().catch((err) => {
  console.error(err);
  process.exit(1);
});
