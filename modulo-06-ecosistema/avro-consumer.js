// avro-consumer.js — decodifica mensajes Avro usando el Schema Registry.
// Nota que el consumer NO declara el esquema: lo resuelve por el schemaId
// embebido en cada mensaje.
const { Kafka } = require('kafkajs');
const { SchemaRegistry } = require('@kafkajs/confluent-schema-registry');

const kafka = new Kafka({ clientId: 'avro-consumer', brokers: ['localhost:9092'] });
const registry = new SchemaRegistry({ host: 'http://localhost:8081' });
const consumer = kafka.consumer({ groupId: 'lectores-clientes' });

async function main() {
  await consumer.connect();
  await consumer.subscribe({ topic: 'clientes', fromBeginning: true });

  console.log('Consumer Avro esperando...');

  await consumer.run({
    eachMessage: async ({ message }) => {
      const cliente = await registry.decode(message.value);
      console.log('←', cliente);
    },
  });
}

process.on('SIGINT', async () => { await consumer.disconnect(); process.exit(0); });
main().catch((err) => { console.error(err); process.exit(1); });
