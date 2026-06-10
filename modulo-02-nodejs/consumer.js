// consumer.js — consume `eventos.usuarios` en el grupo `analitica`.
// Ejecuta con: npm run consumer
// Lanza VARIAS instancias en terminales distintas para ver el reparto de particiones.
const { Kafka, logLevel } = require('kafkajs');

const kafka = new Kafka({
  clientId: 'modulo-02-consumer',
  brokers: ['localhost:9092'],
  logLevel: logLevel.WARN,
});

const consumer = kafka.consumer({
  groupId: 'analitica',
  // Si el grupo es nuevo y no tiene offsets guardados, ¿desde dónde leer?
  // fromBeginning en subscribe() controla esto en kafkajs.
});

async function main() {
  await consumer.connect();
  await consumer.subscribe({ topic: 'eventos.usuarios', fromBeginning: true });

  console.log(`Consumer ${process.pid} esperando mensajes...`);

  await consumer.run({
    // eachMessage hace auto-commit del offset tras procesar (at-least-once):
    // si el proceso muere a mitad, el mensaje se re-entrega. Tu lógica debe
    // tolerar duplicados (idempotencia) — lo profundizamos en el módulo 04.
    eachMessage: async ({ topic, partition, message }) => {
      const evento = JSON.parse(message.value.toString());
      console.log(
        `[pid ${process.pid}] p${partition} offset=${message.offset} ` +
        `key=${message.key} → ${evento.usuario} hizo "${evento.accion}"`
      );
    },
  });
}

process.on('SIGINT', async () => {
  await consumer.disconnect();
  process.exit(0);
});

main().catch((err) => {
  console.error(err);
  process.exit(1);
});
