// workers/notificaciones.js — "envía" un email al cliente cuando su pedido
// se confirma o rechaza. Suscrito a DOS topics a la vez.
//
// Nota: este worker está en OTRO consumer group (`notificaciones`), así que
// recibe todos los eventos aunque el worker de inventario también los lea.
const { crearKafka, TOPICS } = require('../lib/kafka');

const kafka = crearKafka('worker-notificaciones');
const consumer = kafka.consumer({ groupId: 'notificaciones' });

async function main() {
  await consumer.connect();
  await consumer.subscribe({
    topics: [TOPICS.PEDIDOS_CONFIRMADOS, TOPICS.PEDIDOS_RECHAZADOS],
    fromBeginning: true,
  });

  console.log(`Worker notificaciones ${process.pid} listo.`);

  await consumer.run({
    eachMessage: async ({ topic, message }) => {
      const pedido = JSON.parse(message.value.toString());

      // Simula latencia de un proveedor de email
      await new Promise((r) => setTimeout(r, 200));

      if (topic === TOPICS.PEDIDOS_CONFIRMADOS) {
        console.log(`📧 → ${pedido.clienteId}: "Tu pedido ${pedido.pedidoId} fue confirmado ($${pedido.total})"`);
      } else {
        console.log(`📧 → ${pedido.clienteId}: "Lo sentimos, tu pedido fue rechazado: ${pedido.motivo}"`);
      }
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
