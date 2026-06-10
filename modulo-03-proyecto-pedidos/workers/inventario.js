// workers/inventario.js — consume `pedidos.creados`, verifica stock y emite
// `pedidos.confirmados` o `pedidos.rechazados`.
//
// Este worker es CONSUMER y PRODUCER a la vez: el patrón más común en
// arquitecturas event-driven (consume un evento, emite el siguiente).
const { crearKafka, TOPICS } = require('../lib/kafka');

const kafka = crearKafka('worker-inventario');
const consumer = kafka.consumer({ groupId: 'inventario' });
const producer = kafka.producer({ idempotent: true });

// "Base de datos" de stock en memoria (en un sistema real: Postgres, etc.)
const stock = { 'sku-1': 50, 'sku-2': 20, 'sku-3': 5 };

async function main() {
  await producer.connect();
  await consumer.connect();
  await consumer.subscribe({ topic: TOPICS.PEDIDOS_CREADOS, fromBeginning: true });

  console.log(`Worker inventario ${process.pid} listo. Stock inicial:`, stock);

  await consumer.run({
    eachMessage: async ({ partition, message }) => {
      const pedido = JSON.parse(message.value.toString());

      const hayStock = pedido.items.every(
        (item) => (stock[item.sku] ?? 0) >= item.cantidad
      );

      if (hayStock) {
        pedido.items.forEach((item) => { stock[item.sku] -= item.cantidad; });
        await producer.send({
          topic: TOPICS.PEDIDOS_CONFIRMADOS,
          messages: [{
            key: pedido.clienteId,
            value: JSON.stringify({ ...pedido, estado: 'CONFIRMADO' }),
            headers: { 'event-type': 'PedidoConfirmado' },
          }],
        });
        console.log(`✅ p${partition} pedido ${pedido.pedidoId} CONFIRMADO`);
      } else {
        await producer.send({
          topic: TOPICS.PEDIDOS_RECHAZADOS,
          messages: [{
            key: pedido.clienteId,
            value: JSON.stringify({ ...pedido, estado: 'RECHAZADO', motivo: 'SIN_STOCK' }),
            headers: { 'event-type': 'PedidoRechazado' },
          }],
        });
        console.log(`❌ p${partition} pedido ${pedido.pedidoId} RECHAZADO (sin stock)`);
      }
    },
  });
}

process.on('SIGINT', async () => {
  await consumer.disconnect();
  await producer.disconnect();
  process.exit(0);
});

main().catch((err) => {
  console.error(err);
  process.exit(1);
});
