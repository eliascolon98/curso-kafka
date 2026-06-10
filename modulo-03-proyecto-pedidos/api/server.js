// api/server.js — API REST que recibe pedidos y los publica en Kafka.
//
// Patrón: la API NO procesa el pedido. Solo lo valida, lo publica en
// `pedidos.creados` y responde 202 Accepted. El procesamiento real ocurre
// en los workers, de forma asíncrona. Si los workers están caídos, la API
// sigue aceptando pedidos: Kafka actúa de amortiguador (buffer durable).
const express = require('express');
const crypto = require('crypto');
const { crearKafka, TOPICS } = require('../lib/kafka');

const app = express();
app.use(express.json());

const producer = crearKafka('pedidos-api').producer({ idempotent: true });

app.post('/pedidos', async (req, res) => {
  const { clienteId, items } = req.body;

  if (!clienteId || !Array.isArray(items) || items.length === 0) {
    return res.status(400).json({ error: 'clienteId e items son requeridos' });
  }

  const pedido = {
    pedidoId: crypto.randomUUID(),
    clienteId,
    items, // [{ sku, cantidad }]
    total: items.reduce((sum, i) => sum + (i.precio || 10) * i.cantidad, 0),
    creadoEn: new Date().toISOString(),
  };

  await producer.send({
    topic: TOPICS.PEDIDOS_CREADOS,
    messages: [
      {
        // key = clienteId: los pedidos de un cliente se procesan en orden
        key: pedido.clienteId,
        value: JSON.stringify(pedido),
        headers: { 'event-type': 'PedidoCreado', 'event-version': '1' },
      },
    ],
  });

  console.log(`📦 Pedido ${pedido.pedidoId} de ${pedido.clienteId} publicado`);
  res.status(202).json({ pedidoId: pedido.pedidoId, estado: 'EN_PROCESO' });
});

app.get('/health', (_req, res) => res.json({ ok: true }));

const PORT = process.env.PORT || 3000;

async function main() {
  await producer.connect();
  app.listen(PORT, () => console.log(`API de pedidos en http://localhost:${PORT}`));
}

process.on('SIGINT', async () => {
  await producer.disconnect();
  process.exit(0);
});

main().catch((err) => {
  console.error(err);
  process.exit(1);
});
