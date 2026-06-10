// worker-retry-dlq.js — el patrón de manejo de errores estándar en Kafka:
//
//   pagos ──(falla)──► pagos.retry ──(falla otra vez x N)──► pagos.dlq
//
// Reglas:
// 1. NUNCA bloquees la partición reintentando en bucle el mismo mensaje
//    (castigarías a todos los mensajes que vienen detrás).
// 2. Si falla, publícalo en un topic de retry con contador de intentos y
//    confirma el offset original (sigues avanzando).
// 3. Tras N intentos, va a la Dead Letter Queue para inspección humana.
const { Kafka } = require('kafkajs');

const MAX_INTENTOS = 3;

const kafka = new Kafka({ clientId: 'pagos-worker', brokers: ['localhost:9092'] });
const consumer = kafka.consumer({ groupId: 'procesador-pagos' });
const producer = kafka.producer({ idempotent: true });

// Clave de idempotencia: pagos ya procesados (en producción: tabla en DB
// con unique constraint, o Redis SETNX). Protege contra re-entregas.
const procesados = new Set();

function procesarPago(pago) {
  if (procesados.has(pago.pagoId)) {
    console.log(`↩️  pago ${pago.pagoId.slice(0, 8)} duplicado, ignorado (idempotencia)`);
    return;
  }
  if (pago.monto < 0) {
    throw new Error(`monto inválido: ${pago.monto}`);
  }
  procesados.add(pago.pagoId);
  console.log(`💰 pago ${pago.pagoId.slice(0, 8)} de ${pago.clienteId} procesado ($${pago.monto})`);
}

async function reenviar(message, intentos) {
  const destino = intentos >= MAX_INTENTOS ? 'pagos.dlq' : 'pagos.retry';
  await producer.send({
    topic: destino,
    messages: [{
      key: message.key,
      value: message.value,
      headers: {
        ...message.headers,
        'retry-count': String(intentos),
        'last-error-at': new Date().toISOString(),
      },
    }],
  });
  console.log(`  ↪ enviado a ${destino} (intento ${intentos})`);
}

async function main() {
  await producer.connect();
  await consumer.connect();
  // Un mismo worker atiende el topic principal y el de retry.
  // (Variante con backoff: un proceso aparte que consume `pagos.retry`,
  //  espera X segundos y re-publica en `pagos`.)
  await consumer.subscribe({ topics: ['pagos', 'pagos.retry'], fromBeginning: true });

  console.log('Worker de pagos con retry + DLQ listo.');

  await consumer.run({
    eachMessage: async ({ topic, message }) => {
      const pago = JSON.parse(message.value.toString());
      const intentosPrevios = Number(message.headers?.['retry-count']?.toString() || 0);

      try {
        procesarPago(pago);
      } catch (err) {
        console.log(`❌ pago ${pago.pagoId.slice(0, 8)} falló en "${topic}": ${err.message}`);
        await reenviar(message, intentosPrevios + 1);
        // No relanzamos el error: el offset se confirma y la partición avanza.
      }
    },
  });
}

process.on('SIGINT', async () => {
  await consumer.disconnect();
  await producer.disconnect();
  process.exit(0);
});

main().catch((err) => { console.error(err); process.exit(1); });
