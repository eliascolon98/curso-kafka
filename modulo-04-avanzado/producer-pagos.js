// producer-pagos.js — genera pagos; ~25% vienen "malformados" para forzar fallos.
const { Kafka } = require('kafkajs');
const crypto = require('crypto');

const kafka = new Kafka({ clientId: 'pagos-producer', brokers: ['localhost:9092'] });
const producer = kafka.producer({ idempotent: true });

async function main() {
  await producer.connect();
  console.log('Generando pagos (25% defectuosos)... Ctrl+C para salir.');

  setInterval(async () => {
    const defectuoso = Math.random() < 0.25;
    const pago = {
      pagoId: crypto.randomUUID(),
      clienteId: `cliente-${1 + Math.floor(Math.random() * 5)}`,
      // Un monto negativo simula datos corruptos que el worker no puede procesar
      monto: defectuoso ? -100 : Math.round(Math.random() * 500),
    };

    await producer.send({
      topic: 'pagos',
      messages: [{ key: pago.clienteId, value: JSON.stringify(pago) }],
    });
    console.log(`→ pago ${pago.pagoId.slice(0, 8)} monto=${pago.monto}${defectuoso ? ' ⚠️' : ''}`);
  }, 800);
}

process.on('SIGINT', async () => { await producer.disconnect(); process.exit(0); });
main().catch((err) => { console.error(err); process.exit(1); });
