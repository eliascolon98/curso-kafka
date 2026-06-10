// dlq-monitor.js — observa la Dead Letter Queue. En producción esto sería
// una alerta (PagerDuty/Slack) + un dashboard para re-inyectar mensajes
// corregidos al topic original.
const { Kafka } = require('kafkajs');

const kafka = new Kafka({ clientId: 'dlq-monitor', brokers: ['localhost:9092'] });
const consumer = kafka.consumer({ groupId: 'dlq-monitor' });

async function main() {
  await consumer.connect();
  await consumer.subscribe({ topic: 'pagos.dlq', fromBeginning: true });

  console.log('👀 Monitoreando la DLQ...');

  await consumer.run({
    eachMessage: async ({ message }) => {
      const pago = JSON.parse(message.value.toString());
      console.log('🚨 EN DLQ:', {
        pagoId: pago.pagoId,
        monto: pago.monto,
        intentos: message.headers['retry-count']?.toString(),
        ultimoError: message.headers['last-error-at']?.toString(),
      });
    },
  });
}

process.on('SIGINT', async () => { await consumer.disconnect(); process.exit(0); });
main().catch((err) => { console.error(err); process.exit(1); });
