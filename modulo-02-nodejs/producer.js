// producer.js — publica un evento por segundo en `eventos.usuarios`.
// Ejecuta con: npm run producer
const { Kafka, CompressionTypes } = require('kafkajs');

const kafka = new Kafka({
  clientId: 'modulo-02-producer',
  brokers: ['localhost:9092'],
});

const producer = kafka.producer({
  // Idempotencia: si hay un reintento interno, el broker deduplica.
  // Actívala siempre — evita duplicados "gratis" (implica acks=-1/all).
  idempotent: true,
});

const ACCIONES = ['login', 'logout', 'compra', 'click'];
const USUARIOS = ['ana', 'bruno', 'carla', 'david', 'elena'];

const azar = (arr) => arr[Math.floor(Math.random() * arr.length)];

async function main() {
  await producer.connect();
  console.log('Producer conectado. Ctrl+C para salir.');

  setInterval(async () => {
    const usuario = azar(USUARIOS);
    const evento = {
      usuario,
      accion: azar(ACCIONES),
      timestamp: new Date().toISOString(),
    };

    const result = await producer.send({
      topic: 'eventos.usuarios',
      compression: CompressionTypes.GZIP,
      messages: [
        {
          // misma key => misma partición => orden garantizado por usuario
          key: usuario,
          value: JSON.stringify(evento),
          headers: { origen: 'modulo-02' },
        },
      ],
    });

    const { partition, baseOffset } = result[0];
    console.log(`→ ${usuario}/${evento.accion}  (partición ${partition}, offset ${baseOffset})`);
  }, 1000);
}

process.on('SIGINT', async () => {
  await producer.disconnect();
  process.exit(0);
});

main().catch((err) => {
  console.error(err);
  process.exit(1);
});
