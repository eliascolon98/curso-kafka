// transacciones.js — exactly-once: el patrón "consume-transforma-produce" atómico.
//
// Escenario: leemos `movimientos` y producimos el saldo acumulado en `saldos`.
// Sin transacciones, un crash entre "producir el saldo" y "confirmar el offset"
// produciría saldos duplicados. Con una transacción, AMBAS cosas (el mensaje
// producido + el commit del offset) se confirman atómicamente, o ninguna.
const { Kafka } = require('kafkajs');

const kafka = new Kafka({ clientId: 'saldos-eos', brokers: ['localhost:9092'] });

const consumer = kafka.consumer({ groupId: 'calculador-saldos' });
const producer = kafka.producer({
  // Identidad transaccional estable: si el proceso renace, "cerca" (fence)
  // a cualquier instancia zombie anterior con el mismo id.
  transactionalId: 'calculador-saldos-tx-1',
  maxInFlightRequests: 1,
  idempotent: true,
});

const saldos = {}; // clienteId -> saldo acumulado

async function main() {
  await producer.connect();
  await consumer.connect();
  await consumer.subscribe({ topic: 'movimientos', fromBeginning: true });

  console.log('Procesador exactly-once listo.');
  console.log('Produce movimientos con la CLI, p. ej.:');
  console.log('  kafka-console-producer.sh --topic movimientos --bootstrap-server localhost:9092 \\');
  console.log('    --property parse.key=true --property key.separator=:');
  console.log('  > cliente-1:{"monto": 100}');

  await consumer.run({
    autoCommit: false, // los offsets se confirman DENTRO de la transacción
    eachMessage: async ({ topic, partition, message }) => {
      const clienteId = message.key.toString();
      const { monto } = JSON.parse(message.value.toString());

      const txn = await producer.transaction();
      try {
        saldos[clienteId] = (saldos[clienteId] || 0) + monto;

        await txn.send({
          topic: 'saldos',
          messages: [{ key: clienteId, value: JSON.stringify({ saldo: saldos[clienteId] }) }],
        });

        // El commit del offset forma parte de la transacción:
        await txn.sendOffsets({
          consumerGroupId: 'calculador-saldos',
          topics: [{ topic, partitions: [{ partition, offset: (Number(message.offset) + 1).toString() }] }],
        });

        await txn.commit();
        console.log(`💼 ${clienteId}: saldo = ${saldos[clienteId]} (tx confirmada)`);
      } catch (err) {
        await txn.abort();
        console.error(`tx abortada para ${clienteId}:`, err.message);
        throw err;
      }
    },
  });
}

// Para que el exactly-once sea de verdad de punta a punta, los consumers de
// `saldos` deben leer con isolation level read_committed (en kafkajs:
// kafka.consumer({ groupId, readUncommitted: false }) — es el default).

process.on('SIGINT', async () => {
  await consumer.disconnect();
  await producer.disconnect();
  process.exit(0);
});

main().catch((err) => { console.error(err); process.exit(1); });
