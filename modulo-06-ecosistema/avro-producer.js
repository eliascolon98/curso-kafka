// avro-producer.js — registra un esquema Avro en Schema Registry y produce
// mensajes serializados en binario Avro (no JSON plano).
//
// Por qué importa: con JSON "a pelo", un producer puede cambiar un campo y
// romper silenciosamente a todos los consumers. El Schema Registry valida la
// COMPATIBILIDAD de cada nueva versión del esquema antes de aceptarla.
const { Kafka } = require('kafkajs');
const { SchemaRegistry, SchemaType } = require('@kafkajs/confluent-schema-registry');

const kafka = new Kafka({ clientId: 'avro-producer', brokers: ['localhost:9092'] });
const registry = new SchemaRegistry({ host: 'http://localhost:8081' });
const producer = kafka.producer();

const esquemaCliente = {
  type: 'record',
  name: 'Cliente',
  namespace: 'curso.kafka',
  fields: [
    { name: 'clienteId', type: 'string' },
    { name: 'nombre', type: 'string' },
    { name: 'nivel', type: { type: 'enum', name: 'Nivel', symbols: ['BRONCE', 'PLATA', 'ORO'] } },
    // Campo con default => se puede AGREGAR sin romper consumers viejos
    // (compatibilidad BACKWARD, el modo por defecto del registry)
    { name: 'email', type: ['null', 'string'], default: null },
  ],
};

async function main() {
  // Registra (o reutiliza) el esquema bajo el subject `clientes-value`
  const { id: schemaId } = await registry.register(
    { type: SchemaType.AVRO, schema: JSON.stringify(esquemaCliente) },
    { subject: 'clientes-value' }
  );
  console.log(`Esquema registrado con id ${schemaId}`);

  await producer.connect();

  const clientes = [
    { clienteId: 'c-1', nombre: 'Ana', nivel: 'ORO', email: 'ana@mail.com' },
    { clienteId: 'c-2', nombre: 'Bruno', nivel: 'BRONCE', email: null },
    { clienteId: 'c-3', nombre: 'Carla', nivel: 'PLATA', email: 'carla@mail.com' },
  ];

  for (const cliente of clientes) {
    await producer.send({
      topic: 'clientes',
      messages: [{
        key: cliente.clienteId,
        // encode antepone un header mágico con el schemaId: el consumer
        // sabe exactamente con qué versión decodificar.
        value: await registry.encode(schemaId, cliente),
      }],
    });
    console.log(`→ ${cliente.nombre} producido en Avro`);
  }

  await producer.disconnect();
}

main().catch((err) => { console.error(err); process.exit(1); });
