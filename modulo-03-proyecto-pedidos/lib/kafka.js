// lib/kafka.js — instancia compartida del cliente y nombres de topics.
const { Kafka } = require('kafkajs');

const TOPICS = {
  PEDIDOS_CREADOS: 'pedidos.creados',
  PEDIDOS_CONFIRMADOS: 'pedidos.confirmados',
  PEDIDOS_RECHAZADOS: 'pedidos.rechazados',
};

function crearKafka(clientId) {
  return new Kafka({
    clientId,
    brokers: (process.env.KAFKA_BROKERS || 'localhost:9092').split(','),
  });
}

module.exports = { crearKafka, TOPICS };
