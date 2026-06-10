// server.js — backend del campus: sirve la interfaz y expone una API que
// habla con tu Kafka local (el de docker compose de cualquier módulo).
// Arranca con: npm start  →  http://localhost:3500
const express = require('express');
const crypto = require('crypto');
const path = require('path');
const { Kafka, logLevel } = require('kafkajs');

const PORT = process.env.PORT || 3500;
const BROKERS = (process.env.KAFKA_BROKERS || 'localhost:9092').split(',');

const app = express();
app.use(express.json());
app.use(express.static(path.join(__dirname, 'public')));

const kafka = new Kafka({
  clientId: 'kafka-campus',
  brokers: BROKERS,
  logLevel: logLevel.NOTHING,
  retry: { retries: 2, initialRetryTime: 200 },
  connectionTimeout: 2000,
});

let producer = null;
async function getProducer() {
  if (!producer) {
    producer = kafka.producer();
    await producer.connect();
  }
  return producer;
}

// Estado del cluster: ¿hay un Kafka corriendo? ¿cuántos brokers?
app.get('/api/status', async (_req, res) => {
  const admin = kafka.admin();
  try {
    await admin.connect();
    const { brokers, controller } = await admin.describeCluster();
    res.json({
      online: true,
      brokers: brokers.map((b) => ({ id: b.nodeId, host: `${b.host}:${b.port}`, controller: b.nodeId === controller })),
    });
  } catch (err) {
    res.json({ online: false, error: err.message, brokers: [] });
  } finally {
    admin.disconnect().catch(() => {});
  }
});

// Topics con su número de particiones
app.get('/api/topics', async (_req, res) => {
  const admin = kafka.admin();
  try {
    await admin.connect();
    const nombres = (await admin.listTopics()).filter((t) => !t.startsWith('__'));
    if (nombres.length === 0) return res.json({ topics: [] });
    const meta = await admin.fetchTopicMetadata({ topics: nombres });
    res.json({
      topics: meta.topics.map((t) => ({ name: t.name, partitions: t.partitions.length })),
    });
  } catch (err) {
    res.status(503).json({ error: err.message });
  } finally {
    admin.disconnect().catch(() => {});
  }
});

app.post('/api/topics', async (req, res) => {
  const { name, partitions } = req.body;
  if (!name || !/^[a-zA-Z0-9._-]+$/.test(name)) {
    return res.status(400).json({ error: 'Nombre de topic inválido' });
  }
  const admin = kafka.admin();
  try {
    await admin.connect();
    const created = await admin.createTopics({
      topics: [{ topic: name, numPartitions: Number(partitions) || 3, replicationFactor: 1 }],
    });
    res.json({ created, name });
  } catch (err) {
    res.status(503).json({ error: err.message });
  } finally {
    admin.disconnect().catch(() => {});
  }
});

// Producir un mensaje desde la interfaz
app.post('/api/produce', async (req, res) => {
  const { topic, key, value } = req.body;
  if (!topic || value === undefined) return res.status(400).json({ error: 'topic y value son requeridos' });
  try {
    const p = await getProducer();
    const result = await p.send({
      topic,
      messages: [{ key: key || null, value: String(value) }],
    });
    res.json({ partition: result[0].partition, offset: result[0].baseOffset });
  } catch (err) {
    res.status(503).json({ error: err.message });
  }
});

// Consumir en vivo vía Server-Sent Events. Cada conexión usa un grupo efímero.
app.get('/api/consume/:topic', async (req, res) => {
  const { topic } = req.params;
  res.set({ 'Content-Type': 'text/event-stream', 'Cache-Control': 'no-cache', Connection: 'keep-alive' });
  res.flushHeaders();

  const consumer = kafka.consumer({ groupId: `campus-live-${crypto.randomUUID()}` });
  let cerrado = false;

  const cerrar = async () => {
    if (cerrado) return;
    cerrado = true;
    await consumer.disconnect().catch(() => {});
    res.end();
  };
  req.on('close', cerrar);

  try {
    await consumer.connect();
    await consumer.subscribe({ topic, fromBeginning: true });
    await consumer.run({
      eachMessage: async ({ partition, message }) => {
        if (cerrado) return;
        res.write(`data: ${JSON.stringify({
          partition,
          offset: message.offset,
          key: message.key ? message.key.toString() : null,
          value: message.value ? message.value.toString().slice(0, 500) : null,
          ts: Number(message.timestamp),
        })}\n\n`);
      },
    });
  } catch (err) {
    res.write(`event: error\ndata: ${JSON.stringify({ error: err.message })}\n\n`);
    cerrar();
  }
});

// Lag de un consumer group sobre un topic — la métrica reina del curso
app.get('/api/lag', async (req, res) => {
  const { group, topic } = req.query;
  if (!group || !topic) return res.status(400).json({ error: 'group y topic son requeridos' });
  const admin = kafka.admin();
  try {
    await admin.connect();
    const fin = await admin.fetchTopicOffsets(topic);
    const confirmados = await admin.fetchOffsets({ groupId: group, topics: [topic] });
    const porParticion = fin.map((p) => {
      const c = confirmados[0]?.partitions.find((x) => x.partition === p.partition);
      const committed = c && Number(c.offset) >= 0 ? Number(c.offset) : 0;
      return { partition: p.partition, logEnd: Number(p.offset), committed, lag: Number(p.offset) - committed };
    });
    res.json({ group, topic, partitions: porParticion, totalLag: porParticion.reduce((s, p) => s + p.lag, 0) });
  } catch (err) {
    res.status(503).json({ error: err.message });
  } finally {
    admin.disconnect().catch(() => {});
  }
});

app.get('/api/groups', async (_req, res) => {
  const admin = kafka.admin();
  try {
    await admin.connect();
    const { groups } = await admin.listGroups();
    res.json({ groups: groups.map((g) => g.groupId).filter((g) => !g.startsWith('campus-live-')) });
  } catch (err) {
    res.status(503).json({ error: err.message });
  } finally {
    admin.disconnect().catch(() => {});
  }
});

app.listen(PORT, () => {
  console.log(`🎓 Kafka Campus en http://localhost:${PORT}`);
  console.log(`   Brokers configurados: ${BROKERS.join(', ')}`);
  console.log('   (levanta el Kafka de cualquier módulo para usar el laboratorio en vivo)');
});
