# Módulo 05 — Cluster de 3 brokers: replicación y tolerancia a fallos

**Objetivo:** entender cómo Kafka sobrevive a la muerte de un servidor, y romper
el cluster a propósito para verlo en acción. Esto es exactamente lo que MSK te
gestiona en AWS — entenderlo te hará tomar buenas decisiones allí.

```bash
docker compose up -d
docker compose ps   # espera a que los 3 brokers estén arriba
```

kafka-ui: http://localhost:8080 → pestaña **Brokers**: deberías ver 3.

---

## 1. Conceptos de replicación

- **Replication factor (RF)**: cuántas copias tiene cada partición. RF=3 es el
  estándar de producción (y el default en MSK).
- **Leader**: por cada partición, UN broker atiende lecturas y escrituras.
  Los demás son **followers** que replican.
- **ISR (In-Sync Replicas)**: el subconjunto de réplicas al día con el leader.
- **`min.insync.replicas=2`** + producer `acks=all`: una escritura solo se
  confirma si al menos 2 réplicas la tienen. Con RF=3 esto tolera la caída de
  **1 broker sin perder datos ni disponibilidad**. Es LA combinación de
  durabilidad estándar.

### La matemática de la tolerancia

| RF | min.insync | Brokers que pueden caer sin perder escrituras |
|---|---|---|
| 1 | 1 | 0 (cualquier caída pierde datos) |
| 3 | 1 | 2, pero con riesgo de perder datos no replicados |
| 3 | 2 | 1 (la config recomendada) |

## 2. Crear un topic replicado y examinarlo

```bash
docker exec -it kafka1 bash -c "
/opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 \
  --create --topic critico --partitions 3 --replication-factor 3 \
  --config min.insync.replicas=2
/opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 \
  --describe --topic critico"
```

Lee la salida con calma. Cada partición tiene un `Leader` distinto (Kafka los
balancea), `Replicas: 1,2,3` (o permutaciones) e `Isr` con los 3.

## 3. 💥 Matar un broker y observar el failover

Terminal A — deja un consumer corriendo:

```bash
docker exec -it kafka1 /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 --topic critico --from-beginning
```

Terminal B — produce algunos mensajes:

```bash
docker exec -it kafka1 /opt/kafka/bin/kafka-console-producer.sh \
  --bootstrap-server localhost:9092 --topic critico --request-required-acks all
```

Terminal C — **mata un broker**:

```bash
docker stop kafka2
```

Ahora:
1. Vuelve a producir en la terminal B → **sigue funcionando**.
2. Describe el topic de nuevo: las particiones cuyo leader era el broker 2
   tienen **nuevo leader**, y el `Isr` ya no incluye al 2.
3. Resucítalo: `docker start kafka2`. En ~30s observa cómo reaparece en las ISR
   (se pone al día replicando lo que se perdió).

### Ahora rompe la disponibilidad de verdad

```bash
docker stop kafka2 kafka3
```

Produce de nuevo con `acks all`: recibirás errores `NOT_ENOUGH_REPLICAS` —
quedan menos réplicas in-sync que `min.insync.replicas=2`. **Kafka prefiere
rechazar escrituras antes que aceptar datos que podría perder.** Esto es
durabilidad > disponibilidad, y es configurable. Revive los brokers.

## 4. Conectar clientes a un cluster

En kafkajs, lista **varios brokers** en bootstrap (no hace falta poner todos,
pero sí 2-3 para tolerar que uno esté caído al arrancar):

```js
new Kafka({ brokers: ['localhost:9092', 'localhost:9094', 'localhost:9096'] })
```

El cliente descubre el resto del cluster automáticamente tras conectar al primero
que responda. En MSK te darán exactamente esto: una lista de "bootstrap servers".

## 5. Métricas que se vigilan en producción

- **Consumer lag** (la reina) — ¿los consumers van al día?
- **Under-replicated partitions** — réplicas fuera de ISR ⇒ riesgo de pérdida.
- **Offline partitions** — particiones sin leader ⇒ indisponibilidad parcial.
- **Disco** — Kafka es un log en disco; quedarse sin espacio lo tumba.
- Throughput de bytes in/out por broker.

En kafka-ui puedes ver lag y estado de réplicas. En producción real:
Prometheus + JMX exporter + Grafana (en MSK: CloudWatch, ya integrado).

## Ejercicios

1. Crea un topic con RF=3 y `min.insync.replicas=3`. ¿Qué pasa al detener UN
   broker y producir con `acks=all`? ¿Por qué nadie usa esta config?
2. Apunta el proyecto del módulo 03 a este cluster (variable `KAFKA_BROKERS`,
   y cambia `replicationFactor: 3` en setup.js). Mata `kafka3` en mitad de una
   simulación: el sistema debe seguir confirmando pedidos.
3. Con `kafka-reassign-partitions.sh` (investiga su uso), mueve una partición
   de broker. Es lo que hace MSK al re-balancear storage.
4. Detén kafka1 y verifica que kafka-ui sigue mostrando el cluster (gracias a que
   tiene los 3 en bootstrap).

## Checklist de salida

- [ ] Puedo explicar leader, follower e ISR con un dibujo.
- [ ] Sé qué combinación de RF/min.insync/acks usar para no perder datos.
- [ ] Vi un failover de leader en vivo y sé cuánto "duele" (casi nada).
- [ ] Sé qué métricas vigilar y por qué el lag es la primera.

## Limpieza

```bash
docker compose down -v
```

➡️ Siguiente: [Módulo 06 — Ecosistema: Schema Registry, Avro y Connect](../modulo-06-ecosistema/README.md)
