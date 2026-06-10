# Curso Kafka: de 0 a Experto (local con Docker)

Curso práctico de Apache Kafka pensado para correr **100% en tu máquina con Docker**,
con un módulo final dedicado a **AWS MSK** (el servicio gestionado de Kafka en AWS).

> Nota importante: "AWS Kafka" es **Amazon MSK** (Managed Streaming for Apache Kafka).
> MSK ejecuta Apache Kafka estándar, así que todo lo que aprendas localmente aplica
> directamente a MSK. El módulo 7 cubre las diferencias (autenticación IAM, networking, costos).

## Requisitos

- Docker Desktop (ya lo tienes ✓)
- Node.js 18+ (los ejemplos usan `kafkajs`)
- Un editor de texto

## 🎓 Campus interactivo (recomendado)

El curso incluye una interfaz web con **simuladores interactivos** (particiones,
rebalanceos, failover de brokers, retry/DLQ, evolución de esquemas...), un
**laboratorio en vivo** conectado a tu Kafka real de Docker, y un **test por
módulo** (80% para aprobar, reintentos ilimitados, progreso guardado):

```bash
cd campus
npm install
npm start          # → http://localhost:3500
```

Para los laboratorios en vivo, levanta además el Kafka de cualquier módulo
(`cd modulo-01-fundamentos && docker compose up -d`). El indicador de conexión
está abajo a la izquierda del campus.

Flujo recomendado por módulo: **README de la carpeta → labs del campus → test del campus**.

## Roadmap del curso

| Módulo | Tema | Nivel | Tiempo estimado |
|---|---|---|---|
| [01](modulo-01-fundamentos/README.md) | Fundamentos + Kafka con Docker + CLI | Básico | 3-4 h |
| [02](modulo-02-nodejs/README.md) | Producers y Consumers con Node.js | Básico | 3-4 h |
| [03](modulo-03-proyecto-pedidos/README.md) | **Proyecto funcional**: sistema de pedidos event-driven | Intermedio | 4-6 h |
| [04](modulo-04-avanzado/README.md) | Particiones, consumer groups, retries, DLQ, transacciones | Intermedio-Avanzado | 6-8 h |
| [05](modulo-05-cluster/README.md) | Cluster de 3 brokers, replicación y tolerancia a fallos | Avanzado | 4-6 h |
| [06](modulo-06-ecosistema/README.md) | Ecosistema: Schema Registry, Avro, Kafka Connect | Avanzado | 6-8 h |
| [07](modulo-07-aws-msk/README.md) | AWS MSK: migrar de local a producción | Experto | 4-6 h |

## Cómo estudiar este curso

1. Haz los módulos **en orden** — cada uno asume el anterior.
2. Cada módulo tiene una sección **Ejercicios**: no los saltes, ahí está el aprendizaje real.
3. Antes de pasar de módulo, responde el **checklist de salida** del final de cada README.
4. Apaga los contenedores de un módulo antes de levantar el siguiente
   (`docker compose down -v`) para evitar conflictos de puertos.

## Conceptos que dominarás al terminar

- Brokers, topics, particiones, offsets, replicación, ISR
- Consumer groups, rebalancing, estrategias de commit
- Garantías de entrega: at-most-once, at-least-once, exactly-once
- Idempotencia, transacciones, log compaction
- Manejo de errores: retries, backoff, Dead Letter Queues
- Schema Registry y evolución de esquemas con Avro
- Kafka Connect para integrar bases de datos
- Operación de un cluster: replicación, failover, monitoreo
- AWS MSK: provisioned vs serverless, IAM auth, dimensionamiento y costos
