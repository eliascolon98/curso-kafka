# Módulo 07 — AWS MSK: de tu Docker local a producción

**Objetivo:** entender qué te da (y qué no) Amazon MSK, cómo se conecta una app
Node.js con IAM, y cómo dimensionar y estimar costos. Todo lo aprendido en los
módulos 1-6 aplica tal cual: MSK **es** Apache Kafka.

> Este módulo es teórico-práctico sobre AWS. Crear un cluster MSK real cuesta
> dinero (no hay free tier); puedes estudiarlo sin crearlo, o crear uno
> `kafka.t3.small` unas horas y destruirlo (~0.05 USD/h por broker).

---

## 1. Qué es MSK y qué te quita de encima

| Tú gestionas en local (módulo 05) | MSK lo gestiona |
|---|---|
| Instalar/parchear brokers | ✅ Automático |
| Reemplazar un broker muerto | ✅ Automático |
| Discos llenos | ✅ Auto-scaling de storage |
| Distribuir brokers en datacenters | ✅ Multi-AZ (RF=3 entre zonas) |
| Métricas/alertas | ✅ CloudWatch integrado |
| **Diseño de topics, particiones, keys** | ❌ Sigue siendo tu trabajo |
| **Lógica de consumers, retries, DLQ, idempotencia** | ❌ Sigue siendo tu trabajo |

Por eso este curso empezó en local: MSK no te exime de saber Kafka, solo de
operar los servidores.

## 2. Sabores de MSK

| | MSK Provisioned | MSK Serverless |
|---|---|---|
| Modelo | Eliges nº y tamaño de brokers | Pagas por throughput y storage |
| Costo base | Fijo (24/7), desde ~3 brokers t3.small | $0 en reposo + ~$0.75/h por cluster |
| Límites | Los de tus brokers | 200 MB/s in, particiones limitadas |
| Ideal para | Cargas sostenidas y altas | Empezar, cargas variables/bajas |
| Config de Kafka | Custom configs disponibles | Muy limitada |
| Auth | IAM, SASL/SCRAM, mTLS, (¡y plaintext no!) | Solo IAM |

También existe **MSK Connect** (Kafka Connect gestionado — lo del módulo 06
sin administrar workers) y **AWS Glue Schema Registry** (alternativa al de
Confluent, gratis, con soporte Avro/JSON/Protobuf).

## 3. Networking: la diferencia nº 1 con tu local

MSK vive **dentro de una VPC, sin IP pública por defecto**. Tus apps deben correr
en esa VPC (EC2, ECS, Lambda, EKS) o llegar por VPN/peering. El "localhost:9092"
de este curso se convierte en algo como:

```
b-1.micluster.abc123.c2.kafka.us-east-1.amazonaws.com:9098,
b-2.micluster.abc123.c2.kafka.us-east-1.amazonaws.com:9098,
b-3.micluster.abc123.c2.kafka.us-east-1.amazonaws.com:9098
```

(El puerto delata la auth: 9092 plaintext-solo-en-cluster-viejos, 9094 TLS,
9096 SASL/SCRAM, **9098 IAM** — el recomendado.)

Errores típicos de novato en MSK que ahora sabrás diagnosticar:
- *Timeout al conectar* → security group del cluster no permite el puerto desde
  el SG de tu app, o estás fuera de la VPC.
- *Conecta pero falla al producir* → te falta el permiso IAM `kafka-cluster:WriteData`
  sobre el topic.
- *`KafkaJSNumberOfRetriesExceeded` con advertised listeners* → ya lo viviste en
  el módulo 01: el broker anuncia un hostname que tu cliente no resuelve.

## 4. Conectar kafkajs a MSK con IAM

```bash
npm install kafkajs aws-msk-iam-sasl-signer-js
```

```js
const { Kafka } = require('kafkajs');
const { generateAuthToken } = require('aws-msk-iam-sasl-signer-js');

async function oauthBearerTokenProvider(region) {
  const authTokenResponse = await generateAuthToken({ region });
  return { value: authTokenResponse.token };
}

const kafka = new Kafka({
  clientId: 'mi-app',
  brokers: process.env.MSK_BROKERS.split(','), // los bootstrap :9098
  ssl: true,
  sasl: {
    mechanism: 'oauthbearer',
    oauthBearerProvider: () => oauthBearerTokenProvider('us-east-1'),
  },
});
// A partir de aquí, TODO tu código de los módulos 2-4 funciona idéntico.
```

La política IAM mínima para un producer de un topic:

```json
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Effect": "Allow",
      "Action": ["kafka-cluster:Connect"],
      "Resource": "arn:aws:kafka:us-east-1:CUENTA:cluster/mi-cluster/*"
    },
    {
      "Effect": "Allow",
      "Action": ["kafka-cluster:WriteData", "kafka-cluster:DescribeTopic"],
      "Resource": "arn:aws:kafka:us-east-1:CUENTA:topic/mi-cluster/*/pedidos.*"
    }
  ]
}
```

(Consumers necesitan además `ReadData`, `DescribeGroup`, `AlterGroup` sobre
`arn:...:group/...`.) Fíjate en el detalle elegante: permisos **por topic y por
grupo**, con wildcards — gobernanza que en local tendrías que montar con ACLs.

## 5. Crear un cluster (cuando decidas pagar unas horas)

Consola → MSK → Create cluster, o por CLI:

```bash
aws kafka create-cluster-v2 --cluster-name curso-kafka \
  --serverless '{
    "vpcConfigs": [{"subnetIds": ["subnet-a", "subnet-b"], "securityGroupIds": ["sg-x"]}],
    "clientAuthentication": {"sasl": {"iam": {"enabled": true}}}
  }'

aws kafka get-bootstrap-brokers --cluster-arn <arn>   # tus bootstrap servers
```

Checklist al crear uno provisioned (aplica lo aprendido):
- 3 brokers mínimo, repartidos en 3 AZ (= tu módulo 05, pero entre datacenters).
- `default.replication.factor=3`, `min.insync.replicas=2` (¿te suena?).
- `auto.create.topics.enable=false` (¿te suena también?).
- Activa "Enhanced partition-level monitoring" para ver lag en CloudWatch.

## 6. Costos: órdenes de magnitud (us-east-1, aproximados)

- **Provisioned**: 3 × `kafka.m7g.large` ≈ $0.20/h c/u ≈ **$450/mes** + storage
  ($0.10/GB-mes) + transferencia entre AZs de la replicación (a menudo lo más caro
  y lo más olvidado).
- **Serverless**: $0.75/h por cluster (~$550/mes) **pero** incluye mucho, y si tu
  tráfico es bajo el total suele ser menor; cero operación.
- Barato para experimentar: 3 × `kafka.t3.small` ≈ $0.14/h total.

Regla: empieza serverless; pásate a provisioned cuando el throughput sostenido
haga las cuentas a su favor o necesites configs custom.

## 7. Proyecto final del curso (capstone)

Lleva el proyecto del módulo 03 "a producción" simulada:

1. **Local primero**: parametriza todo por env vars (`KAFKA_BROKERS`, auth
   opcional IAM), agrega el patrón retry+DLQ del módulo 04 al worker de
   inventario, y esquemas Avro del módulo 06 a `pedidos.creados`.
2. **Infra como código**: escribe el Terraform/CloudFormation de un MSK
   serverless + los roles IAM por servicio (api = write, workers = read+write).
   Aunque no lo apliques, escribirlo te obliga a decidir todo lo importante.
3. **Si decides gastar ~$2**: crea el cluster serverless, corre la API y los
   workers desde una EC2 pequeña en la misma VPC, dispara `simular-pedidos.js`
   y mira las métricas en CloudWatch (`SumOffsetLag`, `BytesInPerSec`). Destruye
   todo al terminar.

## Checklist de salida (= eres "experto operativo")

- [ ] Sé qué decide MSK por mí y qué sigue siendo mi responsabilidad.
- [ ] Puedo elegir entre serverless y provisioned con argumentos de costo/carga.
- [ ] Sé conectar kafkajs a MSK con IAM y escribir la política mínima.
- [ ] Puedo diagnosticar los 3 errores típicos de conectividad con MSK.
- [ ] Tengo un proyecto event-driven completo con retries, DLQ, esquemas y
      replicación que puedo mostrar y defender en una entrevista.

## Para seguir profundizando

- Libro: *Kafka: The Definitive Guide* (2ª ed., gratis en PDF vía Confluent).
- [Documentación de MSK](https://docs.aws.amazon.com/msk/) y
  [MSK Labs](https://catalog.workshops.aws/msk-labs).
- Temas que quedaron como siguiente nivel: Kafka Streams/Flink, MirrorMaker 2
  (replicación entre clusters/regiones), tiered storage, quotas por cliente.
