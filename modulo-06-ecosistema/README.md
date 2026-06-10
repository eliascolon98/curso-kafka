# Módulo 06 — Ecosistema: Schema Registry, Avro y Kafka Connect

**Objetivo:** conocer las dos piezas que convierten a Kafka en una plataforma de
datos: contratos de datos versionados (Schema Registry + Avro) e integración con
sistemas externos sin escribir código (Kafka Connect + CDC con Debezium).

```bash
docker compose up -d   # kafka + schema-registry + connect + postgres + kafka-ui
npm install
```

Servicios: Kafka `:9092`, Schema Registry `:8081`, Kafka Connect `:8083`,
Postgres `:5433`, kafka-ui `:8080` (ya configurado para ver esquemas y conectores).

---

## Parte A — Schema Registry y Avro

### El problema que resuelve

Con JSON plano, el "contrato" entre producer y consumer es implícito. El día que
el equipo del producer renombra `total` a `montoTotal`, todos los consumers
rompen en producción y nadie se enteró en el deploy. El Schema Registry hace el
contrato **explícito y versionado**, y **rechaza** cambios incompatibles.

### Pruébalo

```bash
npm run avro:producer    # registra el esquema y produce 3 clientes
npm run avro:consumer    # decodifica vía registry
```

Explora http://localhost:8081/subjects y kafka-ui → Schema Registry. Lee los dos
scripts: el detalle clave es que cada mensaje lleva embebido el **id del esquema**
con que fue escrito; el consumer lo resuelve automáticamente.

### Evolución de esquemas (el ejercicio importante)

Los modos de compatibilidad (por subject):

| Modo | Permite | Caso |
|---|---|---|
| `BACKWARD` (default) | Borrar campos; agregar campos **con default** | Actualizas consumers primero |
| `FORWARD` | Agregar campos; borrar campos con default | Actualizas producers primero |
| `FULL` | Solo cambios compatibles en ambos sentidos | El más seguro |

Pruébalo: en `avro-producer.js` agrega un campo **sin** default
(`{ name: 'telefono', type: 'string' }`) y ejecuta de nuevo. El registry lo
**rechaza** (HTTP 409, incompatible: un consumer con el esquema viejo no sabría
leerlo... espera, al revés: uno con el nuevo no podría leer datos viejos sin ese
campo). Agrégale `default: ''` y verás que pasa. Acabas de vivir la gobernanza
de datos en acción.

---

## Parte B — Kafka Connect: CDC de Postgres con Debezium

**Kafka Connect** ejecuta "conectores" configurables por JSON: sources (DB → Kafka)
y sinks (Kafka → DB/S3/Elastic...). **Debezium** es el conector source de CDC
(Change Data Capture): convierte cada INSERT/UPDATE/DELETE de la base en un
evento Kafka, leyendo el WAL — sin tocar la aplicación.

### 1. Crea una tabla con datos

```bash
docker exec -it postgres psql -U demo -d tienda -c "
CREATE TABLE productos (id SERIAL PRIMARY KEY, nombre TEXT, precio NUMERIC);
INSERT INTO productos (nombre, precio) VALUES ('teclado', 35), ('mouse', 15);"
```

### 2. Registra el conector Debezium (API REST de Connect)

```bash
curl -s -X POST http://localhost:8083/connectors \
  -H 'Content-Type: application/json' \
  -d '{
    "name": "tienda-source",
    "config": {
      "connector.class": "io.debezium.connector.postgresql.PostgresConnector",
      "database.hostname": "postgres",
      "database.port": "5432",
      "database.user": "demo",
      "database.password": "demo",
      "database.dbname": "tienda",
      "topic.prefix": "tienda",
      "plugin.name": "pgoutput"
    }
  }'

# verifica:
curl -s http://localhost:8083/connectors/tienda-source/status
```

### 3. Observa la magia

Consume el topic que Debezium creó (`tienda.public.productos`):

```bash
docker exec -it kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 \
  --topic tienda.public.productos --from-beginning
```

Verás los 2 INSERT iniciales (snapshot). Ahora, **sin tocar el consumer**:

```bash
docker exec -it postgres psql -U demo -d tienda -c "
UPDATE productos SET precio = 40 WHERE nombre = 'teclado';
INSERT INTO productos (nombre, precio) VALUES ('monitor', 199);
DELETE FROM productos WHERE nombre = 'mouse';"
```

Cada cambio aparece como evento con `op` (`c`reate/`u`pdate/`d`elete), el estado
`before` y `after`. Esto es el patrón **outbox/CDC** con el que los sistemas
legados se integran a arquitecturas de eventos sin reescribirse.

---

## Parte C — Kafka Streams y ksqlDB (panorama)

Para *procesar* streams (joins, agregaciones por ventana de tiempo, vistas
materializadas) existen:
- **Kafka Streams**: librería Java oficial. En Node, el equivalente práctico es
  consumir/producir como hiciste en el módulo 03-04, o usar Flink.
- **ksqlDB**: SQL sobre streams (`SELECT usuario, COUNT(*) FROM eventos WINDOW
  TUMBLING (SIZE 1 MINUTE) GROUP BY usuario;`).

No los profundizamos aquí, pero ya tienes la base conceptual: una "tabla" es un
stream compactado por key (¿recuerdas log compaction?), y un "stream" es la
secuencia de cambios de una tabla. Esa dualidad stream–tabla es el corazón de
Kafka Streams.

## Ejercicios

1. Versión 2 del esquema `Cliente`: agrega `telefono` (con default) y produce.
   Verifica en el registry que el subject tiene 2 versiones y que el consumer
   viejo sigue funcionando sin redeploy.
2. Cambia el modo de compatibilidad del subject a `FULL`
   (`curl -X PUT http://localhost:8081/config/clientes-value -H 'Content-Type: application/vnd.schemaregistry.v1+json' -d '{"compatibility":"FULL"}'`)
   y prueba qué cambios siguen pasando.
3. Escribe un consumer kafkajs para `tienda.public.productos` que mantenga en
   memoria el catálogo actual de productos (aplicando creates/updates/deletes).
   Acabas de construir una **vista materializada por CDC**.
4. Pausa el conector (`PUT /connectors/tienda-source/pause`), haz cambios en la
   tabla, reanúdalo y verifica que no se perdió nada (Connect guarda su offset
   en el WAL).

## Checklist de salida

- [ ] Sé explicar qué problema resuelve el Schema Registry y qué es BACKWARD.
- [ ] Vi al registry rechazar un cambio incompatible.
- [ ] Entiendo qué es CDC y por qué Debezium no necesita tocar la aplicación.
- [ ] Sé operar conectores por la API REST de Connect.

## Limpieza

```bash
docker compose down -v
```

➡️ Siguiente: [Módulo 07 — AWS MSK](../modulo-07-aws-msk/README.md)
