# Módulo 01 — Fundamentos de Kafka + Docker + CLI

**Objetivo:** entender qué es Kafka, levantar un broker local con Docker y manejar
los comandos básicos de CLI (crear topics, producir y consumir mensajes).

---

## 1. ¿Qué es Kafka? (teoría mínima necesaria)

Kafka es una **plataforma de streaming de eventos distribuida**. Piénsalo como un
*log de eventos* gigante, duradero y ordenado, al que muchas aplicaciones escriben
y del que muchas aplicaciones leen, cada una a su propio ritmo.

### Diferencia clave vs una cola tradicional (RabbitMQ, SQS)

| Cola tradicional | Kafka |
|---|---|
| El mensaje se **borra** al consumirse | El mensaje se **retiene** (por defecto 7 días) |
| Un consumidor "se lleva" el mensaje | Muchos grupos consumen el mismo mensaje |
| Sin orden garantizado en general | Orden garantizado **dentro de cada partición** |
| Re-procesar requiere reenviar | Re-procesar = rebobinar el offset |

### Vocabulario esencial

- **Broker**: un servidor de Kafka. Un cluster tiene varios brokers.
- **Topic**: un canal con nombre donde se publican eventos (ej: `pedidos.creados`).
- **Partición**: cada topic se divide en N particiones. Es la unidad de paralelismo
  y de orden. Los mensajes con la misma **key** caen siempre en la misma partición.
- **Offset**: posición secuencial de un mensaje dentro de una partición (0, 1, 2...).
- **Producer**: aplicación que escribe en un topic.
- **Consumer**: aplicación que lee de un topic.
- **Consumer group**: conjunto de consumers que se reparten las particiones de un
  topic. Kafka garantiza que cada partición la lee **un solo consumer del grupo**.
- **Replicación**: cada partición se copia en varios brokers para tolerar fallos
  (lo veremos en el módulo 05).
- **KRaft**: el modo moderno de Kafka que ya no necesita Zookeeper (lo usamos aquí).

### Anatomía de un mensaje

```
{ key: "cliente-42", value: '{"pedidoId": 7, "total": 99.5}', headers: {...}, timestamp: ... }
```

La **key** decide la partición: `hash(key) % numParticiones`. Sin key, el producer
reparte en round-robin/sticky entre particiones.

---

## 2. Levantar Kafka con Docker

Desde esta carpeta:

```bash
docker compose up -d
docker compose ps        # espera a que kafka esté "healthy"
```

Esto levanta:
- **kafka** en `localhost:9092` (un solo broker, modo KRaft)
- **kafka-ui** en http://localhost:8080 — interfaz web para ver topics, mensajes,
  consumer groups. Ábrela ya y tenla siempre a mano durante el curso.

---

## 3. Tu primera sesión con la CLI

Los scripts de CLI vienen dentro del contenedor. Para no escribir rutas largas:

```bash
# Abre una shell dentro del broker
docker exec -it kafka bash
cd /opt/kafka/bin
```

### 3.1 Crear un topic

```bash
./kafka-topics.sh --bootstrap-server localhost:9092 \
  --create --topic saludos --partitions 3 --replication-factor 1
```

### 3.2 Listar y describir topics

```bash
./kafka-topics.sh --bootstrap-server localhost:9092 --list
./kafka-topics.sh --bootstrap-server localhost:9092 --describe --topic saludos
```

Fíjate en la salida del `--describe`: verás las 3 particiones, su `Leader`,
`Replicas` e `Isr`. Con un solo broker todo apunta al broker 1.

### 3.3 Producir mensajes (consola)

```bash
./kafka-console-producer.sh --bootstrap-server localhost:9092 --topic saludos
> hola
> mundo
> kafka es un log
# Ctrl+C para salir
```

### 3.4 Consumir mensajes

En **otra terminal** (`docker exec -it kafka bash` de nuevo):

```bash
./kafka-console-consumer.sh --bootstrap-server localhost:9092 \
  --topic saludos --from-beginning
```

`--from-beginning` lee desde el offset 0. Sin esa flag, solo verías mensajes nuevos.
Deja este consumer abierto y produce más mensajes en la otra terminal: los verás
llegar en tiempo real.

### 3.5 Producir con key

```bash
./kafka-console-producer.sh --bootstrap-server localhost:9092 --topic saludos \
  --property parse.key=true --property key.separator=:
> cliente-1:pedido A
> cliente-2:pedido B
> cliente-1:pedido C
```

Y consume mostrando key y partición:

```bash
./kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic saludos \
  --from-beginning \
  --property print.key=true --property print.partition=true
```

Observa: **todos los mensajes de `cliente-1` caen en la misma partición** y por
tanto se leen en orden entre sí.

### 3.6 Consumer groups desde la CLI

Abre dos terminales y en ambas ejecuta el mismo comando:

```bash
./kafka-console-consumer.sh --bootstrap-server localhost:9092 \
  --topic saludos --group mi-grupo
```

Produce varios mensajes **sin key**. Verás que se reparten entre las dos terminales
(cada consumer del grupo atiende particiones distintas). Cierra una terminal y
produce de nuevo: el consumer restante absorbe todas las particiones (**rebalance**).

Inspecciona el grupo:

```bash
./kafka-consumer-groups.sh --bootstrap-server localhost:9092 \
  --describe --group mi-grupo
```

Columnas importantes: `CURRENT-OFFSET` (hasta dónde leyó), `LOG-END-OFFSET`
(último mensaje disponible), `LAG` (cuánto le falta). **El lag es LA métrica de
salud de un consumer en producción.**

---

## 4. Ejercicios

1. Crea un topic `temperaturas` con 4 particiones. Produce 10 mensajes con keys
   `sensor-1` a `sensor-3`. Usando kafka-ui (http://localhost:8080 → Topics →
   temperaturas → Messages), verifica en qué partición cayó cada mensaje.
2. Lanza 3 consumers en el grupo `panel` sobre `temperaturas` (4 particiones).
   ¿Cómo se reparten? Lanza un 4º y un 5º. ¿Qué hace el 5º? (Pista: sobra).
3. Con `kafka-consumer-groups.sh`, resetea los offsets del grupo `panel` al inicio:
   ```bash
   ./kafka-consumer-groups.sh --bootstrap-server localhost:9092 \
     --group panel --topic temperaturas --reset-offsets --to-earliest --execute
   ```
   (el grupo debe estar sin consumers activos). Vuelve a consumir y comprueba que
   re-procesa todo. Esto es el "rebobinado" que las colas tradicionales no tienen.
4. Borra el topic `saludos` (`--delete --topic saludos`) y verifica con `--list`.

## Checklist de salida

- [ ] Puedo explicar qué es un topic, una partición y un offset sin mirar apuntes.
- [ ] Sé por qué la key determina el orden de los mensajes.
- [ ] Entiendo qué es el lag de un consumer group y cómo verlo.
- [ ] Sé crear, describir y borrar topics por CLI.

## Limpieza

```bash
docker compose down -v
```

➡️ Siguiente: [Módulo 02 — Producers y Consumers con Node.js](../modulo-02-nodejs/README.md)
