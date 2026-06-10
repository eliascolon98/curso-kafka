# Módulo 04 — Patrones avanzados: errores, idempotencia y exactly-once

**Objetivo:** dominar lo que separa un "hola mundo" de un sistema de producción:
qué pasa cuando las cosas fallan, y qué garantías de entrega puedes (y no puedes)
prometer.

Reutiliza el Kafka del módulo 1 o 3 (`docker compose up -d` en cualquiera de los
dos) y luego:

```bash
npm install
npm run setup
```

---

## 1. Las tres garantías de entrega

| Garantía | Cómo se logra | Coste |
|---|---|---|
| **At-most-once** | Commit del offset *antes* de procesar | Puedes perder mensajes |
| **At-least-once** (default) | Commit *después* de procesar | Puedes procesar duplicados |
| **Exactly-once** | Transacciones (consume→produce atómico) + consumers `read_committed` | Latencia, complejidad |

La realidad de la industria: **casi todo el mundo usa at-least-once + lógica
idempotente**. Exactly-once se reserva para dinero y contadores.

## 2. Patrón retry + DLQ (el más importante del curso)

El error de principiante nº 1: dejar que un mensaje "venenoso" (datos corruptos,
bug) bloquee la partición reintentándose para siempre. La solución estándar:

```
pagos ──falla──► pagos.retry ──falla N veces──► pagos.dlq
  │                                                │
  └── la partición sigue avanzando                 └── alerta + revisión humana
```

Pruébalo (3 terminales):

```bash
npm run worker        # terminal 1: procesa pagos, con retry + DLQ
npm run dlq-monitor   # terminal 2: vigila la DLQ
npm run producer      # terminal 3: genera pagos, 25% corruptos
```

Observa el ciclo de vida de un pago corrupto: falla en `pagos` → viaja a
`pagos.retry` con header `retry-count: 1` → falla 2 veces más → aterriza en
`pagos.dlq` y el monitor lo reporta. Mientras tanto, los pagos sanos **nunca
dejaron de fluir**.

Lee [worker-retry-dlq.js](worker-retry-dlq.js) — está comentado línea a línea.
Detalles a internalizar:

- El contador de intentos viaja en **headers**, no en el payload.
- Tras publicar al retry/DLQ, **no relanzamos el error**: el offset original se
  confirma y la partición avanza.
- ⚠️ Trade-off: al mover un mensaje a retry **pierde el orden** respecto a su key.
  Si el orden es sagrado para tu caso (ej: eventos de una cuenta bancaria), el
  patrón cambia: pausar la partición (`consumer.pause()`) y reintentar in-place.

## 3. Idempotencia en el consumer

`worker-retry-dlq.js` incluye una **clave de idempotencia**: un `Set` de `pagoId`
procesados. Si Kafka re-entrega (rebalance, crash post-proceso/pre-commit), el
duplicado se detecta y se ignora.

En producción el `Set` en memoria no sirve (se pierde al reiniciar, no se comparte
entre instancias). Opciones reales:
- Tabla en Postgres con `UNIQUE(pago_id)` — insertas dentro de la misma
  transacción de negocio; si viola la constraint, es duplicado.
- `SETNX pago:{id}` en Redis con TTL.

## 4. Exactly-once con transacciones

```bash
npm run transacciones
```

Lee [transacciones.js](transacciones.js): implementa el ciclo
**consume → transforma → produce + commit de offset** de forma atómica con
`producer.transaction()` y `txn.sendOffsets()`.

Piezas del mecanismo:
- `transactionalId` estable → el broker "cerca" (fence) productores zombies de
  instancias anteriores.
- `autoCommit: false` → el offset se confirma **dentro** de la transacción.
- Los consumers downstream leen `read_committed` (default en kafkajs) → nunca ven
  mensajes de transacciones abortadas.

Pruébalo produciendo movimientos por CLI (las instrucciones se imprimen al
arrancar) y mata el proceso a mitad: al reiniciar, ningún saldo se duplica.

## 5. Cuántas particiones elegir (diseño)

- Particiones = **máximo paralelismo** de un grupo (más consumers que particiones
  ⇒ consumers ociosos).
- No se pueden **reducir**, y aumentarlas re-mapea las keys (`hash(key) % N`
  cambia) — rompe el orden histórico por key.
- Regla práctica: estima el throughput pico, divide por lo que procesa un
  consumer, multiplica x2-3 de margen. Para empezar: 3-6 particiones; cientos
  solo con throughput probado.

## 6. Log compaction (mención obligatoria)

Un topic con `cleanup.policy=compact` retiene **el último valor por key** en lugar
de borrar por tiempo. Úsalo para topics tipo "estado actual" (perfil de usuario,
configuración, saldos). Así funciona el topic interno `__consumer_offsets`.

```bash
docker exec -it kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 \
  --create --topic perfiles --partitions 3 --replication-factor 1 \
  --config cleanup.policy=compact
```

## Ejercicios

1. Implementa la variante **retry con backoff**: un proceso aparte que consuma
   `pagos.retry`, espere `2^intentos` segundos y re-publique en `pagos`.
2. Cambia `MAX_INTENTOS` a 1 y verifica que los corruptos van directo a la DLQ
   tras el primer fallo en retry.
3. Construye el "re-inyector" de DLQ: un script que lea `pagos.dlq`, corrija el
   monto (valor absoluto) y re-publique en `pagos`.
4. En `transacciones.js`, fuerza un `txn.abort()` aleatorio en el 20% de los casos
   y verifica con un consumer `read_committed` sobre `saldos` que los abortados
   jamás aparecen.

## Checklist de salida

- [ ] Puedo explicar las 3 garantías de entrega y cuándo usar cada una.
- [ ] Sé por qué un mensaje venenoso no debe bloquear la partición y cómo evitarlo.
- [ ] Sé implementar idempotencia de consumer con una clave única.
- [ ] Entiendo qué hace `transactionalId` y `sendOffsets` en exactly-once.
- [ ] Puedo justificar un número de particiones para un caso dado.

➡️ Siguiente: [Módulo 05 — Cluster y tolerancia a fallos](../modulo-05-cluster/README.md)
