# Módulo 02 — Producers y Consumers con Node.js (kafkajs)

**Objetivo:** dejar la CLI y conectarte a Kafka desde código, entendiendo las
decisiones de configuración que importan: keys, acks, idempotencia, consumer groups
y commits de offsets.

> Usamos [`kafkajs`](https://kafka.js.org), el cliente más usado en Node.
> (Alternativa moderna: `@confluentinc/kafka-javascript`. La API es similar.)

## 1. Preparación

Kafka debe estar corriendo. Reutiliza el compose del módulo 1:

```bash
cd ../modulo-01-fundamentos && docker compose up -d && cd -
npm install
```

## 2. Crear el topic desde código

```bash
npm run admin
```

Lee [admin.js](admin.js): crea `eventos.usuarios` con 3 particiones y retención de
1 día. En producción **nunca** dependas de auto-create: los topics se crean
explícitamente con el número de particiones y configuración pensados.

## 3. El producer

```bash
npm run producer
```

Lee [producer.js](producer.js) y fíjate en tres decisiones:

1. **`key: usuario`** — todos los eventos de un usuario van a la misma partición,
   así que se procesan en orden. Es la decisión de diseño nº 1 en Kafka:
   *¿qué entidad necesita orden?* → esa es tu key.
2. **`idempotent: true`** — si kafkajs reintenta un envío por un error transitorio,
   el broker descarta el duplicado. Implica `acks: -1` (espera confirmación de
   todas las réplicas in-sync). Las opciones de `acks`:
   | acks | Significado | Riesgo |
   |---|---|---|
   | `0` | No esperar confirmación | Pérdida silenciosa de mensajes |
   | `1` | Confirma solo el líder | Pérdida si el líder muere antes de replicar |
   | `-1` (all) | Confirman todas las ISR | Ninguno (el más lento, y no tanto) |
3. **`compression: GZIP`** — los mensajes JSON comprimen muy bien; menos red y disco.

## 4. El consumer y los consumer groups en acción

Abre **3 terminales** y en cada una:

```bash
npm run consumer
```

Con el producer corriendo, observa:
- Cada terminal imprime solo *sus* particiones (3 particiones / 3 consumers = 1 c/u).
- Mata una terminal (Ctrl+C): tras unos segundos hay **rebalance** y las otras dos
  absorben la partición huérfana.
- Vuelve a lanzarla: rebalance otra vez, se reparte de nuevo.

Mira el estado del grupo en kafka-ui (http://localhost:8080 → Consumers →
`analitica`): verás miembros, particiones asignadas y lag por partición.

### at-least-once: el contrato por defecto

`eachMessage` confirma (commit) el offset *después* de que tu función termina.
Si tu proceso crashea a mitad del procesamiento, ese mensaje se **re-entrega** al
reiniciar. Conclusión que debes tatuarte:

> En Kafka, tu lógica de consumo debe ser **idempotente**: procesar el mismo
> mensaje dos veces no puede romper nada.

## 5. Ejercicios

1. Cambia la key del producer a `null` y observa en los consumers cómo los eventos
   de un mismo usuario ya caen en particiones distintas (se pierde el orden por
   usuario). Revierte el cambio.
2. Agrega un segundo grupo: copia `consumer.js` a `auditoria.js`, cambia
   `groupId: 'auditoria'`, y lánzalo junto a los de `analitica`. Comprueba que
   **ambos grupos reciben todos los mensajes** (pub/sub real, no compiten).
3. Simula un fallo: dentro de `eachMessage`, lanza
   `if (evento.accion === 'compra') throw new Error('boom')`. Observa en los logs
   cómo kafkajs reintenta el mismo offset una y otra vez (el consumer se atasca).
   Esto motiva el patrón retry + DLQ del módulo 04.
4. En kafka-ui, encuentra el lag del grupo `analitica`. Detén todos los consumers
   2 minutos con el producer corriendo, y mira cómo crece. Relánzalos y mira cómo
   se drena.

## Checklist de salida

- [ ] Sé decidir qué key usar para un caso de negocio dado.
- [ ] Puedo explicar acks 0 / 1 / all y qué riesgo tiene cada uno.
- [ ] Entiendo por qué el consumo es at-least-once y qué implica para mi código.
- [ ] Vi un rebalance suceder y sé qué lo dispara.

➡️ Siguiente: [Módulo 03 — Proyecto funcional: sistema de pedidos](../modulo-03-proyecto-pedidos/README.md)
