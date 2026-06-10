# Módulo 03 — Proyecto funcional: sistema de pedidos event-driven

**Objetivo:** construir y operar un sistema completo con el patrón más usado de
Kafka en el mundo real: una API que publica eventos y workers que reaccionan en
cadena (coreografía de eventos).

## Arquitectura

```
                                  ┌──────────────────────┐
 POST /pedidos                    │        KAFKA          │
┌──────────┐   PedidoCreado   ┌───┴────────────┐          │
│   API    │ ───────────────► │ pedidos.creados │          │
│ (express)│                  └───┬────────────┘          │
└──────────┘                      │                       │
                                  ▼                       │
                          ┌──────────────┐                │
                          │   worker     │  PedidoConfirmado / PedidoRechazado
                          │  inventario  │ ───────────────────────────┐
                          └──────────────┘                            │
                                  │            ┌──────────────────────▼──────┐
                                  │            │ pedidos.confirmados          │
                                  │            │ pedidos.rechazados           │
                                  │            └──────────────┬───────────────┘
                                  │                           ▼
                                  │                   ┌────────────────┐
                                  │                   │     worker      │
                                  │                   │ notificaciones  │ → 📧
                                  │                   └────────────────┘
```

Puntos de diseño que este proyecto demuestra:

- **Desacoplamiento**: la API responde `202 Accepted` sin esperar al procesamiento.
  Si los workers mueren, los pedidos no se pierden: quedan en Kafka.
- **Coreografía**: nadie orquesta; cada servicio reacciona a eventos y emite los
  suyos. Así se construyen sagas simples.
- **Key = clienteId**: los pedidos de un mismo cliente se procesan en orden.
- **Grupos distintos** (`inventario` y `notificaciones`): cada servicio lee su
  propia copia del stream.

## Paso a paso

```bash
# 1. Levanta Kafka (auto-create está DESACTIVADO en este módulo, como en prod)
docker compose up -d

# 2. Instala dependencias y crea los topics
npm install
npm run setup

# 3. En 3 terminales separadas:
npm run api                    # terminal 1 — API en http://localhost:3000
npm run worker:inventario      # terminal 2
npm run worker:notificaciones  # terminal 3
```

Crea tu primer pedido a mano:

```bash
curl -s -X POST http://localhost:3000/pedidos \
  -H 'Content-Type: application/json' \
  -d '{"clienteId":"ana","items":[{"sku":"sku-1","cantidad":2,"precio":25}]}'
```

Sigue el evento por las 3 terminales: la API lo publica, inventario lo confirma,
notificaciones "envía el email". Luego dispara tráfico:

```bash
npm run simular     # terminal 4 — 20 pedidos
```

`sku-3` solo tiene 5 unidades de stock: verás aparecer los primeros **rechazos**
y sus emails de disculpa.

## Experimentos guiados (haz todos)

### A. Kafka como amortiguador
1. Mata el worker de inventario (Ctrl+C en terminal 2).
2. Corre `npm run simular`. La API sigue aceptando todo (202).
3. En kafka-ui mira el lag del grupo `inventario` crecer.
4. Relanza el worker: procesa todo lo acumulado. **Cero pedidos perdidos.**

### B. Escalar horizontalmente
1. Abre otra terminal y lanza un **segundo** `npm run worker:inventario`.
2. Corre la simulación: los pedidos se reparten entre ambos (3 particiones / 2 workers).
3. ⚠️ Detecta el bug que acabas de introducir: el stock está en memoria de cada
   proceso, así que ahora hay **dos stocks independientes**. Esta es la lección:
   el estado compartido debe vivir fuera del worker (una DB). Kafka escala el
   *cómputo*; el *estado* es problema tuyo.

### C. Duplicados (at-least-once en vivo)
1. En `workers/inventario.js`, agrega al inicio de `eachMessage`:
   `await new Promise((r) => setTimeout(r, 3000));`
2. Lanza un pedido y mata el worker con Ctrl+C **antes** de los 3 segundos.
3. Relánzalo: el mismo pedido se procesa otra vez (el offset nunca se confirmó) y
   el stock se descuenta dos veces. Para arreglarlo de verdad necesitarías
   registrar los `pedidoId` ya procesados (clave de idempotencia) — módulo 04.

## Ejercicios para extender el proyecto

1. Agrega un worker `facturacion` (grupo propio) que consuma `pedidos.confirmados`
   y acumule el total facturado por cliente, imprimiéndolo cada 10 segundos.
2. Agrega el endpoint `GET /pedidos/:id/estado`. Pista: necesitas un consumer en
   la API que materialice los estados en un `Map` leyendo los 3 topics
   (esto es una *vista materializada*, la idea central de Kafka Streams).
3. Implementa la clave de idempotencia del experimento C: un `Set` de `pedidoId`
   procesados que evite el doble descuento de stock.

## Checklist de salida

- [ ] Puedo dibujar la arquitectura de memoria y explicar cada flecha.
- [ ] Entiendo por qué la API responde 202 y no 200.
- [ ] Vi al sistema absorber tráfico con los workers caídos y recuperarse.
- [ ] Sé explicar el bug del experimento B (estado en memoria + escalado).

## Limpieza

```bash
docker compose down -v
```

➡️ Siguiente: [Módulo 04 — Patrones avanzados](../modulo-04-avanzado/README.md)
