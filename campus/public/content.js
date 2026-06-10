// content.js — lecciones resumidas, laboratorios y quizzes de cada módulo.
// El contenido profundo vive en los README de cada carpeta; aquí está la
// versión interactiva + el test de validación.

const MODULES = [
  {
    id: 1,
    titulo: 'Fundamentos',
    icono: '📚',
    nivel: 'Básico',
    readme: 'modulo-01-fundamentos/README.md',
    resumen: `
      <p>Kafka es un <b>log de eventos distribuido</b>: los mensajes se escriben en
      <b>topics</b>, divididos en <b>particiones</b> (la unidad de orden y paralelismo),
      y se retienen por tiempo aunque ya se hayan leído. Cada mensaje tiene una posición
      llamada <b>offset</b>.</p>
      <ul>
        <li>La <b>key</b> de un mensaje decide su partición: misma key → misma partición → orden garantizado.</li>
        <li>Un <b>consumer group</b> reparte las particiones entre sus miembros: cada partición la lee exactamente un consumer del grupo.</li>
        <li>El <b>lag</b> (mensajes pendientes) es la métrica de salud nº 1 de un consumidor.</li>
      </ul>
      <p>Antes de los labs, levanta Kafka: <code>cd modulo-01-fundamentos && docker compose up -d</code></p>`,
    labs: ['partitionSim', 'rebalanceSim', 'kafkaLive'],
    quiz: [
      { q: '¿Qué es una partición en Kafka?', opts: [
        { t: 'Una copia de seguridad del topic', ok: false },
        { t: 'La unidad de orden y paralelismo en la que se divide un topic', ok: true },
        { t: 'Un grupo de consumers que leen juntos', ok: false },
        { t: 'El espacio en disco asignado a un broker', ok: false },
      ], ex: 'Un topic se divide en N particiones. El orden solo se garantiza DENTRO de cada partición, y el paralelismo máximo de un grupo es el número de particiones.' },
      { q: 'Produces 3 mensajes con la key "cliente-7". ¿Qué garantiza Kafka?', opts: [
        { t: 'Que se procesan exactamente una vez', ok: false },
        { t: 'Que caen en la misma partición y por tanto mantienen su orden entre sí', ok: true },
        { t: 'Que se replican en 3 brokers', ok: false },
        { t: 'Nada: la key es solo metadata', ok: false },
      ], ex: 'hash(key) % numParticiones siempre da la misma partición para la misma key. Eso da orden por entidad, no garantías de entrega.' },
      { q: '¿Qué pasa con un mensaje después de que un consumer lo lee?', opts: [
        { t: 'Se borra del topic', ok: false },
        { t: 'Se marca como leído para todos los grupos', ok: false },
        { t: 'Nada: sigue en el log hasta que vence su retención', ok: true },
        { t: 'Se mueve a un topic de archivo', ok: false },
      ], ex: 'A diferencia de una cola tradicional, Kafka retiene los mensajes (7 días por defecto). Cada grupo lleva su propio offset y puede rebobinar.' },
      { q: 'Un topic tiene 4 particiones y lanzas 6 consumers en el mismo grupo. ¿Qué ocurre?', opts: [
        { t: 'Las particiones se subdividen para repartirse entre los 6', ok: false },
        { t: 'Kafka lanza un error', ok: false },
        { t: '4 consumers trabajan y 2 quedan ociosos', ok: true },
        { t: 'Los 6 leen todos los mensajes duplicados', ok: false },
      ], ex: 'Cada partición la atiende exactamente UN consumer del grupo. Con más consumers que particiones, los sobrantes quedan idle. Por eso las particiones definen el paralelismo máximo.' },
      { q: '¿Qué mide el "lag" de un consumer group?', opts: [
        { t: 'La latencia de red entre el consumer y el broker', ok: false },
        { t: 'La diferencia entre el último offset del log y el último offset confirmado por el grupo', ok: true },
        { t: 'El tiempo que tarda un rebalance', ok: false },
        { t: 'El tamaño en bytes de los mensajes pendientes', ok: false },
      ], ex: 'lag = LOG-END-OFFSET − CURRENT-OFFSET. Si crece sin parar, tus consumers no dan abasto (o están caídos).' },
      { q: '¿Qué es KRaft?', opts: [
        { t: 'El protocolo de compresión de Kafka', ok: false },
        { t: 'El modo de Kafka que elimina la dependencia de Zookeeper usando consenso Raft', ok: true },
        { t: 'Una herramienta de monitoreo', ok: false },
        { t: 'El cliente oficial de Java', ok: false },
      ], ex: 'Desde Kafka 3.x los metadatos del cluster se gestionan con el protocolo Raft integrado (KRaft). Los compose del curso lo usan: no hay contenedor de Zookeeper.' },
      { q: 'Dos grupos distintos ("analitica" y "auditoria") consumen el mismo topic. ¿Qué reciben?', opts: [
        { t: 'Se reparten los mensajes entre ambos grupos', ok: false },
        { t: 'Cada grupo recibe TODOS los mensajes, con offsets independientes', ok: true },
        { t: 'Solo el primer grupo que se suscribió recibe mensajes', ok: false },
        { t: 'Reciben mensajes alternados', ok: false },
      ], ex: 'Los grupos no compiten entre sí: cada uno lleva su propio puntero. Es lo que hace a Kafka pub/sub y cola a la vez.' },
    ],
  },
  {
    id: 2,
    titulo: 'Producers y Consumers (Node.js)',
    icono: '🔌',
    nivel: 'Básico',
    readme: 'modulo-02-nodejs/README.md',
    resumen: `
      <p>Con <code>kafkajs</code> conectas Node a Kafka. Las decisiones que importan:</p>
      <ul>
        <li><b>acks</b>: 0 (no esperar, puede perder), 1 (confirma el líder), -1/all (confirman las réplicas in-sync — el seguro).</li>
        <li><b>Producer idempotente</b>: los reintentos internos no generan duplicados. Actívalo siempre.</li>
        <li><b>at-least-once</b>: el offset se confirma después de procesar ⇒ tras un crash puede haber re-entrega. Tu lógica debe ser <b>idempotente</b>.</li>
        <li>Un <b>rebalance</b> ocurre cuando un consumer entra o sale del grupo: las particiones se reasignan.</li>
      </ul>
      <p>Labs: simula las garantías de entrega y prueba el flujo real con el laboratorio en vivo.</p>`,
    labs: ['deliverySim', 'kafkaLive'],
    quiz: [
      { q: 'Con acks=0, ¿qué riesgo corres al producir?', opts: [
        { t: 'Mensajes duplicados', ok: false },
        { t: 'Pérdida silenciosa de mensajes: nadie confirma que llegaron', ok: true },
        { t: 'Mayor latencia', ok: false },
        { t: 'Que el topic se llene', ok: false },
      ], ex: 'acks=0 es "dispara y olvida". Si el broker estaba caído o hubo un error de red, el mensaje se perdió y tu app nunca lo sabrá.' },
      { q: '¿Qué hace exactamente el "producer idempotente"?', opts: [
        { t: 'Evita que tu consumer procese duplicados', ok: false },
        { t: 'El broker deduplica los reintentos internos del producer, evitando duplicados de escritura', ok: true },
        { t: 'Garantiza exactly-once de punta a punta', ok: false },
        { t: 'Comprime los mensajes repetidos', ok: false },
      ], ex: 'Cubre solo el tramo producer→broker (reintentos por errores transitorios). Los duplicados por re-entrega al consumer son otro problema, que se resuelve con idempotencia en TU lógica.' },
      { q: 'Tu consumer procesa un pago y crashea justo ANTES de confirmar el offset. Al reiniciar...', opts: [
        { t: 'El mensaje se perdió', ok: false },
        { t: 'El mensaje se vuelve a entregar y se procesa otra vez (duplicado)', ok: true },
        { t: 'Kafka detecta el crash y salta ese mensaje', ok: false },
        { t: 'El offset se confirma automáticamente', ok: false },
      ], ex: 'Esto es at-least-once: commit después de procesar ⇒ ante un crash, re-entrega. Por eso el procesamiento debe tolerar duplicados.' },
      { q: '¿Qué dispara un rebalance en un consumer group?', opts: [
        { t: 'Que un topic reciba muchos mensajes', ok: false },
        { t: 'Que un consumer entre o salga del grupo (crash, deploy, escalado)', ok: true },
        { t: 'Que el producer cambie de key', ok: false },
        { t: 'Que el lag supere un umbral', ok: false },
      ], ex: 'También lo dispara un cambio en las particiones suscritas. Durante el rebalance el grupo pausa brevemente el consumo: por eso los deploys de consumers causan mini-pausas.' },
      { q: '¿Cuál es la combinación recomendada para no perder datos al producir?', opts: [
        { t: 'acks=1 + reintentos infinitos', ok: false },
        { t: 'acks=all + producer idempotente', ok: true },
        { t: 'acks=0 + compresión', ok: false },
        { t: 'enviar cada mensaje dos veces', ok: false },
      ], ex: 'acks=all espera a las réplicas in-sync; la idempotencia hace seguros los reintentos. En kafkajs: producer({ idempotent: true }).' },
      { q: 'En kafkajs, ¿qué hace fromBeginning: true al suscribirse?', opts: [
        { t: 'Borra los offsets del grupo y relee siempre todo', ok: false },
        { t: 'Si el grupo es nuevo (sin offsets guardados), empieza desde el offset 0; si ya tiene, continúa donde iba', ok: true },
        { t: 'Reinicia el topic', ok: false },
        { t: 'Lee solo el primer mensaje', ok: false },
      ], ex: 'Solo aplica cuando el grupo no tiene offset previo. Un grupo existente siempre continúa desde su último commit.' },
      { q: 'Para escalar el consumo de un topic de 6 particiones que va lento, ¿qué haces primero?', opts: [
        { t: 'Subir las particiones a 100', ok: false },
        { t: 'Añadir consumers al grupo (hasta 6, uno por partición)', ok: true },
        { t: 'Crear otro topic', ok: false },
        { t: 'Bajar el acks del producer', ok: false },
      ], ex: 'El escalado natural es añadir miembros al grupo hasta igualar las particiones. Aumentar particiones funciona pero re-mapea las keys (rompe el orden histórico) y no se puede deshacer.' },
    ],
  },
  {
    id: 3,
    titulo: 'Proyecto: pedidos event-driven',
    icono: '📦',
    nivel: 'Intermedio',
    readme: 'modulo-03-proyecto-pedidos/README.md',
    resumen: `
      <p>El patrón estrella: una <b>API que publica eventos</b> y <b>workers que reaccionan
      en cadena</b> (coreografía). La API responde <code>202 Accepted</code> sin esperar:
      si los workers están caídos, Kafka amortigua y nada se pierde.</p>
      <ul>
        <li><code>pedidos.creados</code> → worker <b>inventario</b> → <code>pedidos.confirmados</code> / <code>pedidos.rechazados</code> → worker <b>notificaciones</b>.</li>
        <li>key = <code>clienteId</code>: los pedidos de un cliente se procesan en orden.</li>
        <li>Cada servicio usa su <b>propio consumer group</b>.</li>
      </ul>
      <p>Levanta el proyecto (<code>modulo-03-proyecto-pedidos</code>: compose + setup + api + 2 workers)
      y usa el laboratorio en vivo de abajo para <b>ver los topics del proyecto en tiempo real</b>
      mientras creas pedidos. Luego haz los 3 experimentos del README (matar workers, escalar, duplicar).</p>`,
    labs: ['kafkaLive', 'lagPanel'],
    quiz: [
      { q: '¿Por qué la API de pedidos responde 202 (Accepted) y no 200 (OK)?', opts: [
        { t: 'Porque 202 es más rápido de enviar', ok: false },
        { t: 'Porque el pedido fue aceptado pero su procesamiento es asíncrono: aún no está confirmado', ok: true },
        { t: 'Porque Kafka exige ese código', ok: false },
        { t: 'Por compatibilidad con HTTP/2', ok: false },
      ], ex: 'La API solo valida y publica el evento. El resultado real (confirmado/rechazado) lo decidirán los workers después. 202 comunica exactamente eso.' },
      { q: 'Los workers están caídos y llegan 500 pedidos a la API. ¿Qué pasa?', opts: [
        { t: 'La API empieza a responder 500', ok: false },
        { t: 'Los pedidos se pierden', ok: false },
        { t: 'La API sigue aceptando: los eventos quedan en Kafka y se procesan cuando los workers vuelvan', ok: true },
        { t: 'Kafka rechaza nuevos mensajes', ok: false },
      ], ex: 'Kafka actúa de amortiguador durable: el lag del grupo crece mientras tanto y se drena al volver los workers. Cero pérdida.' },
      { q: '¿Por qué inventario y notificaciones usan consumer groups DISTINTOS?', opts: [
        { t: 'Para repartirse la carga entre ambos', ok: false },
        { t: 'Porque cada servicio necesita su propia copia del stream con su propio offset', ok: true },
        { t: 'Porque un grupo no puede tener dos procesos', ok: false },
        { t: 'Por seguridad', ok: false },
      ], ex: 'Si compartieran grupo, se REPARTIRÍAN los mensajes (cada evento llegaría solo a uno de los dos servicios). Grupos distintos = pub/sub: cada servicio lo recibe todo.' },
      { q: 'Escalas el worker de inventario a 2 instancias y el stock (en memoria) se vuelve inconsistente. ¿Cuál es la lección?', opts: [
        { t: 'Kafka no soporta múltiples instancias', ok: false },
        { t: 'Hay que usar una sola instancia siempre', ok: false },
        { t: 'Kafka escala el cómputo, pero el estado compartido debe vivir fuera del worker (ej: una DB)', ok: true },
        { t: 'Las particiones deben reducirse a 1', ok: false },
      ], ex: 'Cada instancia tenía SU stock en memoria. El estado debe externalizarse (Postgres, Redis) o particionarse igual que los datos.' },
      { q: 'En el proyecto, ¿qué consigue usar clienteId como key en pedidos.creados?', opts: [
        { t: 'Que los pedidos de un mismo cliente se procesen en orden', ok: true },
        { t: 'Que los pedidos se compriman mejor', ok: false },
        { t: 'Autenticar al cliente', ok: false },
        { t: 'Que el cliente pueda leer solo sus pedidos', ok: false },
      ], ex: 'Misma key → misma partición → orden FIFO para esa entidad. Si el orden importara por producto, la key sería el sku.' },
      { q: 'El worker de inventario consume un evento Y produce otro (confirmado/rechazado). ¿Cómo se llama este patrón de integración?', opts: [
        { t: 'Orquestación con un coordinador central', ok: false },
        { t: 'Coreografía: cada servicio reacciona a eventos y emite los suyos', ok: true },
        { t: 'Polling distribuido', ok: false },
        { t: 'Request-response síncrono', ok: false },
      ], ex: 'Nadie dirige el flujo: la cadena emerge de servicios que se suscriben y publican. Es la base de las sagas coreografiadas.' },
      { q: 'Matas el worker en mitad del procesamiento (antes del commit) y al reiniciar el stock se descuenta dos veces. ¿La solución de fondo?', opts: [
        { t: 'Usar acks=all en el producer', ok: false },
        { t: 'Una clave de idempotencia: registrar los pedidoId ya procesados y descartar repetidos', ok: true },
        { t: 'Aumentar las particiones', ok: false },
        { t: 'Configurar commit antes de procesar', ok: false },
      ], ex: 'Commit-antes evitaría el duplicado pero perdería mensajes (at-most-once). Lo correcto es at-least-once + dedupe por id único (UNIQUE en DB, SETNX en Redis).' },
    ],
  },
  {
    id: 4,
    titulo: 'Avanzado: errores y exactly-once',
    icono: '🛡️',
    nivel: 'Intermedio-Avanzado',
    readme: 'modulo-04-avanzado/README.md',
    resumen: `
      <p>Lo que separa un demo de producción: <b>qué pasa cuando falla</b>.</p>
      <ul>
        <li><b>Mensaje venenoso</b>: si reintentas en bucle, bloqueas la partición. Solución:
        topic de <b>retry</b> con contador en headers → tras N intentos, <b>DLQ</b> (Dead Letter Queue).</li>
        <li><b>Idempotencia de consumer</b>: clave única (pagoId) registrada en DB/Redis para descartar re-entregas.</li>
        <li><b>Exactly-once</b>: transacciones — el mensaje producido y el commit del offset
        se confirman atómicamente (<code>transactionalId</code> + <code>sendOffsets</code> + consumers <code>read_committed</code>).</li>
      </ul>`,
    labs: ['retryDlqSim', 'kafkaLive'],
    quiz: [
      { q: 'Un mensaje con datos corruptos hace fallar tu consumer una y otra vez. ¿Cuál es el peligro real?', opts: [
        { t: 'Que el mensaje se pierda', ok: false },
        { t: 'Que bloquee la partición: todos los mensajes detrás de él quedan sin procesar', ok: true },
        { t: 'Que el broker se reinicie', ok: false },
        { t: 'Que el topic se borre', ok: false },
      ], ex: 'El offset no avanza mientras el mensaje falle, así que la partición entera se atasca. Por eso existe el patrón retry + DLQ: apartar al venenoso y seguir.' },
      { q: 'En el patrón retry + DLQ, ¿dónde viaja el contador de intentos?', opts: [
        { t: 'En el payload del mensaje (se modifica el JSON)', ok: false },
        { t: 'En los headers del mensaje', ok: true },
        { t: 'En una tabla de la base de datos', ok: false },
        { t: 'En el nombre del topic', ok: false },
      ], ex: 'Los headers son metadata: el payload original viaja intacto (clave para reprocesarlo después). El worker lee retry-count y decide: reintento o DLQ.' },
      { q: 'Tras publicar un mensaje fallido al topic de retry, el worker ¿qué hace con el offset original?', opts: [
        { t: 'No lo confirma, para reintentarlo ahí mismo', ok: false },
        { t: 'Lo confirma: la partición sigue avanzando y el reintento vive en el otro topic', ok: true },
        { t: 'Lo borra del log', ok: false },
        { t: 'Lo transfiere al topic de retry', ok: false },
      ], ex: 'Esa es la esencia del patrón: el flujo principal nunca se detiene. Trade-off: el mensaje reintentado pierde el orden respecto a su key.' },
      { q: '¿Cuál de estas garantías usa "commit del offset ANTES de procesar"?', opts: [
        { t: 'At-least-once', ok: false },
        { t: 'At-most-once: si crasheas tras el commit y antes de procesar, el mensaje se pierde', ok: true },
        { t: 'Exactly-once', ok: false },
        { t: 'Ninguna: ese orden no es posible', ok: false },
      ], ex: 'Commit-antes = puede perder (at-most-once). Commit-después = puede duplicar (at-least-once). Exactly-once requiere transacciones.' },
      { q: '¿Qué piezas componen el exactly-once de "consume-transforma-produce"?', opts: [
        { t: 'acks=all y compresión GZIP', ok: false },
        { t: 'transactionalId + enviar los offsets dentro de la transacción + consumers read_committed', ok: true },
        { t: 'Un solo broker y una sola partición', ok: false },
        { t: 'Reintentos infinitos en el producer', ok: false },
      ], ex: 'La transacción hace atómicos el mensaje de salida y el commit del offset; el transactionalId "cerca" a productores zombies; read_committed oculta lo abortado.' },
      { q: 'Tu Set en memoria de "pagoIds procesados" funciona en local pero falla en producción. ¿Por qué?', opts: [
        { t: 'Porque los Set de JavaScript son lentos', ok: false },
        { t: 'Porque se pierde al reiniciar y no se comparte entre instancias: debe vivir en DB (UNIQUE) o Redis', ok: true },
        { t: 'Porque Kafka borra los ids', ok: false },
        { t: 'Porque los UUID se repiten', ok: false },
      ], ex: 'La clave de idempotencia debe ser persistente y compartida. El truco clásico: INSERT con unique constraint en la misma transacción de negocio.' },
      { q: '¿Por qué NO conviene aumentar particiones alegremente en un topic con keys?', opts: [
        { t: 'Porque cuesta dinero', ok: false },
        { t: 'Porque hash(key) % N cambia: las keys se re-mapean y se rompe el orden histórico por entidad', ok: true },
        { t: 'Porque hay que reiniciar el cluster', ok: false },
        { t: 'Porque los consumers viejos dejan de funcionar', ok: false },
      ], ex: 'Además no se pueden REDUCIR después. Por eso se dimensiona con margen desde el diseño (3-6 para empezar suele bastar).' },
      { q: '¿Para qué sirve cleanup.policy=compact en un topic?', opts: [
        { t: 'Para comprimir los mensajes con gzip', ok: false },
        { t: 'Para retener solo el ÚLTIMO valor de cada key, ideal para topics de "estado actual"', ok: true },
        { t: 'Para borrar el topic cada noche', ok: false },
        { t: 'Para deduplicar mensajes idénticos', ok: false },
      ], ex: 'Log compaction convierte el topic en una "tabla": la última versión por key sobrevive. Así funciona __consumer_offsets internamente.' },
    ],
  },
  {
    id: 5,
    titulo: 'Cluster y tolerancia a fallos',
    icono: '🏗️',
    nivel: 'Avanzado',
    readme: 'modulo-05-cluster/README.md',
    resumen: `
      <p>Con varios brokers, cada partición se <b>replica</b>: un broker es <b>leader</b>
      (atiende lecturas/escrituras) y el resto <b>followers</b>. Las réplicas al día forman el <b>ISR</b>.</p>
      <ul>
        <li>La config estándar de durabilidad: <b>RF=3 + min.insync.replicas=2 + acks=all</b> → tolera la caída de 1 broker sin perder nada.</li>
        <li>Si caen tantos brokers que ISR &lt; min.insync, Kafka <b>rechaza escrituras</b> (NOT_ENOUGH_REPLICAS): prefiere indisponibilidad a perder datos.</li>
        <li>Métricas vitales: consumer lag, under-replicated partitions, offline partitions, disco.</li>
      </ul>
      <p>El lab simula el cluster; para vivirlo de verdad, usa el compose de 3 brokers del módulo y mata contenedores.</p>`,
    labs: ['failoverSim'],
    quiz: [
      { q: 'Con RF=3 y min.insync.replicas=2, ¿cuántos brokers pueden caer sin perder escrituras (acks=all)?', opts: [
        { t: 'Ninguno', ok: false },
        { t: '1', ok: true },
        { t: '2', ok: false },
        { t: '3', ok: false },
      ], ex: 'Con 1 caído quedan 2 réplicas in-sync = el mínimo exigido: todo sigue. Con 2 caídos, ISR=1 < 2 y las escrituras se rechazan (pero no se pierde lo confirmado).' },
      { q: '¿Qué es el ISR de una partición?', opts: [
        { t: 'El broker con más espacio en disco', ok: false },
        { t: 'El conjunto de réplicas que están al día con el leader', ok: true },
        { t: 'El número de consumers activos', ok: false },
        { t: 'El registro de esquemas', ok: false },
      ], ex: 'In-Sync Replicas. Un follower lento o caído sale del ISR. acks=all espera solo a las réplicas DEL ISR, no a todas las réplicas.' },
      { q: 'Muere el broker que era leader de la partición 2. ¿Qué hace Kafka?', opts: [
        { t: 'La partición 2 queda inservible hasta reiniciar el broker', ok: false },
        { t: 'Elige como nuevo leader a un follower del ISR, en segundos', ok: true },
        { t: 'Redirige los mensajes a otra partición', ok: false },
        { t: 'Borra la partición y la recrea', ok: false },
      ], ex: 'Failover automático: los clientes refrescan metadata y siguen contra el nuevo leader. El broker resucitado vuelve como follower y se pone al día.' },
      { q: 'Produces con acks=all y recibes NOT_ENOUGH_REPLICAS. ¿Qué significa?', opts: [
        { t: 'El topic no existe', ok: false },
        { t: 'Hay menos réplicas in-sync que min.insync.replicas: Kafka rechaza la escritura antes que arriesgar datos', ok: true },
        { t: 'El producer no tiene permisos', ok: false },
        { t: 'El mensaje es demasiado grande', ok: false },
      ], ex: 'Es durabilidad > disponibilidad, por diseño. Tu producer debe reintentar (kafkajs lo hace) y tú debes recuperar los brokers caídos.' },
      { q: '¿Por qué se ponen VARIOS brokers en la lista bootstrap del cliente?', opts: [
        { t: 'Para repartir los mensajes entre ellos manualmente', ok: false },
        { t: 'Para poder conectar aunque alguno esté caído; tras conectar, el cliente descubre el cluster completo', ok: true },
        { t: 'Porque cada broker guarda topics distintos', ok: false },
        { t: 'Es obligatorio listar todos los brokers', ok: false },
      ], ex: 'Bootstrap es solo el punto de entrada: con que responda uno, el cliente obtiene la metadata de todo el cluster. 2-3 en la lista es lo habitual.' },
      { q: '¿Cuál de estas métricas indica RIESGO DE PÉRDIDA de datos?', opts: [
        { t: 'Consumer lag alto', ok: false },
        { t: 'Under-replicated partitions > 0', ok: true },
        { t: 'Muchos consumer groups', ok: false },
        { t: 'CPU del producer al 60%', ok: false },
      ], ex: 'Particiones sub-replicadas = réplicas fuera del ISR = menos copias de las diseñadas. El lag indica atraso de consumo (malo, pero no pierde datos).' },
      { q: 'RF=3 con min.insync.replicas=3, ¿por qué casi nadie lo usa?', opts: [
        { t: 'Porque consume el triple de disco que RF=1... y eso es inaceptable', ok: false },
        { t: 'Porque la caída de UN solo broker ya bloquea todas las escrituras (ISR=2 < 3)', ok: true },
        { t: 'Porque Kafka no lo permite', ok: false },
        { t: 'Porque ralentiza a los consumers', ok: false },
      ], ex: 'Exigir las 3 réplicas elimina toda tolerancia: cualquier mantenimiento tumba la escritura. RF=3 + min.insync=2 es el equilibrio estándar.' },
    ],
  },
  {
    id: 6,
    titulo: 'Ecosistema: esquemas y Connect',
    icono: '🧩',
    nivel: 'Avanzado',
    readme: 'modulo-06-ecosistema/README.md',
    resumen: `
      <p>Dos piezas convierten a Kafka en plataforma de datos:</p>
      <ul>
        <li><b>Schema Registry + Avro</b>: el contrato producer↔consumer se vuelve explícito
        y versionado. El registry <b>rechaza</b> cambios incompatibles. Cada mensaje lleva el id
        del esquema con que fue escrito.</li>
        <li><b>Kafka Connect</b>: integra sistemas externos sin código (sources y sinks por JSON).
        Con <b>Debezium</b> (CDC) cada INSERT/UPDATE/DELETE de Postgres se vuelve un evento,
        leyendo el WAL, sin tocar la aplicación.</li>
      </ul>
      <p>El lab te deja practicar las reglas de compatibilidad de esquemas — la parte que más se pregunta en entrevistas.</p>`,
    labs: ['schemaSim'],
    quiz: [
      { q: '¿Qué problema resuelve el Schema Registry?', opts: [
        { t: 'La lentitud de JSON', ok: false },
        { t: 'Que un cambio en el formato de los mensajes rompa silenciosamente a los consumers: valida compatibilidad antes de aceptar esquemas nuevos', ok: true },
        { t: 'La autenticación entre servicios', ok: false },
        { t: 'El cifrado de los mensajes', ok: false },
      ], ex: 'Hace explícito y versionado el contrato de datos. Un cambio incompatible se rechaza en build/deploy, no explota en producción.' },
      { q: 'En modo BACKWARD (el default), ¿qué cambio es seguro?', opts: [
        { t: 'Agregar un campo SIN default', ok: false },
        { t: 'Agregar un campo CON default (o borrar un campo)', ok: true },
        { t: 'Renombrar un campo', ok: false },
        { t: 'Cambiar el tipo de string a int', ok: false },
      ], ex: 'BACKWARD = consumers con el esquema NUEVO pueden leer datos VIEJOS. Un campo nuevo con default se rellena solo al leer datos antiguos que no lo traen.' },
      { q: '¿Cómo sabe un consumer Avro con qué versión del esquema decodificar cada mensaje?', opts: [
        { t: 'Prueba todas las versiones hasta que una funcione', ok: false },
        { t: 'Cada mensaje lleva embebido el id del esquema; el consumer lo resuelve contra el registry', ok: true },
        { t: 'Se configura una versión fija en el consumer', ok: false },
        { t: 'El nombre del topic incluye la versión', ok: false },
      ], ex: 'El encode antepone unos bytes mágicos con el schemaId. Por eso producer y consumer pueden evolucionar de forma independiente.' },
      { q: '¿Qué es CDC (Change Data Capture) con Debezium?', opts: [
        { t: 'Un backup nocturno de la base de datos hacia Kafka', ok: false },
        { t: 'Convertir cada INSERT/UPDATE/DELETE de la DB en un evento Kafka leyendo el WAL, sin tocar la aplicación', ok: true },
        { t: 'Un trigger SQL que llama a la API de Kafka', ok: false },
        { t: 'Una réplica de lectura de Postgres', ok: false },
      ], ex: 'Debezium se cuelga del log de transacciones (WAL): captura todos los cambios con su before/after, en orden, sin modificar el código de la app. Ideal para integrar sistemas legados.' },
      { q: 'En Kafka Connect, ¿qué diferencia un connector "source" de un "sink"?', opts: [
        { t: 'Source trae datos DE un sistema externo HACIA Kafka; sink lleva datos DE Kafka HACIA un sistema externo', ok: true },
        { t: 'Source es para JSON y sink para Avro', ok: false },
        { t: 'Source corre en el broker y sink en el cliente', ok: false },
        { t: 'Son sinónimos', ok: false },
      ], ex: 'Debezium-Postgres es un source; un conector S3 o Elasticsearch típico es un sink. Ambos se configuran con JSON vía la API REST de Connect, sin escribir código.' },
      { q: 'Quieres agregar el campo "telefono" (string, sin default) a un esquema con compatibilidad BACKWARD. ¿Qué pasa al registrarlo?', opts: [
        { t: 'Se acepta sin problema', ok: false },
        { t: 'El registry lo rechaza (HTTP 409): un lector con el esquema nuevo no podría leer datos viejos que no traen ese campo', ok: true },
        { t: 'Se acepta pero borra los datos viejos', ok: false },
        { t: 'Se convierte automáticamente en opcional', ok: false },
      ], ex: 'Sin default no hay forma de materializar el campo al leer datos antiguos. Con default: "" o ["null","string"] default null, sí pasa.' },
      { q: 'La dualidad stream-tabla dice que una "tabla" es...', opts: [
        { t: 'Un topic con una sola partición', ok: false },
        { t: 'Un stream compactado por key: el último valor de cada key representa el estado actual', ok: true },
        { t: 'Una base de datos conectada por Connect', ok: false },
        { t: 'Un consumer group con offsets reseteados', ok: false },
      ], ex: 'Tabla = estado actual (último valor por key, como log compaction); stream = la secuencia de cambios de ese estado. Es el corazón conceptual de Kafka Streams y ksqlDB.' },
    ],
  },
  {
    id: 7,
    titulo: 'AWS MSK',
    icono: '☁️',
    nivel: 'Experto',
    readme: 'modulo-07-aws-msk/README.md',
    resumen: `
      <p><b>Amazon MSK ES Apache Kafka</b>, gestionado: AWS opera los brokers (parches,
      reemplazos, storage, multi-AZ), pero el diseño de topics, keys, particiones,
      retries, DLQ e idempotencia <b>siguen siendo tu trabajo</b>.</p>
      <ul>
        <li><b>Serverless</b> (pago por uso, solo IAM, cero operación) vs <b>Provisioned</b> (eliges brokers, configs custom, cargas sostenidas).</li>
        <li>MSK vive <b>dentro de una VPC sin IP pública</b>: tus apps deben estar en la VPC o llegar por VPN/peering.</li>
        <li>Auth recomendada: <b>IAM</b> (puerto 9098), con permisos por topic y por grupo.</li>
      </ul>
      <p>Usa la calculadora del lab para comparar costos y luego valida con el test final.</p>`,
    labs: ['costCalc'],
    quiz: [
      { q: '¿Qué es Amazon MSK?', opts: [
        { t: 'Una alternativa propietaria de AWS incompatible con Kafka', ok: false },
        { t: 'Apache Kafka estándar, gestionado por AWS (brokers, parches, storage, multi-AZ)', ok: true },
        { t: 'Una cola tipo SQS con API de Kafka', ok: false },
        { t: 'Un servicio de streaming de video', ok: false },
      ], ex: 'Por eso todo el curso aplica directo: tu código kafkajs funciona igual, cambiando brokers y autenticación.' },
      { q: '¿Qué SIGUE siendo tu responsabilidad usando MSK?', opts: [
        { t: 'Reemplazar brokers caídos', ok: false },
        { t: 'Parchear la versión de Kafka', ok: false },
        { t: 'El diseño de topics/keys/particiones y la lógica de consumers (retries, DLQ, idempotencia)', ok: true },
        { t: 'Distribuir réplicas entre datacenters', ok: false },
      ], ex: 'MSK te quita la operación de servidores, no el diseño. Los módulos 1-4 de este curso son exactamente lo que MSK NO hace por ti.' },
      { q: '¿Cuándo conviene MSK Serverless frente a Provisioned?', opts: [
        { t: 'Cuando necesitas configs custom del broker', ok: false },
        { t: 'Para empezar, cargas variables o bajas: pagas por uso y no operas nada', ok: true },
        { t: 'Cuando superas 1 GB/s sostenido', ok: false },
        { t: 'Nunca: serverless es solo para pruebas', ok: false },
      ], ex: 'Con throughput alto y sostenido, provisioned sale más barato y permite tuning. La regla: empieza serverless, migra cuando las cuentas lo justifiquen.' },
      { q: 'Tu Lambda no logra conectar al cluster MSK: timeout. ¿La causa más probable?', opts: [
        { t: 'MSK está caído', ok: false },
        { t: 'Networking: no estás en la VPC del cluster o el security group no permite el puerto desde tu SG', ok: true },
        { t: 'El topic no existe', ok: false },
        { t: 'Falta el header de versión de Kafka', ok: false },
      ], ex: 'MSK no tiene IP pública por defecto. El timeout de conexión casi siempre es VPC/SG; los errores de permisos IAM aparecen DESPUÉS de conectar.' },
      { q: 'Conectas bien a MSK con IAM pero al producir recibes "not authorized". ¿Qué falta?', opts: [
        { t: 'Abrir el puerto 9092', ok: false },
        { t: 'El permiso kafka-cluster:WriteData sobre el ARN del topic', ok: true },
        { t: 'Crear el topic con la CLI', ok: false },
        { t: 'Activar TLS', ok: false },
      ], ex: 'IAM en MSK es granular: Connect para entrar, WriteData/ReadData por topic, DescribeGroup/AlterGroup por consumer group.' },
      { q: '¿Qué puerto delata que un cluster MSK usa autenticación IAM?', opts: [
        { t: '9092', ok: false },
        { t: '9094', ok: false },
        { t: '9098', ok: true },
        { t: '8080', ok: false },
      ], ex: '9092 plaintext, 9094 TLS, 9096 SASL/SCRAM, 9098 IAM. Verlo en el bootstrap string te dice qué auth configurar en el cliente.' },
      { q: 'Un costo de MSK provisioned que casi todos olvidan presupuestar:', opts: [
        { t: 'El precio de los topics', ok: false },
        { t: 'La transferencia de datos entre AZs que genera la replicación', ok: true },
        { t: 'Las licencias de Apache Kafka', ok: false },
        { t: 'El costo por consumer group', ok: false },
      ], ex: 'Con RF=3 entre 3 AZs, cada mensaje cruza zonas al replicarse. En clusters con throughput alto, ese data transfer puede superar el costo de los brokers.' },
    ],
  },
];
