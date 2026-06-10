// sims.js — laboratorios interactivos. Cada simulador es una función que
// recibe un contenedor y monta su UI. Se registran en el objeto SIMS.

const SIMS = {};

function el(html) {
  const t = document.createElement('template');
  t.innerHTML = html.trim();
  return t.content.firstChild;
}

function logLine(cont, texto, clase = '') {
  const d = document.createElement('div');
  d.className = clase;
  d.textContent = texto;
  cont.prepend(d);
  while (cont.children.length > 40) cont.lastChild.remove();
}

// Hash simple (djb2) — ilustrativo del murmur2 real de Kafka
function hashKey(key) {
  let h = 5381;
  for (let i = 0; i < key.length; i++) h = ((h << 5) + h + key.charCodeAt(i)) >>> 0;
  return h;
}

/* ================= 1. Simulador de particiones ================= */
SIMS.partitionSim = {
  titulo: '🎯 Simulador: ¿a qué partición va mi mensaje?',
  hint: 'Escribe una key y envía. Comprueba que la MISMA key cae SIEMPRE en la misma partición, y que sin key se reparte. Luego cambia el número de particiones y observa cómo se re-mapean las keys (por esto no se aumentan particiones a la ligera).',
  render(root) {
    let nParts = 3;
    let contador = 0;
    const ui = el(`<div>
      <div class="row">
        <input id="ps-key" placeholder="key (ej: cliente-7) — vacío = sin key" style="flex:1" />
        <select id="ps-n"><option>3</option><option>4</option><option>6</option></select>
        <button id="ps-send">Enviar mensaje</button>
        <button id="ps-clear" class="secondary">Limpiar</button>
      </div>
      <div id="ps-formula" class="hint mono"></div>
      <div class="sim-lanes" id="ps-lanes"></div>
    </div>`);
    root.appendChild(ui);
    const lanes = ui.querySelector('#ps-lanes');
    const formula = ui.querySelector('#ps-formula');

    function dibujarLanes() {
      lanes.innerHTML = '';
      for (let i = 0; i < nParts; i++) {
        lanes.appendChild(el(`<div class="lane" data-p="${i}"><h5>Partición ${i}</h5></div>`));
      }
    }
    dibujarLanes();

    ui.querySelector('#ps-n').onchange = (e) => {
      nParts = Number(e.target.value);
      dibujarLanes();
      formula.textContent = `⚠️ Particiones cambiadas a ${nParts}: las mismas keys ahora pueden caer en otra partición (hash % ${nParts}).`;
    };
    ui.querySelector('#ps-clear').onclick = dibujarLanes;
    ui.querySelector('#ps-send').onclick = () => {
      const key = ui.querySelector('#ps-key').value.trim();
      let p;
      if (key) {
        p = hashKey(key) % nParts;
        formula.textContent = `hash("${key}") % ${nParts} = ${hashKey(key)} % ${nParts} = partición ${p}`;
      } else {
        p = contador % nParts; // round-robin
        formula.textContent = `sin key → round-robin → partición ${p}`;
      }
      contador++;
      const lane = lanes.querySelector(`[data-p="${p}"]`);
      lane.appendChild(el(`<div class="msg-chip"><b>${key || '(sin key)'}</b> · offset ${lane.children.length - 1}</div>`));
    };
  },
};

/* ================= 2. Simulador de consumer groups / rebalance ================= */
SIMS.rebalanceSim = {
  titulo: '⚖️ Simulador: reparto de particiones y rebalance',
  hint: 'Agrega y quita consumers del grupo. Observa cómo se reasignan las particiones (rebalance), y qué pasa cuando hay más consumers que particiones.',
  render(root) {
    let nParts = 6;
    let consumers = ['C1', 'C2'];
    const colores = ['#2dd4a7', '#5aa9f5', '#f5a623', '#e879f9', '#f06464', '#a3e635', '#fb923c', '#22d3ee'];
    const ui = el(`<div>
      <div class="row">
        <label>Particiones: <select id="rb-parts"><option>3</option><option selected>6</option><option>12</option></select></label>
        <button id="rb-add">+ Agregar consumer</button>
        <button id="rb-del" class="danger">− Matar un consumer</button>
      </div>
      <div id="rb-estado" class="hint"></div>
      <div class="consumer-grid" id="rb-grid"></div>
      <div class="sim-log" id="rb-log"></div>
    </div>`);
    root.appendChild(ui);
    const grid = ui.querySelector('#rb-grid');
    const estado = ui.querySelector('#rb-estado');
    const log = ui.querySelector('#rb-log');

    function render() {
      grid.innerHTML = '';
      for (let p = 0; p < nParts; p++) {
        const owner = consumers.length ? consumers[p % consumers.length] : null;
        const idx = owner ? consumers.indexOf(owner) : -1;
        grid.appendChild(el(`<div class="partition-box">
          P${p}
          <div class="owner" style="color:${owner ? colores[idx % colores.length] : '#555'}">${owner || '⚠️ sin dueño'}</div>
        </div>`));
      }
      const ociosos = Math.max(0, consumers.length - nParts);
      estado.innerHTML = `Grupo con <b>${consumers.length}</b> consumer(s) sobre <b>${nParts}</b> particiones.` +
        (ociosos ? ` <span class="badge warn">${ociosos} consumer(s) ociosos — más miembros que particiones</span>` : '') +
        (!consumers.length ? ' <span class="badge err">Grupo vacío: el lag crece, nadie consume</span>' : '');
    }

    ui.querySelector('#rb-parts').onchange = (e) => { nParts = Number(e.target.value); logLine(log, `Topic ahora con ${nParts} particiones`, 'warn'); render(); };
    ui.querySelector('#rb-add').onclick = () => {
      const nombre = 'C' + (consumers.length ? Math.max(...consumers.map((c) => Number(c.slice(1)))) + 1 : 1);
      consumers.push(nombre);
      logLine(log, `▶ ${nombre} se une al grupo → REBALANCE: particiones reasignadas`, 'ok');
      render();
    };
    ui.querySelector('#rb-del').onclick = () => {
      if (!consumers.length) return;
      const muerto = consumers[Math.floor(Math.random() * consumers.length)];
      consumers = consumers.filter((c) => c !== muerto);
      logLine(log, `💥 ${muerto} crashea → REBALANCE: sus particiones pasan a los vivos`, 'err');
      render();
    };
    render();
  },
};

/* ================= 3. Simulador de garantías de entrega ================= */
SIMS.deliverySim = {
  titulo: '📬 Simulador: garantías de entrega (¿cuándo confirmo el offset?)',
  hint: 'Elige la estrategia de commit, procesa mensajes y provoca un crash en el peor momento. Comprueba con tus propios ojos cuándo se PIERDE un mensaje y cuándo se DUPLICA.',
  render(root) {
    let estrategia = 'despues';
    let offsetCommit = 0; // siguiente offset a leer
    let leyendo = null;   // offset en proceso
    let procesados = [];  // offsets ya aplicados al "negocio"
    const ui = el(`<div>
      <div class="row">
        <label><input type="radio" name="dl-est" value="despues" checked /> Commit DESPUÉS de procesar (at-least-once)</label>
        <label><input type="radio" name="dl-est" value="antes" /> Commit ANTES de procesar (at-most-once)</label>
      </div>
      <div class="row">
        <button id="dl-step">Recibir y procesar siguiente</button>
        <button id="dl-crash" class="danger" disabled>💥 Crash a mitad del procesamiento</button>
        <button id="dl-reset" class="secondary">Reiniciar simulación</button>
      </div>
      <div class="row hint">
        <span>Offset confirmado: <b id="dl-off">0</b></span>
        <span>· Procesados por el negocio: <b id="dl-proc">—</b></span>
      </div>
      <div class="sim-log" id="dl-log"></div>
    </div>`);
    root.appendChild(ui);
    const log = ui.querySelector('#dl-log');
    const btnCrash = ui.querySelector('#dl-crash');

    function pintar() {
      ui.querySelector('#dl-off').textContent = offsetCommit;
      const counts = {};
      procesados.forEach((o) => { counts[o] = (counts[o] || 0) + 1; });
      ui.querySelector('#dl-proc').textContent = procesados.length
        ? Object.entries(counts).map(([o, c]) => `#${o}${c > 1 ? ` ×${c} ⚠️` : ''}`).join(', ')
        : '—';
    }

    ui.querySelectorAll('[name=dl-est]').forEach((r) => { r.onchange = () => { estrategia = r.value; }; });

    ui.querySelector('#dl-step').onclick = () => {
      if (leyendo !== null) {
        // completar el procesamiento pendiente
        procesados.push(leyendo);
        if (estrategia === 'despues') { offsetCommit = leyendo + 1; logLine(log, `✔ mensaje #${leyendo} procesado → commit del offset ${leyendo + 1}`, 'ok'); }
        else logLine(log, `✔ mensaje #${leyendo} procesado (el offset ya estaba confirmado)`, 'ok');
        leyendo = null; btnCrash.disabled = true; pintar(); return;
      }
      leyendo = offsetCommit;
      if (estrategia === 'antes') { offsetCommit = leyendo + 1; logLine(log, `↓ recibo #${leyendo} → COMMIT INMEDIATO (offset ${offsetCommit}) → empiezo a procesar...`, 'warn'); }
      else logLine(log, `↓ recibo #${leyendo} → procesando... (commit pendiente)`, '');
      btnCrash.disabled = false; pintar();
    };

    btnCrash.onclick = () => {
      if (leyendo === null) return;
      logLine(log, `💥 CRASH con el mensaje #${leyendo} a medias. Reiniciando consumer...`, 'err');
      if (estrategia === 'antes') logLine(log, `☠️ Al reiniciar se lee desde ${offsetCommit}: el mensaje #${leyendo} SE PERDIÓ (at-most-once)`, 'err');
      else logLine(log, `♻️ Al reiniciar se lee desde ${offsetCommit}: el mensaje #${leyendo} SE RE-ENTREGA → si ya tuvo efectos parciales, hay DUPLICADO (at-least-once)`, 'warn');
      leyendo = null; btnCrash.disabled = true; pintar();
    };

    ui.querySelector('#dl-reset').onclick = () => { offsetCommit = 0; leyendo = null; procesados = []; log.innerHTML = ''; btnCrash.disabled = true; pintar(); };
    pintar();
  },
};

/* ================= 4. Simulador retry + DLQ ================= */
SIMS.retryDlqSim = {
  titulo: '🛟 Simulador: retry + Dead Letter Queue',
  hint: 'Envía pagos válidos y corruptos. Mira cómo el corrupto viaja por pagos → retry (×3) → DLQ sin bloquear jamás a los pagos válidos que vienen detrás.',
  render(root) {
    const MAX = 3;
    const ui = el(`<div>
      <div class="row">
        <button id="rd-ok">Enviar pago válido</button>
        <button id="rd-bad" class="danger">Enviar pago corrupto ☠️</button>
        <button id="rd-clear" class="secondary">Limpiar</button>
      </div>
      <div class="sim-lanes">
        <div class="lane" id="rd-main"><h5>pagos</h5></div>
        <div class="lane" id="rd-retry"><h5>pagos.retry</h5></div>
        <div class="lane" id="rd-dlq"><h5>pagos.dlq 🚨</h5></div>
        <div class="lane" id="rd-done"><h5>✅ procesados</h5></div>
      </div>
      <div class="sim-log" id="rd-log"></div>
    </div>`);
    root.appendChild(ui);
    const log = ui.querySelector('#rd-log');
    let seq = 0;
    const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

    async function flujo(corrupto) {
      const id = `pago-${++seq}`;
      const clase = corrupto ? 'poison' : '';
      const chip = el(`<div class="msg-chip ${clase}">${id}${corrupto ? ' ☠️' : ''}</div>`);
      ui.querySelector('#rd-main').appendChild(chip);
      await sleep(700);
      if (!corrupto) {
        chip.remove();
        ui.querySelector('#rd-done').appendChild(el(`<div class="msg-chip">${id} ✓</div>`));
        logLine(log, `💰 ${id} procesado a la primera`, 'ok');
        return;
      }
      logLine(log, `❌ ${id} falla en "pagos" → va a retry (la partición SIGUE avanzando)`, 'warn');
      chip.remove();
      for (let intento = 1; intento <= MAX; intento++) {
        const rc = el(`<div class="msg-chip retry">${id} · retry-count: ${intento}</div>`);
        ui.querySelector('#rd-retry').appendChild(rc);
        await sleep(800);
        rc.remove();
        if (intento < MAX) logLine(log, `❌ ${id} falla de nuevo (intento ${intento}/${MAX})`, 'warn');
      }
      ui.querySelector('#rd-dlq').appendChild(el(`<div class="msg-chip poison">${id} · intentos: ${MAX}</div>`));
      logLine(log, `🚨 ${id} agotó ${MAX} intentos → DLQ. Alerta al equipo, revisión humana.`, 'err');
    }

    ui.querySelector('#rd-ok').onclick = () => flujo(false);
    ui.querySelector('#rd-bad').onclick = () => flujo(true);
    ui.querySelector('#rd-clear').onclick = () => { ['rd-main', 'rd-retry', 'rd-dlq', 'rd-done'].forEach((i) => { ui.querySelector('#' + i).querySelectorAll('.msg-chip').forEach((c) => c.remove()); }); log.innerHTML = ''; };
  },
};

/* ================= 5. Simulador de cluster / failover ================= */
SIMS.failoverSim = {
  titulo: '🏗️ Simulador: cluster de 3 brokers, replicación y failover',
  hint: 'Topic "critico" con 3 particiones, RF=3, min.insync.replicas=2. Mata brokers y produce con acks=all. Verás la elección de nuevo leader, el ISR encogerse, y a Kafka rechazar escrituras cuando no puede garantizar durabilidad.',
  render(root) {
    // réplicas[particion] = [brokers]; el leader es la primera réplica VIVA
    const replicas = { 0: [1, 2, 3], 1: [2, 3, 1], 2: [3, 1, 2] };
    const vivos = new Set([1, 2, 3]);
    const MIN_ISR = 2;
    const ui = el(`<div>
      <div class="sim-lanes" id="fo-brokers"></div>
      <div class="row" style="margin-top:12px">
        <button id="fo-produce">Producir con acks=all</button>
        <span id="fo-isr" class="hint"></span>
      </div>
      <div class="sim-log" id="fo-log"></div>
    </div>`);
    root.appendChild(ui);
    const cont = ui.querySelector('#fo-brokers');
    const log = ui.querySelector('#fo-log');

    function leader(p) { return replicas[p].find((b) => vivos.has(b)) ?? null; }
    function isr(p) { return replicas[p].filter((b) => vivos.has(b)); }

    function render() {
      cont.innerHTML = '';
      [1, 2, 3].forEach((b) => {
        const dead = !vivos.has(b);
        const card = el(`<div class="broker-card ${dead ? 'dead' : ''}">
          <h5>Broker ${b}</h5>
          <div>${[0, 1, 2].map((p) => {
            const esLeader = leader(p) === b;
            const enReplicas = replicas[p].includes(b);
            if (!enReplicas) return '';
            return `<span class="replica ${esLeader ? 'leader' : ''} ${dead ? 'out' : ''}">P${p}${esLeader ? ' 👑' : ''}</span>`;
          }).join('')}</div>
          <div style="margin-top:10px"><button class="${dead ? '' : 'danger'}" data-b="${b}">${dead ? 'Revivir' : 'Matar'}</button></div>
        </div>`);
        cont.appendChild(card);
      });
      ui.querySelector('#fo-isr').innerHTML = [0, 1, 2]
        .map((p) => `P${p}: ISR=[${isr(p).join(',')}]`)
        .join(' · ') + ` · min.insync=${MIN_ISR}`;
      cont.querySelectorAll('button[data-b]').forEach((btn) => {
        btn.onclick = () => {
          const b = Number(btn.dataset.b);
          if (vivos.has(b)) {
            vivos.delete(b);
            logLine(log, `💥 Broker ${b} caído.`, 'err');
            [0, 1, 2].forEach((p) => {
              if (replicas[p][0] === b || !isr(p).includes(b)) {
                const nuevo = leader(p);
                if (nuevo && replicas[p].indexOf(b) === 0) logLine(log, `  ↪ P${p}: failover, nuevo leader = broker ${nuevo} (elegido del ISR)`, 'warn');
              }
            });
          } else {
            vivos.add(b);
            logLine(log, `🟢 Broker ${b} de vuelta: replica lo perdido y reingresa a los ISR.`, 'ok');
          }
          render();
        };
      });
    }

    ui.querySelector('#fo-produce').onclick = () => {
      [0, 1, 2].forEach((p) => {
        const n = isr(p).length;
        if (n >= MIN_ISR) logLine(log, `✔ P${p}: escritura confirmada por ${n} réplicas in-sync`, 'ok');
        else if (n >= 1) logLine(log, `✖ P${p}: NOT_ENOUGH_REPLICAS (ISR=${n} < ${MIN_ISR}) — Kafka rechaza antes que arriesgar datos`, 'err');
        else logLine(log, `✖ P${p}: OFFLINE — sin ninguna réplica viva`, 'err');
      });
    };
    render();
  },
};

/* ================= 6. Simulador de evolución de esquemas ================= */
SIMS.schemaSim = {
  titulo: '🧬 Simulador: ¿este cambio de esquema es compatible?',
  hint: 'Elige un cambio sobre el esquema "Cliente" y un modo de compatibilidad. El simulador actúa como el Schema Registry: acepta o rechaza, y te explica por qué.',
  render(root) {
    const cambios = {
      addDefault: { label: 'Agregar campo CON default (telefono, default: "")', back: true, fwd: true },
      addNoDefault: { label: 'Agregar campo SIN default (telefono: string)', back: false, fwd: true },
      delDefault: { label: 'Eliminar un campo que tenía default (email)', back: true, fwd: true },
      delNoDefault: { label: 'Eliminar un campo SIN default (nombre)', back: true, fwd: false },
      rename: { label: 'Renombrar campo (nombre → nombreCompleto)', back: false, fwd: false },
      retype: { label: 'Cambiar tipo (clienteId: string → int)', back: false, fwd: false },
    };
    const ui = el(`<div>
      <pre class="mono hint" style="background:var(--bg-input);padding:10px;border-radius:8px">record Cliente {
  clienteId: string
  nombre: string
  nivel: enum [BRONCE, PLATA, ORO]
  email: union[null, string] = null   // con default
}</pre>
      <div class="row">
        <select id="sc-cambio" style="flex:1">${Object.entries(cambios).map(([k, v]) => `<option value="${k}">${v.label}</option>`).join('')}</select>
        <select id="sc-modo"><option>BACKWARD</option><option>FORWARD</option><option>FULL</option></select>
        <button id="sc-check">Registrar esquema</button>
      </div>
      <div id="sc-result"></div>
    </div>`);
    root.appendChild(ui);

    ui.querySelector('#sc-check').onclick = () => {
      const c = cambios[ui.querySelector('#sc-cambio').value];
      const modo = ui.querySelector('#sc-modo').value;
      const pasa = modo === 'BACKWARD' ? c.back : modo === 'FORWARD' ? c.fwd : c.back && c.fwd;
      const res = ui.querySelector('#sc-result');
      const detalle = {
        BACKWARD: 'lectores con el esquema NUEVO deben poder leer datos VIEJOS',
        FORWARD: 'lectores con el esquema VIEJO deben poder leer datos NUEVOS',
        FULL: 'debe cumplirse en ambos sentidos',
      }[modo];
      res.innerHTML = pasa
        ? `<div class="quiz-resultado pass" style="padding:14px"><b>✅ 200 OK — esquema registrado (versión nueva)</b><div class="hint">Compatible en modo ${modo}: ${detalle}.</div></div>`
        : `<div class="quiz-resultado fail" style="padding:14px"><b>❌ 409 Conflict — el registry RECHAZA el esquema</b><div class="hint">Incompatible en modo ${modo}: ${detalle}, y este cambio lo rompe. Así se evita romper consumers en producción.</div></div>`;
    };
  },
};

/* ================= 7. Calculadora de costos MSK ================= */
SIMS.costCalc = {
  titulo: '💸 Calculadora: MSK Serverless vs Provisioned (aproximada)',
  hint: 'Mueve el throughput y compara. Precios aproximados de us-east-1 para desarrollar intuición — verifica siempre en la calculadora oficial de AWS.',
  render(root) {
    const ui = el(`<div>
      <div class="row">
        <label>Ingesta promedio: <b id="cc-mb">5</b> MB/s</label>
        <input type="range" id="cc-rate" min="1" max="100" value="5" style="flex:1" />
      </div>
      <div class="row">
        <label>Retención: <select id="cc-ret"><option value="1">1 día</option><option value="7" selected>7 días</option><option value="30">30 días</option></select></label>
      </div>
      <table>
        <tr><th></th><th>MSK Serverless</th><th>Provisioned (3 × m7g.large)</th></tr>
        <tr><td>Cómputo/cluster</td><td id="cc-s1">—</td><td id="cc-p1">—</td></tr>
        <tr><td>Throughput/storage</td><td id="cc-s2">—</td><td id="cc-p2">—</td></tr>
        <tr><th>Total mensual aprox.</th><th id="cc-st">—</th><th id="cc-pt">—</th></tr>
      </table>
      <div id="cc-veredicto" class="hint"></div>
    </div>`);
    root.appendChild(ui);
    const f = (n) => '$' + Math.round(n).toLocaleString('en-US');

    function calc() {
      const mbs = Number(ui.querySelector('#cc-rate').value);
      const retDias = Number(ui.querySelector('#cc-ret').value);
      ui.querySelector('#cc-mb').textContent = mbs;
      const H = 730; // horas/mes
      const gbMes = mbs * 3600 * 24 * 30 / 1024; // GB ingeridos al mes
      const gbAlmacenados = mbs * 3600 * 24 * retDias / 1024;

      // Serverless: $0.75/h cluster + ~$0.10/GB in + ~$0.05/GB out + $0.10/GB-mes storage
      const sCluster = 0.75 * H;
      const sDatos = gbMes * 0.10 + gbMes * 0.05 + gbAlmacenados * 0.10;
      // Provisioned: 3 × $0.204/h + storage $0.10/GB-mes (RF3) + ~transfer entre AZ $0.02/GB ×2 copias
      const pBrokers = 3 * 0.204 * H;
      const pDatos = gbAlmacenados * 3 * 0.10 + gbMes * 2 * 0.02;

      ui.querySelector('#cc-s1').textContent = f(sCluster);
      ui.querySelector('#cc-s2').textContent = f(sDatos);
      ui.querySelector('#cc-st').textContent = f(sCluster + sDatos);
      ui.querySelector('#cc-p1').textContent = f(pBrokers);
      ui.querySelector('#cc-p2').textContent = f(pDatos) + ' (incluye replicación entre AZs)';
      ui.querySelector('#cc-pt').textContent = f(pBrokers + pDatos);
      const dif = (sCluster + sDatos) - (pBrokers + pDatos);
      ui.querySelector('#cc-veredicto').innerHTML = dif > 0
        ? `Con esta carga, <b>provisioned</b> sale ~${f(dif)}/mes más barato — pero tú operas el dimensionamiento. Nota cómo el transfer entre AZs pesa al crecer.`
        : `Con esta carga, <b>serverless</b> sale ~${f(-dif)}/mes más barato y con cero operación. La regla del curso: empieza serverless.`;
    }
    ui.querySelector('#cc-rate').oninput = calc;
    ui.querySelector('#cc-ret').onchange = calc;
    calc();
  },
};
