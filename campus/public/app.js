// app.js — shell del campus: navegación, laboratorio en vivo contra el Kafka
// real de Docker, y motor de quizzes con reintentos y progreso persistente.

const $ = (sel, ctx = document) => ctx.querySelector(sel);
const main = $('#main');

/* ---------------- Progreso (localStorage) ---------------- */
const PROGRESO_KEY = 'kafka-campus-progreso';
function getProgreso() {
  try { return JSON.parse(localStorage.getItem(PROGRESO_KEY)) || {}; } catch { return {}; }
}
function setProgreso(modId, data) {
  const p = getProgreso();
  p[modId] = { ...(p[modId] || {}), ...data };
  localStorage.setItem(PROGRESO_KEY, JSON.stringify(p));
  pintarSidebar();
}

/* ---------------- Sidebar ---------------- */
function pintarSidebar() {
  const prog = getProgreso();
  const nav = $('#nav-modulos');
  const hash = location.hash || '#/';
  nav.innerHTML = `<a href="#/" class="${hash === '#/' ? 'active' : ''}">🏠 Inicio</a>` +
    MODULES.map((m) => {
      const p = prog[m.id];
      const check = p?.aprobado ? '<span class="check">✅</span>' : (p?.mejorNota != null ? '<span class="check">🔁</span>' : '');
      return `<a href="#/m/${m.id}" class="${hash === `#/m/${m.id}` ? 'active' : ''}">${m.icono} ${m.id}. ${m.titulo} ${check}</a>`;
    }).join('');
  const aprobados = MODULES.filter((m) => prog[m.id]?.aprobado).length;
  $('#progress-fill').style.width = `${(aprobados / MODULES.length) * 100}%`;
  $('#progress-label').textContent = `${aprobados} / ${MODULES.length} módulos aprobados`;
}

/* ---------------- Estado de Kafka (badge del sidebar) ---------------- */
async function pollStatus() {
  const box = $('#kafka-status');
  try {
    const r = await fetch('/api/status').then((x) => x.json());
    box.innerHTML = r.online
      ? `<span class="dot online"></span> Kafka conectado · ${r.brokers.length} broker(s)`
      : `<span class="dot offline"></span> Kafka apagado — <span class="mono">docker compose up -d</span> en algún módulo`;
  } catch {
    box.innerHTML = '<span class="dot offline"></span> Campus sin conexión';
  }
}
setInterval(pollStatus, 5000);
pollStatus();

/* ---------------- Lab en vivo: Kafka real ---------------- */
let sseActual = null;
function cerrarSSE() { if (sseActual) { sseActual.close(); sseActual = null; } }

const LABS_VIVOS = {
  kafkaLive: {
    titulo: '🔴 Laboratorio en vivo: tu Kafka real',
    hint: 'Esto NO es una simulación: habla con el Kafka de Docker. Crea un topic, produce mensajes con distintas keys y míralos llegar en vivo con su partición y offset.',
    render(root) {
      const ui = document.createElement('div');
      ui.innerHTML = `
        <div class="row">
          <select id="kl-topic" style="min-width:200px"><option value="">— elige un topic —</option></select>
          <button id="kl-refresh" class="secondary">↻ Topics</button>
          <input id="kl-nuevo" placeholder="nuevo topic" style="width:140px" />
          <select id="kl-parts"><option>3</option><option>1</option><option>6</option></select>
          <button id="kl-crear">Crear</button>
        </div>
        <div class="row">
          <input id="kl-key" placeholder="key (opcional)" style="width:160px" />
          <input id="kl-value" placeholder="valor del mensaje" style="flex:1" />
          <button id="kl-send">Producir →</button>
        </div>
        <div id="kl-info" class="hint"></div>
        <div class="row">
          <button id="kl-live" class="secondary">▶ Consumir en vivo</button>
          <button id="kl-stop" class="secondary" disabled>⏹ Detener</button>
        </div>
        <div class="live-msgs"><table id="kl-tabla"><thead><tr><th>Partición</th><th>Offset</th><th>Key</th><th>Valor</th></tr></thead><tbody></tbody></table></div>`;
      root.appendChild(ui);
      const info = $('#kl-info', ui);

      async function cargarTopics() {
        try {
          const r = await fetch('/api/topics').then((x) => x.json());
          if (r.error) { info.innerHTML = `<span class="badge err">Kafka no disponible: levanta un docker compose</span>`; return; }
          const sel = $('#kl-topic', ui);
          const actual = sel.value;
          sel.innerHTML = '<option value="">— elige un topic —</option>' +
            r.topics.map((t) => `<option value="${t.name}" ${t.name === actual ? 'selected' : ''}>${t.name} (${t.partitions}p)</option>`).join('');
          info.textContent = r.topics.length ? '' : 'No hay topics aún: crea uno aquí mismo.';
        } catch { info.innerHTML = '<span class="badge err">El servidor del campus no responde</span>'; }
      }
      cargarTopics();

      $('#kl-refresh', ui).onclick = cargarTopics;
      $('#kl-crear', ui).onclick = async () => {
        const name = $('#kl-nuevo', ui).value.trim();
        if (!name) return;
        const r = await fetch('/api/topics', { method: 'POST', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify({ name, partitions: $('#kl-parts', ui).value }) }).then((x) => x.json());
        info.innerHTML = r.error ? `<span class="badge err">${r.error}</span>` : `<span class="badge ok">Topic "${name}" listo</span>`;
        cargarTopics();
      };
      $('#kl-send', ui).onclick = async () => {
        const topic = $('#kl-topic', ui).value;
        if (!topic) { info.innerHTML = '<span class="badge warn">Elige un topic primero</span>'; return; }
        const r = await fetch('/api/produce', { method: 'POST', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify({ topic, key: $('#kl-key', ui).value || null, value: $('#kl-value', ui).value || '(vacío)' }) }).then((x) => x.json());
        info.innerHTML = r.error ? `<span class="badge err">${r.error}</span>` : `<span class="badge ok">→ partición ${r.partition}, offset ${r.offset}</span> <span class="hint">prueba la misma key varias veces: misma partición siempre</span>`;
      };
      $('#kl-live', ui).onclick = () => {
        const topic = $('#kl-topic', ui).value;
        if (!topic) { info.innerHTML = '<span class="badge warn">Elige un topic primero</span>'; return; }
        cerrarSSE();
        const tbody = $('#kl-tabla tbody', ui);
        tbody.innerHTML = '';
        sseActual = new EventSource(`/api/consume/${encodeURIComponent(topic)}`);
        sseActual.onmessage = (e) => {
          const m = JSON.parse(e.data);
          const tr = document.createElement('tr');
          tr.innerHTML = `<td>p${m.partition}</td><td>${m.offset}</td><td>${m.key ?? '—'}</td><td class="mono">${(m.value || '').replace(/</g, '&lt;')}</td>`;
          tbody.prepend(tr);
          while (tbody.children.length > 50) tbody.lastChild.remove();
        };
        sseActual.addEventListener('error', () => { info.innerHTML = '<span class="badge err">Stream cortado</span>'; });
        $('#kl-live', ui).disabled = true;
        $('#kl-stop', ui).disabled = false;
        info.innerHTML = `<span class="badge info">consumiendo "${topic}" desde el inicio…</span>`;
      };
      $('#kl-stop', ui).onclick = () => { cerrarSSE(); $('#kl-live', ui).disabled = false; $('#kl-stop', ui).disabled = true; };
    },
  },

  lagPanel: {
    titulo: '📊 Lab en vivo: lag de consumer groups',
    hint: 'Con el proyecto del módulo 3 corriendo, elige un grupo (inventario, notificaciones) y un topic. Mata un worker, genera pedidos y observa el lag crecer; relánzalo y míralo drenarse.',
    render(root) {
      const ui = document.createElement('div');
      ui.innerHTML = `
        <div class="row">
          <select id="lg-group" style="min-width:170px"><option value="">— grupo —</option></select>
          <select id="lg-topic" style="min-width:170px"><option value="">— topic —</option></select>
          <button id="lg-ver">Ver lag</button>
          <label><input type="checkbox" id="lg-auto" /> auto (3s)</label>
        </div>
        <div id="lg-out"></div>`;
      root.appendChild(ui);
      let timer = null;

      (async () => {
        try {
          const [g, t] = await Promise.all([
            fetch('/api/groups').then((x) => x.json()),
            fetch('/api/topics').then((x) => x.json()),
          ]);
          if (g.groups) $('#lg-group', ui).innerHTML += g.groups.map((x) => `<option>${x}</option>`).join('');
          if (t.topics) $('#lg-topic', ui).innerHTML += t.topics.map((x) => `<option>${x.name}</option>`).join('');
        } catch { /* kafka apagado */ }
      })();

      async function ver() {
        const group = $('#lg-group', ui).value, topic = $('#lg-topic', ui).value;
        if (!group || !topic) return;
        const r = await fetch(`/api/lag?group=${encodeURIComponent(group)}&topic=${encodeURIComponent(topic)}`).then((x) => x.json());
        const out = $('#lg-out', ui);
        if (r.error) { out.innerHTML = `<span class="badge err">${r.error}</span>`; return; }
        out.innerHTML = `<p>Lag total: <span class="badge ${r.totalLag > 0 ? 'warn' : 'ok'}">${r.totalLag}</span></p>
          <table><thead><tr><th>Partición</th><th>Log end</th><th>Confirmado</th><th>Lag</th></tr></thead>
          <tbody>${r.partitions.map((p) => `<tr><td>p${p.partition}</td><td>${p.logEnd}</td><td>${p.committed}</td><td>${p.lag > 0 ? `<b style="color:var(--warn)">${p.lag}</b>` : p.lag}</td></tr>`).join('')}</tbody></table>`;
      }
      $('#lg-ver', ui).onclick = ver;
      $('#lg-auto', ui).onchange = (e) => {
        clearInterval(timer);
        if (e.target.checked) timer = setInterval(ver, 3000);
      };
    },
  },
};

/* ---------------- Quiz ---------------- */
function shuffle(arr) {
  const a = [...arr];
  for (let i = a.length - 1; i > 0; i--) {
    const j = Math.floor(Math.random() * (i + 1));
    [a[i], a[j]] = [a[j], a[i]];
  }
  return a;
}

function renderQuiz(mod, root) {
  const APROBAR = 80;
  root.innerHTML = '';
  const card = document.createElement('div');
  card.className = 'card';
  const prog = getProgreso()[mod.id];
  card.innerHTML = `<h4>📝 Test del módulo ${mod.id} — ${mod.quiz.length} preguntas</h4>
    <p class="hint">Necesitas ${APROBAR}% para aprobar. Puedes repetirlo las veces que quieras: las preguntas y opciones se barajan en cada intento.${prog?.mejorNota != null ? ` Mejor nota hasta ahora: <b>${prog.mejorNota}%</b>${prog.aprobado ? ' ✅' : ''}` : ''}</p>
    <div id="quiz-body"></div>`;
  root.appendChild(card);
  const body = $('#quiz-body', card);

  const preguntas = shuffle(mod.quiz).map((q) => ({ ...q, opts: shuffle(q.opts) }));

  body.innerHTML = preguntas.map((q, i) => `
    <div class="quiz-q" data-q="${i}">
      <div class="enunciado">${i + 1}. ${q.q}</div>
      ${q.opts.map((o, j) => `<label class="quiz-opt" data-ok="${o.ok}"><input type="radio" name="q${i}" value="${j}" /> ${o.t}</label>`).join('')}
      <div class="quiz-explica" style="display:none">💡 ${q.ex}</div>
    </div>`).join('') +
    `<div class="row"><button id="quiz-enviar">Calificar test</button><span id="quiz-falta" class="hint"></span></div>`;

  $('#quiz-enviar', body).onclick = () => {
    const sinResponder = preguntas.filter((_, i) => !body.querySelector(`input[name=q${i}]:checked`)).length;
    if (sinResponder) {
      $('#quiz-falta', body).textContent = `Te faltan ${sinResponder} pregunta(s) por responder.`;
      return;
    }
    let correctas = 0;
    preguntas.forEach((q, i) => {
      const bloque = body.querySelector(`[data-q="${i}"]`);
      const marcada = bloque.querySelector('input:checked').closest('.quiz-opt');
      const esCorrecta = marcada.dataset.ok === 'true';
      if (esCorrecta) correctas++;
      bloque.querySelectorAll('.quiz-opt').forEach((opt) => {
        if (opt.dataset.ok === 'true') opt.classList.add('correct');
        opt.querySelector('input').disabled = true;
      });
      if (!esCorrecta) marcada.classList.add('wrong');
      bloque.querySelector('.quiz-explica').style.display = 'block';
    });
    const nota = Math.round((correctas / preguntas.length) * 100);
    const paso = nota >= APROBAR;
    const previo = getProgreso()[mod.id] || {};
    setProgreso(mod.id, { mejorNota: Math.max(nota, previo.mejorNota || 0), aprobado: previo.aprobado || paso });

    const resumen = document.createElement('div');
    resumen.className = `quiz-resultado ${paso ? 'pass' : 'fail'}`;
    resumen.innerHTML = `<div class="nota">${nota}%</div>
      <p>${correctas} de ${preguntas.length} correctas — ${paso ? '🎉 ¡Módulo aprobado! Revisa abajo las explicaciones y sigue al próximo.' : `Necesitas ${APROBAR}%. Repasa las explicaciones marcadas abajo y reinténtalo.`}</p>
      <button id="quiz-retry" class="${paso ? 'secondary' : ''}">🔁 Repetir test</button>
      ${paso && mod.id < MODULES.length ? `<a href="#/m/${mod.id + 1}" class="btn" style="margin-left:8px;text-decoration:none">Siguiente módulo →</a>` : ''}`;
    body.prepend(resumen);
    resumen.scrollIntoView({ behavior: 'smooth', block: 'center' });
    $('#quiz-retry', resumen).onclick = () => renderQuiz(mod, root);
    $('#quiz-enviar', body).style.display = 'none';
  };
}

/* ---------------- Páginas ---------------- */
function paginaHome() {
  const prog = getProgreso();
  main.innerHTML = `
    <h2>⚡ Kafka Campus</h2>
    <p class="subtitle">Curso interactivo de Apache Kafka (y AWS MSK), 100% local con Docker.</p>
    <div class="card">
      <h4>Cómo funciona</h4>
      <ol>
        <li>Cada módulo tiene <b>teoría resumida</b> (la versión completa está en el README de su carpeta).</li>
        <li><b>Simuladores</b> para tocar los conceptos, y <b>laboratorios en vivo</b> que hablan con tu Kafka real de Docker.</li>
        <li>Un <b>test</b> al final: 80% para aprobar, reintentos ilimitados, progreso guardado en tu navegador.</li>
      </ol>
      <p class="hint">Para los labs en vivo: <code>cd modulo-01-fundamentos && docker compose up -d</code> (mira el indicador abajo a la izquierda).</p>
    </div>
    <div class="home-grid">
      ${MODULES.map((m) => `
        <a class="card" href="#/m/${m.id}">
          <h4>${m.icono} Módulo ${m.id}: ${m.titulo} ${prog[m.id]?.aprobado ? '✅' : ''}</h4>
          <span class="nivel">${m.nivel}${prog[m.id]?.mejorNota != null ? ` · mejor nota: ${prog[m.id].mejorNota}%` : ''}</span>
        </a>`).join('')}
    </div>`;
}

function paginaModulo(id) {
  const mod = MODULES.find((m) => m.id === id);
  if (!mod) { location.hash = '#/'; return; }
  cerrarSSE();
  main.innerHTML = `
    <h2>${mod.icono} Módulo ${mod.id}: ${mod.titulo}</h2>
    <p class="subtitle">${mod.nivel} · <a href="https://github.com" onclick="return false" style="color:var(--info)" title="${mod.readme}">README completo: curso-kafka/${mod.readme}</a></p>
    <div class="card">${mod.resumen}</div>
    <h3>🧪 Laboratorios</h3>
    <div id="labs"></div>
    <h3>✅ Validación de conocimientos</h3>
    <div id="quiz"></div>`;

  const labsRoot = $('#labs');
  mod.labs.forEach((labId) => {
    const lab = SIMS[labId] || LABS_VIVOS[labId];
    if (!lab) return;
    const card = document.createElement('div');
    card.className = 'card';
    card.innerHTML = `<h4>${lab.titulo}</h4><p class="hint">${lab.hint}</p>`;
    labsRoot.appendChild(card);
    lab.render(card);
  });

  renderQuiz(mod, $('#quiz'));
}

/* ---------------- Router ---------------- */
function router() {
  const hash = location.hash || '#/';
  const m = hash.match(/^#\/m\/(\d+)$/);
  if (m) paginaModulo(Number(m[1]));
  else paginaHome();
  pintarSidebar();
  window.scrollTo(0, 0);
}
window.addEventListener('hashchange', router);
router();
