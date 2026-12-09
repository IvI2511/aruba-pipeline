/* Panel del pipeline: lee los eventos de progreso (/api/eventos) y los anima. El mismo código sirve para seguir una
   ejecución en vivo y para reproducir una pasada (los eventos guardan su hora: se reproducen con los huecos acotados). */
"use strict";
const $ = (s) => document.querySelector(s);
const esc = (t) => String(t ?? "").replace(/[&<>"]/g, (c) => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;" })[c]);
const fmt = (n) => (n == null ? "-" : Number(n).toLocaleString("es-ES"));
const quieto = matchMedia("(prefers-reduced-motion: reduce)").matches;
const SVG = "http://www.w3.org/2000/svg";

const NODOS = [
  { id: "api", nombre: "API y fuentes", color: "#4fd1ff", icono: "M-13 5h26a8 8 0 0 0-2-15.6A11 11 0 0 0-9-7a7 7 0 0 0-4 12z" },
  { id: "aterrizaje", nombre: "Aterrizaje", color: "#8fb3d1", icono: "M-14-6h28v14h-28zM-14 1h8l3 4h6l3-4h8M-6-13h12" },
  { id: "bronce", nombre: "Bronce", color: "#d68b4e", icono: "M-14-8l14-7 14 7-14 7zM-14 0l14 7 14-7M-14 8l14 7 14-7" },
  { id: "plata", nombre: "Plata", color: "#b8c7d6", icono: "M-14-8l14-7 14 7-14 7zM-14 0l14 7 14-7M-14 8l14 7 14-7" },
  { id: "oro", nombre: "Oro", color: "#e8c35a", icono: "M0-14l4 8 9 1-7 6 2 9-8-5-8 5 2-9-7-6 9-1z" },
  { id: "mysql", nombre: "MySQL", color: "#6fb2ec", icono: "M-12-10a12 4 0 0 0 24 0a12 4 0 0 0-24 0v20a12 4 0 0 0 24 0v-20M-12 0a12 4 0 0 0 24 0" },
];
const PASOS = ["extraccion", "referencias", "bronce", "plata", "oro", "calidad", "mysql"];
const NOMBRE_PASO = { extraccion: "extracción", referencias: "referencias", bronce: "bronce", plata: "plata", oro: "oro", calidad: "calidad", mysql: "MySQL", web: "web" };
// qué nodos se encienden en cada paso y por qué cable pasan los datos (índice del cable que entra al nodo)
const ACTIVA = { extraccion: [["api", "aterrizaje"], [0]], referencias: [["aterrizaje"], []], bronce: [["bronce"], [1]],
  plata: [["plata"], [2]], oro: [["oro"], [3]], calidad: [["plata", "oro"], []], mysql: [["mysql"], [4]], web: [["oro"], []] };

let est = {};          // estado de la ejecución que se está mostrando
let sesion = 0;        // cambia al empezar otra ejecución o repetición: corta los bucles viejos
let velocidad = 5;
const nodosSvg = {}, cables = [], particulas = [];

// ---------------------------------------------------------------- dibujo del flujo
function el(tag, attrs, padre) {
  const e = document.createElementNS(SVG, tag);
  for (const [k, v] of Object.entries(attrs || {})) e.setAttribute(k, v);
  if (padre) padre.appendChild(e);
  return e;
}
function dibujarFlujo() {
  const W = 1200, n = NODOS.length, ancho = 150, alto = 176, y0 = 24, paso = (W - 60) / n;
  NODOS.forEach((d, i) => {
    const cx = 30 + paso * i + paso / 2;
    const g = el("g", { class: "nodo", transform: `translate(${cx} ${y0})` }, $("#nodos"));
    el("rect", { class: "caja", x: -ancho / 2, y: 0, width: ancho, height: alto, rx: 16, stroke: "#22364b" }, g);
    el("circle", { class: "anillo", cx: 0, cy: 46, r: 27, stroke: d.color }, g);
    el("circle", { cx: 0, cy: 46, r: 21, fill: d.color, opacity: 0.12 }, g);
    el("path", { class: "icono", d: d.icono, transform: "translate(0 46)", stroke: d.color }, g);
    const t1 = el("text", { class: "nombre", x: 0, y: 98 }, g); t1.textContent = d.nombre;
    const cifra = el("text", { class: "cifra", x: 0, y: 128 }, g); cifra.textContent = "0";
    const det = el("text", { class: "detalle", x: 0, y: 152 }, g); det.textContent = "";
    const visto = el("text", { class: "visto", x: ancho / 2 - 16, y: 20, fill: d.color }, g); visto.textContent = "✓";
    nodosSvg[d.id] = { g, cifra, det, caja: g.querySelector(".caja"), color: d.color, cx, valor: 0 };
    if (i < n - 1) {
      const xa = cx + ancho / 2 + 2, xb = 30 + paso * (i + 1) + paso / 2 - ancho / 2 - 2, y = y0 + 46;
      const dpath = `M${xa} ${y} C${xa + 25} ${y} ${xb - 25} ${y} ${xb} ${y}`;
      el("path", { class: "cable", d: dpath }, $("#cables"));
      const vivo = el("path", { class: "cable-vivo", d: dpath }, $("#cables"));
      cables.push({ path: vivo, largo: 0, color: NODOS[i + 1].color, activo: false, prox: 0 });
    }
  });
  cables.forEach((c) => (c.largo = c.path.getTotalLength()));
  const ol = $("#pasos");
  PASOS.forEach((p) => { const li = document.createElement("li"); li.dataset.paso = p; li.innerHTML = `<span>${NOMBRE_PASO[p]}</span><small></small>`; ol.appendChild(li); });
  requestAnimationFrame(moverParticulas);
}
function rafaga(i, n = 1) {
  const c = cables[i];
  if (!c || quieto) return;
  for (let k = 0; k < n && particulas.length < 160; k++) {
    particulas.push({ c, s: -k * 0.08, v: 0.55 + Math.random() * 0.35, e: el("circle", { r: 3.2, fill: c.color, filter: "url(#brillo)" }, $("#particulas")) });
  }
}
let tPrev = performance.now();
function moverParticulas(t) {
  const dt = Math.min(0.05, (t - tPrev) / 1000); tPrev = t;
  for (const c of cables) if (c.activo && t > c.prox) { rafaga(cables.indexOf(c)); c.prox = t + 260 + Math.random() * 260; }
  for (let i = particulas.length - 1; i >= 0; i--) {
    const p = particulas[i];
    p.s += p.v * dt;
    if (p.s >= 1) { p.e.remove(); particulas.splice(i, 1); continue; }
    const q = p.c.path.getPointAtLength(Math.max(0, p.s) * p.c.largo);
    p.e.setAttribute("cx", q.x); p.e.setAttribute("cy", q.y);
    p.e.setAttribute("opacity", p.s < 0 ? 0 : Math.sin(Math.PI * p.s) * 0.95 + 0.05);
  }
  requestAnimationFrame(moverParticulas);
}
function encender(paso, on) {
  const [nodos, cab] = ACTIVA[paso] || [[], []];
  nodos.forEach((id) => {
    const n = nodosSvg[id];
    n.g.classList.toggle("activo", on);
    if (on) { n.caja.setAttribute("stroke", n.color); n.g.classList.remove("hecho"); }
  });
  cab.forEach((i) => { cables[i].activo = on; cables[i].path.classList.toggle("activo", on); });
}
function terminarNodos(paso, ok) {
  const [nodos] = ACTIVA[paso] || [[]];
  nodos.forEach((id) => { const n = nodosSvg[id]; n.g.classList.toggle("hecho", ok); n.g.classList.toggle("error", !ok); });
}
function contar(elem, hasta, propio) {  // número que sube animado
  const obj = propio || elem;
  const desde = obj._v || 0;
  obj._v = hasta;
  if (quieto || !est.animar) { elem.textContent = fmt(hasta); return; }
  const t0 = performance.now(), dur = 650;
  const f = (t) => {
    const k = Math.min(1, (t - t0) / dur), e = 1 - Math.pow(1 - k, 3);
    elem.textContent = fmt(Math.round(desde + (hasta - desde) * e));
    if (k < 1 && obj._v === hasta) requestAnimationFrame(f);
  };
  requestAnimationFrame(f);
}
function nodoCifra(id, valor, detalle) {
  const n = nodosSvg[id];
  contar(n.cifra, valor, n);
  if (detalle != null) n.det.textContent = detalle;
}

// ---------------------------------------------------------------- estado y reinicio
function reiniciar(info) {
  est = { animar: true, t0: null, tUlt: null, fin: false, peticiones: 0, filas: 0, reintentos: 0, errores: 0, nuevas: 0,
    capas: { bronce: { n: 0, filas: 0, max: 1 }, plata: { n: 0, filas: 0, max: 1 }, oro: { n: 0, filas: 0, max: 1 } },
    mysql: { n: 0, filas: 0 }, filas_ventanas: {}, ciclo: 0, ctl: { ok: 0, fallo: 0, aviso: 0, info: 0 }, info: info || {} };
  Object.values(nodosSvg).forEach((n) => { n.g.classList.remove("activo", "hecho", "error"); n.caja.setAttribute("stroke", "#22364b"); n.cifra.textContent = "0"; n._v = 0; n.det.textContent = ""; });
  cables.forEach((c) => { c.activo = false; c.path.classList.remove("activo"); });
  document.querySelectorAll("#pasos li").forEach((li) => { li.className = ""; li.querySelector("small").textContent = ""; });
  for (const id of ["#mPeticiones", "#mFilas", "#mReintentos", "#mErrores", "#tBronce", "#tPlata", "#tOro"]) { $(id).textContent = "0"; $(id)._v = 0; }
  $("#ventanas").innerHTML = '<p class="vacio">Las ventanas aparecen cuando empieza la extracción.</p>';
  $("#ticker").innerHTML = ""; $("#lBronce").innerHTML = ""; $("#lPlata").innerHTML = ""; $("#lOro").innerHTML = "";
  $("#controles").innerHTML = ""; $("#reglas").innerHTML = '<li class="vacio">Aparecen al procesar la capa plata.</li>';
  $("#consola").innerHTML = ""; $("#calidadResumen").textContent = "controles en cada carga"; $("#pasoActual").textContent = "esperando";
}
function chip(clase, texto) { const c = $("#chipEstado"); c.className = `chip ${clase}`; c.querySelector("span").textContent = texto; }
function aviso(texto, error) { const a = $("#aviso"); a.hidden = !texto; a.textContent = texto || ""; a.classList.toggle("error", !!error); }
function hhmmss(s) { s = Math.max(0, Math.round(s)); const m = Math.floor(s / 60); return `${String(m).padStart(2, "0")}:${String(s % 60).padStart(2, "0")}`; }

// ---------------------------------------------------------------- aplicar un evento
const filasVentana = {};
function filaVentanas(clave, n, recurso) {
  const cont = $("#ventanas");
  cont.querySelector(".vacio")?.remove();
  if (recurso === "readings" && !cont.querySelector(".grupo-lecturas")) {
    const g = document.createElement("div"); g.className = "grupo-lecturas"; g.textContent = "lecturas por estación";
    cont.appendChild(g);
  }
  const fila = document.createElement("div");
  fila.className = "fila-ventanas";
  fila.innerHTML = `<span class="et" title="${esc(clave)}">${clave === "events" ? "eventos" : esc(clave)}</span><div class="celdas"></div><span class="n">0</span>`;
  const celdas = fila.querySelector(".celdas");
  for (let i = 0; i < n; i++) { const c = document.createElement("i"); c.className = "celda"; celdas.appendChild(c); }
  if (!n) celdas.innerHTML = '<span class="tenue" style="font-size:11px">nada nuevo</span>';
  cont.appendChild(fila);
  filasVentana[clave] = { fila, celdas: celdas.children, filas: 0 };
  if (est.animar) cont.scrollTop = cont.scrollHeight;  // solo la lista, no la página
}
function ticker(texto, clase) {
  if (!est.animar) return;
  const t = $("#ticker"), s = document.createElement("span");
  s.className = clase; s.textContent = texto; t.prepend(s);
  while (t.children.length > 12) t.lastChild.remove();
}
function pulso(id) { const e = $(id).parentElement; e.classList.remove("pulso"); void e.offsetWidth; e.classList.add("pulso"); }
function consola(texto, clase) {
  const c = $("#consola"), d = document.createElement("div");
  d.className = clase || ""; d.textContent = texto;
  if (clase === "spark" && !$("#chkDetalle").checked) d.hidden = true;
  c.appendChild(d);
  while (c.children.length > 700) c.firstChild.remove();
  if (est.animar) c.scrollTop = c.scrollHeight;
}
function aplicar(ev) {
  est.tUlt = ev.t;
  switch (ev.tipo) {
    case "ejecucion_inicio":
      est.t0 = ev.t; est.demo = !!(ev.opciones && ev.opciones.demo);
      $("#ejecId").textContent = ev.ejecucion_id; $("#ejecModo").textContent = `modo ${ev.modo}${est.demo ? " · API simulada" : ""}${ev.opciones?.sin_extraccion ? " · sin extracción" : ""}${ev.opciones?.semilla_fase1 ? " · semilla Fase 1" : ""}`;
      break;
    case "paso_inicio": {
      encender(ev.paso, true);
      const li = document.querySelector(`#pasos li[data-paso="${ev.paso}"]`); if (li) li.className = "activo";
      $("#pasoActual").textContent = `paso en curso: ${NOMBRE_PASO[ev.paso] || ev.paso}`;
      if (ev.paso === "extraccion") nodoCifra("api", 0, est.demo ? "API simulada" : "conectando…");
      break; }
    case "paso_fin": {
      encender(ev.paso, false); terminarNodos(ev.paso, ev.estado === "ok");
      const li = document.querySelector(`#pasos li[data-paso="${ev.paso}"]`);
      if (li) { li.className = ev.estado === "ok" ? "hecho" : "error"; li.querySelector("small").textContent = `${ev.segundos} s`; }
      const d = ev.detalle || {};
      if (ev.paso === "extraccion" && d.readings != null && !est.peticiones) { nodoCifra("api", (d.readings || 0) + (d.events || 0), "semilla de la Fase 1"); }
      if (ev.paso === "referencias") nodosSvg.aterrizaje.det.textContent = `${fmt(d.en_el_mar)} eventos en el mar`;
      if (ev.paso === "mysql" && d.omitido) nodoCifra("mysql", 0, "sin configurar");
      if (ev.estado !== "ok") $("#pasoActual").textContent = `falló el paso ${NOMBRE_PASO[ev.paso] || ev.paso}`;
      break; }
    case "extraccion_plan":
      filaVentanas(ev.clave, ev.ventanas.length, ev.recurso);
      break;
    case "ventana": {
      const f = filasVentana[ev.clave]; if (!f) break;
      const c = f.celdas[ev.i]; if (c) c.className = "celda " + (ev.filas ? "lista" : "vacia");
      if (c) c.title = `${ev.desde.slice(0, 16)} → ${ev.hasta.slice(0, 16)} · ${fmt(ev.filas)} filas · ${ev.peticiones} pet.`;
      f.filas += ev.filas; f.fila.querySelector(".n").textContent = fmt(f.filas);
      break; }
    case "peticion":
      est.peticiones++; est.filas += ev.n || 0;
      contar($("#mPeticiones"), est.peticiones); contar($("#mFilas"), est.filas);
      nodoCifra("api", est.filas, `${fmt(est.peticiones)} peticiones`);
      if (ev.recurso === "events_id") { const f = filasVentana["ciclo de vida"]; const c = f?.celdas[est.ciclo++]; if (c) c.className = "celda lista"; if (f) f.fila.querySelector(".n").textContent = fmt(est.ciclo); }
      ticker(`${ev.status} · ${ev.recurso === "events_id" ? "evento" : ev.recurso} · ${fmt(ev.n)}`, ev.status === 200 ? "s200" : ev.status === 503 || ev.status === 429 ? "s503" : "serr");
      if (est.animar && ev.status === 200 && Math.random() < 0.35) rafaga(0);
      break;
    case "reintento":
      est.reintentos++; contar($("#mReintentos"), est.reintentos); pulso("#mReintentos");
      ticker(`reintento ${ev.intento} en ${ev.espera} s`, "reint");
      break;
    case "extraccion_recurso":
      est.nuevas += ev.filas_nuevas || 0; est.errores += ev.errores || 0;
      contar($("#mErrores"), est.errores);
      nodoCifra("aterrizaje", est.nuevas, "filas nuevas");
      if (ev.recurso === "semilla_fase1") { contar($("#mFilas"), ev.filas_recibidas); nodoCifra("api", ev.filas_recibidas, "semilla de la Fase 1"); }
      break;
    case "tabla": {
      const k = est.capas[ev.capa]; if (!k) break;
      k.n++; k.filas += ev.filas; k.max = Math.max(k.max, ev.filas);
      const ul = $(`#l${ev.capa[0].toUpperCase()}${ev.capa.slice(1)}`);
      const li = document.createElement("li");
      li.innerHTML = `<span class="nom" title="${esc(ev.tabla)}">${esc(ev.tabla)}<span class="barra"></span></span><span class="f">${fmt(ev.filas)}</span>`;
      ul.prepend(li);
      ul.querySelectorAll("li").forEach((x) => { const v = Number(x.querySelector(".f").textContent.replace(/\./g, "")) || 0; x.querySelector(".barra").style.width = `${Math.max(3, 100 * Math.log10(v + 1) / Math.log10(k.max + 1))}%`; });
      contar($(`#t${ev.capa[0].toUpperCase()}${ev.capa.slice(1)}`), k.filas);
      nodoCifra(ev.capa, k.filas, `${k.n} tablas`);
      if (est.animar) rafaga({ bronce: 1, plata: 2, oro: 3 }[ev.capa], 3);
      break; }
    case "regla": {
      const ul = $("#reglas"); ul.querySelector(".vacio")?.remove();
      const li = document.createElement("li");
      li.className = /cuarentena/.test(ev.accion) ? "cuarentena" : /bandera/.test(ev.accion) ? "bandera" : "";
      li.innerHTML = `<span class="id">${esc(ev.regla_id)}</span><span class="txt" title="${esc(ev.tabla)}: ${esc(ev.regla)} (${esc(ev.accion)})">${esc(ev.tabla)}: ${esc(ev.regla)}</span><span class="n">${fmt(ev.filas)}</span>`;
      ul.appendChild(li);
      break; }
    case "control": {
      const p = document.createElement("i");
      p.className = `punto ${ev.resultado}`;
      p.title = `${ev.clase} · ${ev.tabla}\n${ev.control}: ${fmt(ev.valor)}${ev.resultado === "info" ? " %" : ""}`;
      if (est.animar) p.style.animationDelay = `${(ev.i % 40) * 12}ms`;
      $("#controles").appendChild(p);
      est.ctl[ev.resultado] = (est.ctl[ev.resultado] || 0) + 1;
      $("#calidadResumen").textContent = `${est.ctl.ok} correctos · ${est.ctl.fallo} fallidos · ${est.ctl.info} de integración`;
      break; }
    case "mysql_tabla":
      est.mysql.n++; est.mysql.filas += ev.filas;
      nodoCifra("mysql", est.mysql.filas, `${est.mysql.n} tablas`);
      if (est.animar && est.mysql.n % 3 === 0) rafaga(4, 2);
      break;
    case "log": {
      const spark = ev.texto.startsWith("   | ");
      const paso = ev.texto.startsWith("── paso");
      consola(`${new Date(ev.t * 1000).toLocaleTimeString("es-ES")}  ${spark ? ev.texto.slice(5) : ev.texto}`, spark ? "spark" : paso ? "paso" : `l-${ev.nivel}`);
      break; }
    case "ejecucion_fin":
      est.fin = true;
      Object.keys(ACTIVA).forEach((p) => encender(p, false));
      chip(ev.estado === "ok" ? "chip-ok" : "chip-error", ev.estado === "ok" ? "terminó bien" : ev.estado.replace(/_/g, " "));
      $("#pasoActual").textContent = `terminó: ${ev.estado.replace(/_/g, " ")} en ${hhmmss(ev.segundos)}`;
      $("#reloj").textContent = hhmmss(ev.segundos);
      break;
  }
}

// ---------------------------------------------------------------- en vivo, reproducción y estado final
const api = (u) => fetch(u, { cache: "no-store" }).then((r) => r.json());
async function seguir(id) {
  const mia = ++sesion;
  reiniciar(); chip("chip-curso", "en curso"); aviso("");
  let desde = 0;
  $("#btnDetener").hidden = false; $("#btnEjecutar").disabled = true;
  while (mia === sesion) {
    const r = await api(`/api/eventos?id=${encodeURIComponent(id)}&desde=${desde}`).catch(() => ({ eventos: [], fin: false }));
    for (const ev of r.eventos) { aplicar(ev); desde = ev.seq; }
    if (est.t0 && !est.fin) $("#reloj").textContent = hhmmss(Date.now() / 1000 - est.t0);
    if (r.fin) break;
    const a = await api("/api/actual").catch(() => ({}));
    if (!a.corriendo && !r.eventos.length && desde > 0) { await new Promise((ok) => setTimeout(ok, 1500)); const r2 = await api(`/api/eventos?id=${encodeURIComponent(id)}&desde=${desde}`); r2.eventos.forEach(aplicar); if (!r2.eventos.length) { chip("chip-error", "se cortó"); break; } }
    await new Promise((ok) => setTimeout(ok, 350));
  }
  $("#btnDetener").hidden = true; $("#btnEjecutar").disabled = false;
  cargarLaterales();
}
async function mostrarFinal(id, texto) {
  const mia = ++sesion;
  const r = await api(`/api/eventos?id=${encodeURIComponent(id)}&desde=0`);
  if (mia !== sesion) return;
  reiniciar(); est.animar = false;
  r.eventos.forEach(aplicar);
  est.animar = true;
  if (!r.fin) chip("chip-error", "cortada");
  if (texto) aviso(texto);
}
async function reproducir(id) {
  const mia = ++sesion;
  const r = await api(`/api/eventos?id=${encodeURIComponent(id)}&desde=0`);
  if (!r.eventos.length) { aviso("Esa ejecución es anterior al panel: no tiene eventos guardados para reproducir.", true); return; }
  reiniciar(); chip("chip-repeticion", `reproduciendo ${velocidad}×`);
  aviso(`Reproducción de ${id} a ${velocidad}× (los huecos largos, como los minutos de Spark, se acortan).`);
  let virtual = 0;
  for (let i = 0; i < r.eventos.length && mia === sesion; i++) {
    const ev = r.eventos[i];
    if (i) {
      const hueco = Math.min(ev.t - r.eventos[i - 1].t, 4) / velocidad;
      virtual += Math.min(ev.t - r.eventos[i - 1].t, 4);
      if (hueco > 0.004) await new Promise((ok) => setTimeout(ok, hueco * 1000));
    }
    if (mia !== sesion) return;
    aplicar(ev);
    if (!est.fin) $("#reloj").textContent = hhmmss(ev.t - r.eventos[0].t);
  }
  if (mia === sesion && est.fin) aviso(`Fin de la reproducción de ${id}.`);
}
async function cargarLaterales() {
  const [ejs, res] = await Promise.all([api("/api/ejecuciones"), api("/api/resumen")]);
  const sel = $("#selRepetir"); const previo = sel.value; sel.innerHTML = "";
  const ul = $("#historial"); ul.innerHTML = "";
  ejs.forEach((e) => {
    if (e.con_eventos) { const o = document.createElement("option"); o.value = e.ejecucion_id; o.textContent = `${e.ejecucion_id}${e.demo ? " (demo)" : ""}`; sel.appendChild(o); }
    const li = document.createElement("li"); li.className = e.estado;
    li.innerHTML = `<i></i><span><span class="mono">${e.ejecucion_id}</span> <span class="tenue">${e.demo ? "demo" : ""}${e.con_eventos ? "" : " · sin eventos"}</span></span><span class="s">${e.segundos != null ? hhmmss(e.segundos) : "-"}</span>`;
    li.title = `${e.estado}${e.con_eventos ? " · clic para reproducir" : ""}`;
    if (e.con_eventos) li.onclick = () => { sel.value = e.ejecucion_id; reproducir(e.ejecucion_id); };
    ul.appendChild(li);
  });
  if (previo) sel.value = previo;
  const m = $("#marcas"); m.innerHTML = "";
  if (!res.marcas.length) m.innerHTML = '<li class="vacio">Todavía no hay marcas de agua.</li>';
  res.marcas.forEach((x) => { const li = document.createElement("li"); li.innerHTML = `<span>${esc(x.nombre || x.recurso)}</span><span>${x.hasta_utc.slice(0, 16).replace("T", " ")} UTC</span>`; m.appendChild(li); });
  return ejs;
}

// ---------------------------------------------------------------- botones
$("#btnEjecutar").onclick = async () => {
  const [modo, op] = $("#selModo").value.split("|");
  const opciones = op ? [op] : [];
  if ($("#chkMysql").checked) opciones.push("--sin-mysql");
  const antes = (await api("/api/actual")).ejecucion_id;
  const r = await fetch("/api/ejecutar", { method: "POST", headers: { "Content-Type": "application/json", "X-Panel": "1" }, body: JSON.stringify({ modo, opciones }) }).then((x) => x.json());
  if (!r.ok) { aviso(r.error, true); return; }
  aviso(`Lanzado: ${r.orden}`);
  $("#btnEjecutar").disabled = true; chip("chip-curso", "arrancando");
  for (let k = 0; k < 60; k++) {
    const a = await api("/api/actual");
    if (a.ejecucion_id && a.ejecucion_id !== antes) { seguir(a.ejecucion_id); return; }
    if (!a.corriendo && k > 4) { aviso("La ejecución terminó antes de empezar: revise logs/panel_ultima_salida.txt (¿VPN?).", true); $("#btnEjecutar").disabled = false; chip("chip-error", "no arrancó"); return; }
    await new Promise((ok) => setTimeout(ok, 500));
  }
};
$("#btnDetener").onclick = async () => {
  const r = await fetch("/api/detener", { method: "POST", headers: { "Content-Type": "application/json", "X-Panel": "1" }, body: "{}" }).then((x) => x.json());
  aviso(r.ok ? "Ejecución detenida: las marcas de agua no avanzan más allá de lo ya escrito." : r.error, !r.ok);
};
$("#btnRepetir").onclick = () => { const id = $("#selRepetir").value; if (id) reproducir(id); };
document.querySelectorAll(".velocidades button").forEach((b) => (b.onclick = () => {
  document.querySelectorAll(".velocidades button").forEach((x) => x.classList.toggle("activa", x === b));
  velocidad = Number(b.dataset.vel);
}));
$("#chkDetalle").onchange = () => document.querySelectorAll("#consola .spark").forEach((d) => (d.hidden = !$("#chkDetalle").checked));

// ---------------------------------------------------------------- arranque
(async function () {
  dibujarFlujo(); reiniciar();
  const ejs = await cargarLaterales().catch(() => []);
  const a = await api("/api/actual").catch(() => ({}));
  if (a.corriendo && a.ejecucion_id) return seguir(a.ejecucion_id);
  const ultima = ejs.find((e) => e.con_eventos);
  if (ultima) mostrarFinal(ultima.ejecucion_id, `Estado final de la última ejecución (${ultima.ejecucion_id}). Pulse Reproducir para verla animada o Ejecutar para lanzar otra.`);
  else aviso("Todavía no hay ejecuciones con eventos: lance una (la demo con la API simulada no necesita VPN).");
})();
