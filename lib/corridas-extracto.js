/* ═══════════════════════════════════════════════════════════════════
   CORRIDAS DEL EXTRACTO: DE A UNA, Y UN SOLO MAIL AL CONTADOR — 16/12/2026

   Caso real (16/12/2026): Pablo corrió la cuenta única y la cuenta corriente juntas. Las dos emitieron AL MISMO TIEMPO sobre
   el mismo punto de venta (números intercalados) y al contador le llegaron dos mails con totales distintos del mismo mes.

     · COLA: las corridas se ejecutan de a una, en el orden en que llegaron. Pedir el «último número» y emitir no puede
       cruzarse entre dos corridas (el cruce hacía que ARCA rechazara y la factura saliera con fecha de hoy; a fin de mes
       eso la pasaría al mes siguiente).
     · UN SOLO MAIL: cuando termina una corrida, el reporte espera por si viene la otra cuenta.
         – si ya están las dos cuentas (única + corriente) y no queda nada en la cola → sale en el momento;
         – si hay una sola → espera ESPERA_MS (10 min) desde que terminó; subir otro extracto renueva la espera.
       Se juntan solo corridas del mismo mes conciliado; si fueran de meses distintos, va un mail por mes.
     · NO SE PIERDE: lo pendiente se guarda en el almacenamiento PRIVADO (registros-internos/reporte-pendiente.json). Si el
       servidor se reinicia durante la espera, al arrancar lo retoma. Se borra recién cuando el mail salió.
   ═══════════════════════════════════════════════════════════════════ */
"use strict";

const BUCKET = "registros-internos";
const ARCHIVO = "reporte-pendiente.json";
const ESPERA_MS = 10 * 60 * 1000;
const REINTENTO_MS = 5 * 60 * 1000;
const ARRANQUE_MS = 90 * 1000;      // al arrancar: margen para que el proceso anterior (despliegue) termine de cerrarse
const MAX_INTENTOS = 3;

const tipoCuenta = c => (c && (c.tipo === "corriente" || c.tipo === "ahorro") ? "corriente" : "unica");

/* deps = { supabase: () => cliente|null, enviar: async (corridas, fecha) => true|false, log?, ahora?, programar?, cancelar? } */
function crearCorridas(deps) {
  const log = deps.log || console;
  const ahora = deps.ahora || (() => Date.now());
  const programar = deps.programar || ((f, ms) => { const t = setTimeout(f, ms); if (t.unref) t.unref(); return t; });
  const cancelar = deps.cancelar || clearTimeout;
  const activas = new Set();          // ids de las corridas en la cola o emitiendo
  let cola = Promise.resolve(), enCurso = 0, pendientes = [], reloj = null, venceEn = 0, intentos = 0, enviando = null;

  /* ── Almacenamiento privado ── */
  async function caja() {
    const sb = deps.supabase(); if (!sb) return null;
    const { data } = await sb.storage.getBucket(BUCKET);
    if (!data) { const { error } = await sb.storage.createBucket(BUCKET, { public: false }); if (error && !/exist/i.test(error.message || "")) throw new Error(error.message); }
    return sb.storage.from(BUCKET);
  }
  async function guardar() {
    try {
      const b = await caja(); if (!b) return;
      const { error } = pendientes.length
        ? await b.upload(ARCHIVO, Buffer.from(JSON.stringify({ pendientes, venceEn, intentos })), { contentType: "application/json", upsert: true })
        : await b.remove([ARCHIVO]);
      if (error) throw new Error(error.message);
    } catch (e) { log.warn("⚠️ [Reporte] No se pudo guardar el reporte pendiente (sigue en memoria):", e && e.message); }
  }

  /* ── Cola de corridas ── */
  function encolar(trabajo, id) {
    const habia = enCurso > 0; enCurso++; if (id) activas.add(id);
    frenarReloj();
    const r = cola.then(trabajo);
    cola = r.catch(() => {}).then(async () => { enCurso--; activas.delete(id); if (!enCurso && pendientes.length) await decidir(); });
    return { enCola: habia, fin: r };
  }

  /* ── Reporte ── */
  function frenarReloj() { if (reloj) { cancelar(reloj); reloj = null; } }
  function armarReloj(ms) { frenarReloj(); venceEn = ahora() + ms; reloj = programar(() => { reloj = null; if (!enCurso) enviar(); }, ms); }
  const completas = () => new Set(pendientes.map(p => tipoCuenta(p.cuenta))).size >= 2;

  async function agregar(corrida) { pendientes.push(corrida); intentos = 0; venceEn = ahora() + ESPERA_MS; await guardar(); }
  async function decidir() {
    if (completas()) return enviar();
    armarReloj(ESPERA_MS); await guardar();
    log.log("ℹ️ [Reporte] Espera 10 min por si se sube la otra cuenta (un solo mail al contador)");
  }
  /* Subieron otro archivo: probablemente sea la otra cuenta, se renueva la espera. */
  function renovar() { if (pendientes.length && !enCurso && reloj) { armarReloj(ESPERA_MS); return true; } return false; }

  function enviar() {
    if (enviando) return enviando;
    enviando = (async () => {
      frenarReloj();
      const lote = pendientes.slice(); const porMes = {};
      lote.forEach(p => (porMes[p.fecha] = porMes[p.fecha] || []).push(p));
      for (const fecha of Object.keys(porMes).sort()) {
        let ok = false;
        try { ok = await deps.enviar(porMes[fecha], fecha); } catch (e) { log.error("⚠️ [Reporte] Error al enviar:", e && e.message); }
        if (ok) pendientes = pendientes.filter(p => !porMes[fecha].includes(p));
      }
      const fallidos = pendientes.filter(p => lote.includes(p));
      if (fallidos.length) {
        intentos++;
        if (intentos >= MAX_INTENTOS) { log.error(`❌ [Reporte] No salió tras ${MAX_INTENTOS} intentos: se descarta (las retenciones entran en la próxima corrida)`); pendientes = pendientes.filter(p => !lote.includes(p)); intentos = 0; }
        else armarReloj(REINTENTO_MS);
      }
      await guardar();
    })().finally(() => { enviando = null; });
    return enviando;
  }

  /* Al arrancar el servidor: retoma lo que quedó esperando. */
  async function recuperar() {
    try {
      const b = await caja(); if (!b) return 0;
      const { data, error } = await b.download(ARCHIVO); if (error || !data) return 0;
      const j = JSON.parse(await data.text()); const lista = Array.isArray(j.pendientes) ? j.pendientes : [];
      if (!lista.length) return 0;
      pendientes = lista.concat(pendientes); intentos = Number(j.intentos) || 0;
      if (!enCurso) armarReloj(Math.max(ARRANQUE_MS, (Number(j.venceEn) || 0) - ahora()));
      log.log(`ℹ️ [Reporte] Se retoma un reporte pendiente (${lista.length} corrida/s)`);
      return lista.length;
    } catch (e) { log.warn("⚠️ [Reporte] No se pudo leer el reporte pendiente:", e && e.message); return 0; }
  }

  /* Para una corrida dada: `otras` = corridas en la cola además de ella. */
  const estado = id => ({ enCurso, otras: enCurso - (id && activas.has(id) ? 1 : 0), pendientes: pendientes.length, cuentas: [...new Set(pendientes.map(p => tipoCuenta(p.cuenta)))], esperando: !!reloj, venceEn: reloj ? venceEn : null });
  return { encolar, agregar, renovar, enviar, recuperar, estado };
}

module.exports = { crearCorridas, tipoCuenta, ESPERA_MS, ARRANQUE_MS, REINTENTO_MS, MAX_INTENTOS };
