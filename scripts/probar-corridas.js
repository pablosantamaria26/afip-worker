/* Prueba SIN red (16/12/2026): corridas de a una y un solo mail al contador con las dos cuentas. Datos inventados.
   Usa las funciones REALES de index.js (trabajo del extracto y reporte) con ARCA, base y mail simulados.
     node scripts/probar-corridas.js [salida.xlsx] */
const fs = require("fs"), path = require("path"), vm = require("vm");
const XLSX = require("xlsx"), ExcelJS = require("exceljs");
const L = require("../lib/corridas-extracto"), Imp = require("../lib/impuestos-bancarios"), NuncaR = require("../lib/nunca-facturar"), OtroCanal = require("../lib/facturas-otro-canal");
let ok = 0, mal = 0;
const t = (n, c, d) => { c ? ok++ : mal++; console.log((c ? "  ✓ " : "  ✗ ") + n + (!c && d != null ? " — " + JSON.stringify(d).slice(0, 500) : "")); };
const mudo = { log() {}, warn() {}, error() {} };
const aire = async (n = 60) => { for (let i = 0; i < n; i++) await new Promise(r => setImmediate(r)); };

function bucketFalso() {
  const files = {}, creado = { publico: null };
  return { files, creado, storage: { getBucket: async () => ({ data: creado.publico === null ? null : {} }), createBucket: async (n, o) => { creado.publico = !!o.public; return { error: null }; },
    from: () => ({ upload: async (p, b) => { files[p] = b.toString(); return { error: null }; }, remove: async ps => { ps.forEach(p => delete files[p]); return { error: null }; },
      download: async p => files[p] ? { data: { text: async () => files[p] }, error: null } : { data: null, error: { message: "not found" } }, list: async () => ({ data: [], error: null }) }) } };
}
function reloj() { let ahora = 1e12, n = 0; const ts = new Map();
  return { ahora: () => ahora, programar: (f, ms) => { ts.set(++n, { f, en: ahora + ms }); return n; }, cancelar: id => ts.delete(id), activos: () => ts.size,
    avanzar: async ms => { ahora += ms; for (const [id, x] of [...ts]) if (x.en <= ahora) { ts.delete(id); x.f(); } await aire(); } }; }
const UNICA = { tipo: "unica", catalogo: "habitual" }, CC = { tipo: "corriente", numero: "533-000000/1", corta: "CC 533-000000/1", catalogo: "queruclor" };
const MIN = 60000;
function montar(extra = {}) { const r = reloj(), sb = extra.sb || bucketFalso(), envios = []; const c = L.crearCorridas({ supabase: () => sb, log: mudo, ...r, enviar: async (corr, fecha) => { envios.push({ cuentas: corr.map(x => L.tipoCuenta(x.cuenta)), fecha, n: corr.length }); return extra.falla ? extra.falla(envios.length) : true; } }); return { r, sb, envios, c }; }
const corrida = (cuenta, fecha = "2026-12-15") => ({ cuenta, fecha, resultados: [], emailReporte: "x@x" });

(async () => {
  console.log("\n1 · La cola");
  { const { c } = montar(); const orden = []; let a1; const p1 = new Promise(r => { a1 = r; });
    const x = c.encolar(async () => { orden.push("A empieza"); await p1; orden.push("A termina"); }, "A"), y = c.encolar(async () => { orden.push("B empieza"); }, "B");
    await aire(); t("la segunda corrida espera: no empieza hasta que termina la primera", !x.enCola && y.enCola && orden.join() === "A empieza", orden);
    t("cada corrida sabe si hay OTRA (no se cuenta a sí misma)", c.estado("A").otras === 1 && c.estado("B").otras === 1 && c.estado().enCurso === 2);
    a1(); await y.fin; await aire(); t("en orden: A empieza, A termina, B empieza", orden.join() === "A empieza,A termina,B empieza" && c.estado().enCurso === 0, orden); }
  { const { c } = montar(); let corrio = false; const x = c.encolar(async () => { throw new Error("se rompió"); }); x.fin.catch(() => {}); await c.encolar(async () => { corrio = true; }).fin; t("si una corrida falla, la siguiente igual corre", corrio); }

  console.log("\n2 · Un solo mail");
  { const { c, envios, sb, r } = montar(); c.encolar(() => c.agregar(corrida(UNICA))); c.encolar(() => c.agregar(corrida(CC))); await aire();
    t("las dos cuentas corridas juntas → UN mail con las dos, en el momento", envios.length === 1 && envios[0].n === 2, envios);
    t("enviado: no queda nada pendiente, ni en memoria ni guardado", c.estado().pendientes === 0 && !Object.keys(sb.files).length && r.activos() === 0);
    t("el almacenamiento se crea PRIVADO", sb.creado.publico === false); }
  { const { c, envios, r, sb } = montar(); await c.encolar(() => c.agregar(corrida(UNICA))).fin; await aire();
    t("una sola cuenta: el mail espera (no sale enseguida) y queda guardado", envios.length === 0 && c.estado().esperando && /reporte-pendiente/.test(Object.keys(sb.files).join()));
    await r.avanzar(6 * MIN); await c.encolar(() => c.agregar(corrida(CC))).fin; await aire(); t("a los 6 minutos se corre la otra cuenta → UN mail con las dos", envios.length === 1 && envios[0].n === 2, envios); await r.avanzar(30 * MIN); t("… y después no sale ninguno más", envios.length === 1); }
  { const { c, envios, r } = montar(); await c.encolar(() => c.agregar(corrida(CC))).fin; await aire(); await r.avanzar(9 * MIN); const antes = envios.length; await r.avanzar(1 * MIN + 1); t("si la otra no llega, a los 10 minutos sale sola", antes === 0 && envios.length === 1 && envios[0].n === 1, envios); }
  { const { c, envios, r } = montar(); await c.encolar(() => c.agregar(corrida(UNICA))).fin; await aire(); await r.avanzar(8 * MIN); c.renovar(); await r.avanzar(8 * MIN); t("subir otro archivo renueva la espera (tiempo para revisar la lista)", envios.length === 0); await r.avanzar(3 * MIN); t("… y si al final no se factura, sale igual", envios.length === 1); }
  { const { c, envios } = montar(); c.encolar(() => c.agregar(corrida(UNICA, "2026-11-15"))); c.encolar(() => c.agregar(corrida(CC, "2026-12-15"))); await aire(); t("meses distintos no se mezclan: un mail por mes", envios.length === 2 && envios[0].fecha === "2026-11-15" && envios[1].fecha === "2026-12-15", envios); }

  console.log("\n3 · Reinicios y fallas");
  { const sb = bucketFalso(); const a = montar({ sb }); await a.c.encolar(() => a.c.agregar(corrida(UNICA))).fin; await aire();
    const b = montar({ sb }); await b.c.recuperar(); t("el servidor se reinicia durante la espera: al arrancar lo retoma", b.c.estado().pendientes === 1 && b.c.estado().esperando && b.envios.length === 0); await b.r.avanzar(11 * MIN); t("… y el mail sale, una vez", b.envios.length === 1 && !Object.keys(sb.files).length, b.envios);
    const d = montar({ sb }); t("… y en el arranque siguiente no se repite", (await d.c.recuperar()) === 0); }
  { const x = montar({ falla: n => n >= 2 }); x.c.encolar(() => x.c.agregar(corrida(UNICA))); x.c.encolar(() => x.c.agregar(corrida(CC))); await aire(); t("si el mail falla, queda pendiente y reintenta a los 5 minutos", x.envios.length === 1 && x.c.estado().pendientes === 2 && Object.keys(x.sb.files).length === 1); await x.r.avanzar(5 * MIN + 1); t("… y al salir se limpia", x.envios.length === 2 && x.c.estado().pendientes === 0 && !Object.keys(x.sb.files).length); }
  { const x = montar({ falla: () => false }); x.c.encolar(() => x.c.agregar(corrida(UNICA))); x.c.encolar(() => x.c.agregar(corrida(CC))); await aire(); for (let i = 0; i < 6; i++) await x.r.avanzar(6 * MIN); t("tras 3 intentos deja de insistir", x.envios.length === 3 && x.c.estado().pendientes === 0, x.envios.length); }

  /* ── 4. El trabajo REAL de index.js: dos corridas a la vez contra una ARCA simulada que valida número y fecha ── */
  console.log("\n4 · Dos corridas reales a la vez (index.js) contra una ARCA que valida número y fecha");
  const src = fs.readFileSync(path.join(__dirname, "..", "index.js"), "utf8").replace(/\r\n/g, "\n");
  const corte = (a, b) => { const i = src.indexOf(a), j = src.indexOf(b, i); if (i < 0 || j < 0) throw new Error("no encontré " + a); return src.slice(i, j); };
  const r2 = n => Math.round((Number(n || 0) + Number.EPSILON) * 100) / 100;
  async function escenario({ cola, ajeno }) {
    const arca = { ultimo: 100, fecha: "20261125", emitidas: [], rechazos: 0 }; let hizoAjeno = false;
    const Corridas = { agregar: async () => {} };
    const ctx = { module: { exports: {} }, console: mudo, Buffer, Date, Number, String, Math, JSON, Promise, Object, Array, Map, Set, RegExp, process, setTimeout: (f) => setImmediate(f), Corridas,
      jobsExtracto: new Map(), supabase: null, CBTE_TIPO_REAL: 1, CBTE_TIPO_B: 6, CUIT_PROPIO_TXT: "23332382314", CUIT_DISTRIBUIDORA: 23332382314, onlyDigits: s => String(s || "").replace(/\D/g, ""), pad: (n, w) => String(n).padStart(w, "0"), round2: r2, todayISO: () => "2026-12-01", yyyymmdd: s => s.replace(/-/g, ""),
      Nunca: { leer: async () => ({ cuits: {} }), decidir: NuncaR.decidir }, OtroCanal: { verificar: async (_, x) => ({ marcas: x.map(() => null) }), decidir: OtroCanal.decidir }, Ornella: { verificar: async x => ({ marcas: x.map(() => null) }), decidir: () => ({ emitir: true }) },
      afip: { ElectronicBilling: { getLastVoucher: async () => { const u = arca.ultimo; await aire(2); return u; },
        createVoucher: async v => { await aire(2); if (ajeno && !hizoAjeno) { hizoAjeno = true; arca.ultimo++; } if (v.CbteDesde !== arca.ultimo + 1 || v.CbteFch < arca.fecha) { arca.rechazos++; throw new Error("(10016) El numero o fecha del comprobante no se corresponde con el proximo a autorizar"); } arca.ultimo++; arca.fecha = v.CbteFch; arca.emitidas.push(v); return { CAE: "1", CAEFchVto: "20261211" }; } } },
      getReceptorDesdePadron: async c => ({ nombre: "C" + c, domicilioAfip: "" }), comprobanteParaReceptor: () => ({ tipo: 1, condId: 1 }), CONDICION_IVA_TXT: {}, buildItemsParaMonto: m => [{ descripcion: "x", cantidad: 1, precioConIva: m, subtotalConIva: m }], QRCode: { toDataURL: async () => "" }, buildFacturaHtml: () => "", crearPdfLocal: async () => Buffer.from(""), savePublicPdf: async () => "u", infoTipoCbte: () => ({ letra: "A" }), labelExtracto: (a, p, n) => "A-" + n, guardarComprobanteGeneralEnDB: async () => {}, DEFAULT_EMAIL: "", persistirJobExtracto: async () => {} };
    vm.createContext(ctx); vm.runInContext(corte("async function procesarExtractoEnBackground(", "\n// ── POST /facturar-extracto") + "\nmodule.exports = procesarExtractoEnBackground;", ctx);
    const c = L.crearCorridas({ supabase: () => null, log: mudo, enviar: async () => true });
    const una = (id, base, cuenta) => { const job = { resultados: [], errores: 0, progreso: 0, totalFacturado: 0 }; ctx.jobsExtracto.set(id, job); const tr = Array.from({ length: 8 }, (_, i) => ({ cuit: String(20000000000 + base + i), monto: 1000 + i, nombre: "n", fecha: "2026-11-30", referencia: id + i }));
      const f = () => ctx.module.exports(id, { transferencias: tr, todasTransferencias: tr, condicionVenta: "T", emailReporte: "", fecha: "2026-12-01", cbteFch: "", pv: 5, impuestos: null, cuenta }); return (cola ? c.encolar(f, id).fin : f()).then(() => job); };
    const js = await Promise.all(ajeno ? [una("u", 1, UNICA)] : [una("u", 1, UNICA), una("c", 500, CC)]);
    return { arca, emitidas: arca.emitidas.length, errores: js.reduce((s, j) => s + j.errores, 0), diciembre: arca.emitidas.filter(v => v.CbteFch >= "20261201").length };
  }
  const sin = await escenario({ cola: false }), con = await escenario({ cola: true }), aj = await escenario({ cola: true, ajeno: true });
  t("SIN cola (como hasta hoy): se pisan los números y facturas de noviembre salen con fecha de diciembre o con error", sin.arca.rechazos > 0 && (sin.diciembre > 0 || sin.errores > 0), { rechazos: sin.arca.rechazos, diciembre: sin.diciembre, errores: sin.errores });
  console.log(`     (sin cola: ${sin.arca.rechazos} rechazos · ${sin.diciembre} con fecha de diciembre · ${sin.errores} errores)`);
  t("CON cola: las 16 salen, 0 rechazos, 0 errores y todas con fecha de noviembre", con.emitidas === 16 && con.arca.rechazos === 0 && con.errores === 0 && con.diciembre === 0, con);
  t("si la Caja emite justo en el medio: se reintenta con el número siguiente y la MISMA fecha (noviembre)", aj.emitidas === 8 && aj.arca.rechazos === 1 && aj.diciembre === 0 && aj.errores === 0, aj);

  /* ── 5. El reporte REAL combinado ── */
  console.log("\n5 · El mail y el Excel combinados (reporte real de index.js)");
  const envios = []; const sb = bucketFalso();
  const filas = [["A-00005-00000101", "20111111112", 1000], ["A-00005-00000102", "20222222223", 2000], ["B-00005-00000050", "27333333334", 500]].map(([comprobante, cuit_cliente, total]) => ({ comprobante, cuit_cliente, nombre_cliente: "CLIENTE", total, cae: "1", mes: 12, anio: 2026, fecha: "2026-12-16" }));
  sb.from = () => { const f = []; const api = { then: r => r({ data: filas.filter(x => f.every(g => g(x))), error: null }) }; for (const k of ["select", "order", "in", "range"]) api[k] = () => api; api.eq = (c, v) => { f.push(x => x[c] === v); return api; }; api.gt = (c, v) => { f.push(x => x[c] > v); return api; }; api.lt = (c, v) => { f.push(x => x[c] < v); return api; }; api.gte = api.lte = () => api; return api; };
  const ctx = { module: { exports: {} }, console: { log() {}, warn() {}, error: (...x) => console.log("ERR", ...x) }, Buffer, Date, Number, String, Math, JSON, Promise, Object, Array, Map, Set, RegExp, process, ExcelJS, ImpBanco: Imp, Ingresos: require("../lib/ingresos-extracto"), Ornella: { verificar: async x => ({ marcas: x.map(() => null) }) }, OtroCanal: { verificar: async (_, x) => ({ marcas: x.map(() => null) }) }, Nunca: { leer: async () => ({ cuits: {} }), marca: NuncaR.marca }, supabase: sb, EMISOR: { nombreVisible: "ML" }, GMAIL_USER: "v@x",
    formatMoneyAR: n => Number(n || 0).toLocaleString("es-AR", { minimumFractionDigits: 2, maximumFractionDigits: 2 }), onlyDigits: s => String(s || "").replace(/\D/g, ""), todayISO: () => "2026-12-16", round2: r2, resendClient: { emails: { send: async m => { envios.push(m); return { error: null }; } } } };
  vm.createContext(ctx); vm.runInContext(corte("async function generarReporteExtracto(", "// ── Store de jobs de extracto") + "\nmodule.exports = generarReporteExtracto;", ctx);
  const res = (c, cuit, total, ref, fecha) => ({ ok: true, comprobante: c, cuit, nombre: "CLIENTE " + c, total, referencia: ref, fechaTransf: fecha, montoTransf: total });
  const imp = (cuenta, ref, crudo) => Imp.clasificarMovimiento({ fecha: "2026-12-10", desc: "Impuesto ley 25.413 debito 0,6%", ref, crudo, cuenta }).mov;
  const A = { cuenta: CC, emailReporte: "p@x", totalFacturado: 500, resultados: [res("B-00005-00000050", "27333333334", 500, "R3", "2026-12-12")], todasTransferencias: [{ cuit: "27333333334", monto: 500, nombre: "tres", fecha: "2026-12-12", referencia: "R3" }], impuestos: { cuenta: "Cuenta corriente 533-000000/1", periodoExtracto: "01/12/2026 - 15/12/2026", movimientos: [imp("CC 533-000000/1", "1", -10)], aRevisar: [], anteriores: 0 } };
  const B = { cuenta: UNICA, emailReporte: "p@x", totalFacturado: 3000, resultados: [res("A-00005-00000101", "20111111112", 1000, "R1", "2026-12-10"), res("A-00005-00000102", "20222222223", 2000, "R2", "2026-12-11")], todasTransferencias: [{ cuit: "20111111112", monto: 1000, nombre: "uno", fecha: "2026-12-10", referencia: "R1" }, { cuit: "20222222223", monto: 2000, nombre: "dos", fecha: "2026-12-11", referencia: "R2" }, { cuit: "20444444445", monto: 700, nombre: "cuatro", fecha: "2026-12-11", referencia: "R4" }], impuestos: { cuenta: "Cuenta única 533-111111/9", periodoExtracto: "01/12/2026 - 16/12/2026", movimientos: [imp(undefined, "1", -20)], aRevisar: [], anteriores: 0 } };
  const salio = await ctx.module.exports({ corridas: [A, B], fecha: "2026-12-15", emailReporte: "p@x", fechaCorrida: "2026-12-16" });
  const m = envios[0], buf = Buffer.from(m.attachments[0].content, "base64"), wb = XLSX.read(buf);
  t("sale UN mail (y la función avisa que salió)", salio === true && envios.length === 1);
  t("asunto con las dos cuentas y el total del mes", m.subject === "📊 Conciliación Diciembre de 2026 · Cta. única + Cta. cte. — 3 facturas · $3.500,00", m.subject);
  t("hojas: una de facturado y una de no facturado por cuenta, la cuenta única primero; impuestos juntos", wb.SheetNames.join("|") === "Facturas Emitidas|Notas de Crédito|Extracto Cta. única|Extracto Cta. cte.|No facturado Cta. única|No facturado Cta. cte.|Retenciones e Impuestos Banco", wb.SheetNames);
  t("el cuerpo: total de la corrida sumado (3 facturas · $3.500,00) y cada cuenta con lo suyo", /3 facturas · \$3\.500,00/.test(m.html) && /2 emitidas en esta corrida · \$3\.000,00 · Cta\. única/.test(m.html) && /1 emitidas en esta corrida · \$500,00 · Cta\. cte\. 533-000000\/1/.test(m.html) && /las dos cuentas, en un solo envío/.test(m.html));
  const txt = n => XLSX.utils.sheet_to_json(wb.Sheets[n], { header: 1, defval: "" }).map(x => x.join("|")).join("\n");
  t("cada hoja trae solo lo de su cuenta", /00000101/.test(txt("Extracto Cta. única")) && !/00000050/.test(txt("Extracto Cta. única")) && /00000050/.test(txt("Extracto Cta. cte.")) && !/00000101/.test(txt("Extracto Cta. cte.")));
  t("lo no facturado también por cuenta, y remite a la hoja correcta", /R4/.test(txt("No facturado Cta. única")) && !/R4/.test(txt("No facturado Cta. cte.")) && /«Extracto Cta\. única»/.test(txt("No facturado Cta. única")) && /«Extracto Cta\. cte\.»/.test(txt("No facturado Cta. cte.")));
  const ret = txt("Retenciones e Impuestos Banco"); t("impuestos: las dos cuentas en la misma hoja, sin pisarse aunque tengan igual fecha y referencia", /Cta\. única/.test(ret) && /CC 533-000000\/1/.test(ret) && (ret.match(/\|NUEVO/g) || []).length === 2 && /Cuenta única 533-111111\/9/.test(ret) && /Cuenta corriente 533-000000\/1/.test(ret));
  envios.length = 0; await ctx.module.exports({ corridas: [A], fecha: "2026-12-15", emailReporte: "p@x", fechaCorrida: "2026-12-16" });
  t("una sola cuenta: el Excel de siempre, y el asunto dice cuál es", XLSX.read(Buffer.from(envios[0].attachments[0].content, "base64")).SheetNames.join("|") === "Facturas Emitidas|Notas de Crédito|Extracto Bancario|Ingresos no facturados|Retenciones e Impuestos Banco" && /· Cta\. cte\. —/.test(envios[0].subject), envios[0].subject);
  if (process.argv[2]) { fs.writeFileSync(process.argv[2], buf); fs.writeFileSync(process.argv[2].replace(/\.xlsx$/, ".html"), m.html); }

  console.log(`\n${ok} bien · ${mal} mal`); process.exit(mal ? 1 : 0);
})().catch(e => { console.error("ERROR", e); process.exit(1); });
