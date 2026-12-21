/* Prueba SIN red ni ARCA de lib/nc-remito.js (21/12/2026): nota de crédito en ARCA desde la Caja, asociada a la factura del remito.
     node scripts/probar-nc-remito.js
   Express falso, Supabase falso en memoria (tabla facturas), ARCA falsa (numera y da CAE; puede fallar con 10016 una vez),
   PDF y email falsos. Nada sale a internet. */
const assert = (c, n, d) => { if (c) { ok++; console.log("  ✓ " + n); } else { mal++; console.log("  ✗ " + n + (d != null ? " — " + JSON.stringify(d).slice(0, 400) : "")); } };
let ok = 0, mal = 0;
const { montarNcRemito, origenDe, partesOrigen, cuerpoEmail } = require("../lib/nc-remito");

function supabaseFalso() {
  const facturas = [];
  const q = tabla => {
    const st = { filtros: [], upd: null };
    const api = {
      select() { return api; }, order() { return api; }, limit() { return api; },
      in(col, vals) { st.filtros.push(r => vals.includes(r[col])); return api; },
      eq(col, v) { st.filtros.push(r => r[col] === v); return api; },
      like(col, pat) { const re = new RegExp("^" + pat.replace(/[.*+?^${}()[\]\\]/g, "\\$&").replace(/%/g, ".*") + "$"); st.filtros.push(r => re.test(String(r[col] || ""))); return api; },
      update(p) { st.upd = p; return api; },
      upsert(rows) { rows.forEach(r => { const i = facturas.findIndex(f => f.comprobante === r.comprobante); if (i >= 0) facturas[i] = { ...facturas[i], ...r }; else facturas.push({ ...r }); }); return Promise.resolve({ data: rows, error: null }); },
      then(res) { const rows = facturas.filter(r => st.filtros.every(f => f(r))); if (st.upd) rows.forEach(r => Object.assign(r, st.upd)); res({ data: rows.map(r => ({ ...r })), error: null }); },
    };
    return api;
  };
  return { facturas, from: q };
}
function appFalsa() {
  const rutas = {};
  const app = { get: (p, h) => { rutas["GET " + p] = h; }, post: (p, h) => { rutas["POST " + p] = h; } };
  const llamar = async (metodo, ruta, { body, params, query } = {}) => {
    const h = rutas[metodo + " " + ruta]; if (!h) throw new Error("sin ruta " + metodo + " " + ruta);
    let status = 200, out = null;
    const res = { status(s) { status = s; return res; }, json(j) { out = j; return res; } };
    await h({ body: body || {}, params: params || {}, query: query || {} }, res);
    return { status, json: out };
  };
  return { app, llamar };
}
const LABEL = { 1: "FA-A", 3: "NC-A", 6: "FA-B", 8: "NC-B", 11: "FA-C", 13: "NC-C", 51: "FA-M", 53: "NC-M" };
const labelDe = (t, pv, n) => `${LABEL[t]}-${String(pv).padStart(5, "0")}-${String(n).padStart(8, "0")}`;

function armar({ fallar10016 = 0, emailFalla = false, sinEmailFicha = false } = {}) {
  const sb = supabaseFalso();
  const { app, llamar } = appFalsa();
  const arca = { ultimo: { "5|3": 100, "5|8": 20 }, vouchers: [], fallos: fallar10016 };
  const emails = [], pdfs = [];
  const deps = {
    supabase: () => sb,
    padron: async cuit => ({ nombre: "CLIENTE " + cuit, domicilioAfip: "CALLE 1", condicionIvaId: 1 }),
    ncTipoDe: t => ({ 1: 3, 6: 8, 11: 13, 51: 53 })[Number(t)] || 3,
    condIvaNC: (rec, tipo) => tipo === 8 ? 5 : 1,
    condIvaTexto: id => id === 5 ? "Consumidor Final" : "Responsable Inscripto",
    ptoVenta: async () => 5,
    ultimoNro: async (pv, tipo) => arca.ultimo[pv + "|" + tipo],
    crearVoucher: async vd => { if (arca.fallos > 0) { arca.fallos--; throw new Error("(10016) El numero o fecha del comprobante no se corresponde"); } arca.vouchers.push(vd); arca.ultimo[vd.PtoVta + "|" + vd.CbteTipo] = vd.CbteDesde; return { CAE: "7" + String(vd.CbteDesde).padStart(13, "0"), CAEFchVto: "2027-01-05" }; },
    labelDe,
    guardar: async p => { await sb.from("facturas").upsert([{ comprobante: p.comprobante, cbte_tipo: p.cbteTipo, nro_factura: p.nro, punto_venta: p.pv, cae: p.cae, cuit_cliente: p.cuitCliente, nombre_cliente: p.nombreCliente, domicilio: p.domicilio, condicion_venta: p.condicionVenta, total: p.impTotal, pdf_url: "", email_to: "", email_status: "pending", email_error: "", items: JSON.stringify(p.items), fecha: p.fecha, origen: p.origen || "" }]); return { origen: p.origen }; },
    guardarPdfUrl: async (c, url) => { await sb.from("facturas").update({ pdf_url: url }).eq("comprobante", c); },
    htmlNC: async p => { pdfs.push(p); return "<html>" + p.originalComprobante + "</html>"; },
    pdf: async (html, nombre) => ({ buffer: Buffer.from(html), url: "https://pdf/" + nombre + ".pdf" }),
    destino: async ({ tipeado, cuit, defecto }) => { const base = sinEmailFicha ? [] : ["cliente@ejemplo.com", "contador@ejemplo.com"]; const lista = tipeado ? [tipeado] : base.length ? base : [defecto]; return { lista, copiaOculta: !tipeado && base.length ? "distribuidoramercadolimpio@gmail.com" : "" }; },
    enviarEmail: async m => { if (emailFalla) throw new Error("Resend caído"); emails.push(m); },
    marcarAnulada: async (orig, nc, cae) => { await sb.from("facturas").update({ email_error: "ANULADA POR " + nc + " | CAE " + cae }).eq("comprobante", orig); },
    estadoEmail: async (c, estado, err, a) => { await sb.from("facturas").update({ email_status: estado, email_error: err || "", email_to: a || "" }).eq("comprobante", c); },
    nombreArchivo: (c, n) => c + ".pdf",
    defaultEmail: "distribuidoramercadolimpio@gmail.com", cuitEmisor: 30711514179, nombreVisible: "Mercado Limpio", hoy: () => "2026-12-21",
  };
  montarNcRemito(app, deps);
  const factura = (remito, extra = {}) => sb.facturas.push({ comprobante: "FA-A-00005-00001234", cbte_tipo: 1, nro_factura: 1234, punto_venta: 5, cae: "71234", cuit_cliente: "20321023561", nombre_cliente: "CLIENTE X", domicilio: "CALLE 1", condicion_venta: "Cuenta Corriente", total: 15000, pdf_url: "", email_to: "viejo@ejemplo.com", email_status: "sent", email_error: "", items: "[]", fecha: "2026-12-17", remito_ref: remito, origen: "caja", ...extra });
  return { sb, llamar, arca, emails, pdfs, factura };
}

(async () => {
  console.log("\n1 · Sin factura en ARCA: 404 y la Caja sigue sola");
  let X = armar();
  let r = await X.llamar("POST", "/nc-remito", { body: { remito: "QR-2026-000001", importe: 3000, op: "caja|desc|abc123", motivo: "Vencido" } });
  assert(r.status === 404 && r.json.sinFactura === true && !X.arca.vouchers.length, "404 sinFactura, nada emitido", r);

  console.log("\n2 · NC parcial sobre la factura del remito");
  X = armar(); X.factura("QR-2026-000001");
  const items = [{ descripcion: "LAVANDINA 2 L QUERUBIN", codigo: "7791905000037", cantidad: 3, precioConIva: 1000, subtotalConIva: 3000 }];
  r = await X.llamar("POST", "/nc-remito", { body: { remito: "qr-2026-000001", importe: 3000, op: "caja|desc|abc123", motivo: "Vencido", detalle: "avisó Nico", items, ncInterna: "NC-0001-00000042", quien: "LAURA" } });
  assert(r.status === 200 && r.json.ok && r.json.notaCredito.comprobante === "NC-A-00005-00000101", "emite NC-A 0005-00000101 (siguiente de ARCA)", r.json);
  const vd = X.arca.vouchers[0];
  assert(vd && vd.CbteTipo === 3 && vd.ImpTotal === 3000 && vd.ImpNeto === 2479.34 && vd.ImpIVA === 520.66 && vd.DocNro === 20321023561, "voucher: NC A, $3.000 con IVA 21 %, CUIT del cliente", vd);
  assert(vd && vd.CbtesAsoc.length === 1 && vd.CbtesAsoc[0].Tipo === 1 && vd.CbtesAsoc[0].PtoVta === 5 && vd.CbtesAsoc[0].Nro === 1234 && vd.CbteFch === "20261221", "asociada a la factura A 0005-00001234, fecha de hoy", vd && vd.CbtesAsoc);
  const g = X.sb.facturas.find(f => f.comprobante === "NC-A-00005-00000101");
  assert(g && g.total === -3000 && !g.remito_ref && g.origen === "caja-nc~QR-2026-000001~caja|desc|abc123~NC-0001-00000042" && /SOBRE FA-A-00005-00001234 · REMITO QR-2026-000001/.test(g.condicion_venta), "guardada: total negativo, sin remito_ref (no es «otra factura» del remito), origen con remito+op+nc interna", g);
  assert(g && JSON.parse(g.items)[0].codigo === "7791905000037" && JSON.parse(g.items)[0].subtotal_con_iva === 3000, "guarda los renglones con código", g && g.items);
  assert(g && g.pdf_url === "https://pdf/NC_00005-00000101.pdf" && X.pdfs[0].items.length === 1 && X.pdfs[0].items[0].precioNeto === 826.45 && /Nota de crédito sobre FA-A-00005-00001234 · remito QR-2026-000001/.test(X.pdfs[0].condicionVenta), "PDF con el detalle del artículo (neto por unidad) y la condición «sobre la factura»", X.pdfs[0]);
  assert(X.pdfs[0].qrPayload.tipoCmp === 3 && X.pdfs[0].qrPayload.nroCmp === 101 && X.pdfs[0].qrPayload.importe === 3000, "QR de ARCA con tipo, número e importe de la NC", X.pdfs[0].qrPayload);
  const m = X.emails[0];
  assert(m && m.to.join() === "cliente@ejemplo.com,contador@ejemplo.com" && m.bcc === "distribuidoramercadolimpio@gmail.com", "email a los emails de la ficha (por CUIT) con copia oculta", m && { to: m.to, bcc: m.bcc });
  assert(m && /Nota de crédito NC-A-00005-00000101/.test(m.subject) && /LAVANDINA 2 L QUERUBIN/.test(m.html) && /Vencido · avisó Nico/.test(m.html) && /\$ 3\.000,00/.test(m.html) && !/Anulaci/.test(m.html) && m.attachments[0].filename === "NC-A-00005-00000101.pdf", "el email dice nota de crédito (no anulación), con artículo, motivo, importe y el PDF", m && m.html.slice(0, 300));
  assert(r.json.email.enviado === true && r.json.email.a === "cliente@ejemplo.com, contador@ejemplo.com" && g.email_status === "sent", "respuesta: email enviado; en la base queda sent", r.json.email);
  assert(r.json.factura.comprobante === "FA-A-00005-00001234" && r.json.restante === 12000, "respuesta: factura asociada y restante $12.000", r.json);

  console.log("\n3 · Idempotencia por op y tope de la factura");
  const r2 = await X.llamar("POST", "/nc-remito", { body: { remito: "QR-2026-000001", importe: 3000, op: "caja|desc|abc123", motivo: "Vencido", items } });
  assert(r2.status === 200 && r2.json.yaEmitida === true && r2.json.notaCredito.comprobante === "NC-A-00005-00000101" && X.arca.vouchers.length === 1, "la misma op devuelve la nota ya emitida, sin emitir otra", r2.json);
  const r3 = await X.llamar("POST", "/nc-remito", { body: { remito: "QR-2026-000001", importe: 12000.5, op: "caja|desc|otra1", motivo: "Roto" } });
  assert(r3.status === 409 && r3.json.supera === true && r3.json.restante === 12000 && /queda \$12000 para acreditar/.test(r3.json.message), "supera el restante → 409 con el restante", r3.json);
  const r4 = await X.llamar("POST", "/nc-remito", { body: { remito: "QR-2026-000001", importe: 12000, op: "caja|desc|otra2", motivo: "Bonificación" } });
  assert(r4.status === 200 && r4.json.notaCredito.comprobante === "NC-A-00005-00000102" && r4.json.restante === 0, "una NC por todo el restante ($12.000) sale: NC-A …102 y restante 0", r4.json);
  assert(X.sb.facturas.find(f => f.comprobante === "NC-A-00005-00000102").items.includes("Bonificación"), "sin renglones: un renglón con el motivo", null);
  const r5 = await X.llamar("POST", "/nc-remito", { body: { remito: "QR-2026-000001", importe: 1, op: "caja|desc|otra3", motivo: "x" } });
  assert(r5.status === 409 && r5.json.restante === 0, "ya no queda nada: 409", r5.json);
  const est = await X.llamar("GET", "/nc-remito/:remito", { params: { remito: "QR-2026-000001" } });
  assert(est.json.ok && est.json.facturas.length === 1 && est.json.notas.length === 2 && est.json.restante === 0 && est.json.notas[0].op === "caja|desc|abc123" && est.json.notas[0].ncInterna === "NC-0001-00000042" && est.json.notas[0].asociada === "FA-A-00005-00001234", "GET /nc-remito: factura, 2 notas con op / nc interna / asociada, restante 0", est.json);
  const lote = await X.llamar("GET", "/nc-remitos", { query: { remitos: "QR-2026-000001,QR-2026-000009" } });
  assert(lote.json.ok && lote.json.remitos["QR-2026-000001"].notas.length === 2 && lote.json.remitos["QR-2026-000009"].facturas.length === 0, "GET /nc-remitos en lote", lote.json);

  console.log("\n4 · Validaciones");
  X = armar(); X.factura("QR-2026-000002");
  r = await X.llamar("POST", "/nc-remito", { body: { remito: "QR-2026-000002", importe: 0, op: "caja|desc|v1" } });
  assert(r.status === 400, "importe 0 → 400", r.json);
  r = await X.llamar("POST", "/nc-remito", { body: { remito: "QR-2026-000002", importe: 100, op: "x" } });
  assert(r.status === 400 && /op/.test(r.json.message), "sin op válida → 400", r.json);
  r = await X.llamar("POST", "/nc-remito", { body: { remito: "QR-2026-000002", importe: 100, op: "caja|desc|v2", items: [{ descripcion: "A", cantidad: 2, precioConIva: 30 }] } });
  assert(r.status === 400 && /suman \$60/.test(r.json.message), "renglones que no suman el importe → 400", r.json);
  r = await X.llamar("POST", "/nc-remito", { body: { remito: "../x", importe: 100, op: "caja|desc|v3" } });
  assert(r.status === 400, "remito inválido → 400", r.json);
  assert(X.arca.vouchers.length === 0, "nada llegó a ARCA en las validaciones");

  console.log("\n5 · Factura B, email tipeado por Laura, factura anulada");
  X = armar(); X.factura("QR-2026-000003", { comprobante: "FA-B-00005-00000020", cbte_tipo: 6, nro_factura: 20, total: 5000 });
  r = await X.llamar("POST", "/nc-remito", { body: { remito: "QR-2026-000003", importe: 500, op: "caja|desc|b1", motivo: "Roto", emailCliente: "laura-escribio@ejemplo.com" } });
  assert(r.status === 200 && r.json.notaCredito.comprobante === "NC-B-00005-00000021" && X.arca.vouchers[0].CbteTipo === 8 && X.arca.vouchers[0].CondicionIVAReceptorId === 5, "factura B → NC B con condición de clase B", r.json);
  assert(X.emails[0].to.join() === "laura-escribio@ejemplo.com" && !X.emails[0].bcc, "email escrito a mano: a ese, sin copia oculta", X.emails[0] && { to: X.emails[0].to, bcc: X.emails[0].bcc });
  X = armar(); X.factura("QR-2026-000004", { email_error: "ANULADA POR NC-A-00005-00000050 | CAE 7" });
  r = await X.llamar("POST", "/nc-remito", { body: { remito: "QR-2026-000004", importe: 100, op: "caja|desc|an1" } });
  assert(r.status === 404 && r.json.sinFactura, "factura anulada no cuenta: 404", r.json);

  console.log("\n6 · ARCA rechaza el número una vez (10016): reintenta con el siguiente");
  X = armar({ fallar10016: 1 }); X.factura("QR-2026-000005");
  r = await X.llamar("POST", "/nc-remito", { body: { remito: "QR-2026-000005", importe: 100, op: "caja|desc|re1" } });
  assert(r.status === 200 && X.arca.vouchers.length === 1, "sale al segundo intento, una sola nota", r.json);
  X = armar({ fallar10016: 3 }); X.factura("QR-2026-000006");
  r = await X.llamar("POST", "/nc-remito", { body: { remito: "QR-2026-000006", importe: 100, op: "caja|desc|re2" } });
  assert(r.status === 502 && /No se pudo emitir/.test(r.json.message) && X.sb.facturas.length === 1, "tres rechazos → 502 y no queda nada guardado (la Caja reintenta después)", r.json);
  const r6 = await X.llamar("POST", "/nc-remito", { body: { remito: "QR-2026-000006", importe: 100, op: "caja|desc|re2" } });
  assert(r6.status === 200 && r6.json.notaCredito && !r6.json.yaEmitida, "el reintento de la Caja con la misma op emite ahora (no había quedado nada)", r6.json);

  console.log("\n7 · Email falla: la nota queda igual, con el estado del email");
  X = armar({ emailFalla: true }); X.factura("QR-2026-000007");
  r = await X.llamar("POST", "/nc-remito", { body: { remito: "QR-2026-000007", importe: 100, op: "caja|desc|em1" } });
  const gf = X.sb.facturas.find(f => f.comprobante === "NC-A-00005-00000101");
  assert(r.status === 200 && r.json.ok && r.json.email.enviado === false && /Resend caído/.test(r.json.email.error) && gf.email_status === "failed", "NC ok, email.enviado=false con el error; en la base failed", r.json);
  X = armar({ sinEmailFicha: true }); X.factura("QR-2026-000008");
  r = await X.llamar("POST", "/nc-remito", { body: { remito: "QR-2026-000008", importe: 100, op: "caja|desc|em2" } });
  assert(r.json.email.a === "viejo@ejemplo.com", "sin email en la ficha: va al email que tenía la factura", r.json.email);

  console.log("\n8 · Dos pedidos a la vez con la misma op");
  X = armar(); X.factura("QR-2026-000009");
  const [a1, a2] = await Promise.all([
    X.llamar("POST", "/nc-remito", { body: { remito: "QR-2026-000009", importe: 100, op: "caja|desc|dup" } }),
    X.llamar("POST", "/nc-remito", { body: { remito: "QR-2026-000009", importe: 100, op: "caja|desc|dup" } })]);
  assert([a1.status, a2.status].sort().join() === "200,409" && X.arca.vouchers.length === 1, "uno emite, el otro recibe 409 en curso; una sola nota", [a1.json, a2.json]);

  console.log("\n10 · Anular solo en ARCA para refacturar a otro CUIT (22/12/2026)");
  X = armar(); X.factura("QR-2026-000078", { comprobante: "FA-A-00005-00000283", nro_factura: 283, total: 482474 });
  r = await X.llamar("POST", "/nc-remito", { body: { remito: "QR-2026-000078", importe: 1000, op: "caja|desc|p78", motivo: "Roto" } });
  assert(r.status === 200 && r.json.restante === 481474, "antes: una nota parcial de $1.000 (queda $481.474)", r.json);
  r = await X.llamar("POST", "/nc-remito", { body: { remito: "QR-2026-000078", anular: true, op: "caja|anula|78|1", motivo: "Cambio de CUIT de facturación" } });
  assert(r.status === 200 && r.json.anulada === "FA-A-00005-00000283" && r.json.notaCredito.total === 481474 && r.json.notaCredito.anulacion === true && r.json.facturaMarcada === true, "anular: NC por TODO lo que restaba ($481.474), sin importe pedido", r.json);
  assert(X.arca.vouchers[1].ImpTotal === 481474 && X.arca.vouchers[1].CbtesAsoc[0].Nro === 283, "el voucher va por el restante y asociado a la factura 283", X.arca.vouchers[1]);
  assert(/^ANULADA POR NC-A-00005-00000102/.test(X.sb.facturas.find(f => f.comprobante === "FA-A-00005-00000283").email_error), "la factura original queda marcada ANULADA POR la nota", X.sb.facturas[0].email_error);
  assert(/Anulamos la <strong>factura FA-A-00005-00000283/.test(X.emails[1].html) && /le emitiremos la factura correspondiente/.test(X.emails[1].html) && /^Anulación de la factura FA-A-00005-00000283/.test(X.emails[1].subject), "el email dice que la factura se anuló y que sale una nueva (no «queda a su favor»)", X.emails[1] && X.emails[1].subject);
  assert(!/queda a su favor/.test(X.emails[1].html), "…y no dice que el importe queda a favor");
  assert(X.pdfs[1].condicionVenta.startsWith("Anulación de la factura FA-A-00005-00000283") && X.pdfs[1].items[0].descripcion.startsWith("Anulación de la factura FA-A-00005-00000283 · Cambio de CUIT"), "el PDF dice «Anulación de la factura …» con el motivo", X.pdfs[1].items);
  let e78 = await X.llamar("GET", "/nc-remito/:remito", { params: { remito: "QR-2026-000078" } });
  assert(e78.json.facturas.length === 0 && e78.json.anuladas.length === 1 && e78.json.anuladas[0].comprobante === "FA-A-00005-00000283" && e78.json.notas.length === 2 && e78.json.restante === 0, "estado: sin factura vigente, la anulada aparte, las 2 notas listadas, restante 0", { f: e78.json.facturas.length, a: e78.json.anuladas.length, n: e78.json.notas.length, r: e78.json.restante });
  assert(e78.json.notas.find(n => n.anulacion && n.ncInterna === ""), "la nota de anulación no tiene nota interna");
  r = await X.llamar("POST", "/nc-remito", { body: { remito: "QR-2026-000078", anular: true, op: "caja|anula|78|1" } });
  assert(r.status === 200 && r.json.yaEmitida && r.json.anulada === "FA-A-00005-00000283" && X.arca.vouchers.length === 2, "repetir la misma op de anulación: devuelve la nota, no emite otra", r.json);
  r = await X.llamar("POST", "/nc-remito", { body: { remito: "QR-2026-000078", anular: true, op: "caja|anula|78|2" } });
  assert(r.status === 404 && r.json.sinFactura && r.json.anuladas[0] === "FA-A-00005-00000283" && /está anulada/.test(r.json.message), "anular de nuevo con otra op: 404 «no tiene factura vigente (la … está anulada)»", r.json);
  /* Refacturada a otro CUIT: la factura nueva arranca entera, las notas viejas no le restan. */
  X.sb.facturas.push({ comprobante: "FA-A-00005-00000290", cbte_tipo: 1, nro_factura: 290, punto_venta: 5, cae: "7290", cuit_cliente: "30999999995", nombre_cliente: "OTRO CUIT SA", total: 482474, remito_ref: "QR-2026-000078", origen: "caja", email_status: "sent", condicion_venta: "Cuenta Corriente" });
  e78 = await X.llamar("GET", "/nc-remito/:remito", { params: { remito: "QR-2026-000078" } });
  assert(e78.json.facturas.length === 1 && e78.json.facturas[0].comprobante === "FA-A-00005-00000290" && e78.json.restante === 482474, "refacturado a otro CUIT: la nueva es la vigente y el restante es el total entero", { r: e78.json.restante });
  r = await X.llamar("POST", "/nc-remito", { body: { remito: "QR-2026-000078", importe: 500, op: "caja|desc|p78b" } });
  assert(r.status === 200 && r.json.factura.comprobante === "FA-A-00005-00000290" && X.arca.vouchers[2].DocNro === 30999999995, "una NC parcial posterior va contra la factura nueva y al CUIT nuevo", r.json);
  r = await X.llamar("POST", "/nc-remito", { body: { remito: "QR-2026-000078", anular: true, comprobante: "FA-A-00005-00000283", op: "caja|anula|78|3" } });
  assert(r.status === 404 && /no es una factura vigente/.test(r.json.message), "anular nombrando la factura ya anulada: 404", r.json);

  console.log("\n9 · Utilidades");
  assert(partesOrigen(origenDe("QR-1", "caja|desc|x", "NC-1")).ncInterna === "NC-1" && partesOrigen(origenDe("QR-1", "caja|desc|x", "")).ncInterna === "" && partesOrigen("caja") === null, "origenDe / partesOrigen");
  assert(/&lt;script&gt;/.test(cuerpoEmail({ nombre: "<script>", comprobante: "x", asociada: "y", remito: "z", importe: 1, motivo: "m", detalle: "", renglones: [], nombreVisible: "ML" })), "el email escapa el HTML");

  console.log(`\n${ok} bien · ${mal} mal`);
  process.exit(mal ? 1 : 0);
})().catch(e => { console.error(e); process.exit(1); });
