/* ═══════════════════════════════════════════════════════════════════════════════════════════════════════════════════════
   NOTA DE CRÉDITO EN ARCA DESDE LA CAJA (21/12/2026)

   Pedido de Pablo: cuando Laura emite en Caja › Queruclor una nota de crédito (total o parcial) de un remito que YA tiene factura
   oficial en ARCA, que también salga la nota de crédito en ARCA, asociada a esa factura, y se le avise al cliente por email.

   Qué hace este módulo (la Caja no habla con ARCA: le pide la nota a este servidor):
     · Busca la factura del remito en `facturas` (remito_ref, mismo dato que usa facturar-remito). Sin factura → 404 (la Caja
       sigue con su nota interna y nada más).
     · Nunca acredita más que la factura: suma las notas ya emitidas sobre ese remito (origen `caja-nc~<remito>~…`) y rechaza con
       409 lo que supere el restante.
     · Idempotente por `op` (la misma operación de la Caja): si la nota de esa op ya está guardada, la devuelve en vez de emitir
       otra. Y una sola emisión por op a la vez (bloqueo en memoria): dos toques seguidos no hacen dos notas.
     · Emite la NC del tipo que corresponde a la factura (A→NC A, B→NC B, …) con CbtesAsoc, importes con IVA 21 % como el resto
       de la emisión, reintento ante 10016 / HTTP 400 del SDK (mismo criterio que /anular-comprobante).
     · Guarda PRIMERO en `facturas` (total negativo, como las NC de anulación; remito_ref vacío para que facturar-remito no la
       cuente como «otra factura» del remito; origen `caja-nc~<remito>~<op>~<nc interna>`), después el PDF con el detalle de
       artículos y la franja «Comprobante asociado», y por último el email al cliente (emails de la ficha de Queruclor por CUIT,
       copia oculta mientras dure EXTRACTO_COPIA_HASTA). Nota emitida ≠ email enviado: la respuesta trae los dos estados.

   22/12/2026 — ANULAR SOLO EN ARCA (caso real de Pablo: el cliente pide la factura a nombre de otro CUIT; la mercadería se
   entregó y la tiene que pagar, así que la cuenta y el remito NO se tocan). `anular: true`: nota de crédito por TODO lo que
   resta de la factura, sin nota interna; la factura original queda marcada ANULADA (email_error «ANULADA POR …», lo mismo
   que hace /anular-comprobante desde FacturacionML) y deja de ser «la factura del remito»: la Caja vuelve a ofrecer
   «Facturar» y facturar-remito vuelve a emitir (con el CUIT que ahora tenga la ficha fiscal). Las anuladas se devuelven en
   `anuladas`; el restante se calcula solo contra las facturas vigentes.

   Rutas:
     POST /nc-remito        { remito, importe, motivo?, detalle?, items?:[{descripcion, codigo?, cantidad, precioConIva, subtotalConIva}],
                              op, quien?, ncInterna?, emailCliente?, anular?: true, comprobante? }
     GET  /nc-remito/:remito
     GET  /nc-remitos?remitos=a,b,c
   ═══════════════════════════════════════════════════════════════════════════════════════════════════════════════════════ */
"use strict";

const TIPOS_FACTURA = new Set([1, 6, 11, 51]);
const round2 = n => Math.round((Number(n) || 0) * 100) / 100;
const limpiarRemito = r => String(r || "").trim().toUpperCase();
const remitoValido = r => /^[A-Z0-9-]{3,40}$/.test(r);
const SELECT = "comprobante, nro_factura, punto_venta, cae, cbte_tipo, total, pdf_url, fecha, email_to, email_status, email_error, remito_ref, origen, cuit_cliente, nombre_cliente, domicilio, condicion_venta, items";

function fila(f) {
  return {
    comprobante: f.comprobante, nroFactura: f.nro_factura, puntoVenta: f.punto_venta, cae: f.cae, cbteTipo: Number(f.cbte_tipo),
    total: Math.abs(Number(f.total) || 0), pdfUrl: f.pdf_url || "", fecha: f.fecha, emailTo: f.email_to || "", emailStatus: f.email_status || "",
    emailError: f.email_error || "", origen: f.origen || "", anulada: /^ANULADA POR /.test(String(f.email_error || "")),
    asociada: (String(f.condicion_venta || "").match(/NOTA DE CRÉDITO SOBRE (\S+)/) || [])[1] || "",
  };
}
/* Separador «~»: la op de la Caja trae «|» adentro (caja|desc|…). */
const origenDe = (remito, op, ncInterna) => "caja-nc~" + remito + "~" + op + (ncInterna ? "~" + ncInterna : "");
const partesOrigen = o => { const p = String(o || "").split("~"); return p[0] === "caja-nc" ? { remito: p[1] || "", op: p[2] || "", ncInterna: p[3] || "" } : null; };

function montarNcRemito(app, deps) {
  const sb = () => (typeof deps.supabase === "function" ? deps.supabase() : deps.supabase);
  const enCurso = new Map();   // op → promesa
  const hoy = () => (deps.hoy ? deps.hoy() : new Date().toISOString().slice(0, 10));

  /* Facturas (no NC, no anuladas) y notas nuestras de un conjunto de remitos. */
  async function estadoDe(remitos) {
    const s = sb(); if (!s) throw new Error("Sin Supabase");
    const [qf, qn] = await Promise.all([
      s.from("facturas").select(SELECT).in("remito_ref", remitos).order("nro_factura", { ascending: true }),
      s.from("facturas").select(SELECT).like("origen", "caja-nc~%").order("nro_factura", { ascending: true }),
    ]);
    if (qf.error) throw new Error("No se pudo consultar facturas por remito: " + (qf.error.message || qf.error));
    if (qn.error) throw new Error("No se pudo consultar notas de crédito: " + (qn.error.message || qn.error));
    const out = {};
    for (const r of remitos) out[r] = { facturas: [], anuladas: [], notas: [], restante: 0 };
    for (const f of qf.data || []) { const x = fila(f); if (TIPOS_FACTURA.has(x.cbteTipo) && out[f.remito_ref]) out[f.remito_ref][x.anulada ? "anuladas" : "facturas"].push(x); }
    for (const f of qn.data || []) { const p = partesOrigen(f.origen); if (p && out[p.remito]) out[p.remito].notas.push({ ...fila(f), op: p.op, ncInterna: p.ncInterna === "anulacion" ? "" : p.ncInterna, anulacion: p.ncInterna === "anulacion" }); }
    for (const r of remitos) {
      const e = out[r], vigentes = new Set(e.facturas.map(f => f.comprobante));
      /* Las notas sobre una factura ya anulada no restan de la vigente (la nueva factura del remito arranca entera). */
      e.restante = round2(e.facturas.reduce((a, f) => a + f.total, 0) - e.notas.filter(n => vigentes.has(n.asociada)).reduce((a, n) => a + n.total, 0));
    }
    return out;
  }

  async function emitir(b) {
    const remito = limpiarRemito(b.remito);
    if (!remitoValido(remito)) return { status: 400, json: { ok: false, message: "Remito inválido" } };
    const op = String(b.op || "").trim();
    if (!/^[\w|.:-]{6,120}$/.test(op) || op.includes("~")) return { status: 400, json: { ok: false, message: "Falta la operación (op) de la Caja" } };
    const anular = b.anular === true || b.anular === "true";
    let importe = round2(b.importe);
    if (!anular && !(importe > 0)) return { status: 400, json: { ok: false, message: "El importe tiene que ser mayor que cero" } };
    const motivo = String(b.motivo || "").trim() || (anular ? "Anulación de la factura" : "Nota de crédito");
    const detalle = String(b.detalle || "").trim();
    const ncInterna = anular ? "anulacion" : String(b.ncInterna || "").trim().replace(/~/g, "-");
    const items = (anular ? [] : Array.isArray(b.items) ? b.items : []).map(it => ({
      descripcion: String(it.descripcion || "").trim() || motivo, codigo: it.codigo ? String(it.codigo) : "",
      cantidad: Number(it.cantidad) > 0 ? Number(it.cantidad) : 1,
      precioConIva: round2(it.precioConIva), subtotalConIva: round2(it.subtotalConIva || (Number(it.cantidad) || 1) * Number(it.precioConIva || 0)),
    })).filter(it => it.subtotalConIva > 0);
    const sumaItems = round2(items.reduce((a, it) => a + it.subtotalConIva, 0));
    if (items.length && Math.abs(sumaItems - importe) > 0.05) return { status: 400, json: { ok: false, message: `Los renglones suman $${sumaItems} y el importe es $${importe}` } };

    const est = (await estadoDe([remito]))[remito];
    const yaEmitida = est.notas.find(n => n.op === op);
    if (yaEmitida) return { status: 200, json: { ok: true, yaEmitida: true, notaCredito: yaEmitida, factura: est.facturas[0] || null, anulada: yaEmitida.anulacion ? yaEmitida.asociada : "", restante: est.restante, email: { enviado: yaEmitida.emailStatus === "sent", a: yaEmitida.emailTo, error: yaEmitida.emailError } } };
    if (!est.facturas.length) return { status: 404, json: { ok: false, sinFactura: true, anuladas: est.anuladas.map(f => f.comprobante), message: "El remito " + remito + " no tiene factura vigente en ARCA" + (est.anuladas.length ? " (la " + est.anuladas.map(f => f.comprobante).join(", ") + " está anulada)" : "") } };
    const acreditadoPorFactura = {}; for (const n of est.notas) acreditadoPorFactura[n.asociada] = (acreditadoPorFactura[n.asociada] || 0) + n.total;
    let factura;
    if (anular) {
      /* Anular: la factura que diga la Caja (comprobante) o la única vigente; el importe es todo lo que le resta. */
      const pedida = String(b.comprobante || "").trim().toUpperCase();
      factura = (pedida && est.facturas.find(f => String(f.comprobante).toUpperCase() === pedida)) || est.facturas[0];
      if (pedida && String(factura.comprobante).toUpperCase() !== pedida) return { status: 404, json: { ok: false, sinFactura: true, message: "La factura " + pedida + " no es una factura vigente del remito " + remito } };
      importe = round2(factura.total - (acreditadoPorFactura[factura.comprobante] || 0));
      if (!(importe > 0)) return { status: 409, json: { ok: false, supera: true, restante: 0, message: "La factura " + factura.comprobante + " ya está acreditada por completo" } };
    } else {
      if (importe > est.restante + 0.009) return { status: 409, json: { ok: false, supera: true, restante: est.restante, message: `La factura del remito ${remito} es de $${round2(est.facturas.reduce((a, f) => a + f.total, 0))} y ya tiene notas por $${round2(est.facturas.reduce((a, f) => a + f.total, 0) - est.restante)}: queda $${est.restante} para acreditar, no $${importe}` } };
      /* La factura contra la que va: la que todavía tiene margen para este importe (un remito facturado en partes es raro). */
      factura = est.facturas.length === 1 ? est.facturas[0] : (est.facturas.find(f => f.total - (acreditadoPorFactura[f.comprobante] || 0) >= importe - 0.009) || est.facturas[0]);
    }
    const renglones = items.length ? items : [{ descripcion: anular ? ["Anulación de la factura " + factura.comprobante, motivo !== "Anulación de la factura" ? motivo : "", detalle].filter(Boolean).join(" · ") : [motivo, detalle].filter(Boolean).join(" · "), codigo: "", cantidad: 1, precioConIva: importe, subtotalConIva: importe }];

    const cuit = String((await facturaCompleta(factura.comprobante)).cuit_cliente || "").replace(/\D/g, "");
    if (cuit.length !== 11) return { status: 500, json: { ok: false, message: "La factura " + factura.comprobante + " no tiene CUIT del cliente" } };
    const rec = await deps.padron(cuit);
    const tipoNC = deps.ncTipoDe(factura.cbteTipo);
    const condIva = deps.condIvaNC(rec, tipoNC);
    const pv = await deps.ptoVenta();
    const fecha = hoy();
    const neto = round2(importe / 1.21), iva = round2(importe - neto);

    let nro, result, ultimoError = null;
    for (let intento = 0; intento <= 2; intento++) {
      nro = (await deps.ultimoNro(pv, tipoNC)) + 1;
      const vd = {
        CantReg: 1, PtoVta: pv, CbteTipo: tipoNC, Concepto: 1, DocTipo: 80, DocNro: Number(cuit),
        CbteDesde: nro, CbteHasta: nro, CbteFch: fecha.replace(/-/g, ""),
        ImpTotal: importe, ImpTotConc: 0, ImpNeto: neto, ImpOpEx: 0, ImpIVA: iva, ImpTrib: 0, MonId: "PES", MonCotiz: 1,
        Iva: [{ Id: 5, BaseImp: neto, Importe: iva }], CondicionIVAReceptorId: condIva,
        CbtesAsoc: [{ Tipo: Number(factura.cbteTipo), PtoVta: Number(factura.puntoVenta), Nro: Number(factura.nroFactura) }],
      };
      try { result = await deps.crearVoucher(vd); break; }
      catch (e) {
        ultimoError = e; const msg = String((e && e.message) || "");
        if (intento < 2 && (msg.includes("400") || msg.includes("10016"))) { await new Promise(r => setTimeout(r, 800)); continue; }
        throw e;
      }
    }
    if (!result) throw ultimoError || new Error("ARCA no autorizó la nota");

    const comprobante = deps.labelDe(tipoNC, pv, nro);
    const asociada = factura.comprobante;
    /* Guardar ANTES del PDF y del email: si algo de eso falla, la nota ya está registrada (y la op no se repite). */
    const registro = await deps.guardar({
      comprobante, cbteTipo: tipoNC, cuitCliente: cuit, nombreCliente: rec.nombre, domicilio: rec.domicilioAfip || "", nro, pv, cae: result.CAE,
      impTotal: -importe, pdfPublicUrl: "", condicionVenta: `NOTA DE CRÉDITO SOBRE ${asociada} · REMITO ${remito}`, fecha,
      items: renglones.map(it => ({ descripcion: it.descripcion, cantidad: it.cantidad, ...(it.codigo ? { codigo: it.codigo } : {}), precio_con_iva: it.precioConIva, subtotal_con_iva: it.subtotalConIva })),
      emailAEnviar: "", origen: origenDe(remito, op, ncInterna),
    });
    /* Anulación: la factura original deja de ser la del remito (mismo criterio que /anular-comprobante). Si esto falla, la nota
       ya existe: se avisa en la respuesta (facturaMarcada:false) y se puede marcar a mano. */
    let marcada = !anular;
    if (anular) { try { await deps.marcarAnulada(asociada, comprobante, result.CAE); marcada = true; } catch (e) { console.warn("⚠️ [NC remito] No se pudo marcar la factura como anulada: " + ((e && e.message) || e)); } }

    let pdfUrl = "", pdfBuffer = null;
    try {
      const html = await deps.htmlNC({
        receptor: { cuit, nombre: rec.nombre, domicilioAfip: rec.domicilioAfip || "", condicionIVA: deps.condIvaTexto(condIva) },
        fechaISO: fecha, pv, nro, cae: result.CAE, caeVtoISO: result.CAEFchVto, total: importe, cbteTipo: tipoNC,
        originalComprobante: asociada, originalCae: factura.cae || "", motivo: [motivo, detalle].filter(Boolean).join(" · "),
        condicionVenta: (anular ? "Anulación de la factura " : "Nota de crédito sobre ") + asociada + (remito ? " · remito " + remito : ""),
        items: renglones.map(it => ({ descripcion: it.descripcion, codigo: it.codigo, cantidad: it.cantidad, precioNeto: round2(it.precioConIva / 1.21), subtotalNeto: round2(it.subtotalConIva / 1.21), precioConIva: it.precioConIva, subtotalConIva: it.subtotalConIva })),
        qrPayload: { ver: 1, fecha, cuit: deps.cuitEmisor, ptoVta: pv, tipoCmp: tipoNC, nroCmp: nro, importe, moneda: "PES", ctz: 1, tipoDocRec: 80, nroDocRec: Number(cuit), tipoCodAut: "E", codAut: Number(result.CAE) },
      });
      const p = await deps.pdf(html, `NC_${String(pv).padStart(5, "0")}-${String(nro).padStart(8, "0")}`);
      pdfBuffer = p.buffer; pdfUrl = p.url || "";
      if (pdfUrl) await deps.guardarPdfUrl(comprobante, pdfUrl);
    } catch (e) { console.warn("⚠️ [NC remito] PDF falló (la nota quedó guardada): " + ((e && e.message) || e)); }

    /* Email al cliente: los de su ficha de Queruclor (por CUIT); si Laura escribió uno, ese. Copia oculta a la casilla propia. */
    const email = { enviado: false, a: "", error: "" };
    try {
      const dest = await deps.destino({ tipeado: String(b.emailCliente || "").trim(), cuit, defecto: factura.emailTo || deps.defaultEmail });
      email.a = dest.lista.join(", ");
      if (!dest.lista.length) throw new Error("sin email del cliente");
      await deps.enviarEmail({
        to: dest.lista, bcc: dest.copiaOculta || "", subject: (anular ? `Anulación de la factura ${asociada} · nota de crédito ${comprobante}` : `Nota de crédito ${comprobante}`) + ` · ${deps.nombreVisible}`,
        html: cuerpoEmail({ nombre: rec.nombre, comprobante, asociada, remito, importe, motivo, detalle, renglones, nombreVisible: deps.nombreVisible, anulacion: anular }),
        attachments: pdfBuffer && pdfBuffer.length ? [{ filename: deps.nombreArchivo(comprobante, rec.nombre), content: pdfBuffer.toString("base64") }] : [],
      });
      email.enviado = true;
      await deps.estadoEmail(comprobante, "sent", "", email.a);
    } catch (e) {
      email.error = String((e && e.message) || e);
      await deps.estadoEmail(comprobante, "failed", email.error, email.a).catch(() => {});
    }

    const nota = { comprobante, puntoVenta: pv, nroFactura: nro, cae: result.CAE, cbteTipo: tipoNC, total: importe, pdfUrl, fecha, asociada, op, ncInterna: anular ? "" : ncInterna, anulacion: anular, origen: registro && registro.origen || origenDe(remito, op, ncInterna) };
    return { status: 200, json: { ok: true, notaCredito: nota, factura: { comprobante: asociada, total: factura.total }, anulada: anular ? asociada : "", facturaMarcada: marcada, restante: round2(est.restante - importe), email } };
  }

  async function facturaCompleta(comprobante) {
    const s = sb(); const { data, error } = await s.from("facturas").select("cuit_cliente, nombre_cliente, domicilio").eq("comprobante", comprobante).limit(1);
    if (error) throw new Error(error.message || String(error));
    return (data && data[0]) || {};
  }

  app.post("/nc-remito", async (req, res) => {
    const op = String((req.body || {}).op || "").trim();
    if (op && enCurso.has(op)) return res.status(409).json({ ok: false, enCurso: true, message: "Esa nota ya se está emitiendo: esperá la respuesta" });
    const p = emitir(req.body || {}).catch(e => ({ status: 502, json: { ok: false, message: "No se pudo emitir la nota en ARCA: " + ((e && e.message) || e) } }));
    if (op) enCurso.set(op, p);
    try { const r = await p; res.status(r.status).json(r.json); }
    finally { if (op) enCurso.delete(op); }
  });

  app.get("/nc-remito/:remito", async (req, res) => {
    try {
      const r = limpiarRemito(req.params.remito);
      if (!remitoValido(r)) return res.status(400).json({ ok: false, message: "Remito inválido" });
      const e = (await estadoDe([r]))[r];
      res.json({ ok: true, remito: r, ...e });
    } catch (e) { res.status(502).json({ ok: false, message: e.message }); }
  });

  app.get("/nc-remitos", async (req, res) => {
    try {
      const lista = [...new Set(String(req.query.remitos || "").split(",").map(limpiarRemito).filter(remitoValido))].slice(0, 200);
      if (!lista.length) return res.json({ ok: true, remitos: {} });
      res.json({ ok: true, remitos: await estadoDe(lista) });
    } catch (e) { res.status(502).json({ ok: false, message: e.message }); }
  });

  return { estadoDe, emitir };
}

function esc(s) { return String(s == null ? "" : s).replace(/[&<>"']/g, c => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[c])); }
const money = n => "$ " + Number(n || 0).toLocaleString("es-AR", { minimumFractionDigits: 2, maximumFractionDigits: 2 });

function cuerpoEmail({ nombre, comprobante, asociada, remito, importe, motivo, detalle, renglones, nombreVisible, anulacion }) {
  const filas = (renglones || []).map(it => `<tr><td style="padding:6px 8px;border-bottom:1px solid #e2e8f0">${esc(it.descripcion)}</td><td style="padding:6px 8px;border-bottom:1px solid #e2e8f0;text-align:right">${esc(it.cantidad)}</td><td style="padding:6px 8px;border-bottom:1px solid #e2e8f0;text-align:right">${esc(money(it.subtotalConIva))}</td></tr>`).join("");
  return `<div style="font-family:'Segoe UI',Helvetica,Arial,sans-serif;color:#1a1a1a;max-width:600px;margin:20px auto;border:1px solid #e2e8f0;border-radius:8px;overflow:hidden">
    <div style="background:#0f172a;padding:26px;text-align:center"><h1 style="color:#fff;margin:0;font-size:22px;font-weight:900">${esc(nombreVisible)}</h1>
      <p style="color:#94a3b8;margin:5px 0 0;font-size:12px;text-transform:uppercase;letter-spacing:.5px">Nota de crédito</p></div>
    <div style="padding:26px">
      <p style="font-size:15px;line-height:1.6;color:#334155;margin-top:0">Hola <strong>${esc(nombre)}</strong>,</p>
      ${anulacion
        ? `<p style="font-size:15px;line-height:1.6;color:#334155">Anulamos la <strong>factura ${esc(asociada)}</strong>${remito ? ` (remito ${esc(remito)})` : ""} mediante la <strong>nota de crédito ${esc(comprobante)}</strong> por <strong>${esc(money(importe))}</strong>. La factura anulada no debe tomarse en cuenta: le emitiremos la factura correspondiente con los datos de facturación correctos.</p>`
        : `<p style="font-size:15px;line-height:1.6;color:#334155">Le emitimos la <strong>nota de crédito ${esc(comprobante)}</strong> por <strong>${esc(money(importe))}</strong>, sobre la factura <strong>${esc(asociada)}</strong>${remito ? ` (remito ${esc(remito)})` : ""}. Ese importe queda a su favor en su cuenta.</p>`}
      <div style="background:#f8fafc;border:1px solid #e2e8f0;border-left:4px solid #3b82f6;border-radius:8px;padding:16px;margin:20px 0;font-size:13px;color:#475569;line-height:1.8">
        <div><strong>Motivo:</strong> ${esc(motivo)}${detalle ? " · " + esc(detalle) : ""}</div>
        <table style="width:100%;border-collapse:collapse;margin-top:10px;font-size:13px"><thead><tr><th style="text-align:left;padding:6px 8px;border-bottom:2px solid #cbd5e1">Detalle</th><th style="text-align:right;padding:6px 8px;border-bottom:2px solid #cbd5e1">Cant.</th><th style="text-align:right;padding:6px 8px;border-bottom:2px solid #cbd5e1">Importe</th></tr></thead><tbody>${filas}</tbody></table>
        <div style="margin-top:10px;padding-top:10px;border-top:1px dashed #cbd5e1;font-size:15px;color:#0f172a"><strong>Total de la nota: ${esc(money(importe))}</strong></div>
      </div>
      <p style="font-size:14px;color:#64748b;line-height:1.6;background:#f1f5f9;padding:12px;border-radius:6px;text-align:center">📎 Adjuntamos el PDF oficial autorizado por ARCA.</p>
      <p style="font-size:15px;line-height:1.6;color:#334155;margin-top:26px">Atentamente,<br><strong>Administración ${esc(nombreVisible)}</strong></p>
    </div>
    <div style="background:#f1f5f9;padding:16px;text-align:center;font-size:11px;color:#64748b;border-top:1px solid #e2e8f0">Este es un envío automático desde el sistema de facturación.</div>
  </div>`;
}

module.exports = { montarNcRemito, origenDe, partesOrigen, cuerpoEmail, TIPOS_FACTURA };
