/* facturas.mercadolimpio.ar — 14/12/2026
   Link presentable para las facturas que la Caja manda por WhatsApp.
     /f/<nombre-del-pdf>       página con logo, datos del comprobante y botón al PDF;
                               para WhatsApp/Telegram/etc. lleva la vista previa (título, texto, imagen).
     /f/<nombre-del-pdf>/pdf   redirige al PDF real (sigue en Supabase Storage).
     /catalogo                 catálogo Queruclor público (16/12/2026, catalogo.js).
     /og.jpg /logo.png /favicon.png  imágenes propias.
   El nombre del PDF trae un sufijo aleatorio (FAA_00005-00000143_mwuncsj2_657c5ce2): no se adivina.
   Los datos salen de la función factura_publica() (anon, solo lo que ya dice el PDF).
   16/12/2026: sección «Pagá por transferencia» (alias, CBU, CUIT y titular con botón Copiar, y un QR
   que abre esta misma página en el celular). Los datos de la cuenta viven en las vars PAGO_* del
   wrangler.toml; sin PAGO_CBU la sección no se muestra. En las notas de crédito tampoco.
   16/12/2026: link CORTO por número: /<pv>-<nro>-<clave> (p. ej. /5-143-mwuncsj2; la clave es el primer sufijo del nombre del
   PDF, así el número solo no alcanza). /f/<nombre> sigue andando. Y recibos / notas de crédito de Queruclor (migración 073):
   /r/<pdf> y /nc/<pdf>, con los datos de qr_documento_publico() y el PDF en el bucket público qr-documentos. */
import { OG_JPG, LOGO_PNG, FAVICON_PNG } from "./assets.js";
import QR from "qrcode/lib/core/qrcode.js";
import { paginaCatalogo, paginaCatalogoError, leerCatalogo } from "./catalogo.js";

const TIPOS = { 1: "Factura A", 6: "Factura B", 11: "Factura C", 51: "Factura M", 2: "Nota de débito A", 7: "Nota de débito B", 12: "Nota de débito C",
  3: "Nota de crédito A", 8: "Nota de crédito B", 13: "Nota de crédito C", 201: "Factura de crédito A", 206: "Factura de crédito B", 211: "Factura de crédito C",
  203: "Nota de crédito FCE A", 208: "Nota de crédito FCE B" };
const RE_NOMBRE = /^[A-Za-z0-9_-]{12,120}$/;

export const esc = s => String(s == null ? "" : s).replace(/[&<>"']/g, c => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[c]));
export function money(n) {
  const v = Math.round(Number(n || 0) * 100) / 100, neg = v < 0, a = Math.abs(v);
  const [ent, dec] = a.toFixed(2).split(".");
  return (neg ? "-" : "") + "$" + ent.replace(/\B(?=(\d{3})+(?!\d))/g, ".") + "," + dec;
}
export function fechaLinda(iso) { const m = String(iso || "").match(/^(\d{4})-(\d{2})-(\d{2})/); return m ? m[3] + "/" + m[2] + "/" + m[1] : String(iso || ""); }
export function comprobante(f) {
  const c = String(f.comprobante || ""), num = (c.match(/(\d{4,5})-(\d{8})$/) || [])[0] || c;
  const clase = TIPOS[Number(f.cbte_tipo)] || (/^NC/i.test(c) ? "Nota de crédito" : /^ND/i.test(c) ? "Nota de débito" : "Factura");
  return { clase, numero: num, puntoVenta: num.split("-")[0] || "", nro: num.split("-")[1] || "" };
}
/* Datos de la cuenta para transferir, desde las vars del Worker. Sin CBU → null (no se muestra nada). */
export function datosPago(env) {
  const cbu = String(env.PAGO_CBU || "").replace(/\D/g, "");
  if (!/^\d{22}$/.test(cbu)) return null;
  return { cbu, alias: String(env.PAGO_ALIAS || "").trim(), cuit: String(env.PAGO_CUIT || "").replace(/\D/g, ""), titular: String(env.PAGO_TITULAR || "").trim(),
    banco: String(env.PAGO_BANCO || "").trim(), cuenta: String(env.PAGO_CUENTA || "").trim() };
}
export const cuitLindo = c => /^\d{11}$/.test(c) ? c.slice(0, 2) + "-" + c.slice(2, 10) + "-" + c.slice(10) : c;
export const cbuLindo = c => /^\d{22}$/.test(c) ? c.replace(/(\d{4})(?=\d)/g, "$1 ") : c;
/* QR como SVG (sin dependencias de Node: solo el núcleo de la librería qrcode). */
export function qrSvg(texto, { px = 160, etiqueta = "Código QR" } = {}) {
  const q = QR.create(texto, { errorCorrectionLevel: "M" }), n = q.modules.size, d = q.modules.data, m = 2;
  let path = "";
  for (let y = 0; y < n; y++) { let x = 0; while (x < n) { if (!d[y * n + x]) { x++; continue; } let w = 0; while (x + w < n && d[y * n + x + w]) w++; path += `M${x + m} ${y + m}h${w}v1h-${w}z`; x += w; } }
  const t = n + m * 2;
  return `<svg class="qr" role="img" aria-label="${esc(etiqueta)}" viewBox="0 0 ${t} ${t}" width="${px}" height="${px}" shape-rendering="crispEdges"><rect width="${t}" height="${t}" fill="#fff"/><path d="${path}" fill="#000"/></svg>`;
}
export function seccionPago(pago, { url, total }) {
  if (!pago) return "";
  const fila = (nombre, valor, mostrar, cls = "") => valor ? `<div class="fila"><span class="k">${esc(nombre)}</span><span class="v ${cls}">${esc(mostrar || valor)}</span><button type="button" class="cp" data-copiar="${esc(valor)}" aria-label="Copiar ${esc(nombre)}">Copiar</button></div>` : "";
  const todo = [pago.alias && "Alias: " + pago.alias, "CBU: " + pago.cbu, pago.cuit && "CUIT: " + cuitLindo(pago.cuit), pago.titular && "Titular: " + pago.titular, pago.banco && (pago.banco + (pago.cuenta ? " · " + pago.cuenta : "")), total && "Importe: " + total].filter(Boolean).join("\n");
  return `<section class="pago" id="pagar" aria-labelledby="pagar-t">
<div class="pago-cab"><h2 id="pagar-t">Pagá por transferencia</h2><p>Tocá <b>Copiar</b> y pegalo en la app de tu banco.</p></div>
<div class="pago-cuerpo">
<div class="filas">${fila("Alias", pago.alias)}${fila("CBU", pago.cbu, cbuLindo(pago.cbu), "num")}${fila("CUIT", pago.cuit, cuitLindo(pago.cuit), "num")}${pago.titular ? `<div class="fila"><span class="k">Titular</span><span class="v">${esc(pago.titular)}</span><span class="cp vacio"></span></div>` : ""}${pago.banco ? `<div class="fila"><span class="k">Banco</span><span class="v">${esc(pago.banco)}${pago.cuenta ? " · " + esc(pago.cuenta) : ""}</span><span class="cp vacio"></span></div>` : ""}
<button type="button" class="cp todo" data-copiar="${esc(todo)}">Copiar todos los datos</button></div>
<figure class="qrbox">${qrSvg(url + "#pagar", { px: 148, etiqueta: "QR que abre esta factura en el celular" })}<figcaption>¿Lo estás viendo en la compu? Escaneá con el celular y copiá los datos desde ahí.</figcaption></figure>
</div>
<p class="pago-pie">Cuando transfieras, respondé el WhatsApp con el comprobante y te mandamos el recibo.</p>
</section>`;
}
/* Link corto a partir del nombre del PDF: FAA_00005-00000143_mwuncsj2_657c5ce2 → /5-143-mwuncsj2. Si el nombre no tiene esa forma, null. */
export function cortoDesdeNombre(nombre) {
  const m = String(nombre || "").match(/^[A-Za-z]+_(\d{1,5})-(\d{1,8})_([A-Za-z0-9]{6,12})_[A-Za-z0-9]+$/);
  return m ? `${Number(m[1])}-${Number(m[2])}-${m[3]}` : null;
}
const FORMAS = { transferencia: "Transferencia", efectivo: "Efectivo", cheque: "Cheque", mixto: "Efectivo y transferencia", devolucion: "Devolución de mercadería", ajuste: "Ajuste de cuenta", descuento: "Descuento", bonificacion: "Bonificación" };
export const formaLinda = f => FORMAS[String(f || "").toLowerCase()] || (f ? String(f).charAt(0).toUpperCase() + String(f).slice(1) : "");
export const numeroDoc = n => String(n || "").replace(/^(REC|NC)-/i, "");
export function nombreDesdeUrl(pdfUrl) { const m = String(pdfUrl || "").match(/\/facturas-pdf\/pdf\/([A-Za-z0-9_-]+)\.pdf(?:$|\?)/); return m ? m[1] : null; }

/* ── Página ───────────────────────────────────────────────────────────── */
const CSS = `
:root{--bg:#eef2f6;--card:#fff;--ink:#10233f;--ink2:#334155;--muted:#64748b;--line:#e2e8f0;--navy:#10233f;--verde:#0f7a43;--verde2:#0c6236;--chip:#f1f5f9;--ok:#dcfce7;--okink:#14532d}
:root:not([data-theme="light"]){color-scheme:light dark}
@media (prefers-color-scheme:dark){:root:not([data-theme="light"]){--bg:#0b1526;--card:#132236;--ink:#e6edf5;--ink2:#cbd5e1;--muted:#94a3b8;--line:#243957;--navy:#e6edf5;--chip:#1b2d47;--ok:#123524;--okink:#bbf7d0}}
:root[data-theme="dark"]{--bg:#0b1526;--card:#132236;--ink:#e6edf5;--ink2:#cbd5e1;--muted:#94a3b8;--line:#243957;--navy:#e6edf5;--chip:#1b2d47;--ok:#123524;--okink:#bbf7d0}
*{box-sizing:border-box}html{-webkit-text-size-adjust:100%}
body{margin:0;background:var(--bg);color:var(--ink);font-family:system-ui,-apple-system,"Segoe UI",Roboto,"Helvetica Neue",Arial,sans-serif;line-height:1.45;min-height:100svh;display:flex;flex-direction:column}
main{flex:1;display:flex;align-items:flex-start;justify-content:center;padding:28px 16px 24px}
.card{background:var(--card);border:1px solid var(--line);border-radius:22px;width:min(560px,100%);box-shadow:0 18px 50px rgba(16,35,63,.10);overflow:hidden}
.top{padding:26px 24px 18px;text-align:center;border-bottom:1px solid var(--line)}
.top img{width:min(240px,62%);height:auto;display:block;margin:0 auto}
@media (prefers-color-scheme:dark){:root:not([data-theme="light"]) .top img{filter:invert(1) hue-rotate(180deg) brightness(1.6)}}
:root[data-theme="dark"] .top img{filter:invert(1) hue-rotate(180deg) brightness(1.6)}
.body{padding:22px 24px 24px}
.eyebrow{margin:0 0 6px;font-size:11.5px;font-weight:800;letter-spacing:.12em;text-transform:uppercase;color:var(--muted)}
h1{margin:0;font-size:clamp(22px,5.6vw,28px);line-height:1.15;letter-spacing:-.01em;text-wrap:balance}
h1 b{font-variant-numeric:tabular-nums;white-space:nowrap}
.ok{display:inline-flex;align-items:center;gap:6px;margin-top:10px;padding:5px 10px;border-radius:999px;background:var(--ok);color:var(--okink);font-size:12.5px;font-weight:700}
.ok svg{width:14px;height:14px}
dl{margin:18px 0 0;display:grid;grid-template-columns:auto 1fr;gap:9px 16px;font-size:15px}
dt{margin:0;color:var(--muted);font-weight:600;white-space:nowrap}dd{margin:0;color:var(--ink2);font-weight:600;overflow-wrap:anywhere}
dd.num{font-variant-numeric:tabular-nums}
.total{margin:18px 0 0;padding:16px 18px;border-radius:16px;background:var(--chip);display:flex;align-items:baseline;justify-content:space-between;gap:12px;flex-wrap:wrap}
.total span{font-size:13px;font-weight:700;color:var(--muted);text-transform:uppercase;letter-spacing:.08em}
.total b{font-size:clamp(24px,7vw,32px);font-variant-numeric:tabular-nums;letter-spacing:-.01em;color:var(--ink)}
.btn{display:flex;align-items:center;justify-content:center;gap:10px;margin-top:18px;min-height:56px;padding:12px 18px;border-radius:14px;background:var(--verde);color:#fff;font-size:17px;font-weight:800;text-decoration:none;transition:background .15s,transform .05s}
.btn:hover{background:var(--verde2)}.btn:active{transform:translateY(1px)}.btn:focus-visible{outline:3px solid #2563eb;outline-offset:3px}
.btn svg{width:22px;height:22px;flex:none}
.sec{display:block;margin-top:12px;text-align:center;color:var(--muted);font-size:13.5px}
.sec a{color:inherit}
footer{padding:0 16px 26px;text-align:center;color:var(--muted);font-size:12.5px;line-height:1.5}
footer b{color:var(--ink2)}footer a{color:inherit}
.err h1{font-size:22px}.err p{margin:10px 0 0;color:var(--ink2);font-size:15px}
.imp{list-style:none;margin:6px 0 0;padding:0;display:flex;flex-direction:column;gap:6px}
.imp li{display:flex;justify-content:space-between;gap:12px;font-size:14.5px;color:var(--ink2);font-weight:600;font-variant-numeric:tabular-nums}
@media (prefers-reduced-motion:reduce){.btn{transition:none}}
.pago{margin-top:22px;border:1px solid var(--line);border-radius:16px;overflow:hidden}
.pago:target{box-shadow:0 0 0 3px var(--verde)}
.pago-cab{padding:14px 16px 10px;border-bottom:1px solid var(--line)}
.pago-cab h2{margin:0;font-size:17px;letter-spacing:-.01em}.pago-cab p{margin:4px 0 0;color:var(--muted);font-size:13.5px}
.pago-cuerpo{display:grid;grid-template-columns:minmax(0,1fr) auto;gap:14px 18px;padding:14px 16px;align-items:start}
.filas{display:flex;flex-direction:column;gap:8px;min-width:0}
.fila{display:grid;grid-template-columns:50px minmax(0,1fr) auto;gap:8px;align-items:center;min-height:40px}
.fila .k{font-size:12px;font-weight:700;color:var(--muted);text-transform:uppercase;letter-spacing:.06em}
.fila .v{font-weight:700;color:var(--ink);font-size:15px;overflow-wrap:anywhere;line-height:1.3}
.fila .v.num{font-variant-numeric:tabular-nums}
.cp{min-width:72px;min-height:40px;padding:0 12px;border:1px solid var(--line);border-radius:10px;background:var(--chip);color:var(--ink);font:inherit;font-size:13.5px;font-weight:700;cursor:pointer}
.cp:hover{border-color:var(--verde)}.cp:focus-visible{outline:3px solid #2563eb;outline-offset:2px}
.cp.hecho{background:var(--ok);color:var(--okink);border-color:transparent}
.cp.vacio{visibility:hidden;min-height:0;padding:0;border:0}
.cp.todo{margin-top:4px;width:100%;min-height:44px;background:transparent;border-color:var(--verde);color:var(--verde)}
.cp.todo.hecho{background:var(--ok);color:var(--okink)}
.qrbox{margin:0;display:flex;flex-direction:column;align-items:center;gap:8px;width:148px}
.qr{display:block;border-radius:10px;border:1px solid var(--line)}
.qrbox figcaption{font-size:11.5px;color:var(--muted);text-align:center;line-height:1.35}
.pago-pie{margin:0;padding:12px 16px;border-top:1px solid var(--line);background:var(--chip);color:var(--ink2);font-size:13.5px}
@media (max-width:430px){.pago-cuerpo{grid-template-columns:1fr}.qrbox{display:none}}
`;
const JS_COPIAR = `<script>document.addEventListener("click",function(e){var b=e.target.closest("[data-copiar]");if(!b)return;var v=b.getAttribute("data-copiar");function fin(){var t=b.textContent;b.textContent="Copiado";b.classList.add("hecho");setTimeout(function(){b.textContent=t;b.classList.remove("hecho")},1600)}function viejo(){try{var ta=document.createElement("textarea");ta.value=v;ta.setAttribute("readonly","");ta.style.position="fixed";ta.style.opacity="0";document.body.appendChild(ta);ta.select();document.execCommand("copy");document.body.removeChild(ta);fin()}catch(_){}}(navigator.clipboard&&navigator.clipboard.writeText?navigator.clipboard.writeText(v):Promise.reject()).then(fin,viejo)});</script>`;
const ICO_PDF = '<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2.2" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true"><path d="M14 3H7a2 2 0 0 0-2 2v14a2 2 0 0 0 2 2h10a2 2 0 0 0 2-2V8z"/><path d="M14 3v5h5"/><path d="M9 13h6M9 17h6"/></svg>';
const ICO_OK = '<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="3" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true"><path d="M20 6 9 17l-5-5"/></svg>';

function cabeza({ titulo, descripcion, url, dominio, noindex = true }) {
  return `<!DOCTYPE html><html lang="es-AR"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1,viewport-fit=cover">
<title>${esc(titulo)}</title>
<meta name="description" content="${esc(descripcion)}">${noindex ? '<meta name="robots" content="noindex,nofollow">' : ""}
<meta name="theme-color" content="#10233f">
<meta property="og:type" content="website"><meta property="og:site_name" content="Mercado Limpio Distribuidora"><meta property="og:locale" content="es_AR">
<meta property="og:title" content="${esc(titulo)}"><meta property="og:description" content="${esc(descripcion)}"><meta property="og:url" content="${esc(url)}">
<meta property="og:image" content="${esc(dominio)}/og.jpg"><meta property="og:image:secure_url" content="${esc(dominio)}/og.jpg"><meta property="og:image:type" content="image/jpeg"><meta property="og:image:width" content="1200"><meta property="og:image:height" content="630"><meta property="og:image:alt" content="Mercado Limpio Distribuidora · Factura electrónica">
<meta name="twitter:card" content="summary_large_image"><meta name="twitter:title" content="${esc(titulo)}"><meta name="twitter:description" content="${esc(descripcion)}"><meta name="twitter:image" content="${esc(dominio)}/og.jpg">
<link rel="icon" type="image/png" href="/favicon.png"><link rel="apple-touch-icon" href="/favicon.png">
<style>${CSS}</style></head><body>`;
}
const pie = (interno = false) => `<footer><b>Mercado Limpio Distribuidora</b> · <a href="mailto:ventas@mercadolimpio.ar">ventas@mercadolimpio.ar</a><br>${interno ? "Comprobante interno de la cuenta corriente con Mercado Limpio Distribuidora." : "Comprobante electrónico autorizado por ARCA."} Si el PDF no abre, pedinos que te lo reenviemos.</footer></body></html>`;

export function paginaFactura(f, { url, dominio, pdfUrl, pago = null }) {
  const c = comprobante(f), cliente = String(f.nombre_cliente || "").trim(), total = money(f.total), fecha = fechaLinda(f.fecha);
  const titulo = `${c.clase} ${c.numero} · Mercado Limpio`;
  const descripcion = [cliente, fecha, "Total " + total].filter(Boolean).join(" · ") + ". Tocá para abrir el PDF.";
  return cabeza({ titulo, descripcion, url, dominio }) + `<main><article class="card">
<div class="top"><img src="/logo.png" width="480" height="289" alt="Mercado Limpio Distribuidora"></div>
<div class="body">
<p class="eyebrow">Comprobante electrónico</p>
<h1>${esc(c.clase)} <b>${esc(c.numero)}</b></h1>
<span class="ok">${ICO_OK} Autorizada por ARCA</span>
<dl>${cliente ? `<dt>Cliente</dt><dd>${esc(cliente)}</dd>` : ""}<dt>Fecha</dt><dd class="num">${esc(fecha)}</dd>${f.cae ? `<dt>CAE</dt><dd class="num">${esc(f.cae)}</dd>` : ""}</dl>
<div class="total"><span>Total</span><b>${esc(total)}</b></div>
<a class="btn" href="${esc(pdfUrl)}" target="_blank" rel="noopener">${ICO_PDF} Abrir la factura (PDF)</a>
<span class="sec">¿No abre? <a href="${esc(pdfUrl)}" download>Descargar el PDF</a></span>
${/^Nota de crédito/.test(c.clase) ? "" : seccionPago(pago, { url, total })}
</div></article></main>` + (pago ? JS_COPIAR : "") + pie();
}
export function paginaDocumento(d, { url, dominio, pdfUrl }) {
  const esNc = d.tipo === "nc", esAjuste = esNc && /ajuste/i.test(String(d.forma || ""));
  const clase = esNc ? (esAjuste ? "Ajuste de cuenta" : "Nota de crédito") : "Recibo", numero = numeroDoc(d.numero), cliente = String(d.cliente_nombre || "").trim();
  const total = money(d.importe), fecha = fechaLinda(d.fecha), det = d.detalle && typeof d.detalle === "object" ? d.detalle : {};
  const titulo = `${clase} ${numero} · Mercado Limpio`;
  const descripcion = [cliente, fecha, (esNc ? "Acreditado " : "Pago de ") + total].filter(Boolean).join(" · ") + ". Tocá para abrir el PDF.";
  const imput = Array.isArray(det.imputaciones) ? det.imputaciones.filter(i => i && i.comprobante) : [];
  const filas = [cliente ? ["Cliente", cliente] : null, ["Fecha", fecha, "num"],
    esNc ? ["Motivo", formaLinda(d.forma) || "Nota de crédito"] : ["Forma de pago", formaLinda(d.forma) || "—"],
    esNc && det.remito ? ["Por el comprobante", det.remito, "num"] : null].filter(Boolean);
  return cabeza({ titulo, descripcion, url, dominio }) + `<main><article class="card">
<div class="top"><img src="/logo.png" width="480" height="289" alt="Mercado Limpio Distribuidora"></div>
<div class="body">
<p class="eyebrow">${esNc ? "Cuenta corriente" : "Comprobante de pago"}</p>
<h1>${esc(clase)} <b>${esc(numero)}</b></h1>
<span class="ok">${ICO_OK} ${esNc ? "Acreditado en tu cuenta" : "Pago registrado"}</span>
<dl>${filas.map(([k, v, c]) => `<dt>${esc(k)}</dt><dd${c ? ` class="${c}"` : ""}>${esc(v)}</dd>`).join("")}</dl>
${imput.length ? `<p class="eyebrow" style="margin-top:16px">Aplicado a</p><ul class="imp">${imput.map(i => `<li><span>${esc(i.comprobante)}</span><b>${esc(money(i.importe))}</b></li>`).join("")}</ul>` : ""}
<div class="total"><span>${esNc ? "Importe acreditado" : "Importe"}</span><b>${esc(total)}</b></div>
${!esNc && Number(det.sobrante) > 0.009 ? `<p class="sec" style="text-align:left">Quedan <b>${esc(money(det.sobrante))}</b> a tu favor.</p>` : ""}
<a class="btn" href="${esc(pdfUrl)}" target="_blank" rel="noopener">${ICO_PDF} Abrir ${esNc ? "la nota" : "el recibo"} (PDF)</a>
<span class="sec">¿No abre? <a href="${esc(pdfUrl)}" download>Descargar el PDF</a></span>
</div></article></main>` + pie(true);
}
export function paginaNoEncontrada({ url, dominio }) {
  return cabeza({ titulo: "Comprobante no disponible · Mercado Limpio", descripcion: "Este link no corresponde a ninguna factura. Pedinos que te la reenviemos.", url, dominio }) +
    `<main><article class="card"><div class="top"><img src="/logo.png" width="480" height="289" alt="Mercado Limpio Distribuidora"></div>
<div class="body err"><p class="eyebrow">Comprobante electrónico</p><h1>No encontramos esta factura</h1>
<p>El link puede estar incompleto o haber cambiado. Escribinos a <a href="mailto:ventas@mercadolimpio.ar">ventas@mercadolimpio.ar</a> o respondé el WhatsApp y te la reenviamos.</p></div></article></main>` + pie();
}
export function paginaInicio({ url, dominio }) {
  return cabeza({ titulo: "Mercado Limpio Distribuidora · Facturas", descripcion: "Comprobantes electrónicos de Mercado Limpio Distribuidora.", url, dominio, noindex: false }) +
    `<main><article class="card"><div class="top"><img src="/logo.png" width="480" height="289" alt="Mercado Limpio Distribuidora"></div>
<div class="body err"><p class="eyebrow">Comprobantes electrónicos</p><h1>Acá llegan las facturas que te mandamos</h1>
<p>Cada factura tiene su propio link, que te enviamos por WhatsApp o por correo. Consultas: <a href="mailto:ventas@mercadolimpio.ar">ventas@mercadolimpio.ar</a>.</p></div></article></main>` + pie();
}

/* ── Datos ─────────────────────────────────────────────────────────────── */
async function rpc(env, fn, args, fetchFn) {
  const r = await fetchFn(env.SUPABASE_URL + "/rest/v1/rpc/" + fn, { method: "POST", headers: { apikey: env.SUPABASE_ANON_KEY, Authorization: "Bearer " + env.SUPABASE_ANON_KEY, "Content-Type": "application/json" }, body: JSON.stringify(args) });
  if (!r.ok) return null;
  const d = await r.json();
  return d && typeof d === "object" ? d : null;
}
export const buscarFacturaCorta = (env, pv, nro, clave, fetchFn = fetch) => rpc(env, "factura_publica_corta", { p_pv: pv, p_nro: nro, p_clave: clave }, fetchFn);
export const buscarDocumento = (env, nombre, fetchFn = fetch) => rpc(env, "qr_documento_publico", { p_pdf: nombre }, fetchFn);
export async function buscarFactura(env, nombre, fetchFn = fetch) {
  const r = await fetchFn(env.SUPABASE_URL + "/rest/v1/rpc/factura_publica", {
    method: "POST", headers: { "Content-Type": "application/json", apikey: env.SUPABASE_ANON_KEY, Authorization: "Bearer " + env.SUPABASE_ANON_KEY },
    body: JSON.stringify({ p_pdf: nombre }),
  });
  if (!r.ok) throw new Error("factura_publica " + r.status);
  const j = await r.json();
  return j && typeof j === "object" && j.comprobante ? j : null;
}

const b64 = s => Uint8Array.from(atob(s), c => c.charCodeAt(0));
// Content-Length explícito: el rastreador de WhatsApp lo necesita para decidir si muestra la imagen grande (sin él cae a la miniatura chica recortada).
const imagen = (b, tipo) => { const bytes = b64(b); return new Response(bytes, { headers: { "Content-Type": tipo, "Content-Length": String(bytes.byteLength), "Cache-Control": "public, max-age=604800, immutable" } }); };
const html = (s, status = 200, cache = "public, max-age=300") => new Response(s, { status, headers: { "Content-Type": "text/html; charset=utf-8", "Cache-Control": cache, "X-Content-Type-Options": "nosniff", "Referrer-Policy": "no-referrer" } });

export async function atender(req, env, fetchFn = fetch) {
  const u = new URL(req.url), dominio = env.DOMINIO || (u.protocol + "//" + u.host), url = dominio + u.pathname;
  if (req.method !== "GET" && req.method !== "HEAD") return new Response("Método no permitido", { status: 405 });
  if (u.pathname === "/og.jpg") return imagen(OG_JPG, "image/jpeg");
  if (u.pathname === "/og.png") return Response.redirect(dominio + "/og.jpg", 301);
  if (u.pathname === "/logo.png") return imagen(LOGO_PNG, "image/png");
  if (u.pathname === "/favicon.png" || u.pathname === "/favicon.ico") return imagen(FAVICON_PNG, "image/png");
  if (u.pathname === "/robots.txt") return new Response("User-agent: *\nDisallow: /f/\nDisallow: /r/\nDisallow: /nc/\nDisallow: /*-*-*\n", { headers: { "Content-Type": "text/plain" } });
  if (u.pathname === "/") return html(paginaInicio({ url, dominio }), 200, "public, max-age=3600");
  /* 16/12/2026: catálogo Queruclor público, siempre al día (catalogo_publico(), migración 076). Se cachea 10 minutos. */
  if (u.pathname === "/catalogo" || u.pathname === "/catalogo/") {
    let datos = null;
    try { datos = await leerCatalogo(env, fetchFn); } catch (e) { datos = null; }
    if (!datos) return html(paginaCatalogoError({ url, dominio }), 503, "no-store");
    return html(paginaCatalogo(datos, { url: dominio + "/catalogo", dominio, supabaseUrl: env.SUPABASE_URL }), 200, "public, max-age=600");
  }
  const noHay = () => html(paginaNoEncontrada({ url, dominio }), 404, "no-store");
  /* Link corto: /<pv>-<nro>-<clave> (también .pdf o /pdf). */
  const c = u.pathname.match(/^\/(\d{1,5})-(\d{1,8})-([A-Za-z0-9]{6,12})(\.pdf)?(\/pdf)?\/?$/);
  if (c) {
    let f = null;
    try { f = await buscarFacturaCorta(env, Number(c[1]), Number(c[2]), c[3], fetchFn); } catch (e) { f = null; }
    if (!f) return noHay();
    const nombre = nombreDesdeUrl(f.pdf_url), pdfUrl = f.pdf_url || (nombre ? env.BASE_PDF + nombre + ".pdf" : "");
    if (c[4] || c[5]) return Response.redirect(pdfUrl, 302);
    return html(paginaFactura(f, { url: dominio + "/" + c[1] + "-" + c[2] + "-" + c[3], dominio, pdfUrl, pago: datosPago(env) }));
  }
  /* Recibo o nota de crédito de Queruclor: /r/<pdf>, /nc/<pdf> (también /pdf). */
  const d = u.pathname.match(/^\/(r|nc)\/([^/]+?)(\.pdf)?(\/pdf)?\/?$/);
  if (d) {
    const nombre = decodeURIComponent(d[2]);
    if (!RE_NOMBRE.test(nombre)) return noHay();
    const pdfUrl = env.BASE_DOC + nombre + ".pdf";
    if (d[3] || d[4]) return Response.redirect(pdfUrl, 302);
    let doc = null;
    try { doc = await buscarDocumento(env, nombre, fetchFn); } catch (e) { doc = null; }
    if (!doc || doc.tipo !== (d[1] === "nc" ? "nc" : "recibo")) return noHay();
    return html(paginaDocumento(doc, { url, dominio, pdfUrl }));
  }
  const m = u.pathname.match(/^\/f\/([^/]+?)(\.pdf)?(\/pdf)?\/?$/);
  if (!m) return noHay();
  const nombre = decodeURIComponent(m[1]);
  if (!RE_NOMBRE.test(nombre)) return noHay();
  const pdfUrl = env.BASE_PDF + nombre + ".pdf";
  if (m[2] || m[3]) return Response.redirect(pdfUrl, 302);
  let f = null;
  try { f = await buscarFactura(env, nombre, fetchFn); } catch (e) { f = null; }
  if (!f) return noHay();
  const corto = cortoDesdeNombre(nombre);
  return html(paginaFactura(f, { url: corto ? dominio + "/" + corto : url, dominio, pdfUrl: f.pdf_url || pdfUrl, pago: datosPago(env) }));
}

export default { fetch: (req, env) => atender(req, env) };
