/* facturas.mercadolimpio.ar — 14/12/2026
   Link presentable para las facturas que la Caja manda por WhatsApp.
     /f/<nombre-del-pdf>       página con logo, datos del comprobante y botón al PDF;
                               para WhatsApp/Telegram/etc. lleva la vista previa (título, texto, imagen).
     /f/<nombre-del-pdf>/pdf   redirige al PDF real (sigue en Supabase Storage).
     /og.jpg /logo.png /favicon.png  imágenes propias.
   El nombre del PDF trae un sufijo aleatorio (FAA_00005-00000143_mwuncsj2_657c5ce2): no se adivina.
   Los datos salen de la función factura_publica() (anon, solo lo que ya dice el PDF). */
import { OG_JPG, LOGO_PNG, FAVICON_PNG } from "./assets.js";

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
@media (prefers-reduced-motion:reduce){.btn{transition:none}}
`;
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
const pie = () => `<footer><b>Mercado Limpio Distribuidora</b> · <a href="mailto:ventas@mercadolimpio.ar">ventas@mercadolimpio.ar</a><br>Comprobante electrónico autorizado por ARCA. Si el PDF no abre, pedinos que te lo reenviemos.</footer></body></html>`;

export function paginaFactura(f, { url, dominio, pdfUrl }) {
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
</div></article></main>` + pie();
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
const imagen = (b, tipo) => new Response(b64(b), { headers: { "Content-Type": tipo, "Cache-Control": "public, max-age=604800, immutable" } });
const html = (s, status = 200, cache = "public, max-age=300") => new Response(s, { status, headers: { "Content-Type": "text/html; charset=utf-8", "Cache-Control": cache, "X-Content-Type-Options": "nosniff", "Referrer-Policy": "no-referrer" } });

export async function atender(req, env, fetchFn = fetch) {
  const u = new URL(req.url), dominio = env.DOMINIO || (u.protocol + "//" + u.host), url = dominio + u.pathname;
  if (req.method !== "GET" && req.method !== "HEAD") return new Response("Método no permitido", { status: 405 });
  if (u.pathname === "/og.jpg") return imagen(OG_JPG, "image/jpeg");
  if (u.pathname === "/og.png") return Response.redirect(dominio + "/og.jpg", 301);
  if (u.pathname === "/logo.png") return imagen(LOGO_PNG, "image/png");
  if (u.pathname === "/favicon.png" || u.pathname === "/favicon.ico") return imagen(FAVICON_PNG, "image/png");
  if (u.pathname === "/robots.txt") return new Response("User-agent: *\nDisallow: /f/\n", { headers: { "Content-Type": "text/plain" } });
  if (u.pathname === "/") return html(paginaInicio({ url, dominio }), 200, "public, max-age=3600");
  const m = u.pathname.match(/^\/f\/([^/]+?)(\.pdf)?(\/pdf)?\/?$/);
  if (!m) return html(paginaNoEncontrada({ url, dominio }), 404, "no-store");
  const nombre = decodeURIComponent(m[1]);
  if (!RE_NOMBRE.test(nombre)) return html(paginaNoEncontrada({ url, dominio }), 404, "no-store");
  const pdfUrl = env.BASE_PDF + nombre + ".pdf";
  if (m[2] || m[3]) return Response.redirect(pdfUrl, 302);
  let f = null;
  try { f = await buscarFactura(env, nombre, fetchFn); } catch (e) { f = null; }
  if (!f) return html(paginaNoEncontrada({ url, dominio }), 404, "no-store");
  return html(paginaFactura(f, { url, dominio, pdfUrl: f.pdf_url || pdfUrl }));
}

export default { fetch: (req, env) => atender(req, env) };
