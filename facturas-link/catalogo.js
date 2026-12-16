/* facturas.mercadolimpio.ar/catalogo — 16/12/2026
   El catálogo Queruclor que Laura manda en PDF, como página pública siempre al día: para el mensaje de ausencia de
   WhatsApp, los anuncios y la bio de Instagram. Lee catalogo_publico() (migración 076): solo artículos vendibles con
   nombre, marca, caja, precios y foto, más las ofertas vigentes. Las reglas de nombre, categoría y oferta son las
   mismas del PDF del Admin (pedidos-ml/queruclor-admin.html → itemsPublicados / nombreLindo / categoria). */
const esc = s => String(s == null ? "" : s).replace(/[&<>"']/g, c => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[c]));

export const WHATSAPP = "5491133395487";
const MIN_PEDIDO = "$60.000";

/* Familias con aromas: la oferta se carga con la clave de la familia y vale para todas sus variantes (igual que el Admin). */
export const FAMILIAS = {
  "limpiapisos-odex-1800": ["7791905023852", "7791905023883", "7791905023906", "7791905023937", "7791905023968", "7791905023999"],
  "limpiapisos-odex-900": ["7791905023845", "7791905023876", "7791905023890", "7791905023920", "7791905023951", "7791905023982"],
  "limpiapisos-odex-4l": ["7791905023869", "7791905024019", "7791905023944", "7791905023975", "7791905024002"],
  "desinfectante-aerosol-odex": ["7791905004516", "7791905004523", "7791905004530"],
};

export const CATS_TXT = { LAVANDINAS: "Lavandinas", LIMPIAPISOS: "Limpiapisos", DETERGENTES: "Detergentes", LAVARROPAS: "Lavarropas",
  INSECTICIDAS: "Insecticidas", DESINFECTANTES: "Desinfectantes", LIMPIADORES: "Limpiadores", AMBIENTE: "Ambiente", PERFUMERIA: "Perfumería", OTROS: "Otros" };
const CATS = [
  ["LAVANDINAS", /LAVANDINA/], ["LIMPIAPISOS", /LIQUIDO LIMPIADOR|DESODORANTE DE PISO/], ["DETERGENTES", /DETERGENTE|LAVAVAJILLA/],
  ["LAVARROPAS", /LAVAR ROPA|POLVO PARA LAVAR|SUAVIZANTE|PERFUMANTE PARA ROPA|QUITAMANCHAS|JABON (EN PAN|LIQUIDO) PARA (LA )?ROPA/],
  ["INSECTICIDAS", /INSECTICIDA|ESPIRAL|TABLETA|REPELENTE|CEBO|APARATO|MOSQUI|CUCA/], ["DESINFECTANTES", /DESINFECTANTE|ALCOHOL/],
  ["LIMPIADORES", /LIMPIA |LIMPIADOR|CREMOSO|POLVO LIMPIADOR/], ["AMBIENTE", /AROMATIZADOR|DESODORANTE DE AMBIENTES|AROMATIZANTE/],
  ["PERFUMERIA", /ANTITRANSPIRANTE|FRAGANCIA|DESODORANTE AEROSOL|TALCO|JABON|SHAMPOO|ACONDICIONADOR|CREMA|TOALLITAS/],
];
export function categoria(nombreCompleto) {
  const n = String(nombreCompleto || "").toUpperCase();
  for (const [cat, re] of CATS) if (re.test(n)) return cat;
  return "OTROS";
}
const TILDES = { LIQUIDO: "Líquido", JABON: "Jabón", LIMON: "Limón", BEBE: "Bebé", BAÑO: "Baño", ALGODON: "Algodón", COTILLON: "Cotillón",
  VALVULA: "Válvula", PEDICO: "Pédico", BOTANICO: "Botánico", QUERUBIN: "Querubín", CITRICAS: "Cítricas" };
const UNIDAD = { ML: "ml", L: "L", G: "g", GRS: "g", KG: "kg", U: "u" };
const CORTAS = new Set(["DE", "DEL", "LA", "LAS", "EL", "LOS", "PARA", "EN", "CON", "Y", "A", "POR"]);
export function nombreCorto(nombreCompleto) {
  let s = String(nombreCompleto || "").replace(/\s+CAJA( X)?\s*\d+(\s*X\s*\d+)?\s*$/i, "").replace(/\s+/g, " ").trim();
  s = s.replace(/ X (\d+(?:[.,]\d+)?) ?(ML|L|G|GRS|KG|U)\b/gi, (m, n, u) => " " + n.replace(".", ",") + " " + UNIDAD[u.toUpperCase()]);
  const partes = s.split(" ");
  return partes.map((w, i) => {
    const W = w.toUpperCase();
    if (i && UNIDAD[W] && /\d/.test(partes[i - 1])) return UNIDAD[W];   // «450 ml», «1,5 L», «400 g»: la unidad no se capitaliza
    if (TILDES[W]) return TILDES[W];
    if (/\d/.test(w)) return w;
    if (i && CORTAS.has(W)) return W.toLowerCase();
    return (W.charAt(0) + W.slice(1).toLowerCase()).replace(/cion$/, "ción");
  }).join(" ").replace(/^Agua lavandina/i, "Lavandina");
}
/* «AGUA LAVANDINA COMUN X 1 L ODEX CAJA X 15» → «Agua Lavandina Común 1 L» (marca y caja van en su renglón). */
export function nombreLindo(it) {
  const base = nombreCorto(it.nombre);
  let n = /^AGUA LAVANDINA/i.test(it.nombre) ? base.replace(/^Lavandina/, "Agua Lavandina") : base;
  n = n.replace(/\bComun\b/g, "Común").replace(/\b(\d+(?:,\d+)?) Grs\b/gi, "$1 g");
  const plano = t => t.normalize("NFD").replace(/[̀-ͯ]/g, "").toLowerCase();
  const marca = it.marca ? plano(it.marca) : "";
  if (marca && plano(n).endsWith(" " + marca)) n = n.slice(0, -marca.length - 1);
  return n;
}
const MARCAS_TILDE = { QUERUBIN: "QUERUBÍN" };
export const marcaLinda = m => MARCAS_TILDE[String(m || "").toUpperCase()] || String(m || "").toUpperCase();
export const money = n => "$" + (Math.round(Number(n) * 100) / 100).toLocaleString("es-AR", { minimumFractionDigits: 2, maximumFractionDigits: 2 });
const fechaCorta = iso => { const m = String(iso || "").match(/^(\d{4})-(\d{2})-(\d{2})/); return m ? m[3] + "/" + m[2] + "/" + m[1] : ""; };

/* Los artículos del catálogo con su oferta, agrupados por categoría (mismo orden que el PDF). */
export function armarItems(datos) {
  const ofs = Array.isArray(datos && datos.ofertas) ? datos.ofertas : [];
  const ofertaDe = ean => ofs.find(o => o.key === ean || (FAMILIAS[o.key] || []).includes(ean)) || null;
  const items = (Array.isArray(datos && datos.productos) ? datos.productos : []).filter(p => p && p.ean && Number(p.precioUnit) > 0).map(p => {
    const of = ofertaDe(String(p.ean));
    const conOferta = of && Number(of.pct) > 0 ? Math.round(Number(p.precioUnit) * (1 - Number(of.pct) / 100) * 100) / 100 : null;
    return {
      ean: String(p.ean), nombre: String(p.nombre || ""), marca: String(p.marca || "").trim(), uc: Number(p.uc) || 1,
      cat: categoria(p.nombre), precioUnit: Number(p.precioUnit), precioBulto: Number(p.precioBulto) || Number(p.precioUnit) * (Number(p.uc) || 1),
      foto: /^https?:\/\//i.test(String(p.imagen || "")) ? String(p.imagen) : null,
      oferta: of && conOferta != null && conOferta < Number(p.precioUnit) ? { pct: Number(of.pct), ribbon: String(of.ribbon || "").replace(/[^\x20-\xFF]/g, "").trim() || Number(of.pct) + "% OFF",
        fin: of.fin || null, desde: of.tipo === "volumen" && Number(of.minBultos) > 0 ? Number(of.minBultos) : null, precioUnit: conOferta, precioBulto: Math.round(conOferta * (Number(p.uc) || 1) * 100) / 100 } : null,
    };
  }).sort((a, b) => a.nombre.localeCompare(b.nombre, "es"));
  return Object.keys(CATS_TXT).map(c => ({ cat: c, titulo: CATS_TXT[c], items: items.filter(i => i.cat === c) })).filter(g => g.items.length);
}

const CSS = `
:root{--bg:#eef2f6;--card:#fff;--ink:#10233f;--ink2:#334155;--muted:#64748b;--line:#e2e8f0;--verde:#0e6b3e;--verde2:#0c5a34;--chip:#f1f5f9;--banda:#eaf4ee;--panel:#f1f8f4;--naranja:#ea580c;--wa:#25d366}
:root:not([data-theme="light"]){color-scheme:light dark}
@media (prefers-color-scheme:dark){:root:not([data-theme="light"]){--bg:#0b1526;--card:#132236;--ink:#e6edf5;--ink2:#cbd5e1;--muted:#94a3b8;--line:#243957;--chip:#1b2d47;--banda:#14301f;--panel:#10281a;--verde:#4ade80;--verde2:#22c55e}}
*{box-sizing:border-box}html{-webkit-text-size-adjust:100%;scroll-padding-top:120px}
body{margin:0;background:var(--bg);color:var(--ink);font-family:system-ui,-apple-system,"Segoe UI",Roboto,"Helvetica Neue",Arial,sans-serif;line-height:1.4}
.wrap{width:min(720px,100%);margin:0 auto;padding:0 12px 110px}
header.cab{background:var(--card);border-bottom:1px solid var(--line)}
.cab-in{width:min(720px,100%);margin:0 auto;padding:14px 12px 12px;display:flex;align-items:center;gap:12px}
.cab-in img{width:92px;height:auto;flex:none}
@media (prefers-color-scheme:dark){:root:not([data-theme="light"]) .cab-in img{filter:invert(1) hue-rotate(180deg) brightness(1.6)}}
.cab-t{min-width:0}.cab-t h1{margin:0;font-size:clamp(18px,4.8vw,22px);line-height:1.15;color:var(--verde)}
.cab-t p{margin:3px 0 0;font-size:12.5px;color:var(--muted)}
.cab-t p b{color:var(--ink2)}
.sticky{position:sticky;top:0;z-index:5;background:var(--bg);padding:8px 0 6px;border-bottom:1px solid var(--line)}
.sticky-in{width:min(720px,100%);margin:0 auto;padding:0 12px}
.buscar{display:flex;align-items:center;gap:8px;background:var(--card);border:1px solid var(--line);border-radius:12px;padding:0 12px;min-height:44px}
.buscar input{flex:1;min-width:0;border:0;background:transparent;color:var(--ink);font:inherit;font-size:16px;outline:none}
.buscar svg{width:18px;height:18px;color:var(--muted);flex:none}
.chips{display:flex;gap:6px;overflow-x:auto;padding:8px 0 2px;scrollbar-width:none;-webkit-overflow-scrolling:touch}.chips::-webkit-scrollbar{display:none}
.chips a{flex:none;white-space:nowrap;padding:7px 12px;border-radius:999px;background:var(--chip);color:var(--ink2);font-size:13px;font-weight:700;text-decoration:none;border:1px solid transparent}
.chips a:hover{border-color:var(--verde)}
.oferta-aviso{margin:12px 0 0;padding:10px 14px;border-radius:12px;background:#fff4ec;color:#9a3412;font-size:13.5px;border:1px solid #fed7aa}
@media (prefers-color-scheme:dark){:root:not([data-theme="light"]) .oferta-aviso{background:#3b1d0b;color:#fdba74;border-color:#7c2d12}}
h2.banda{margin:18px 0 8px;padding:9px 14px;border-radius:8px;background:var(--banda);color:var(--verde);font-size:16px;scroll-margin-top:118px}
.item{display:grid;grid-template-columns:72px minmax(0,1fr) auto;gap:10px;align-items:center;background:var(--card);border:1px solid var(--line);border-radius:12px;padding:10px;margin-bottom:8px}
.foto{width:72px;height:88px;display:flex;align-items:center;justify-content:center;background:#fff;border-radius:8px;overflow:hidden}
.foto img{max-width:64px;max-height:80px;width:auto;height:auto;display:block}
.foto.sin{background:var(--chip);color:var(--muted);font-size:10px;text-align:center;padding:4px}
.txt{min-width:0}.txt .n{margin:0;font-size:14.5px;font-weight:800;line-height:1.25;color:var(--ink);overflow-wrap:anywhere}
.txt .m{margin:3px 0 0;font-size:11.5px;font-weight:800;color:var(--verde);letter-spacing:.04em}
.txt .c{margin:2px 0 0;font-size:12.5px;color:var(--muted)}
.of{display:inline-block;margin-top:6px;padding:3px 8px;border-radius:6px;background:var(--naranja);color:#fff;font-size:11px;font-weight:800;letter-spacing:.02em}
.of-t{margin:4px 0 0;font-size:12px;font-weight:700;color:var(--naranja);overflow-wrap:anywhere}
.precio{text-align:right;background:var(--panel);border-radius:10px;padding:8px 10px;min-width:118px}
.precio .u{font-size:17px;font-weight:900;color:var(--verde);font-variant-numeric:tabular-nums;white-space:nowrap}
.precio .u small{font-size:11px;font-weight:700}
.precio .lista{font-size:10.5px;color:var(--muted);margin:0 0 2px}
.precio .b{margin:4px 0 0;padding-top:4px;border-top:1px solid var(--line);font-size:12px;color:var(--muted);font-variant-numeric:tabular-nums;white-space:nowrap}
.vacio{display:none;margin:24px 0;text-align:center;color:var(--muted)}
.cta{position:fixed;left:0;right:0;bottom:0;z-index:6;background:var(--card);border-top:1px solid var(--line);padding:10px 12px calc(10px + env(safe-area-inset-bottom))}
.cta-in{width:min(720px,100%);margin:0 auto;display:flex;align-items:center;gap:10px}
.cta-in p{margin:0;flex:1;min-width:0;font-size:12px;line-height:1.3;color:var(--muted)}
.cta-in p b{color:var(--ink2);display:block;font-size:13px}
.wa{display:inline-flex;align-items:center;justify-content:center;gap:8px;min-height:48px;padding:0 16px;border-radius:12px;background:var(--wa);color:#063;color:#0b3d20;font-weight:900;font-size:15px;text-decoration:none;white-space:nowrap;flex:none}
.wa svg{width:22px;height:22px}
footer{margin:20px 0 0;text-align:center;color:var(--muted);font-size:12px;line-height:1.5}
@media (max-width:360px){.item{grid-template-columns:60px minmax(0,1fr)}.precio{grid-column:1/-1;text-align:left;display:flex;align-items:baseline;gap:10px;flex-wrap:wrap}.precio .b{border:0;padding:0;margin:0}.foto{width:60px}.cta-in p{display:none}.wa{flex:1}}
`;
const ICO_WA = '<svg viewBox="0 0 24 24" fill="currentColor" aria-hidden="true"><path d="M12 2a10 10 0 0 0-8.6 15.1L2 22l5-1.3A10 10 0 1 0 12 2zm0 1.8a8.2 8.2 0 1 1-4.2 15.3l-.3-.2-3 .8.8-2.9-.2-.3A8.2 8.2 0 0 1 12 3.8zm-3 4.4c-.2 0-.5 0-.7.3-.3.3-1 1-1 2.4s1 2.8 1.2 3c.1.2 2 3.2 5 4.4 2.5 1 3 .8 3.6.7.5-.1 1.7-.7 2-1.4.2-.7.2-1.2.1-1.4l-.5-.3-2-1c-.3-.1-.5-.1-.7.1l-.9 1.1c-.2.2-.3.2-.6.1a6.7 6.7 0 0 1-3.4-3c-.2-.4 0-.5.2-.7l.5-.6.3-.5v-.5l-.9-2.2c-.2-.5-.5-.5-.7-.5h-.5z"/></svg>';
const ICO_BUSCAR = '<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2.4" stroke-linecap="round" aria-hidden="true"><circle cx="11" cy="11" r="7"/><path d="m20 20-3.5-3.5"/></svg>';
const JS = `<script>(function(){var q=document.getElementById("q"),items=[].slice.call(document.querySelectorAll(".item")),bandas=[].slice.call(document.querySelectorAll("h2.banda")),vacio=document.getElementById("vacio");function plano(s){return s.normalize("NFD").replace(/[\\u0300-\\u036f]/g,"").toLowerCase()}q.addEventListener("input",function(){var t=plano(q.value.trim()),n=0;items.forEach(function(it){var ok=!t||plano(it.getAttribute("data-t")).indexOf(t)>=0;it.style.display=ok?"":"none";if(ok)n++});bandas.forEach(function(b){var s=b.nextElementSibling,alg=false;while(s&&s.tagName!=="H2"){if(s.classList.contains("item")&&s.style.display!=="none")alg=true;s=s.nextElementSibling}b.style.display=alg?"":"none"});vacio.style.display=n?"none":"block"});})();</script>`;

/* Fotos livianas (≈20 KB, 600 px) en el bucket público qr-fotos/mini/<ean>.jpg: la original del proveedor pesa hasta 2 MB
   y son 33 artículos en un celular con datos. Si la liviana no está, el <img> cae a la original (onerror). */
export const fotoMini = (ean, supabaseUrl) => `${supabaseUrl}/storage/v1/object/public/qr-fotos/mini/${ean}.jpg`;

export function paginaCatalogo(datos, { url, dominio, supabaseUrl = "https://gjeyvbidomxzofcdycya.supabase.co" }) {
  const grupos = armarItems(datos), total = grupos.reduce((n, g) => n + g.items.length, 0);
  const conOferta = grupos.flatMap(g => g.items).filter(i => i.oferta), fines = [...new Set(conOferta.map(i => i.oferta.fin).filter(Boolean))].sort();
  const titulo = "Catálogo Queruclor · precios mayoristas · Mercado Limpio";
  const descripcion = `Querubín, Odex, Netic, Harper's, Aktiol y Mosqui Trap con precio mayorista para comercios de zona sur. ${total} artículos, precios vigentes al ${fechaCorta(new Date(Date.now() - 3 * 3600 * 1000).toISOString())}. Reparto sin cargo desde ${MIN_PEDIDO}.`;
  const waTxt = encodeURIComponent("Hola, vi el catálogo Queruclor de Mercado Limpio. Tengo un comercio en ____ y quiero hacer un pedido.");
  const waUrl = `https://wa.me/${WHATSAPP}?text=${waTxt}`;
  /* La página se arma en el momento: la fecha es la de hoy (hora argentina), no la de la última publicación del Admin. */
  const fecha = fechaCorta(new Date(Date.now() - 3 * 3600 * 1000).toISOString());
  const item = it => {
    const of = it.oferta;
    return `<article class="item" data-t="${esc(nombreLindo(it) + " " + it.marca + " " + it.nombre)}">
<div class="foto${it.foto ? "" : " sin"}">${it.foto ? `<img src="${esc(fotoMini(it.ean, supabaseUrl))}" data-orig="${esc(it.foto)}" alt="" loading="lazy" decoding="async" width="64" height="80" onerror="if(this.dataset.orig){this.src=this.dataset.orig;delete this.dataset.orig}else{this.parentNode.className='foto sin';this.parentNode.textContent='Sin foto'}">` : "Sin foto"}</div>
<div class="txt"><p class="n">${esc(nombreLindo(it))}</p>${it.marca ? `<p class="m">${esc(marcaLinda(it.marca))}</p>` : ""}<p class="c">Caja x ${it.uc} unidades</p>
${of ? `<span class="of">OFERTA ${esc(of.ribbon)}</span><p class="of-t">${esc(money(of.precioUnit))} / un. · ${esc(money(of.precioBulto))} / caja${of.desde ? ` · mínimo ${of.desde} ${of.desde === 1 ? "caja" : "cajas"}` : ""}${of.fin ? ` · hasta el ${esc(fechaCorta(of.fin))}` : ""}</p>` : ""}</div>
<div class="precio">${of ? '<p class="lista">Precio de lista</p>' : ""}<div class="u">${esc(money(it.precioUnit))}<small> / un.</small></div><p class="b">${esc(money(it.precioBulto))} / caja</p></div>
</article>`;
  };
  return `<!DOCTYPE html><html lang="es-AR"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1,viewport-fit=cover">
<title>${esc(titulo)}</title><meta name="description" content="${esc(descripcion)}"><meta name="theme-color" content="#0e6b3e">
<meta property="og:type" content="website"><meta property="og:site_name" content="Mercado Limpio Distribuidora"><meta property="og:locale" content="es_AR">
<meta property="og:title" content="${esc(titulo)}"><meta property="og:description" content="${esc(descripcion)}"><meta property="og:url" content="${esc(url)}">
<meta property="og:image" content="${esc(dominio)}/og.jpg"><meta property="og:image:secure_url" content="${esc(dominio)}/og.jpg"><meta property="og:image:type" content="image/jpeg"><meta property="og:image:width" content="1200"><meta property="og:image:height" content="630"><meta property="og:image:alt" content="Mercado Limpio Distribuidora">
<meta name="twitter:card" content="summary_large_image"><meta name="twitter:title" content="${esc(titulo)}"><meta name="twitter:description" content="${esc(descripcion)}"><meta name="twitter:image" content="${esc(dominio)}/og.jpg">
<link rel="icon" type="image/png" href="/favicon.png"><link rel="apple-touch-icon" href="/favicon.png"><link rel="canonical" href="${esc(url)}">
<style>${CSS}</style></head><body>
<header class="cab"><div class="cab-in"><img src="/logo.png" width="480" height="289" alt="Mercado Limpio Distribuidora"><div class="cab-t"><h1>Catálogo Queruclor</h1><p>Precios mayoristas · solo comercios${fecha ? ` · <b>precios vigentes al ${esc(fecha)}</b>` : ""}</p></div></div></header>
<div class="sticky"><div class="sticky-in"><label class="buscar">${ICO_BUSCAR}<input id="q" type="search" placeholder="Buscar: lavandina, suavizante, Odex…" autocomplete="off" aria-label="Buscar en el catálogo"></label>
<nav class="chips" aria-label="Categorías">${grupos.map(g => `<a href="#${g.cat.toLowerCase()}">${esc(g.titulo)}</a>`).join("")}</nav></div></div>
<main class="wrap">
${conOferta.length ? `<p class="oferta-aviso"><b>${conOferta.length} ${conOferta.length === 1 ? "artículo en oferta" : "artículos en oferta"}</b>${fines.length ? ` · válidas hasta el ${esc(fechaCorta(fines[fines.length - 1]))}` : ""}. El precio de oferta se aplica llevando el mínimo de cajas que indica cada uno.</p>` : ""}
${grupos.map(g => `<h2 class="banda" id="${g.cat.toLowerCase()}">${esc(g.titulo)}</h2>\n${g.items.map(item).join("\n")}`).join("\n")}
<p class="vacio" id="vacio">No encontramos ese artículo. Escribinos por WhatsApp y te decimos si lo tenemos.</p>
<footer>Precios finales por unidad, se confirman al enviar el pedido. Reparto sin cargo en zona sur con pedido mínimo de ${MIN_PEDIDO} y día fijo en tu zona.<br><b>Mercado Limpio Distribuidora</b> · distribuidor oficial de Grupo Queruclor · Longchamps</footer>
</main>
<div class="cta"><div class="cta-in"><p><b>¿Tenés un comercio?</b>Pedí por WhatsApp y te confirmamos el día de entrega.</p><a class="wa" href="${waUrl}" rel="noopener">${ICO_WA} Pedir por WhatsApp</a></div></div>
${JS}</body></html>`;
}

export function paginaCatalogoError({ url, dominio }) {
  return `<!DOCTYPE html><html lang="es-AR"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1"><title>Catálogo Queruclor · Mercado Limpio</title><meta name="robots" content="noindex"><style>${CSS}</style></head><body><main class="wrap" style="padding-top:40px;text-align:center"><h1 style="color:var(--verde)">Catálogo Queruclor</h1><p>No pudimos cargar el catálogo en este momento. Probá de nuevo en un rato o pedilo por WhatsApp.</p><p><a class="wa" href="https://wa.me/${WHATSAPP}?text=${encodeURIComponent("Hola, quiero el catálogo Queruclor con precios mayoristas.")}">${ICO_WA} Pedir por WhatsApp</a></p></main></body></html>`;
}

export async function leerCatalogo(env, fetchFn = fetch) {
  const r = await fetchFn(env.SUPABASE_URL + "/rest/v1/rpc/catalogo_publico", { method: "POST", headers: { apikey: env.SUPABASE_ANON_KEY, Authorization: "Bearer " + env.SUPABASE_ANON_KEY, "Content-Type": "application/json" }, body: "{}" });
  if (!r.ok) throw new Error("catalogo_publico " + r.status);
  const d = await r.json();
  return d && typeof d === "object" && Array.isArray(d.productos) ? d : null;
}
