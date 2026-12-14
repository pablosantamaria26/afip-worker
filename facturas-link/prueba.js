/* Prueba del Worker facturas.mercadolimpio.ar, sin red: la función de Supabase se simula.
     node prueba.js            → aserciones + capturas (390 y 1366 px, claro y oscuro) en capturas/
   Chrome: el de @playwright/mcp (el mismo que usan las pruebas de Queruclor). */
import { atender, money, fechaLinda, comprobante, nombreDesdeUrl, paginaFactura } from "./worker.js";
import fs from "node:fs";
import path from "node:path";
import { createRequire } from "node:module";
const require = createRequire(import.meta.url);
import { fileURLToPath } from "node:url";
const DIR = path.dirname(fileURLToPath(import.meta.url));
let ok = 0, mal = 0;
const t = (n, c, d) => { c ? ok++ : mal++; console.log((c ? "  ✓ " : "  ✗ ") + n + (!c && d != null ? " — " + String(typeof d === "string" ? d : JSON.stringify(d)).slice(0, 500) : "")); };

const ENV = { SUPABASE_URL: "https://proyecto.supabase.co", SUPABASE_ANON_KEY: "anon-de-prueba", BASE_PDF: "https://proyecto.supabase.co/storage/v1/object/public/facturas-pdf/pdf/", DOMINIO: "https://facturas.mercadolimpio.ar" };
const NOMBRE = "FAA_00005-00000143_mwuncsj2_657c5ce2";
const FILA = { comprobante: "FA-A-00005-00000143", cbte_tipo: 1, nombre_cliente: "ROSSI PAULA GABRIELA", total: "1011930", fecha: "2026-11-24", cae: "86474172720639", pdf_url: ENV.BASE_PDF + NOMBRE + ".pdf" };
const llamadas = [];
const fetchFalso = async (url, opts) => {
  llamadas.push({ url, body: JSON.parse(opts.body), apikey: opts.headers.apikey });
  const p = JSON.parse(opts.body).p_pdf;
  return new Response(JSON.stringify(p === NOMBRE ? FILA : null), { status: 200, headers: { "Content-Type": "application/json" } });
};
const pedir = (ruta, metodo = "GET") => atender(new Request("https://facturas.mercadolimpio.ar" + ruta, { method: metodo }), ENV, fetchFalso);

console.log("\nFormato");
t("money: 1011930 → $1.011.930,00", money("1011930") === "$1.011.930,00", money("1011930"));
t("money: 157971.5 → $157.971,50 · negativo", money(157971.5) === "$157.971,50" && money(-12) === "-$12,00");
t("fecha: 2026-11-24 → 24/11/2026", fechaLinda("2026-11-24") === "24/11/2026");
const c1 = comprobante(FILA), c2 = comprobante({ comprobante: "M-00005-00000143", cbte_tipo: 51 }), c3 = comprobante({ comprobante: "NC-A-00005-00000012", cbte_tipo: 3 });
t("comprobante: Factura A 00005-00000143 · Factura M · Nota de crédito A", c1.clase === "Factura A" && c1.numero === "00005-00000143" && c2.clase === "Factura M" && c2.numero === "00005-00000143" && c3.clase === "Nota de crédito A", [c1, c2, c3]);
t("nombreDesdeUrl saca el nombre del PDF de la URL de Supabase (y null si no es de ahí)", nombreDesdeUrl(FILA.pdf_url) === NOMBRE && nombreDesdeUrl("https://otro/x.pdf") === null);

console.log("\nRutas");
let r = await pedir("/f/" + NOMBRE); let h = await r.text();
t("/f/<nombre> responde 200 HTML con caché corta", r.status === 200 && /text\/html/.test(r.headers.get("Content-Type")) && /max-age=300/.test(r.headers.get("Cache-Control")));
t("llamó a factura_publica con el nombre y la llave anon", llamadas.length === 1 && /rpc\/factura_publica$/.test(llamadas[0].url) && llamadas[0].body.p_pdf === NOMBRE && llamadas[0].apikey === "anon-de-prueba", llamadas);
const og = Object.fromEntries([...h.matchAll(/<meta (?:property|name)="([^"]+)" content="([^"]*)"/g)].map(m => [m[1], m[2]]));
t("vista previa: og:title «Factura A 00005-00000143 · Mercado Limpio»", og["og:title"] === "Factura A 00005-00000143 · Mercado Limpio", og["og:title"]);
t("vista previa: og:description con cliente, fecha y total", og["og:description"] === "ROSSI PAULA GABRIELA · 24/11/2026 · Total $1.011.930,00. Tocá para abrir el PDF.", og["og:description"]);
t("vista previa: imagen 1200×630 propia, url canónica, tarjeta grande de Twitter, sin indexar", og["og:image"] === "https://facturas.mercadolimpio.ar/og.jpg" && og["og:image:width"] === "1200" && og["og:url"] === "https://facturas.mercadolimpio.ar/f/" + NOMBRE && og["twitter:card"] === "summary_large_image" && /noindex/.test(og.robots), og);
t("la página muestra cliente, fecha, CAE, total y el botón al PDF real", /ROSSI PAULA GABRIELA/.test(h) && /24\/11\/2026/.test(h) && /86474172720639/.test(h) && /\$1\.011\.930,00/.test(h) && new RegExp('href="' + FILA.pdf_url.replace(/[.*+?^${}()|[\]\\]/g, "\\$&") + '"[^>]*>[^<]*<svg[\\s\\S]*?Abrir la factura \\(PDF\\)').test(h), h.slice(0, 200));
t("sin texto sin escapar: nombre con <script> queda inofensivo", !/<script/.test(paginaFactura(Object.assign({}, FILA, { nombre_cliente: "<script>alert(1)</script>" }), { url: "u", dominio: "d", pdfUrl: "p" }).replace(/<style>[\s\S]*?<\/style>/, "")));
r = await pedir("/f/" + NOMBRE + "/pdf"); t("/f/<nombre>/pdf redirige (302) al PDF en Supabase", r.status === 302 && r.headers.get("Location") === FILA.pdf_url, [r.status, r.headers.get("Location")]);
r = await pedir("/f/" + NOMBRE + ".pdf"); t("/f/<nombre>.pdf también redirige", r.status === 302 && r.headers.get("Location") === FILA.pdf_url);
r = await pedir("/f/FAA_00005-00000999_zzzzzzzz_00000000"); t("nombre válido pero inexistente → 404 con página «No encontramos esta factura», sin caché", r.status === 404 && /No encontramos esta factura/.test(await r.text()) && r.headers.get("Cache-Control") === "no-store");
llamadas.length = 0; r = await pedir("/f/..%2F..%2Fetc"); t("nombre inválido → 404 sin consultar la base", r.status === 404 && llamadas.length === 0);
r = await pedir("/f/" + NOMBRE, "POST"); t("POST → 405", r.status === 405);
r = await pedir("/"); t("/ → portada 200", r.status === 200 && /Acá llegan las facturas/.test(await r.text()));
r = await pedir("/og.jpg"); const bytes = new Uint8Array(await r.arrayBuffer());
t("/og.jpg es un JPEG real con caché larga", r.headers.get("Content-Type") === "image/jpeg" && bytes[0] === 0xff && bytes[1] === 0xd8 && bytes.length > 20000 && /immutable/.test(r.headers.get("Cache-Control")), bytes.length);
r = await pedir("/logo.png"); t("/logo.png es PNG", r.headers.get("Content-Type") === "image/png" && (await r.arrayBuffer()).byteLength > 10000);
r = await pedir("/favicon.ico"); t("/favicon.ico sirve el PNG", r.headers.get("Content-Type") === "image/png");
r = await pedir("/robots.txt"); t("robots.txt no deja indexar /f/", /Disallow: \/f\//.test(await r.text()));

console.log("\nCapturas (Chrome)");
const { chromium } = require(process.env.APPDATA + "/npm/node_modules/@playwright/mcp/node_modules/playwright-core");
const CAP = path.join(DIR, "capturas"); fs.mkdirSync(CAP, { recursive: true });
const nav = await chromium.launch({ channel: "chrome", headless: true });
try {
  const paginas = { factura: await (await pedir("/f/" + NOMBRE)).text(), noencontrada: await (await pedir("/f/FAA_00005-00000999_zzzzzzzz_00000000")).text() };
  const logo = "data:image/png;base64," + (await import("./assets.js")).LOGO_PNG;
  for (const [nom, htmlPag] of Object.entries(paginas)) for (const [ancho, alto] of [[390, 844], [360, 740], [1366, 800]]) for (const tema of ["light", "dark"]) {
    const ctx = await nav.newContext({ viewport: { width: ancho, height: alto }, colorScheme: tema, deviceScaleFactor: ancho < 500 ? 2 : 1 });
    const P = await ctx.newPage(); const errores = []; P.on("pageerror", e => errores.push(String(e)));
    await P.setContent(htmlPag.replace('src="/logo.png"', 'src="' + logo + '"'), { waitUntil: "load" }); await P.waitForTimeout(150);
    const m = await P.evaluate(() => { const c = document.querySelector(".card"), b = document.querySelector(".btn"); return { lateral: document.documentElement.scrollWidth - document.documentElement.clientWidth, card: c.getBoundingClientRect().width, btn: b ? b.getBoundingClientRect().height : null, total: (document.querySelector(".total b") || {}).offsetWidth || 0, solapa: b && document.querySelector(".total") ? b.getBoundingClientRect().top >= document.querySelector(".total").getBoundingClientRect().bottom : true }; });
    const nombre = nom + "-" + ancho + "-" + tema;
    t(nombre + ": sin desborde, tarjeta ≤ ancho, botón ≥ 56 px, nada solapado, sin errores", m.lateral <= 1 && m.card <= ancho && (m.btn == null || m.btn >= 56) && m.solapa && !errores.length, Object.assign(m, { errores }));
    if (ancho === 390 || ancho === 1366) await P.screenshot({ path: path.join(CAP, nombre + ".png"), fullPage: true });
    await ctx.close();
  }
} finally { await nav.close(); }

console.log("\n" + ok + " bien, " + mal + " mal · capturas en " + CAP);
process.exit(mal ? 1 : 0);
