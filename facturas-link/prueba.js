/* Prueba del Worker facturas.mercadolimpio.ar, sin red: la función de Supabase se simula.
     node prueba.js            → aserciones + capturas (390 y 1366 px, claro y oscuro) en capturas/
   Chrome: el de @playwright/mcp (el mismo que usan las pruebas de Queruclor). */
import { atender, money, fechaLinda, comprobante, nombreDesdeUrl, paginaFactura, datosPago, qrSvg, cuitLindo, cbuLindo, cortoDesdeNombre, formaLinda, numeroDoc } from "./worker.js";
import fs from "node:fs";
import path from "node:path";
import { createRequire } from "node:module";
const require = createRequire(import.meta.url);
import { fileURLToPath } from "node:url";
const DIR = path.dirname(fileURLToPath(import.meta.url));
let ok = 0, mal = 0;
const t = (n, c, d) => { c ? ok++ : mal++; console.log((c ? "  ✓ " : "  ✗ ") + n + (!c && d != null ? " — " + String(typeof d === "string" ? d : JSON.stringify(d)).slice(0, 500) : "")); };

const ENV = { SUPABASE_URL: "https://proyecto.supabase.co", SUPABASE_ANON_KEY: "anon-de-prueba", BASE_PDF: "https://proyecto.supabase.co/storage/v1/object/public/facturas-pdf/pdf/", DOMINIO: "https://facturas.mercadolimpio.ar",
  BASE_DOC: "https://proyecto.supabase.co/storage/v1/object/public/qr-documentos/",
  PAGO_ALIAS: "mercadolimpio.cs", PAGO_CBU: "0720533020000002757618", PAGO_CUIT: "23332382314", PAGO_TITULAR: "PABLO DANIEL SANTAMARIA", PAGO_BANCO: "Santander", PAGO_CUENTA: "Cuenta corriente en pesos" };
const NOMBRE = "FAA_00005-00000143_mwuncsj2_657c5ce2";
const FILA = { comprobante: "FA-A-00005-00000143", cbte_tipo: 1, nombre_cliente: "ROSSI PAULA GABRIELA", total: "1011930", fecha: "2026-11-24", cae: "86474172720639", pdf_url: ENV.BASE_PDF + NOMBRE + ".pdf" };
const REC = "REC_0001-00000055_k3j9x2qa_9f8e7d6c", NCN = "NC_2026-00007_zz7ab2cd_22222222";
const DOCS = {
  [REC]: { tipo: "recibo", numero: "REC-0001-00000055", cliente_nombre: "AUTOSERVICIO EJEMPLO", fecha: "2026-12-15T11:52:35.579Z", importe: 1546213.32, forma: "transferencia", detalle: { imputaciones: [{ comprobante: "QR-2026-000060", importe: 1500000 }, { comprobante: "QR-2026-000061", importe: 46213.32 }], sobrante: 0 }, pdf: REC },
  [NCN]: { tipo: "nc", numero: "NC-2026-00007", cliente_nombre: "KIOSCO <LA ESQUINA>", fecha: "2026-12-10T16:39:03.342Z", importe: 27132, forma: "devolucion", detalle: { remito: "QR-2026-000056" }, pdf: NCN },
};
const llamadas = [];
const fetchFalso = async (url, opts) => {
  const body = JSON.parse(opts.body); llamadas.push({ url, body, apikey: opts.headers.apikey });
  const resp = o => new Response(JSON.stringify(o), { status: 200, headers: { "Content-Type": "application/json" } });
  if (/rpc\/factura_publica$/.test(url)) return resp(body.p_pdf === NOMBRE ? FILA : null);
  if (/rpc\/factura_publica_corta$/.test(url)) return resp(body.p_pv === 5 && body.p_nro === 143 && body.p_clave === "mwuncsj2" ? FILA : null);
  if (/rpc\/qr_documento_publico$/.test(url)) return resp(DOCS[body.p_pdf] || null);
  return new Response("?", { status: 404 });
};
const pedir = (ruta, metodo = "GET", env = ENV) => atender(new Request("https://facturas.mercadolimpio.ar" + ruta, { method: metodo }), env, fetchFalso);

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
t("vista previa: imagen 1200×630 propia, url canónica (corta), tarjeta grande de Twitter, sin indexar", og["og:image"] === "https://facturas.mercadolimpio.ar/og.jpg" && og["og:image:width"] === "1200" && og["og:url"] === "https://facturas.mercadolimpio.ar/5-143-mwuncsj2" && og["twitter:card"] === "summary_large_image" && /noindex/.test(og.robots), og);
t("la página muestra cliente, fecha, CAE, total y el botón al PDF real", /ROSSI PAULA GABRIELA/.test(h) && /24\/11\/2026/.test(h) && /86474172720639/.test(h) && /\$1\.011\.930,00/.test(h) && new RegExp('href="' + FILA.pdf_url.replace(/[.*+?^${}()|[\]\\]/g, "\\$&") + '"[^>]*>[^<]*<svg[\\s\\S]*?Abrir la factura \\(PDF\\)').test(h), h.slice(0, 200));
t("sin texto sin escapar: nombre con <script> queda inofensivo", !/<script/.test(paginaFactura(Object.assign({}, FILA, { nombre_cliente: "<script>alert(1)</script>" }), { url: "u", dominio: "d", pdfUrl: "p" }).replace(/<style>[\s\S]*?<\/style>/, "")));
r = await pedir("/f/" + NOMBRE + "/pdf"); t("/f/<nombre>/pdf redirige (302) al PDF en Supabase", r.status === 302 && r.headers.get("Location") === FILA.pdf_url, [r.status, r.headers.get("Location")]);
r = await pedir("/f/" + NOMBRE + ".pdf"); t("/f/<nombre>.pdf también redirige", r.status === 302 && r.headers.get("Location") === FILA.pdf_url);
r = await pedir("/f/FAA_00005-00000999_zzzzzzzz_00000000"); t("nombre válido pero inexistente → 404 con página «No encontramos esta factura», sin caché", r.status === 404 && /No encontramos esta factura/.test(await r.text()) && r.headers.get("Cache-Control") === "no-store");
llamadas.length = 0; r = await pedir("/f/..%2F..%2Fetc"); t("nombre inválido → 404 sin consultar la base", r.status === 404 && llamadas.length === 0);
r = await pedir("/f/" + NOMBRE, "POST"); t("POST → 405", r.status === 405);
r = await pedir("/"); t("/ → portada 200", r.status === 200 && /Acá llegan las facturas/.test(await r.text()));
r = await pedir("/og.jpg"); const bytes = new Uint8Array(await r.arrayBuffer());
t("/og.jpg es un JPEG real con caché larga y Content-Length (WhatsApp)", r.headers.get("Content-Type") === "image/jpeg" && r.headers.get("Content-Length") === String(bytes.length) && bytes[0] === 0xff && bytes[1] === 0xd8 && bytes.length > 20000 && /immutable/.test(r.headers.get("Cache-Control")), bytes.length);
r = await pedir("/logo.png"); t("/logo.png es PNG", r.headers.get("Content-Type") === "image/png" && (await r.arrayBuffer()).byteLength > 10000);
r = await pedir("/favicon.ico"); t("/favicon.ico sirve el PNG", r.headers.get("Content-Type") === "image/png");
r = await pedir("/robots.txt"); t("robots.txt no deja indexar /f/", /Disallow: \/f\//.test(await r.text()));

console.log("\nLinks cortos");
t("cortoDesdeNombre: FAA_00005-00000143_mwuncsj2_657c5ce2 → 5-143-mwuncsj2; NC_ y FA_ también; nombre raro → null",
  cortoDesdeNombre(NOMBRE) === "5-143-mwuncsj2" && cortoDesdeNombre("NC_00005-00000001_mwuzc8xt_fe34ca66") === "5-1-mwuzc8xt" && cortoDesdeNombre("FA_00005-00000034_mmt3mhpv_789c9840") === "5-34-mmt3mhpv" && cortoDesdeNombre("loquesea") === null);
llamadas.length = 0; r = await pedir("/5-143-mwuncsj2"); h = await r.text();
t("/5-143-mwuncsj2 → 200 con la misma factura, llamando a factura_publica_corta(5, 143, clave)", r.status === 200 && /00005-00000143/.test(h) && /ROSSI PAULA GABRIELA/.test(h) && llamadas.length === 1 && /factura_publica_corta$/.test(llamadas[0].url) && llamadas[0].body.p_pv === 5 && llamadas[0].body.p_nro === 143 && llamadas[0].body.p_clave === "mwuncsj2", llamadas);
let ogc = Object.fromEntries([...h.matchAll(/<meta (?:property|name)="([^"]+)" content="([^"]*)"/g)].map(m => [m[1], m[2]]));
t("la página corta lleva og:url corto y la sección de pago", ogc["og:url"] === "https://facturas.mercadolimpio.ar/5-143-mwuncsj2" && /id="pagar"/.test(h), ogc["og:url"]);
h = await (await pedir("/f/" + NOMBRE)).text(); ogc = Object.fromEntries([...h.matchAll(/<meta (?:property|name)="([^"]+)" content="([^"]*)"/g)].map(m => [m[1], m[2]]));
t("/f/<nombre> sigue andando y ahora su og:url canónico es el corto", ogc["og:url"] === "https://facturas.mercadolimpio.ar/5-143-mwuncsj2", ogc["og:url"]);
r = await pedir("/5-143-mwuncsj2/pdf"); t("/5-143-mwuncsj2/pdf → 302 al PDF", r.status === 302 && r.headers.get("Location") === FILA.pdf_url);
r = await pedir("/5-143-otraclav"); t("clave equivocada → 404", r.status === 404);
r = await pedir("/5-999-mwuncsj2"); t("número equivocado → 404", r.status === 404);
r = await pedir("/robots.txt"); t("robots.txt no deja indexar los cortos, /r/ ni /nc/", /Disallow: \/\*-\*-\*/.test(h = await r.text()) && /Disallow: \/r\//.test(h) && /Disallow: \/nc\//.test(h));

console.log("\nRecibos y notas de crédito");
t("formaLinda / numeroDoc", formaLinda("transferencia") === "Transferencia" && formaLinda("devolucion") === "Devolución de mercadería" && formaLinda("raro") === "Raro" && numeroDoc("REC-0001-00000055") === "0001-00000055" && numeroDoc("NC-2026-00007") === "2026-00007");
llamadas.length = 0; r = await pedir("/r/" + REC); h = await r.text();
let ogr = Object.fromEntries([...h.matchAll(/<meta (?:property|name)="([^"]+)" content="([^"]*)"/g)].map(m => [m[1], m[2]]));
t("/r/<pdf> → 200: «Recibo 0001-00000055», cliente, fecha, forma, importe, aplicado a 2 remitos, botón al PDF del bucket qr-documentos",
  r.status === 200 && /Recibo <b>0001-00000055<\/b>/.test(h) && /AUTOSERVICIO EJEMPLO/.test(h) && /15\/12\/2026/.test(h) && /Transferencia/.test(h) && /\$1\.546\.213,32/.test(h) && /QR-2026-000060/.test(h) && /QR-2026-000061/.test(h) && new RegExp('href="' + ENV.BASE_DOC + REC + '\\.pdf"').test(h) && /Abrir el recibo \(PDF\)/.test(h) && llamadas.length === 1 && /qr_documento_publico$/.test(llamadas[0].url) && llamadas[0].body.p_pdf === REC, h.slice(0, 100));
t("vista previa del recibo: título y descripción con «Pago de», og:url propio, sin indexar; sin sección de pago", ogr["og:title"] === "Recibo 0001-00000055 · Mercado Limpio" && ogr["og:description"] === "AUTOSERVICIO EJEMPLO · 15/12/2026 · Pago de $1.546.213,32. Tocá para abrir el PDF." && ogr["og:url"] === "https://facturas.mercadolimpio.ar/r/" + REC && /noindex/.test(ogr.robots) && !/id="pagar"/.test(h), ogr);
r = await pedir("/nc/" + NCN); h = await r.text(); ogr = Object.fromEntries([...h.matchAll(/<meta (?:property|name)="([^"]+)" content="([^"]*)"/g)].map(m => [m[1], m[2]]));
t("/nc/<pdf> → 200: «Nota de crédito 2026-00007», motivo Devolución, por el comprobante, importe acreditado, cliente escapado",
  r.status === 200 && /Nota de crédito <b>2026-00007<\/b>/.test(h) && /Devolución de mercadería/.test(h) && /QR-2026-000056/.test(h) && /Importe acreditado/.test(h) && /\$27\.132,00/.test(h) && /KIOSCO &lt;LA ESQUINA&gt;/.test(h) && !/<LA ESQUINA>/.test(h) && /Abrir la nota \(PDF\)/.test(h) && /Comprobante interno de la cuenta corriente/.test(h) && !/autorizado por ARCA/.test(h) && ogr["og:description"] === "KIOSCO &lt;LA ESQUINA&gt; · 10/12/2026 · Acreditado $27.132,00. Tocá para abrir el PDF.", ogr);
r = await pedir("/r/" + NCN); t("una nota de crédito pedida como /r/ → 404 (el tipo tiene que coincidir)", r.status === 404);
r = await pedir("/nc/" + REC); t("un recibo pedido como /nc/ → 404", r.status === 404);
r = await pedir("/r/" + REC + "/pdf"); t("/r/<pdf>/pdf → 302 al PDF del bucket", r.status === 302 && r.headers.get("Location") === ENV.BASE_DOC + REC + ".pdf", r.headers.get("Location"));
r = await pedir("/r/REC_0001-00000099_xxxxxxxx_00000000"); t("recibo inexistente → 404", r.status === 404);
llamadas.length = 0; r = await pedir("/nc/..%2Fx"); t("nombre inválido → 404 sin consultar", r.status === 404 && llamadas.length === 0);

console.log("\nPagá por transferencia");
h = await (await pedir("/f/" + NOMBRE)).text();
t("la sección #pagar está, con alias, CBU espaciado, CUIT con guiones, titular y banco", /id="pagar"/.test(h) && /mercadolimpio\.cs/.test(h) && /0720 5330 2000 0002 7576 18/.test(h) && /23-33238231-4/.test(h) && /PABLO DANIEL SANTAMARIA/.test(h) && /Santander · Cuenta corriente en pesos/.test(h));
const copiar = [...h.matchAll(/data-copiar="([^"]*)"/g)].map(m => m[1]);
t("4 botones Copiar: alias, CBU y CUIT crudos (sin espacios) + «todos los datos» con el importe", copiar.length === 4 && copiar[0] === "mercadolimpio.cs" && copiar[1] === "0720533020000002757618" && copiar[2] === "23332382314" && /Alias: mercadolimpio\.cs&#10;|Alias: mercadolimpio\.cs\n/.test(copiar[3]) && /Importe: \$1\.011\.930,00/.test(copiar[3]), copiar);
t("QR SVG presente y apunta a esta misma página con #pagar; script de copiado incluido", /<svg class="qr"/.test(h) && /<script>document\.addEventListener\("click"/.test(h) && qrSvg("https://facturas.mercadolimpio.ar/f/" + NOMBRE + "#pagar").length > 2000);
t("qrSvg: el mismo texto da el mismo SVG y textos distintos dan SVG distintos", qrSvg("a") === qrSvg("a") && qrSvg("a") !== qrSvg("b"));
t("cuitLindo / cbuLindo / datosPago válido", cuitLindo("23332382314") === "23-33238231-4" && cbuLindo("0720533020000002757618") === "0720 5330 2000 0002 7576 18" && datosPago(ENV).cbu === "0720533020000002757618" && datosPago(ENV).alias === "mercadolimpio.cs");
t("sin PAGO_CBU (o CBU mal) no hay sección ni script", datosPago({}) === null && datosPago({ PAGO_CBU: "123" }) === null && !/id="pagar"|<script>/.test(await (await pedir("/f/" + NOMBRE, "GET", Object.assign({}, ENV, { PAGO_CBU: "" }))).text()));
const hNC = paginaFactura(Object.assign({}, FILA, { comprobante: "NC-A-00005-00000012", cbte_tipo: 3 }), { url: "u", dominio: "d", pdfUrl: "p", pago: datosPago(ENV) });
t("una nota de crédito no muestra «Pagá por transferencia»", /Nota de crédito A/.test(hNC) && !/id="pagar"/.test(hNC));
t("datos de pago con comillas quedan escapados", !/data-copiar="x" onclick/.test(paginaFactura(FILA, { url: "u", dominio: "d", pdfUrl: "p", pago: Object.assign(datosPago(ENV), { alias: 'x" onclick="alert(1)' }) })));

console.log("\nCapturas (Chrome)");
const { chromium } = require(process.env.APPDATA + "/npm/node_modules/@playwright/mcp/node_modules/playwright-core");
const CAP = path.join(DIR, "capturas"); fs.mkdirSync(CAP, { recursive: true });
const nav = await chromium.launch({ channel: "chrome", headless: true });
try {
  const paginas = { factura: await (await pedir("/f/" + NOMBRE)).text(), recibo: await (await pedir("/r/" + REC)).text(), nc: await (await pedir("/nc/" + NCN)).text(), noencontrada: await (await pedir("/f/FAA_00005-00000999_zzzzzzzz_00000000")).text() };
  const logo = "data:image/png;base64," + (await import("./assets.js")).LOGO_PNG;
  for (const [nom, htmlPag] of Object.entries(paginas)) for (const [ancho, alto] of (nom === "factura" ? [[390, 844], [360, 740], [320, 600], [430, 900], [768, 1024], [1366, 800]] : [[390, 844], [320, 600], [1366, 800]])) for (const tema of ["light", "dark"]) {
    const ctx = await nav.newContext({ viewport: { width: ancho, height: alto }, colorScheme: tema, deviceScaleFactor: ancho < 500 ? 2 : 1 });
    const P = await ctx.newPage(); const errores = []; P.on("pageerror", e => errores.push(String(e)));
    await P.setContent(htmlPag.replace('src="/logo.png"', 'src="' + logo + '"'), { waitUntil: "load" }); await P.waitForTimeout(150);
    const m = await P.evaluate(() => { const c = document.querySelector(".card"), b = document.querySelector(".btn"), pg = document.querySelector(".pago"); const filas = [...document.querySelectorAll(".fila")]; const dentro = filas.every(f => { const r = f.getBoundingClientRect(), cr = c.getBoundingClientRect(); return r.right <= cr.right + 1 && [...f.children].every(ch => ch.getBoundingClientRect().right <= cr.right + 1); }); const sinSolape = filas.every(f => { const [k, v, cp] = [...f.children].map(x => x.getBoundingClientRect()); return k.right <= v.left + 1 && (cp.width === 0 || v.right <= cp.left + 1); }); return { lateral: document.documentElement.scrollWidth - document.documentElement.clientWidth, card: c.getBoundingClientRect().width, btn: b ? b.getBoundingClientRect().height : null, total: (document.querySelector(".total b") || {}).offsetWidth || 0, solapa: b && document.querySelector(".total") ? b.getBoundingClientRect().top >= document.querySelector(".total").getBoundingClientRect().bottom : true, pagoBajoBtn: !pg || !b || pg.getBoundingClientRect().top >= b.getBoundingClientRect().bottom, dentro, sinSolape, cp: pg ? Math.min(...[...pg.querySelectorAll("button.cp")].map(x => x.getBoundingClientRect().height)) : 44 }; });
    const nombre = nom + "-" + ancho + "-" + tema;
    t(nombre + ": sin desborde, tarjeta ≤ ancho, botón ≥ 56 px, pago debajo del botón, filas sin solaparse, Copiar ≥ 40 px, sin errores", m.lateral <= 1 && m.card <= ancho && (m.btn == null || m.btn >= 56) && m.solapa && m.pagoBajoBtn && m.dentro && m.sinSolape && m.cp >= 40 && !errores.length, Object.assign(m, { errores }));
    if (nom === "factura" && tema === "light") { await ctx.grantPermissions(["clipboard-read", "clipboard-write"]).catch(() => {}); await P.click('[data-copiar="0720533020000002757618"]'); await P.waitForTimeout(80); const txt = await P.evaluate(() => document.querySelector('[data-copiar="0720533020000002757618"]').textContent); const port = await P.evaluate(() => (navigator.clipboard && navigator.clipboard.readText) ? navigator.clipboard.readText().catch(() => null) : null); t(nombre + ": tocar Copiar del CBU dice «Copiado» y el portapapeles tiene el CBU", txt === "Copiado" && (port === null || port === "0720533020000002757618"), [txt, port]); }
    if (ancho === 390 || ancho === 1366) await P.screenshot({ path: path.join(CAP, nombre + ".png"), fullPage: true });
    await ctx.close();
  }
} finally { await nav.close(); }

console.log("\n" + ok + " bien, " + mal + " mal · capturas en " + CAP);
process.exit(mal ? 1 : 0);
