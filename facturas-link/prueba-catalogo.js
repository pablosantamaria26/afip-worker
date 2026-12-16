/* Prueba de facturas.mercadolimpio.ar/catalogo, sin red: catalogo_publico() se simula con una copia de qr_publicados.
     node prueba-catalogo.js [ruta/a/catalogo_pub.json] [ruta/a/ofertas.json]
   Sin argumentos usa un juego de datos chico embebido. Compara contra la lista del PDF del 16/12/2026 cuando se le pasan
   los datos reales (33 artículos, 12 con oferta). Capturas en capturas/catalogo-*.png. Chrome: el de @playwright/mcp. */
import { atender } from "./worker.js";
import { armarItems, nombreLindo, nombreCorto, categoria, money, FAMILIAS } from "./catalogo.js";
import fs from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";
import { createRequire } from "node:module";
const require = createRequire(import.meta.url);
const DIR = path.dirname(fileURLToPath(import.meta.url));

let ok = 0, mal = 0;
const t = (nombre, cond, extra) => { if (cond) { ok++; console.log("  ok  " + nombre); } else { mal++; console.log("  MAL " + nombre, extra === undefined ? "" : JSON.stringify(extra).slice(0, 400)); } };

/* ── Datos: lo que devolvería catalogo_publico() ─────────────────────── */
const HOY = "2026-12-16";
function simularRpc(catalogo, ofertas) {
  const productos = Object.entries(catalogo).filter(([, p]) => p.vendible === true && p.activo !== false && Number(p.precioUnit) > 0)
    .map(([ean, p]) => ({ ean, nombre: p.nombreCompleto, marca: p.marca, uc: p.uc, precioUnit: p.precioUnit, precioBulto: p.precioBulto, imagen: p.imagen }));
  const vig = ofertas.filter(o => o.activa !== false && (!o.inicio || o.inicio <= HOY) && (!o.fin || o.fin >= HOY))
    .map(o => ({ key: o.key, pct: o.pct, tipo: o.tipo, minBultos: o.minBultos, ribbon: o.ribbon, inicio: o.inicio, fin: o.fin }));
  return { publicado: "2026-12-04T16:52:17.673+00:00", productos, ofertas: vig };
}
const CHICO = {
  "7791905000020": { nombreCompleto: "AGUA LAVANDINA CONCENTRADA 55 grs X 1 L QUERUBIN RINDE EL DOBLE CAJA X 15", marca: "QUERUBIN", uc: 15, precioUnit: 1023, precioBulto: 15345, vendible: true, activo: true, imagen: "https://www.queruclor.com.ar/uploads/productos/7791905000020.jpg" },
  "7791905023852": { nombreCompleto: "LIQUIDO LIMPIADOR AMANECER MARINO X 1800 ML ODEX CAJA X 6", marca: "ODEX", uc: 6, precioUnit: 1662, precioBulto: 9972, vendible: true, activo: true, imagen: "https://www.queruclor.com.ar/uploads/productos/7791905023852.jpg" },
  "7791905004554": { nombreCompleto: "DESODORANTE DE AMBIENTES EN AEROSOL LAVANDA X 360 ML HARPER'S CAJA X 12", marca: "HARPER'S", uc: 12, precioUnit: 3392, precioBulto: 40704, vendible: true, activo: true, imagen: "" },
  "7791905000921": { nombreCompleto: "SUAVIZANTE PARA ROPA FLORES SILVESTRES X 900 ML QUERUBIN PREMIUM CAJA X 12", marca: "QUERUBIN", uc: 12, precioUnit: 2467, precioBulto: 29604, vendible: true, activo: true, imagen: "https://www.queruclor.com.ar/uploads/productos/7791905000921.jpg" },
  "7791905002451": { nombreCompleto: "SUAVIZANTE PARA ROPA FLORES SILVESTRES X 3 L BOT QUERUBIN PREMIUM CAJA X 3", marca: "QUERUBIN", uc: 3, precioUnit: 10822.11, precioBulto: 32466.33, activo: true, imagen: "" },
  "7791905002598": { nombreCompleto: "SUAVIZANTE PARA ROPA FLORES DEL BOSQUE X 900 ML QUERUBIN PREMIUM CAJA X 12", marca: "QUERUBIN", uc: 12, precioUnit: 2611.97, precioBulto: 31343.64, vendible: false, activo: true, imagen: "" },
  "9999999999999": { nombreCompleto: "ARTICULO SIN PRECIO CAJA X 1", marca: "X", uc: 1, precioUnit: 0, precioBulto: 0, vendible: true, activo: true, imagen: "" },
};
const OFERTAS_CHICO = [
  { key: "limpiapisos-odex-1800", pct: 10, tipo: "volumen", minBultos: 3, ribbon: "10% X3 BULTO", inicio: "2026-12-11", fin: "2026-12-18", activa: true },
  { key: "7791905004554", pct: 15, tipo: "simple", minBultos: 2, ribbon: "15% OFF", inicio: "2026-12-11", fin: "2026-12-18", activa: true },
  { key: "7791905000921", pct: 50, tipo: "simple", ribbon: "VENCIDA", inicio: "2026-12-01", fin: "2026-12-10", activa: true },
  { key: "7791905000020", pct: 50, tipo: "simple", ribbon: "APAGADA", inicio: "2026-12-01", fin: "", activa: false },
];
const [argCat, argOf] = process.argv.slice(2);
const real = argCat && argOf;
const catalogo = real ? JSON.parse(fs.readFileSync(argCat, "utf8"))[0].datos.productos : CHICO;
const ofertas = real ? JSON.parse(fs.readFileSync(argOf, "utf8"))[0].datos.ofertas : OFERTAS_CHICO;
const DATOS = simularRpc(catalogo, ofertas);

const ENV = { SUPABASE_URL: "https://x.supabase.co", SUPABASE_ANON_KEY: "anon", DOMINIO: "https://facturas.mercadolimpio.ar" };
const fetchFalso = (datos, status = 200) => async (url) => {
  if (!/\/rpc\/catalogo_publico$/.test(url)) return new Response("no", { status: 404 });
  return new Response(JSON.stringify(datos), { status, headers: { "Content-Type": "application/json" } });
};
const pedir = (ruta, f = fetchFalso(DATOS)) => atender(new Request("https://facturas.mercadolimpio.ar" + ruta), ENV, f);

console.log("Nombres y categorías (mismas reglas que el PDF del Admin)");
t("nombreLindo: lavandina concentrada", nombreLindo({ nombre: "AGUA LAVANDINA CONCENTRADA 55 grs X 1 L QUERUBIN RINDE EL DOBLE CAJA X 15", marca: "QUERUBIN" }) === "Agua Lavandina Concentrada 55 g 1 L Querubín Rinde el Doble", nombreLindo({ nombre: "AGUA LAVANDINA CONCENTRADA 55 grs X 1 L QUERUBIN RINDE EL DOBLE CAJA X 15", marca: "QUERUBIN" }));
t("nombreLindo: la marca al final se va a su renglón", nombreLindo({ nombre: "AGUA LAVANDINA COMUN X 1 L ODEX CAJA X 15", marca: "ODEX" }) === "Agua Lavandina Común 1 L");
t("nombreLindo: 1.5 L → 1,5 L y «Líquido» con tilde", nombreLindo({ nombre: "LIQUIDO PARA LAVAR ROPA X 1.5 L BOT QUERUBIN CAJA X 6", marca: "QUERUBIN" }) === "Líquido para Lavar Ropa 1,5 L Bot");
t("nombreCorto saca la caja", nombreCorto("LIMPIA BAÑO DOY PACK X 450 ML ODEX CAJA X 24") === "Limpia Baño Doy Pack 450 ml Odex");
t("categoria", categoria("SUAVIZANTE PARA ROPA X 900 ML") === "LAVARROPAS" && categoria("TOALLITAS HUMEDAS BEBE") === "PERFUMERIA" && categoria("ESPIRAL MATA MOSQUITOS") === "INSECTICIDAS" && categoria("LIMPIA VIDRIOS DOY PACK") === "LIMPIADORES" && categoria("COSA RARA") === "OTROS");
t("money es-AR", money(15345) === "$15.345,00" && money(921.6) === "$921,60");

console.log("\nQué entra y con qué oferta");
const grupos = armarItems(DATOS), items = grupos.flatMap(g => g.items), porEan = Object.fromEntries(items.map(i => [i.ean, i]));
if (!real) {
  t("entran solo los vendibles con precio (4 de 7)", items.length === 4 && !porEan["7791905002451"] && !porEan["7791905002598"] && !porEan["9999999999999"], items.map(i => i.ean));
  t("oferta de familia (limpiapisos 1800) llega a la variante Amanecer Marino: 10 % → $1.495,80, mínimo 3 cajas", porEan["7791905023852"].oferta && porEan["7791905023852"].oferta.precioUnit === 1495.8 && porEan["7791905023852"].oferta.desde === 3 && porEan["7791905023852"].oferta.ribbon === "10% X3 BULTO", porEan["7791905023852"].oferta);
  t("oferta simple Harper's 15 % → $2.883,20 sin mínimo", porEan["7791905004554"].oferta && porEan["7791905004554"].oferta.precioUnit === 2883.2 && porEan["7791905004554"].oferta.desde === null);
  t("una oferta vencida o apagada no se muestra (la RPC no la devuelve)", !porEan["7791905000921"].oferta && !porEan["7791905000020"].oferta);
  t("artículo sin foto no rompe", porEan["7791905004554"].foto === null);
  t("categorías en el orden del PDF", grupos.map(g => g.cat).join() === "LAVANDINAS,LIMPIAPISOS,LAVARROPAS,AMBIENTE", grupos.map(g => g.cat));
} else {
  /* Lo que decía el PDF Catalogo_Queruclor.pdf del 16/12/2026 16:09 (33 artículos). */
  const PDF = { "7791905024248": [1819, 32742], "7791905003663": [1359, 20385], "7791905023203": [818, 12270], "7791905023210": [1599, 12792], "7791905000020": [1023, 15345], "7791905000037": [2046, 16368],
    "7791905023852": [1662, 9972, 1495.8], "7791905023791": [1625, 19500, 1462.5], "7791905023876": [1024, 12288, 921.6], "7791905023906": [1662, 9972, 1495.8], "7791905023890": [1024, 12288, 921.6], "7791905023951": [1024, 12288, 921.6],
    "7791905024989": [1493, 17916], "7791905024811": [1281, 15372, 1088.85], "7791905024828": [2261, 27132, 1921.85], "7791905003328": [3785, 22710, 3595.75], "7791905003878": [4399, 17596], "7791905003366": [6954, 27816],
    "7791905003861": [1417, 17004], "7791905001393": [2254, 27048], "7791905003373": [7753, 31012], "7791905000921": [2467, 29604], "7791905002383": [1725, 82800], "7791905002390": [3446, 41352], "7791905002345": [1952, 39040],
    "7791905004387": [1528, 36672], "7791905004400": [1528, 36672], "7791905004363": [1528, 36672], "7791905004486": [2268, 27216], "7791905004554": [3392, 40704, 2883.2], "7791905004424": [1920, 23040], "7730902952529": [1076, 32280], "7798023818117": [1546, 38650] };
  t("los mismos 33 artículos que el PDF", items.length === 33 && Object.keys(PDF).every(e => porEan[e]), items.map(i => i.ean).filter(e => !PDF[e]));
  const dif = Object.entries(PDF).filter(([e, [u, b, of]]) => !porEan[e] || porEan[e].precioUnit !== u || porEan[e].precioBulto !== b || (of ? !porEan[e].oferta || porEan[e].oferta.precioUnit !== of : !!porEan[e].oferta));
  t("mismos precios por unidad, por caja y de oferta que el PDF (10 ofertas)", dif.length === 0 && items.filter(i => i.oferta).length === 10, dif.map(([e]) => [e, porEan[e] && porEan[e].precioUnit, porEan[e] && porEan[e].oferta]));
  const NOMBRES = { "7791905024248": "Agua Lavandina Aditivada en Gel Original 700 ml", "7791905003328": "Líquido para Lavar Ropa 1,5 L Bot", "7791905003373": "Suavizante para Ropa Flores Silvestres 3 L D Pack Querubín Premium",
    "7791905004424": "Talco Pédico Aktiol 100 g", "7791905002383": "Espiral Mata Mosquitos 12 u Mosquitrap", "7791905004486": "Polvo Limpiador Odex Original 400 g", "7791905000020": "Agua Lavandina Concentrada 55 g 1 L Querubín Rinde el Doble", "7730902952529": "Toallitas Humedas Bebé Doy Pack 100 u" };
  const difN = Object.entries(NOMBRES).filter(([e, n]) => nombreLindo(porEan[e]) !== n).map(([e, n]) => [n, nombreLindo(porEan[e])]);
  t("los nombres salen como en el PDF", difN.length === 0, difN);
  t("categorías del PDF en su orden", grupos.map(g => g.titulo).join(" · ") === "Lavandinas · Limpiapisos · Detergentes · Lavarropas · Insecticidas · Limpiadores · Ambiente · Perfumería", grupos.map(g => g.titulo));
}

console.log("\nRuta /catalogo");
let r = await pedir("/catalogo"); let h = await r.text();
t("200, HTML, cache 10 min", r.status === 200 && /text\/html/.test(r.headers.get("content-type")) && r.headers.get("cache-control") === "public, max-age=600");
t("título, og:, canonical y botón de WhatsApp con mensaje precargado", /<title>Catálogo Queruclor · precios mayoristas · Mercado Limpio<\/title>/.test(h) && /og:image" content="https:\/\/facturas\.mercadolimpio\.ar\/og\.jpg"/.test(h) && /rel="canonical" href="https:\/\/facturas\.mercadolimpio\.ar\/catalogo"/.test(h) && /wa\.me\/5491133395487\?text=Hola%2C%20vi%20el%20cat/.test(h));
t("se puede indexar (sin noindex) y /catalogo/ también responde", !/noindex/.test(h) && (await pedir("/catalogo/")).status === 200);
t("cada artículo con nombre, marca, caja, precio y precio por caja", items.every(i => h.includes(`<p class="n">${nombreLindo(i).replace(/&/g, "&amp;").replace(/'/g, "&#39;")}</p>`)) && (h.match(/class="item"/g) || []).length === items.length && (h.match(/ \/ caja<\/p>/g) || []).length === items.length);
t("las ofertas muestran etiqueta, precio con oferta, mínimo y vencimiento; el precio de lista queda al lado", items.filter(i => i.oferta).every(i => h.includes(`OFERTA ${i.oferta.ribbon}`) && h.includes(money(i.oferta.precioUnit) + " / un.")) && (h.match(/class="of"/g) || []).length === items.filter(i => i.oferta).length && (!items.some(i => i.oferta) || /Precio de lista/.test(h)));
t("aviso de ofertas arriba con la fecha de fin", !items.some(i => i.oferta) || /artículos? en oferta<\/b> · válidas hasta el 18\/12\/2026/.test(h));
t("fotos livianas del bucket con lazy loading, la original de respaldo en data-orig, y sin foto → «Sin foto»", items.filter(i => i.foto).every(i => h.includes(`src="https://x.supabase.co/storage/v1/object/public/qr-fotos/mini/${i.ean}.jpg" data-orig="${i.foto}" alt="" loading="lazy"`)) && (items.some(i => !i.foto) ? /class="foto sin">Sin foto/.test(h) : true));
t("buscador y chips de categorías", /<input id="q" type="search"/.test(h) && grupos.every(g => h.includes(`href="#${g.cat.toLowerCase()}">${g.titulo}</a>`)));
t("sin HTML sin escapar desde los datos (apóstrofe de Harper's)", !/HARPER'S/.test(h) && /HARPER&#39;S/.test(h));
r = await pedir("/catalogo", fetchFalso({}, 500)); h = await r.text();
t("si Supabase falla: 503, sin caché, página de error con WhatsApp", r.status === 503 && r.headers.get("cache-control") === "no-store" && /No pudimos cargar el catálogo/.test(h) && /wa\.me\/5491133395487/.test(h));
r = await pedir("/catalogo", fetchFalso({ productos: [], ofertas: [] }));
t("catálogo vacío responde 200 sin artículos", r.status === 200 && !/class="item"/.test(await r.text()));
t("las rutas viejas siguen: / 200, /robots.txt 200, /f/x 404", (await pedir("/")).status === 200 && (await pedir("/robots.txt")).status === 200 && (await pedir("/f/x")).status === 404);
t("FAMILIAS: 4 familias, 20 EAN, sin repetidos", Object.keys(FAMILIAS).length === 4 && new Set(Object.values(FAMILIAS).flat()).size === 20);

console.log("\nCapturas (Chrome): sin desborde lateral, precios dentro de la tarjeta, fotos/textos sin solaparse, botón ≥ 44 px");
const { chromium } = require(process.env.APPDATA + "/npm/node_modules/@playwright/mcp/node_modules/playwright-core");
const CAP = path.join(DIR, "capturas"); fs.mkdirSync(CAP, { recursive: true });
const nav = await chromium.launch({ channel: "chrome", headless: true });
try {
  const htmlPag = await (await pedir("/catalogo")).text();
  const logo = "data:image/png;base64," + (await import("./assets.js")).LOGO_PNG;
  /* Sin red: las fotos se reemplazan por un PNG local del mismo tamaño que la real (alta y angosta). */
  const foto = "data:image/svg+xml;base64," + Buffer.from('<svg xmlns="http://www.w3.org/2000/svg" width="300" height="500"><rect width="300" height="500" fill="#dbeafe"/><rect x="90" y="30" width="120" height="440" rx="30" fill="#60a5fa"/></svg>').toString("base64");
  const pag = htmlPag.replace('src="/logo.png"', 'src="' + logo + '"').replace(/src="https:[^"]+" data-orig="[^"]*" alt=""/g, 'src="' + foto + '" alt=""');
  for (const [ancho, alto] of [[320, 600], [360, 740], [375, 667], [390, 844], [412, 915], [430, 932], [768, 1024], [1024, 768], [1366, 800]]) for (const tema of (ancho === 390 || ancho === 320 ? ["light", "dark"] : ["light"])) {
    const ctx = await nav.newContext({ viewport: { width: ancho, height: alto }, colorScheme: tema, deviceScaleFactor: ancho < 500 ? 2 : 1 });
    const P = await ctx.newPage(); const errores = []; P.on("pageerror", e => errores.push(String(e)));
    await P.setContent(pag, { waitUntil: "load" }); await P.waitForTimeout(200);
    const m = await P.evaluate(() => {
      const de = document.documentElement, items = [...document.querySelectorAll(".item")];
      const solapa = (a, b) => !(a.right <= b.left + 1 || b.right <= a.left + 1 || a.bottom <= b.top + 1 || b.bottom <= a.top + 1);
      const malos = items.filter(it => { const r = it.getBoundingClientRect(), f = it.querySelector(".foto").getBoundingClientRect(), tx = it.querySelector(".txt").getBoundingClientRect(), pr = it.querySelector(".precio").getBoundingClientRect();
        const dentro = [f, tx, pr].every(x => x.right <= r.right + 1 && x.left >= r.left - 1 && x.bottom <= r.bottom + 1);
        const textos = [...it.querySelectorAll(".txt p, .txt span, .precio div, .precio p")].map(x => x.getBoundingClientRect());
        const txtDentro = textos.every(x => x.right <= r.right + 1 && x.left >= r.left - 1);
        return !dentro || !txtDentro || solapa(f, tx) || solapa(tx, pr) || solapa(f, pr); }).length;
      const wa = document.querySelector(".wa").getBoundingClientRect(), cta = document.querySelector(".cta").getBoundingClientRect();
      const ultimo = items[items.length - 1].getBoundingClientRect();
      return { lateral: de.scrollWidth - de.clientWidth, malos, items: items.length, wa: wa.height, waDentro: wa.right <= innerWidth + 1, cta: cta.height,
        footerTapado: (() => { window.scrollTo(0, de.scrollHeight); const ft = document.querySelector("footer").getBoundingClientRect(); return ft.bottom > document.querySelector(".cta").getBoundingClientRect().top + 1; })(),
        chipsSinSalto: document.querySelector(".chips").getBoundingClientRect().height < 50, fotoAlta: Math.max(...items.map(it => it.querySelector(".foto").getBoundingClientRect().height)) <= 90 };
    });
    const nombre = "catalogo-" + ancho + "-" + tema;
    t(nombre, m.lateral <= 1 && m.malos === 0 && m.items === items.length && m.wa >= 44 && m.waDentro && !m.footerTapado && m.chipsSinSalto && m.fotoAlta && !errores.length, Object.assign(m, { errores }));
    if (tema === "light" && ancho <= 430) {
      await P.fill("#q", "suavizante"); await P.waitForTimeout(100);
      const vis = await P.evaluate(() => ({ items: [...document.querySelectorAll(".item")].filter(i => i.style.display !== "none").length, bandas: [...document.querySelectorAll("h2.banda")].filter(b => b.style.display !== "none").map(b => b.textContent), vacio: document.getElementById("vacio").style.display }));
      t(nombre + ": buscar «suavizante» deja solo los suavizantes y su categoría", vis.items === items.filter(i => /suavizante/i.test(i.nombre)).length && vis.bandas.join() === "Lavarropas" && vis.vacio === "none", vis);
      await P.fill("#q", "zzzz"); await P.waitForTimeout(100);
      t(nombre + ": sin resultados muestra el aviso", await P.evaluate(() => document.getElementById("vacio").style.display === "block" && [...document.querySelectorAll(".item")].every(i => i.style.display === "none")));
      await P.fill("#q", ""); await P.waitForTimeout(100);
    }
    if (ancho === 390 || ancho === 320 || ancho === 1366) { await P.evaluate(() => window.scrollTo(0, 0)); await P.screenshot({ path: path.join(CAP, nombre + ".png"), fullPage: ancho !== 1366 }); }
    await ctx.close();
  }
} finally { await nav.close(); }

console.log("\n" + ok + " bien, " + mal + " mal · capturas en " + CAP);
process.exit(mal ? 1 : 0);
