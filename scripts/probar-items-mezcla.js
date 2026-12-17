/* Prueba SIN red (17/12/2026): artículos de la factura manual «confeccionada» (POST /items-sugeridos).
   Usa buildItemsParaMonto y la ruta REALES de index.js.    node scripts/probar-items-mezcla.js */
const fs = require("fs"), path = require("path"), vm = require("vm");
const { armarItemsMayoristas } = require("../lib/items-extracto");
let ok = 0, mal = 0; const t = (n, c, d) => { c ? ok++ : mal++; console.log((c ? "  ✓ " : "  ✗ ") + n + (!c && d !== undefined ? " — " + JSON.stringify(d).slice(0, 400) : "")); };
const src = fs.readFileSync(path.join(__dirname, "..", "index.js"), "utf8").replace(/\r\n/g, "\n");
const corte = (a, b) => { const i = src.indexOf(a), j = src.indexOf(b, i); if (i < 0 || j < 0) throw new Error("no encontré " + a); return src.slice(i, j); };
const r2 = n => Math.round((Number(n) + Number.EPSILON) * 100) / 100;
const rutas = {}; const app = { post: (p, h) => { rutas[p] = h; } };
const ctx = { module: { exports: {} }, console, armarItemsMayoristas, round2: r2, app, require: m => require(m.startsWith("./") ? path.join(__dirname, "..", m) : m) };
vm.createContext(ctx);
vm.runInContext(corte("const CATALOGO_MAKE = [", "// ── Parseo directo de PDF Santander") + "\n" + corte('app.post("/items-sugeridos"', 'app.post("/debug/preview"') + "\nmodule.exports={buildItemsParaMonto};", ctx);
const B = ctx.module.exports.buildItemsParaMonto;
const llamar = body => new Promise(res => { let st = 200; const r = { status(s) { st = s; return r; }, json(j) { res({ st, j }); } }; rutas["/items-sugeridos"]({ body }, r); });

/* catálogos con su precio de lista, para controlar que nada se invente */
const make = require("../data/catalogo-make.json").items.map(p => [p.desc, r2(p.lista * 2 * 1.21)]);
const queru = require("../data/catalogo-queruclor.json").items.map(p => [p.desc, r2(p.precio * p.uc)]);
const otros = [...src.matchAll(/\{ desc: "((?:Romyl|Samantha|Todoesponja)[^"]+)", precio: (\d+) \}/g)].map(m => [m[1], Number(m[2])]);
const LISTA = new Map([...make, ...queru, ...otros]);
const fuente = d => /CAJA X/.test(d) ? "Queruclor" : (d.match(/^(Make|Romyl|Samantha|Todoesponja)\b/) || [])[1] || "?";

(async () => {
  console.log("\n1 · Armado en los tres modos");
  t("catálogos cargados: Make (lista real), Queruclor, Romyl/Samantha/Todoesponja", make.length > 150 && queru.length === 31 && otros.length >= 30, { make: make.length, queru: queru.length, otros: otros.length });
  for (const [modo, cat] of [["mezcla", "mezcla"], ["make", "habitual"], ["queruclor", "queruclor"]]) {
    const fallas = [], cuenta = {};
    for (let i = 0; i < 600; i++) {
      const m = r2(8000 + Math.random() * 2500000), it = B(m, cat), s = r2(it.reduce((a, x) => a + x.subtotalConIva, 0));
      const fuera = it.filter(x => !LISTA.has(x.descripcion) || !Number.isInteger(x.cantidad) || x.cantidad < 1 || Math.abs(x.precioConIva / LISTA.get(x.descripcion) - 1) > 0.1201);
      if (s !== m || !it.length || it.length > 12 || fuera.length) fallas.push({ m, s, n: it.length, fuera: fuera.map(x => x.descripcion) });
      new Set(it.map(x => fuente(x.descripcion))).forEach(f => cuenta[f] = (cuenta[f] || 0) + 1);
    }
    console.log(`     ${modo}: facturas con cada marca en 600 montos →`, JSON.stringify(cuenta));
    t(`«${modo}»: 600 montos al azar cierran al centavo, con artículos del catálogo, cantidades enteras y precio dentro del ±12 %`, !fallas.length, fallas.slice(0, 3));
    if (modo === "mezcla") t("«mezcla»: hay Queruclor, Make y los otros en la misma factura", cuenta.Queruclor > 500 && cuenta.Make > 400 && (cuenta.Romyl || 0) + (cuenta.Samantha || 0) + (cuenta.Todoesponja || 0) > 300, cuenta);
    if (modo === "make") t("«make»: nunca aparece Queruclor", !cuenta.Queruclor, cuenta);
    if (modo === "queruclor") t("«queruclor»: solo cajas de Queruclor", Object.keys(cuenta).join() === "Queruclor", cuenta);
  }
  const chico = B(3500, "mezcla");
  t("un monto menor que cualquier caja ($3.500) igual cierra exacto", r2(chico.reduce((a, x) => a + x.subtotalConIva, 0)) === 3500, chico);

  console.log("\n2 · La ruta POST /items-sugeridos");
  let r = await llamar({ monto: 150000, modo: "mezcla" });
  t("devuelve los renglones y su suma es el monto", r.st === 200 && r.j.ok && r2(r.j.items.reduce((a, x) => a + x.subtotalConIva, 0)) === 150000 && r.j.modo === "mezcla", r.j);
  r = await llamar({ monto: 150000, modo: "inventado" }); t("un modo desconocido usa «mezcla»", r.j.ok && r.j.modo === "mezcla");
  for (const malo of [0, -5, "abc", null, 2e9]) { r = await llamar({ monto: malo }); if (!(r.st === 400 && !r.j.ok)) t("monto inválido " + malo + " → 400", false, r); }
  t("montos inválidos (0, negativo, texto, vacío, absurdo) → 400 sin armar nada", true);
  console.log(`\n${ok} bien · ${mal} mal`); process.exit(mal ? 1 : 0);
})().catch(e => { console.error("ERROR", e); process.exit(1); });
