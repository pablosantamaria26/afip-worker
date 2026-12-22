// Prueba de /admin/emails-fallidos (plan de consumo, ítem 1.3). No toca Supabase ni ARCA:
// saca del index.js real las funciones y la ruta, y las corre con una base simulada.
// Uso: node pruebas-emails-fallidos.js
const fs = require("fs");
const vm = require("vm");
const path = require("path");
const src = fs.readFileSync(path.join(__dirname, "index.js"), "utf8");

function funcion(nombre) {
  let i = src.indexOf("\nfunction " + nombre + "(");
  if (i < 0) i = src.indexOf("\nasync function " + nombre + "(");
  if (i < 0) throw new Error("no encuentro " + nombre);
  let n = 0, j = src.indexOf("{", i);
  for (let k = j; k < src.length; k++) {
    if (src[k] === "{") n++;
    else if (src[k] === "}") { n--; if (n === 0) return src.slice(i, k + 1); }
  }
  throw new Error("sin cierre " + nombre);
}
function ruta(camino) {
  const i = src.indexOf('app.get("' + camino + '"');
  if (i < 0) throw new Error("no encuentro la ruta " + camino);
  const j = src.indexOf("\n});", i);
  return src.slice(i, j + 4);
}

// Base simulada: guarda lo que se le pidió y contesta con las filas que cumplen el filtro
const pedidos = [];
function baseFalsa(filas, opciones = {}) {
  return {
    from(tabla) {
      const q = { tabla, eqs: [], or: null };
      const api = {
        select() { return api; },
        eq(c, v) { q.eqs.push([c, v]); return api; },
        or(t) { q.or = t; return api; },
        order() {
          pedidos.push(q);
          if (opciones.error) return Promise.resolve({ data: null, error: new Error("caída simulada") });
          let r = filas.slice();
          for (const [c, v] of q.eqs) r = r.filter(f => f[c] === v);
          if (q.or) {
            const pares = [...q.or.matchAll(/and\(anio\.eq\.(\d+),mes\.eq\.(\d+)\)/g)].map(m => [Number(m[1]), Number(m[2])]);
            r = r.filter(f => pares.some(([a, m]) => f.anio === a && f.mes === m));
          }
          return Promise.resolve({ data: r, error: null });
        },
      };
      return api;
    },
  };
}

function armar(supabase) {
  const rutas = {};
  const ctx = { app: { get: (c, h) => { rutas[c] = h; } }, supabase, console: { error(...a) { if (process.env.VER) console.error(...a); }, log() {} },
    CBTE_TIPO_REAL: 1, round2: n => Math.round(n * 100) / 100, DEBUG: false, fs, DB_FACTURAS: "__no_existe__", log() {} };
  vm.createContext(ctx);
  vm.runInContext([
    src.split("\n").find(l => l.startsWith("const pad = ")), funcion("inferCbteTipoFromComprobante"), funcion("buildComprobanteLabelByTipo"), funcion("facturaParaApp"),
    funcion("emailsFallidosParaApp"), funcion("leerFacturasDelMes"),
    ruta("/admin/facturas-mes"), ruta("/admin/emails-fallidos"),
  ].join("\n"), ctx);
  return rutas;
}
async function llamar(h, query) {
  let estado = 200, cuerpo = null;
  const res = { status(c) { estado = c; return res; }, json(j) { cuerpo = j; return res; } };
  await h({ query }, res);
  return { estado, cuerpo };
}

const fila = (o) => Object.assign({ anio: 2026, mes: 12, fecha: "2026-12-10", punto_venta: 4, cbte_tipo: 1, cae: "1", cuit_cliente: "30111111118",
  nombre_cliente: "Cliente", total: 1000, pdf_url: "", email_to: "a@b.c", email_status: "sent", email_error: "", items: "[]" }, o);

const FILAS = [
  fila({ nro_factura: 1, comprobante: "FA-0004-00000001", email_status: "failed", nombre_cliente: "Falló dic" }),
  fila({ nro_factura: 2, comprobante: "FA-0004-00000002", email_status: "sent" }),
  fila({ nro_factura: 3, comprobante: "FA-0004-00000003", email_status: "pending" }),
  fila({ nro_factura: 4, comprobante: "FA-0004-00000004", email_status: "failed", email_error: "ANULADA POR NC-0004-00000009", nombre_cliente: "Anulada" }),
  fila({ nro_factura: 9, comprobante: "NC-0004-00000009", cbte_tipo: 3, email_status: "failed", nombre_cliente: "Es NC" }),
  fila({ nro_factura: 5, comprobante: "", email_status: "failed", nombre_cliente: "Sin etiqueta" }),
  fila({ anio: 2026, mes: 11, fecha: "2026-11-28", nro_factura: 6, comprobante: "FA-0004-00000006", email_status: "failed", nombre_cliente: "Falló nov" }),
  fila({ anio: 2026, mes: 10, fecha: "2026-10-02", nro_factura: 7, comprobante: "FA-0004-00000007", email_status: "failed", nombre_cliente: "Falló oct (fuera)" }),
  fila({ anio: 2025, mes: 12, fecha: "2025-12-30", nro_factura: 8, comprobante: "FA-0004-00000008", email_status: "failed", nombre_cliente: "Falló dic 2025" }),
  fila({ anio: 2026, mes: 1, fecha: "2026-01-05", nro_factura: 10, comprobante: "FA-0004-00000010", email_status: "failed", nombre_cliente: "Falló ene 2026" }),
];

let bien = 0, mal = 0;
const ok = (c, t) => { if (c) { bien++; console.log("  ✓ " + t); } else { mal++; console.log("  ✗ " + t); } };

// Lo que armaba la PWA con el camino viejo: los dos meses enteros y filtrar
async function caminoViejo(rutas, anio, mes) {
  const ant = mes === 1 ? [anio - 1, 12] : [anio, mes - 1];
  const lista = [];
  for (const [a, m] of [[anio, mes], ant]) {
    const r = await llamar(rutas["/admin/facturas-mes"], { anio: String(a), mes: String(m) });
    for (const f of r.cuerpo.facturas) if (f.emailStatus === "failed" && !f.anulado && f.tipoCbte === "FA") lista.push(f);
  }
  return lista;
}

(async () => {
  console.log("1 · Mismo resultado que el camino viejo");
  let rutas = armar(baseFalsa(FILAS));
  pedidos.length = 0;
  const viejo = await caminoViejo(rutas, 2026, 12);
  const consultasViejo = pedidos.length;
  pedidos.length = 0;
  const nuevo = await llamar(rutas["/admin/emails-fallidos"], { anio: "2026", mes: "12" });
  ok(nuevo.estado === 200 && nuevo.cuerpo.ok === true, "responde 200 ok");
  ok(JSON.stringify(nuevo.cuerpo.facturas) === JSON.stringify(viejo), "lista idéntica (mismos datos, mismo orden) a la del camino viejo");
  ok(nuevo.cuerpo.facturas.map(f => f.nombre).join("|") === "Falló dic|Sin etiqueta|Falló nov", "trae solo las 3 que corresponden: " + nuevo.cuerpo.facturas.map(f => f.nombre).join(", "));
  ok(consultasViejo === 2 && pedidos.length === 1, "consultas a la base: " + consultasViejo + " antes, " + pedidos.length + " ahora");
  ok(pedidos[0].eqs.some(([c, v]) => c === "email_status" && v === "failed"), "la consulta filtra email_status = failed en la base");
  ok(pedidos[0].or === "and(anio.eq.2026,mes.eq.12),and(anio.eq.2026,mes.eq.11)", "pide solo los dos meses: " + pedidos[0].or);

  console.log("2 · Cruce de enero");
  pedidos.length = 0;
  const viejoEne = await caminoViejo(rutas, 2026, 1);
  pedidos.length = 0;
  const ene = await llamar(rutas["/admin/emails-fallidos"], { anio: "2026", mes: "1" });
  ok(pedidos[0].or === "and(anio.eq.2026,mes.eq.1),and(anio.eq.2025,mes.eq.12)", "enero pide diciembre del año anterior");
  ok(JSON.stringify(ene.cuerpo.facturas) === JSON.stringify(viejoEne), "idéntico al camino viejo en enero");
  ok(ene.cuerpo.facturas.map(f => f.nombre).join("|") === "Falló ene 2026|Falló dic 2025", "primero el mes actual, después el anterior");

  console.log("3 · Sin pendientes y parámetros malos");
  rutas = armar(baseFalsa(FILAS.filter(f => f.email_status !== "failed")));
  const vacio = await llamar(rutas["/admin/emails-fallidos"], { anio: "2026", mes: "12" });
  ok(vacio.estado === 200 && vacio.cuerpo.facturas.length === 0 && vacio.cuerpo.cantidad === 0, "sin fallidos: lista vacía");
  for (const q of [{}, { anio: "2026" }, { anio: "2026", mes: "13" }, { anio: "x", mes: "1" }]) {
    const r = await llamar(rutas["/admin/emails-fallidos"], q);
    ok(r.estado === 400 && r.cuerpo.ok === false, "400 con " + JSON.stringify(q));
  }

  console.log("4 · Si la base falla, devuelve error (la app conserva lo que tenía)");
  rutas = armar(baseFalsa(FILAS, { error: true }));
  const caida = await llamar(rutas["/admin/emails-fallidos"], { anio: "2026", mes: "12" });
  ok(caida.estado === 500 && caida.cuerpo.ok === false && !("facturas" in caida.cuerpo), "500 sin lista");
  rutas = armar(null);
  const sinBase = await llamar(rutas["/admin/emails-fallidos"], { anio: "2026", mes: "12" });
  ok(sinBase.estado === 503 && sinBase.cuerpo.ok === false, "503 si no hay base configurada");

  console.log("5 · /admin/facturas-mes sigue igual");
  rutas = armar(baseFalsa(FILAS));
  const mesDic = await llamar(rutas["/admin/facturas-mes"], { anio: "2026", mes: "12" });
  ok(mesDic.cuerpo.ok && mesDic.cuerpo.cantidad === 6 && mesDic.cuerpo.total === 6000, "trae las 6 de diciembre con su total");
  const f4 = mesDic.cuerpo.facturas.find(f => f.nro === 4), f9 = mesDic.cuerpo.facturas.find(f => f.nro === 9), f5 = mesDic.cuerpo.facturas.find(f => f.nro === 5);
  ok(f4.anulado === true && f9.tipoCbte === "NC" && f5.comprobante !== "" && f5.tipoCbte === "FA", "anulada, NC y etiqueta armada se siguen resolviendo");
  ok(Object.keys(f4).join(",") === "fecha,comprobante,tipoCbte,puntoVenta,nroFactura,nro,cae,cuit,nombre,total,pdfUrl,emailTo,emailStatus,anulado", "mismos campos que antes");

  console.log("\n" + bien + " bien, " + mal + " mal");
  process.exit(mal ? 1 : 0);
})().catch(e => { console.error(e); process.exit(1); });
