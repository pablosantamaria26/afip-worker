/* Prueba SIN red del extracto de la cuenta corriente (01/12/2026): lib/extracto-cuenta-corriente.js + artículos de Queruclor.
   Datos inventados (nombres y CUIT ficticios). Si existe el archivo real en ../../descargaUltimosMovimientos (1).xls
   (fuera del repositorio), también se controla con él.
     node scripts/probar-cuenta-corriente.js */
const fs = require("fs"), path = require("path");
const CC = require("../lib/extracto-cuenta-corriente");
const Imp = require("../lib/impuestos-bancarios");
const { armarItemsMayoristas } = require("../lib/items-extracto");
let ok = 0, mal = 0;
const t = (n, c, d) => { c ? ok++ : mal++; console.log((c ? "  ✓ " : "  ✗ ") + n + (!c && d != null ? " — " + JSON.stringify(d).slice(0, 400) : "")); };
const r2 = n => Math.round((Number(n) + Number.EPSILON) * 100) / 100;

/* ── Archivo sintético, con la forma exacta del banco: tabulaciones, latin1, CRLF, negativos entre paréntesis ── */
const ar = n => { const neg = n < 0; const s = Math.abs(n).toFixed(2).replace(".", ",").replace(/\B(?=(\d{3})+(?!\d))/g, "."); return neg ? `(${s})` : s; };
const fila = (fecha, suc, cod, ref, concepto, importe, saldo) => [fecha, suc, suc === "0533" ? "Banfield Oeste" : "Casa Central - Work Café", cod, ref, concepto, ar(importe), saldo == null ? "" : ar(saldo)].join("\t");
/* Movimientos del más nuevo al más viejo (como los manda el banco), con saldo encadenado: saldo[i] = saldo[i+1] + importe[i]. */
const ULT = [
  ["30/11/2026", "0533", "4633", "000000219", "Impuesto ley 25.413 debito 0,6%", -6531.38],
  ["30/11/2026", "0533", "4637", "000000218", "Impuesto ley 25.413 credito 0,6%", -769.63],
  ["30/11/2026", "0533", "3338", "00420087", "Cobro de prestamo - 0533-039100420087", -1086185.09],
  ["30/11/2026", "0000", "4805", "09955171", "Transferencia recibida - De cliente prueba uno           /              - var / 20111111112", 128272.00],
  ["27/11/2026", "0533", "2008", "000000215", "Retencion arba alicuota s - Resp:23332382314 / 1,80% sobre $132.110,00", -2377.98],
  ["25/11/2026", "0000", "3413", "34521146", "Transf recibida cvu dif titular - De cliente prueba dos / 3sm sa /20222222223", 69132.00],
  ["24/11/2026", "0533", "3662", "000000187", "Impuesto de sellos", -2005.74],
  ["24/11/2026", "0533", "4760", "000000186", "Iva percep rg 2408 alic reducida", -1548.18],
  ["24/11/2026", "0533", "4600", "000000185", "Iva 10,5% reg trans fisc ley 27743", -10837.27],
  ["24/11/2026", "0533", "1628", "000000184", "Iibb percepcion pcia buenos aires", -4128.49],
  ["24/11/2026", "0533", "3631", "000000183", "Cobro de interes por descubierto - Del 30/10/26 al 18/11/26", -103212.15],
  ["22/11/2026", "0000", "1430", "03779209", "Transferencia ctas mobile banking - De pablo daniel santamari / varios - var / 23332382314", 300000.00],
  ["14/11/2026", "0000", "1578", "09511390", "Transf online banking emp propia - A pablo daniel santamaria / - var / 23332382314", -700000.00],
  ["12/11/2026", "0533", "3665", "000000145", "Cargo seguro de vida saldo deudor", -38.50],
  ["10/11/2026", "0533", "9999", "000000140", "Devolucion de comision", 500.00],
  ["05/11/2026", "0533", "2008", "000000120", "Retencion arba alicuota s - Resp:23332382314 / 1,80% sobre $100.000,00", -1800.00],
];
const saldoInicial = -2000000; const saldos = []; let s = saldoInicial;
for (let i = ULT.length - 1; i >= 0; i--) { s = r2(s + ULT[i][5]); saldos[i] = s; }
const texto = ["Movimientos del Día", "", "Cuenta corriente en Pesos Nro. 533-027576/1", "", "Fecha\tSuc. Origen\tDesc. Sucursal\tCod. Operativo\tReferencia\tConcepto\tImporte\tSaldo",
  fila("30/11/2026", "0533", "2008", "000000220", "Retencion arba alicuota s - Resp:23332382314 / 1,80% sobre $128.272,00", -2308.90, null),
  fila("30/11/2026", "0533", "4633", "000000219", "Impuesto ley 25.413 debito 0,6%", -6531.38, null),   // repetido en «Últimos»
  `Saldo al 01/12/2026 ${ar(r2(saldos[0] - 2308.90))}`, "", "01/12/2026 08:05:39", "", "Últimos Movimientos", "", "Cuenta corriente en Pesos Nro. 533-027576/1", "",
  "Fecha\tSuc. Origen\tDesc. Sucursal\tCod. Operativo\tReferencia\tConcepto\tImporte\tSaldo",
  ...ULT.map((m, i) => fila(m[0], m[1], m[2], m[3], m[4], m[5], saldos[i])), ""].join("\r\n");
const buf = Buffer.from(texto, "latin1");

console.log("\n1 · Reconocimiento y lectura");
t("se reconoce por el contenido (texto tabulado de Santander)", CC.esCuentaCorriente(buf));
t("un Excel de verdad (empieza con PK) o un texto cualquiera no se confunden", !CC.esCuentaCorriente(Buffer.from("PK\u0003\u0004" + "x".repeat(100))) && !CC.esCuentaCorriente(Buffer.from("Fecha,Descripcion,Importe\n01/11/2026,algo,10\n".repeat(5))));
const L = CC.leer(buf);
t("cuenta corriente 533-027576/1, catálogo Queruclor", L.cuenta.tipo === "corriente" && L.cuenta.numero === "533-027576/1" && L.cuenta.catalogo === "queruclor" && L.cuenta.corta === "CC 533-027576/1", L.cuenta);
t("período del extracto 05/11/2026 - 30/11/2026 y fecha de descarga", L.periodoExtracto === "05/11/2026 - 30/11/2026" && L.fechaDescarga === "2026-12-01 08:05:39", [L.periodoExtracto, L.fechaDescarga]);
t("los dos bloques se unen sin repetir: 16 de «Últimos» + 1 solo del «Día» = 17", L.movimientos.length === 17, L.movimientos.length);
t("importes argentinos bien leídos: 128.272,00 → 128272 y (2.308,90) → -2308.9", L.movimientos.some(m => m.importe === 128272) && L.movimientos.some(m => m.importe === -2308.9));
t("las referencias conservan los ceros de adelante", L.movimientos.some(m => m.referencia === "000000220") && L.movimientos.every(m => /^\d+$/.test(m.referencia)));
t("el saldo encadena fila por fila", L.control.encadena && L.control.roturas === 0 && L.control.conSaldo === 16 && L.control.saldoFinal === saldos[0], L.control);
const roto = CC.leer(Buffer.from(texto.replace(ar(saldos[5]), ar(saldos[5] + 1000)), "latin1"));
t("si un saldo no cierra, se detecta (encadena = false, 1 rotura)", !roto.control.encadena && roto.control.roturas >= 1, roto.control);
t("latin1 y UTF-8 se decodifican igual", CC.leer(Buffer.from(texto, "utf8")).movimientos.length === 17);

console.log("\n2 · Transferencias");
const T = L.transferencias;
t("3 transferencias recibidas (dos de clientes + una desde la cuenta propia); la salida a la propia NO cuenta", T.length === 3 && !T.some(x => x.monto < 0), T.map(x => x.nombre + " " + x.monto));
const a = T.find(x => x.cuit === "20111111112"), b = T.find(x => x.cuit === "20222222223"), p = T.find(x => x.propia);
t("nombre, CUIT, referencia y monto de una «Transferencia recibida»", a && a.nombre === "cliente prueba uno" && a.referencia === "09955171" && a.monto === 128272 && a.fecha === "2026-11-30", a);
t("«Transf recibida cvu dif titular» (billeteras): nombre y CUIT bien", b && b.nombre === "cliente prueba dos" && b.monto === 69132, b);
t("la que viene de la cuenta única (CUIT del titular) queda marcada «propia»", p && p.cuit === "23332382314" && p.monto === 300000 && !a.propia && !b.propia, p);
t("un crédito que no es transferencia (devolución) va aparte", L.otrosCreditos.length === 1 && /Devolucion/.test(L.otrosCreditos[0].descripcion) && L.otrosCreditos[0].monto === 500, L.otrosCreditos);

console.log("\n3 · Impuestos, retenciones, gastos y pagos para el contador");
const I = L.impuestos; const por = id => I.movimientos.filter(m => m.regimen === id);
t("cuenta y período en el bloque de impuestos", /533-027576\/1/.test(I.cuenta) && I.periodoExtracto === L.periodoExtracto && I.cuentaCorta === "CC 533-027576/1");
t("ARBA ×3 (una del bloque «del Día»), con base, alícuota y control", por("ARBA_REC").length === 3 && por("ARBA_REC").every(m => m.alicuota === 1.8 && m.base > 0 && Math.abs(m.control) <= 0.05) && por("ARBA_REC").some(m => m.referencia === "000000220"), por("ARBA_REC"));
t("Ley 25.413 débito y crédito", por("LEY25413_DB").length === 1 && por("LEY25413_CR").length === 1 && por("LEY25413_DB")[0].importe === 6531.38);
t("regímenes nuevos: percepción IIBB BA, IVA del banco (10,5 %), sellos", por("PERC_IIBB_BA").length === 1 && por("PERC_IIBB_BA")[0].importe === 4128.49 && por("IVA_BANCO").length === 1 && por("IVA_BANCO")[0].importe === 10837.27 && por("SELLOS").length === 1);
t("percepción IVA RG 2408 sigue siendo «Percepción IVA» (no IVA del banco)", por("PERC_IVA").length === 1 && por("PERC_IVA")[0].importe === 1548.18);
t("gastos: interés por descubierto (con el período devengado) y seguro de vida saldo deudor", por("INTERES").length === 1 && por("INTERES")[0].devengado === "30/10/26 al 18/11/26" && por("INTERES")[0].importe === 103212.15 && por("SEGURO_SALDO").length === 1);
t("pago informativo: cuota de préstamo", por("PRESTAMO").length === 1 && por("PRESTAMO")[0].importe === 1086185.09);
t("ni las transferencias ni la devolución entran como impuesto; nada «a revisar»", I.movimientos.length === 12 && I.aRevisar.length === 0, { n: I.movimientos.length, aRevisar: I.aRevisar });
t("cada movimiento lleva la cuenta y la huella la incluye (no choca con la cuenta única)", I.movimientos.every(m => m.cuenta === "CC 533-027576/1" && m.clave.endsWith("|CC 533-027576/1")));
const RG = Object.fromEntries(Imp.REGIMENES.map(r => [r.id, r]));
const tipo = x => I.movimientos.filter(m => RG[m.regimen].tipo === x).reduce((s, m) => s + m.importe, 0);
t("tipos: deducible = ARBA + ley + percep IIBB + percep IVA + IVA banco; gasto = sellos + interés + seguro; pago = préstamo", r2(tipo("retencion")) === r2(2308.90 + 1800 + 2377.98 + 6531.38 + 769.63 + 4128.49 + 1548.18 + 10837.27) && r2(tipo("gasto")) === r2(2005.74 + 103212.15 + 38.50) && r2(tipo("pago")) === 1086185.09, [tipo("retencion"), tipo("gasto"), tipo("pago")]);
const norm = Imp.normalizarMovimientos(JSON.parse(JSON.stringify(I.movimientos)));
t("al volver de la app se normalizan sin perder la cuenta ni cambiar la huella", norm.length === I.movimientos.length && norm.every((m, i) => m.clave === I.movimientos[i].clave && m.cuenta === "CC 533-027576/1"));
const cu = Imp.clasificarMovimiento({ fecha: "2026-11-05", desc: "Retencion arba alicuota s - Resp:23332382314 / 1,80% sobre $100.000,00", ref: "000000120", crudo: -1800 });
t("la cuenta única (sin cuenta) conserva la huella de siempre: fecha|ref|importe|régimen", cu.mov.clave === "2026-11-05|000000120|1800.00|ARBA_REC" && !cu.mov.cuenta);
t("un concepto con forma de impuesto que no está en el catálogo va «a revisar» (y uno conocido pero anterior al inicio se cuenta aparte)", Imp.clasificarMovimiento({ fecha: "2026-11-05", desc: "Impuesto municipal tasa seguridad", ref: "1", crudo: -10 }).aRevisar && Imp.clasificarMovimiento({ fecha: "2026-10-05", desc: "Impuesto de sellos", ref: "1", crudo: -10 }).anterior === true);

console.log("\n4 · Artículos de Queruclor para las facturas");
const cat = require("../data/catalogo-queruclor.json").items.map(p => ({ desc: p.desc, precio: r2(Number(p.precio) * Number(p.uc)), pack: 1 }));
const porDesc = Object.fromEntries(cat.map(p => [p.desc, p.precio]));
t("catálogo: 31 artículos con precio por caja y unidades por caja", cat.length === 31 && cat.every(p => p.precio > 0 && p.desc.includes("CAJA X")));
const montos = [128272, 39528, 92582, 62079, 16044, 57568, 69132, 114978, 98506, 116140, 239677, 199794, 1156935, 48771, 44178, 56520, 20385, 35820, 32742, 45090, 81101, 105279, 275000, 84594, 17004, 11112, 74334, 112419, 29604, 54831, 797686];
for (let i = 0; i < 300; i++) montos.push(r2(10000 + Math.random() * 1990000));
let fallas = [];
for (const m of montos) {
  try {
    const items = armarItemsMayoristas(m, { principal: cat, otros: [] });
    const suma = r2(items.reduce((s, x) => s + x.subtotalConIva, 0));
    const fuera = items.filter(x => !(x.descripcion in porDesc) || !Number.isInteger(x.cantidad) || x.cantidad < 1 || Math.abs(x.precioConIva / porDesc[x.descripcion] - 1) > 0.1201);
    if (m < 8000) { if (suma !== m || !items.length) fallas.push({ m, suma, n: items.length }); continue; }   // menos que la caja más barata: solo puede cerrar exacto
    const ajustados = items.filter(x => Math.abs(x.precioConIva - porDesc[x.descripcion]) > 0.005).length;
    if (suma !== m || !items.length || fuera.length || ajustados > 2) fallas.push({ m, suma, n: items.length, fuera: fuera.length, ajustados });
  } catch (e) { fallas.push({ m, error: e.message }); }
}
t("331 montos (los 31 reales + 300 al azar): cada factura cierra al centavo, solo artículos del catálogo, cajas enteras, precio dentro del ±12 % y a lo sumo 2 renglones ajustados", fallas.length === 0, fallas.slice(0, 5));
const ej = armarItemsMayoristas(1156935, { principal: cat, otros: [] });
t("un monto grande se reparte en varios renglones de cajas (7 a 10)", ej.length >= 7 && ej.length <= 10 && ej.every(x => /CAJA X/.test(x.descripcion)), ej.map(x => x.cantidad + " × " + x.descripcion.slice(0, 30)));
const chico = armarItemsMayoristas(11112, { principal: cat, otros: [] });
t("un monto chico ($11.112) sale como una caja de lo más parecido en precio", chico.length === 1 && chico[0].cantidad === 1 && r2(chico[0].subtotalConIva) === 11112, chico);

console.log("\n5 · Archivo real de la cuenta corriente (si está disponible fuera del repositorio)");
const real = path.join(__dirname, "..", "..", "descargaUltimosMovimientos (1).xls");
if (fs.existsSync(real)) {
  const R = CC.leer(fs.readFileSync(real));
  t("reconocido y leído: 89 movimientos, saldo encadenado, período 02/11 - 30/11", CC.esCuentaCorriente(fs.readFileSync(real)) && R.movimientos.length === 89 && R.control.encadena && R.periodoExtracto === "02/11/2026 - 30/11/2026", R.control);
  t("33 transferencias recibidas por $5.617.705, 2 desde la cuenta propia ($1.300.000)", R.transferencias.length === 33 && r2(R.transferencias.reduce((s, x) => s + x.monto, 0)) === 5617705 && R.transferencias.filter(x => x.propia).length === 2 && r2(R.transferencias.filter(x => x.propia).reduce((s, x) => s + x.monto, 0)) === 1300000);
  t("todas con CUIT de 11 dígitos y referencia", R.transferencias.every(x => /^\d{11}$/.test(x.cuit || "") && x.referencia));
  const c = id => R.impuestos.movimientos.filter(m => m.regimen === id).length;
  t("impuestos: ARBA 15 · Ley déb. 14 · Ley créd. 13 · percep IVA 2 · IVA banco 2 · percep IIBB 2 · sellos 2 · interés 2 · préstamo 2 · seguro 1 · nada a revisar",
    c("ARBA_REC") === 15 && c("LEY25413_DB") === 14 && c("LEY25413_CR") === 13 && c("PERC_IVA") === 2 && c("IVA_BANCO") === 2 && c("PERC_IIBB_BA") === 2 && c("SELLOS") === 2 && c("INTERES") === 2 && c("PRESTAMO") === 2 && c("SEGURO_SALDO") === 1 && R.impuestos.aRevisar.length === 0,
    { ARBA: c("ARBA_REC"), DB: c("LEY25413_DB"), CR: c("LEY25413_CR"), PIVA: c("PERC_IVA"), IVAB: c("IVA_BANCO"), IIBB: c("PERC_IIBB_BA"), SEL: c("SELLOS"), INT: c("INTERES"), PRE: c("PRESTAMO"), SEG: c("SEGURO_SALDO"), rev: R.impuestos.aRevisar });
  t("ARBA del archivo real: base × alícuota cierra en las 15", R.impuestos.movimientos.filter(m => m.regimen === "ARBA_REC").every(m => Math.abs(m.control) <= 0.05));
  t("el intento viejo (lector de Excel) habría leído 0 transferencias y 0 impuestos de este archivo", (() => { const X = require("xlsx"); const rows = X.utils.sheet_to_json(X.readFile(real).Sheets["Sheet1"], { header: 1, defval: "" }); return Imp.leerImpuestosExtracto(rows).movimientos.length === 0 && !rows.some(r => /transf/i.test(String(r[3])) && /recibid/i.test(String(r[3]))); })());
} else console.log("  (sin archivo real: se saltea)");

console.log("\n6 · Hoja del contador con las DOS cuentas");
(async () => {
  const ExcelJS = require("exceljs"), XLSX = require("xlsx");
  const unica = [
    Imp.clasificarMovimiento({ fecha: "2026-11-05", desc: "Retencion arba alicuota s - Resp:23332382314 / 1,80% sobre $100.000,00", ref: "000016000", crudo: -1800 }).mov,
    Imp.clasificarMovimiento({ fecha: "2026-11-20", desc: "Pago de servicios Imp.afip: 20111111112", ref: "66008280", crudo: -1000 }).mov,
  ];
  const wb = new ExcelJS.Workbook();
  Imp.agregarHojaImpuestos(wb, { cuenta: L.impuestos.cuenta, periodoExtracto: L.periodoExtracto, fechaCorrida: "2026-12-01", nuevos: I.movimientos, yaEnviados: [], historial: [...unica.map(m => Object.assign({}, m, { enviado_en: "2026-11-24" })), ...I.movimientos], aRevisar: [], anteriores: 0, aviso: "" });
  const buf = await wb.xlsx.writeBuffer();
  const ws = XLSX.read(buf, { cellFormula: true }).Sheets["Retenciones e Impuestos Banco"];
  const celdas = Object.keys(ws).filter(a => a[0] !== "!"); const v = a => ws[a] && ws[a].v;
  const textos = celdas.map(a => String(v(a)));
  t("el resumen separa las cuentas: una fila «Noviembre 2026 · Cta. única» y otra «… CC 533-027576/1»", textos.includes("Cta. única") && textos.includes("CC 533-027576/1") && textos.includes("Noviembre 2026"));
  const cabTot = celdas.find(a => v(a) === "Total deducible"); const col = cabTot && cabTot.replace(/\d+/g, ""), filaCab = cabTot && Number(cabTot.replace(/\D/g, ""));
  const filaCC = celdas.find(a => v(a) === "CC 533-027576/1" && Number(a.replace(/\D/g, "")) > filaCab && a.startsWith("B"));
  const totCC = filaCC && ws[col + filaCC.replace(/\D/g, "")];
  t("el «Total deducible» de la cuenta corriente es una fórmula con el resultado guardado y coincide", totCC && totCC.f && Math.abs(totCC.v - r2(tipo("retencion"))) < 0.01, totCC);
  const filaTot = celdas.find(a => v(a) === "TOTAL" && a.startsWith("A")); const gastoCab = celdas.find(a => v(a) === "Gastos banc."); const colG = gastoCab && gastoCab.replace(/\d+/g, "");
  t("la fila TOTAL suma las dos cuentas: deducible = cuenta única + corriente; gastos bancarios aparte", filaTot && Math.abs(ws[col + filaTot.replace(/\D/g, "")].v - r2(1800 + tipo("retencion"))) < 0.01 && Math.abs(ws[colG + filaTot.replace(/\D/g, "")].v - r2(tipo("gasto"))) < 0.01, [ws[col + (filaTot || "").replace(/\D/g, "")], ws[colG + (filaTot || "").replace(/\D/g, "")]]);
  t("el detalle tiene la columna «Cuenta» y cada movimiento nuevo dice CC", textos.includes("Cuenta") && celdas.filter(a => v(a) === "NUEVO").length === I.movimientos.length);
  t("todas las fórmulas traen resultado (vista previa de Gmail/celular)", celdas.filter(a => ws[a].f).length > 0 && celdas.filter(a => ws[a].f).every(a => typeof ws[a].v === "number"));
  t("los regímenes nuevos figuran en «Dónde se computa» (IVA banco, percepción IIBB, sellos, intereses, préstamo)", ["IVA facturado por el banco", "Percepción IIBB Provincia", "Impuesto de sellos", "Intereses y cargos por descubierto", "Cuotas de préstamo"].every(s => textos.some(x => x.startsWith(s))));
  t("resumen() para el email: deducible, gastos y pagos", (() => { const r = Imp.resumen(I.movimientos, []); return r.nuevos === 12 && Math.abs(r.retenidoNuevo - r2(tipo("retencion"))) < 0.01 && Math.abs(r.gastosNuevos - r2(tipo("gasto"))) < 0.01 && Math.abs(r.pagosNuevos - 1086185.09) < 0.01; })(), Imp.resumen(I.movimientos, []));
  console.log(`\n${ok} bien · ${mal} mal`); process.exit(mal ? 1 : 0);
})().catch(e => { console.error("ERROR", e); process.exit(1); });
