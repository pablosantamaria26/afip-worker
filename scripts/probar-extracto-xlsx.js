/* Prueba SIN red de lib/extracto-xlsx.js (31/12/2026) con filas INVENTADAS con la forma del Excel de Santander.
     node scripts/probar-extracto-xlsx.js */
const X = require("../lib/extracto-xlsx");
const ImpBanco = require("../lib/impuestos-bancarios");
let ok = 0, mal = 0;
const t = (n, c, d) => { c ? ok++ : mal++; console.log((c ? "  ✓ " : "  ✗ ") + n + (!c && d != null ? " — " + JSON.stringify(d).slice(0, 300) : "")); };

const cab = cuenta => [[","], [], ["", "", "", "", "", "", "", "jueves, 31 de diciembre de 2026 - 14:52"], [], ["", "Cuenta", cuenta], ["", "Moneda", "Pesos"], ["", "Fecha", "01/12/2026 - 31/12/2026"], [], ["", "Últimos movimientos"], []];
const filaCC = (f, d, ref, imp, saldo = "") => ["", f, "000 - CASA CENTRAL", d, ref, "", imp, saldo];
const filaCU = (f, d, ref, imp, saldo = "") => ["", f, "000 - CASA CENTRAL", d, ref, imp, "", saldo];

console.log("\n1 · Cuenta corriente en Excel (importe en la columna «Cuenta Corriente»)");
const cc = cab("Cuenta corriente 533-000000/1").concat([
  ["", "Fecha", "Sucursal origen", "Descripción", "Referencia", "Caja de Ahorro", "Cuenta Corriente", "Saldo"],
  filaCC("04/01/2027", "Retencion arba alicuota s \t Resp:23332382314 / 1,80% sobre $15.372,00", "000000330", "-276.70"),
  filaCC("31/12/2026", "Transferencia ctas mobile banking \t De pablo daniel santamari / traspaso     - hab / 23332382314", "11767897", "1750000.00"),
  filaCC("31/12/2026", "Transferencia recibida - credin \t Id debin z4k6dvnopk11g58k95j8lq cuit 20111111112", "52130175", "319734.00"),
  filaCC("30/12/2026", "Transferencia recibida \t De cliente de prueba     /              - var / 20222222223", "18499757", "15372.00", "-1700812.96"),
  filaCC("30/12/2026", "Transferencia inmediata \t A proveedor de prueba / varios - var / 20333333334", "38519698", "-170000.00"),
  filaCC("14/12/2026", "Transferencia ctas mobile banking \t De cliente mismo banco  / varios       - var / 20666666667", "02015392", "1546213.00"),
  filaCC("29/12/2026", "Impuesto ley 25413 debitos  \t 0,600% sobre $170.000,00", "000000001", "-1020.00"),
]);
let r = X.leer(cc);
t("reconoce la cuenta corriente y su número", r.cuenta && r.cuenta.tipo === "corriente" && r.cuenta.numero === "533-000000/1" && r.cuenta.corta === "CC 533-000000/1" && r.cuenta.catalogo === "queruclor", r.cuenta);
t("lee 4 transferencias con el importe de la columna «Cuenta Corriente»", r.movimientos.length === 4, r.movimientos);
const terceros = r.movimientos.filter(m => !m.propia);
t("3 de terceros: la común, el DEBIN (CUIT «cuit 2011…») y la «ctas mobile banking» de un cliente del mismo banco", terceros.length === 3 && terceros.map(m => m.cuit).sort().join(",") === "20111111112,20222222223,20666666667" && terceros.find(m => m.cuit === "20222222223").monto === 15372 && terceros.find(m => m.cuit === "20666666667").monto === 1546213, terceros);
t("la transferencia entre cuentas propias viene marcada «propia»", r.movimientos.find(m => m.propia) && r.movimientos.find(m => m.propia).monto === 1750000);
t("nombre y referencia", terceros.find(m => m.cuit === "20222222223").nombre === "cliente de prueba" && terceros.find(m => m.cuit === "20222222223").referencia === "18499757");
t("no lee débitos ni impuestos como transferencias", !r.movimientos.some(m => m.monto < 0 || /inmediata|impuesto|retencion/i.test(m.descripcion)));
const imp = ImpBanco.leerImpuestosExtracto(cc, r.cuenta.corta);
t("los impuestos de la cuenta corriente llevan la cuenta en la huella", imp.movimientos.length >= 1 && imp.movimientos.every(m => m.cuenta === "CC 533-000000/1" && /CC 533-000000\/1/.test(m.clave)), imp.movimientos);

console.log("\n2 · Cuenta única en Excel (como siempre: importe en la columna 5)");
const cu = cab("Cuenta única 533-999999/9").concat([
  ["", "Fecha", "Sucursal origen", "Descripción", "Referencia", "Importe", "", "Saldo"],
  filaCU("21/12/2026", "Transf recibida cvu dif titular \t De otro cliente de prueba / mercado pago   /27444444445", "59277408", "300000.00", "3266218.13"),
  filaCU("20/12/2026", "Transferencia recibida \t De tercero de prueba     /              - var / 20555555556", "18499757", "1.234,56"),
  filaCU("19/12/2026", "Transferencia inmediata \t A proveedor de prueba / varios - var / 20333333334", "38519698", "-170000.00"),
]);
r = X.leer(cu);
t("reconoce la cuenta única (catálogo habitual)", r.cuenta && r.cuenta.tipo === "unica" && r.cuenta.catalogo === "habitual", r.cuenta);
t("lee las 2 recibidas (incluida la de Mercado Pago «Transf recibida cvu dif titular») e importes con coma", r.movimientos.length === 2 && r.movimientos[0].monto === 300000 && r.movimientos[1].monto === 1234.56, r.movimientos);
const impCU = ImpBanco.leerImpuestosExtracto(cu);
t("los impuestos de la cuenta única NO llevan cuenta en la huella (compatibilidad con lo ya registrado)", impCU.movimientos.every(m => !m.cuenta));

console.log("\n3 · Sin encabezado de cuenta");
r = X.leer([["", "Fecha", "Sucursal origen", "Descripción", "Referencia", "Importe", "", "Saldo"], filaCU("20/12/2026", "Transferencia recibida \t De alguien / - var / 20555555556", "1", "10.00")]);
t("sin fila «Cuenta» → cuenta null, igual lee las transferencias", r.cuenta === null && r.movimientos.length === 1);

console.log(`\n${ok} bien · ${mal} mal`); process.exit(mal ? 1 : 0);
