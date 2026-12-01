/* ═══════════════════════════════════════════════════════════════════
   EXTRACTO DE LA CUENTA CORRIENTE SANTANDER («descargaUltimosMovimientos.xls») — 01/12/2026

   La cuenta corriente comercial exporta un archivo distinto al de la cuenta única: tiene extensión .xls pero NO es Excel,
   es texto separado por tabulaciones (latin1, CRLF) con dos bloques: «Movimientos del Día» (sin saldo) y «Últimos
   Movimientos» (con saldo encadenado). Columnas: Fecha · Suc. Origen · Desc. Sucursal · Cod. Operativo · Referencia ·
   Concepto · Importe · Saldo. Importes en formato argentino, negativos entre paréntesis: «(2.308,90)».

   Si ese archivo entrara por el lector de Excel, se leería MAL: «128.272,00» → 128,27 y las referencias perderían los ceros
   de adelante (son la llave que evita facturar dos veces). Por eso tiene lector propio, que además:
     · une los dos bloques sin repetir (un movimiento puede estar en ambos);
     · controla que el saldo encadene fila por fila (si no encadena, el archivo está roto y no se factura nada);
     · separa transferencias recibidas (a facturar), transferencias entre cuentas propias (mismo CUIT, no se facturan),
       impuestos/retenciones/gastos (van al contador por lib/impuestos-bancarios.js) y otros créditos.
   ═══════════════════════════════════════════════════════════════════ */
"use strict";

const ImpBanco = require("./impuestos-bancarios");

const CUIT_TITULAR = ImpBanco.CUIT_TITULAR;
const r2 = n => Math.round((Number(n) + Number.EPSILON) * 100) / 100;
const fAR = iso => String(iso).slice(0, 10).split("-").reverse().join("/");

/* ¿Es este archivo? Se decide por el contenido, no por el nombre. */
function esCuentaCorriente(buffer) {
  if (!buffer || buffer.length < 40) return false;
  const cabeza = Buffer.from(buffer.slice(0, 600)).toString("latin1");
  return /\t/.test(cabeza) && /(Cuenta corriente|Caja de ahorro)[^\n]*Nro\.?\s*\d|Movimientos del D|ltimos Movimientos/i.test(cabeza);
}

/* El banco manda latin1; si algún día viniera en UTF-8, se detecta porque la «Ú» de «Últimos» decodifica bien. */
function decodificar(buffer) {
  const utf8 = buffer.toString("utf8");
  if (/Últimos|Día/.test(utf8) && !/�/.test(utf8)) return utf8;
  return buffer.toString("latin1");
}

/* «(2.308,90)» → -2308.90 · «128.272,00» → 128272 · «» → null */
function numAR(s) {
  const t = String(s ?? "").trim();
  if (!t) return null;
  const neg = /^\(.*\)$/.test(t) || /^-/.test(t);
  const v = Number(t.replace(/[()\s$-]/g, "").replace(/\./g, "").replace(",", "."));
  if (!Number.isFinite(v)) return null;
  return neg ? -v : v;
}

function leer(buffer) {
  const texto = decodificar(buffer);
  const lineas = texto.split(/\r?\n/);
  let bloque = "", numero = "", tipoCuenta = "", fechaDescarga = "";
  const filas = [];
  for (const l of lineas) {
    const c = l.split("\t");
    const a = String(c[0] || "").trim();
    if (!a) continue;
    if (/^Movimientos del D/i.test(a)) { bloque = "dia"; continue; }
    if (/ltimos Movimientos/i.test(a)) { bloque = "ultimos"; continue; }
    const mc = a.match(/^(Cuenta corriente|Caja de ahorro)[^\d]*?Nro\.?\s*([\d][\d\-\/.]*)/i);
    if (mc) { tipoCuenta = /corriente/i.test(mc[1]) ? "corriente" : "ahorro"; numero = mc[2]; continue; }
    const md = a.match(/^(\d{2})\/(\d{2})\/(\d{4}) (\d{2}:\d{2}:\d{2})$/);
    if (md) { fechaDescarga = `${md[3]}-${md[2]}-${md[1]} ${md[4]}`; continue; }
    const fm = a.match(/^(\d{2})\/(\d{2})\/(\d{4})$/);
    if (!fm) continue;
    const importe = numAR(c[6]);
    if (importe == null) continue;
    filas.push({ bloque, fecha: `${fm[3]}-${fm[2]}-${fm[1]}`, sucursal: String(c[2] || "").trim(), codigo: String(c[3] || "").trim(),
      referencia: String(c[4] || "").trim(), concepto: String(c[5] || "").replace(/\s+/g, " ").trim(), importe: r2(importe), saldo: numAR(c[7]) });
  }

  /* Un mismo movimiento puede venir en «del Día» y en «Últimos»: se cuenta una vez. */
  const vistos = new Set(); const movimientos = [];
  for (const f of filas) { const k = [f.fecha, f.referencia, f.importe.toFixed(2), f.codigo].join("|"); if (vistos.has(k)) continue; vistos.add(k); movimientos.push(f); }

  /* Control: en «Últimos Movimientos» (del más nuevo al más viejo) saldo[i] = saldo[i+1] + importe[i]. */
  const ult = filas.filter(f => f.bloque === "ultimos" && f.saldo != null);
  let roturas = 0;
  for (let i = 0; i < ult.length - 1; i++) if (Math.abs(r2(ult[i + 1].saldo + ult[i].importe) - ult[i].saldo) > 0.01) roturas++;
  const control = { filas: movimientos.length, conSaldo: ult.length, encadena: roturas === 0, roturas, saldoFinal: ult.length ? ult[0].saldo : null };

  const fechas = movimientos.map(m => m.fecha).sort();
  const periodoExtracto = fechas.length ? `${fAR(fechas[0])} - ${fAR(fechas[fechas.length - 1])}` : "";
  const cuentaTexto = `${tipoCuenta === "ahorro" ? "Caja de ahorro" : "Cuenta corriente"} en Pesos Nro. ${numero || "?"}`;
  const cuentaCorta = `${tipoCuenta === "ahorro" ? "CA" : "CC"} ${numero || "?"}`;

  /* Créditos: transferencias recibidas (de clientes o de otra cuenta propia) y el resto. */
  const transferencias = [], otrosCreditos = [];
  for (const m of movimientos) {
    if (m.importe <= 0) continue;
    if (!/transf/i.test(m.concepto)) { otrosCreditos.push({ fecha: m.fecha, descripcion: m.concepto, referencia: m.referencia, monto: m.importe }); continue; }
    const cuit = (m.concepto.match(/(\d{11})\s*$/) || [])[1] || null;
    const nm = m.concepto.match(/\bDe\s+(.+?)\s*\//i);
    transferencias.push({ fecha: m.fecha, nombre: nm ? nm[1].trim().replace(/\s+/g, " ") : "", monto: m.importe, descripcion: m.concepto, cuit, referencia: m.referencia, codigo: m.codigo, propia: cuit === CUIT_TITULAR });
  }

  /* Débitos: impuestos, retenciones, percepciones, gastos bancarios y pagos (misma clasificación que la cuenta única). */
  const impMovs = [], aRevisar = []; let anteriores = 0;
  for (const m of movimientos) {
    const r = ImpBanco.clasificarMovimiento({ fecha: m.fecha, desc: m.concepto, ref: m.referencia, crudo: m.importe, cuenta: cuentaCorta });
    if (!r) continue;
    if (r.aRevisar) aRevisar.push(r.aRevisar);
    else if (r.anterior) anteriores++;
    else if (r.mov) impMovs.push(r.mov);
  }
  const vistosImp = new Set(); const impUnicos = impMovs.filter(m => !vistosImp.has(m.clave) && vistosImp.add(m.clave));

  return {
    cuenta: { tipo: tipoCuenta || "corriente", numero, nombre: cuentaTexto, corta: cuentaCorta, catalogo: "queruclor" },
    fechaDescarga, periodoExtracto, movimientos, transferencias, otrosCreditos, control,
    impuestos: { cuenta: cuentaTexto, cuentaCorta, periodoExtracto, movimientos: impUnicos, aRevisar, anteriores, desde: ImpBanco.DESDE },
  };
}

module.exports = { esCuentaCorriente, leer, numAR, decodificar, CUIT_TITULAR };
