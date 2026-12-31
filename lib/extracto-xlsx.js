/* ═══════════════════════════════════════════════════════════════════
   EXTRACTO SANTANDER EN EXCEL (.xlsx) — cuenta única Y cuenta corriente (31/12/2026)

   Hasta noviembre la cuenta corriente se descargaba como texto tabulado con extensión .xls (lib/extracto-cuenta-corriente.js).
   Desde diciembre el banco la exporta como Excel de verdad, con la misma planilla que la cuenta única pero con los importes
   en la columna «Cuenta Corriente» (la cuenta única los trae en «Importe»/«Caja de Ahorro»). El lector viejo de Excel miraba
   solo la columna 5: en la cuenta corriente veía $0 en todo y no encontraba ninguna transferencia («no hay CUIT para facturar»).

   Este lector decide la cuenta por la fila «Cuenta» del encabezado y toma el importe de la columna que tenga valor.
   Devuelve lo mismo que el lector tabulado: { cuenta, movimientos } con movimientos = transferencias recibidas de terceros
   (fecha, nombre, monto, descripcion, cuit, referencia). Las transferencias entre cuentas propias se marcan con propia.
   ═══════════════════════════════════════════════════════════════════ */
"use strict";

const CUIT_TITULAR = String(process.env.CUIT_DISTRIBUIDORA || "").replace(/\D/g, "") || "23332382314";

/* «Cuenta corriente 533-027576/1» / «Cuenta única 533-352959/9» → { tipo, numero, nombre, corta, catalogo } */
function cuentaDe(rows) {
  for (const r of rows) {
    if (String(r[1] ?? "").trim().toLowerCase() !== "cuenta") continue;
    const texto = String(r[2] ?? "").replace(/\uFFFD/g, "ú").trim();
    const numero = (texto.match(/(\d[\d\-\/.]*\d)/) || [])[1] || "";
    if (/corriente/i.test(texto)) return { tipo: "corriente", numero, nombre: `Cuenta corriente en Pesos Nro. ${numero || "?"}`, corta: `CC ${numero || "?"}`, catalogo: "queruclor" };
    if (/ahorro/i.test(texto)) return { tipo: "ahorro", numero, nombre: `Caja de ahorro en Pesos Nro. ${numero || "?"}`, corta: `CA ${numero || "?"}`, catalogo: "queruclor" };
    return { tipo: "unica", numero, nombre: texto || "Cuenta única", corta: "Cta. única", catalogo: "habitual" };
  }
  return null;
}

/* «1750000.00» / «1.750.000,00» → número; vacío → null */
function num(v) {
  const t = String(v ?? "").trim(); if (!t) return null;
  const n = t.includes(",") ? parseFloat(t.replace(/\./g, "").replace(",", ".")) : parseFloat(t);
  return Number.isFinite(n) ? n : null;
}

function leer(rows) {
  const cuenta = cuentaDe(rows);
  let dataStart = 0;
  for (let i = 0; i < rows.length; i++) {
    const row = rows[i].map(c => String(c ?? "").toLowerCase());
    if (row.some(c => c.includes("fecha")) && row.some(c => c.includes("descripci"))) { dataStart = i + 1; break; }
  }
  const movimientos = [];
  for (let i = dataStart; i < rows.length; i++) {
    const r = rows[i];
    const desc = String(r[3] ?? "");
    const low = desc.toLowerCase();
    const fm = String(r[1] ?? "").match(/(\d{2})\/(\d{2})\/(\d{4})/);
    if (!fm || !low.includes("transf")) continue;
    /* Toda transferencia con importe POSITIVO es un crédito: «Transferencia recibida», «Transf recibida cvu dif titular»
       (Mercado Pago), «Transferencia recibida - credin» (DEBIN) y también «Transferencia ctas mobile banking» cuando la
       manda un cliente desde el mismo banco (Giménez 14/12/2026). Los débitos («Transferencia inmediata A …») son negativos.
       El importe está en la primera columna con valor entre «Importe» (5) y «Cuenta Corriente» (6). */
    const monto = num(r[5]) ?? num(r[6]);
    if (!monto || monto <= 0) continue;
    if (/\bA\s+\S/.test(desc.split("\t")[1] || "") && !/\bde\s/i.test(desc)) continue;   // «A fulano» sin «De»: salida (por si viniera en positivo)
    const nm = desc.match(/\bde\s+(.+?)\s*\//i);
    const nombre = nm ? nm[1].trim().replace(/\s+/g, " ") : "";
    /* CUIT al final («… / 20452262046») o en un DEBIN («… cuit 23268438904»). */
    const cm = desc.match(/\/\s*(\d{10,11})\s*$/) || desc.match(/\bcuit\s*(\d{11})\b/i);
    const cuit = cm ? cm[1] : null;
    movimientos.push({ fecha: `${fm[3]}-${fm[2]}-${fm[1]}`, nombre, monto, descripcion: desc, cuit, referencia: String(r[4] ?? "").trim(), propia: cuit === CUIT_TITULAR });
  }
  return { cuenta, movimientos };
}

module.exports = { leer, cuentaDe, CUIT_TITULAR };
