/* ═══════════════════════════════════════════════════════════════════
   EMAIL ÚNICO DEL CLIENTE (18/12/2026, migración 080 de Queruclor)

   El email del cliente vive en UN solo lugar: la ficha qr_clientes_fiscal (la cargan el Gestor de clientes, el alta de la
   App de Pedidos y la Caja). Desde acá lo usan:
     · el extracto bancario: cada factura emitida se le manda sola al cliente si su CUIT tiene email en la ficha;
     · la factura manual (POST /facturar) y la de la Caja: si no viene un email escrito, se busca por CUIT antes de mandarla
       a la casilla propia; si viene escrito y el cliente no tenía, queda guardado en la ficha (nunca pisa uno existente).
   Todo es «a mejor esfuerzo»: si la base no contesta, la factura se emite igual y el mail va a la casilla de siempre.

   Llaves (variables de entorno de Render):
     EXTRACTO_MAIL_CLIENTES=0          apaga el envío al cliente desde el extracto (por defecto: prendido).
     EXTRACTO_COPIA_HASTA=AAAA-MM-DD   hasta ese día (inclusive) cada mail automático lleva copia oculta a la casilla propia,
                                       para ver los primeros envíos (por defecto 2026-12-26: la primera semana). «0» la apaga.
   ═══════════════════════════════════════════════════════════════════ */
"use strict";

const soloDig = v => String(v || "").replace(/\D/g, "");
const emailValido = e => /^[^\s@,;]+@[^\s@,;]+\.[^\s@,;]{2,}$/.test(String(e || "").trim());
const MAX_DESTINOS = 3;
const COPIA_HASTA_DEFECTO = "2026-12-26";

/* Hoy en Argentina (AAAA-MM-DD), sin depender del huso del servidor. */
function hoyAR(ahora = new Date()) {
  return new Date(ahora.getTime() - 3 * 3600 * 1000).toISOString().slice(0, 10);
}

/* Emails válidos y distintos de la ficha única para ese CUIT (un CUIT puede tener varios locales). [] si no hay o si falla. */
async function emailsPorCuit(sb, cuit) {
  const c = soloDig(cuit);
  if (!sb || c.length !== 11) return [];
  try {
    const { data, error } = await sb.rpc("qr_emails_por_cuit", { p_cuit: c });
    if (error) throw error;
    const lista = Array.isArray(data && data.emails) ? data.emails : [];
    const vistos = new Set(), out = [];
    for (const e of lista) {
      const x = String(e || "").trim().toLowerCase();
      if (emailValido(x) && !vistos.has(x)) { vistos.add(x); out.push(x); }
      if (out.length >= MAX_DESTINOS) break;
    }
    return out;
  } catch (e) {
    console.warn("⚠️ [Email cliente] no se pudo leer la ficha por CUIT:", e?.message || e);
    return [];
  }
}

/* Guarda en la ficha el email escrito a mano, solo si ese CUIT es de UN cliente que no tenía email (lo decide la base). */
async function completarEmailPorCuit(sb, cuit, email, quien, propios = []) {
  const c = soloDig(cuit), e = String(email || "").trim().toLowerCase();
  if (!sb || c.length !== 11 || !emailValido(e)) return { ok: false, motivo: "sin datos" };
  if (propios.some(p => e === String(p || "").toLowerCase()) || /@mercadolimpio\.ar$/.test(e)) return { ok: false, motivo: "es una casilla propia" };
  try {
    const { data, error } = await sb.rpc("qr_email_completar_por_cuit", { p: { cuit: c, email: e, quien: quien || "FACTURACION" } });
    if (error) throw error;
    return data || { ok: false };
  } catch (err) {
    return { ok: false, motivo: err?.message || String(err) };
  }
}

/* A quién va la factura. tipeado: lo que vino en el pedido; base: emailsPorCuit; defecto: la casilla propia. */
function destinoFactura({ tipeado, base, defecto }) {
  const t = String(tipeado || "").trim();
  if (t) return { emailAEnviar: t, fuente: "tipeado" };
  if (Array.isArray(base) && base.length) return { emailAEnviar: base.join(", "), fuente: "ficha" };
  return { emailAEnviar: defecto, fuente: "defecto" };
}

function extractoMailActivo(env = process.env) {
  return String(env.EXTRACTO_MAIL_CLIENTES ?? "1").trim() !== "0";
}

/* Copia oculta a la casilla propia durante la primera semana (o hasta la fecha de EXTRACTO_COPIA_HASTA). */
function copiaOcultaActiva(env = process.env, ahora = new Date()) {
  const v = String(env.EXTRACTO_COPIA_HASTA ?? COPIA_HASTA_DEFECTO).trim();
  if (!v || v === "0") return false;
  if (!/^\d{4}-\d{2}-\d{2}$/.test(v)) return false;
  return hoyAR(ahora) <= v;
}

/* «a@x.com, b@y.com» → ["a@x.com","b@y.com"] para Resend. */
const listaDestinos = s => String(s || "").split(/\s*[,;]\s*/).map(x => x.trim()).filter(Boolean);

module.exports = { emailsPorCuit, completarEmailPorCuit, destinoFactura, extractoMailActivo, copiaOcultaActiva, listaDestinos, emailValido, hoyAR };
