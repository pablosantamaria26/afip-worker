"use strict";
require("dotenv").config();

// Fijar zona horaria de Argentina ANTES de cualquier uso de Date. En Render el
// contenedor corre en UTC: sin esto, "hoy" se adelanta 3 h y cerca de medianoche
// las facturas podían caer en el día (y hasta el mes) equivocado.
process.env.TZ = process.env.TZ || "America/Argentina/Buenos_Aires";

const cron = require("node-cron");
const Afip = require("@afipsdk/afip.js");
const nodemailer = require("nodemailer");
const Resend = require("resend").Resend;
const resendClient = process.env.RESEND_API_KEY ? new Resend(process.env.RESEND_API_KEY) : null;
const express = require("express");
const cors = require("cors");
const fs = require("fs");
const path = require("path");
const QRCode = require("qrcode");
const https = require("https");
const multer = require("multer");
const crypto = require("crypto");
const { GoogleGenerativeAI } = require("@google/generative-ai");
const pdfParseModule = require("pdf-parse");
const pdfParse = pdfParseModule?.default || pdfParseModule;
const XLSX     = require("xlsx");
const ExcelJS  = require("exceljs");
const { renderComprobanteHtml, generarPdf, nombreArchivoComprobante, fechaAR } = require("./lib/pdf-comprobante");
const { montarFacturarRemito } = require("./lib/facturar-remito");
const ImpBanco = require("./lib/impuestos-bancarios");
const Ornella = require("./lib/conciliar-ornella");
const OtroCanal = require("./lib/facturas-otro-canal");
const Nunca = require("./lib/nunca-facturar");
const PadronDni = require("./lib/padron-dni");
const Ingresos = require("./lib/ingresos-extracto");
const { crearCorridas } = require("./lib/corridas-extracto");   // 16/12/2026: corridas de a una y un solo mail al contador
const CtaCte = require("./lib/extracto-cuenta-corriente");   // 01/12/2026: extracto de la cuenta corriente (texto tabulado .xls)

// ── Generador de PDF local (Chromium de puppeteer, A4 con paginación propia) ──
async function crearPdfLocal(html, _fileName) {
  return generarPdf(html);
}

// ================================================================
// ✅ SUPABASE — persistencia real (sobrevive redeploys de Render)
// ================================================================
const { createClient } = require("@supabase/supabase-js");
const { armarItemsMayoristas } = require("./lib/items-extracto");
const { leerRemitoFoto, MIMES_OK: MIMES_FOTO_OK } = require("./lib/remito-foto");
const EmailCliente = require("./lib/email-cliente");
const { montarNcRemito } = require("./lib/nc-remito");   // 18/12/2026: email único del cliente (ficha de Queruclor, migración 080)

const SUPABASE_URL = process.env.SUPABASE_URL || "";
const SUPABASE_KEY = process.env.SUPABASE_KEY || "";
const SUPABASE_STORAGE_BUCKET = process.env.SUPABASE_STORAGE_BUCKET || "facturas-pdf";

let supabase = null;
if (SUPABASE_URL && SUPABASE_KEY) {
  supabase = createClient(SUPABASE_URL, SUPABASE_KEY);
  console.log("✅ [Supabase] Cliente inicializado");
} else {
  console.warn("⚠️  [Supabase] Sin credenciales — usando solo archivo local (riesgo de pérdida en redeploy)");
}

const app = express();
app.use(express.json({ limit: "50mb" }));
app.use(cors());

const APP_VERSION = "2026-12-ORNELLA-PAGOS-PARTIDOS";
const DEBUG = String(process.env.DEBUG || "0") === "1";

const CUIT_DISTRIBUIDORA = Number(process.env.CUIT_DISTRIBUIDORA);
/* 01/12/2026: el mismo CUIT como TEXTO de 11 dígitos, para compararlo con el CUIT de una transferencia (que es texto).
   CUIT_DISTRIBUIDORA es número: compararlo con === contra un texto nunca da igual. */
const CUIT_PROPIO_TXT = String(process.env.CUIT_DISTRIBUIDORA || "").replace(/\D/g, "") || "23332382314";
const AFIPSDK_ACCESS_TOKEN = process.env.AFIPSDK_ACCESS_TOKEN;

const GMAIL_USER = process.env.GMAIL_USER;
const GMAIL_APP_PASS = (process.env.GMAIL_APP_PASS || "").replace(/\s+/g, "");
const DEFAULT_EMAIL = "distribuidoramercadolimpio@gmail.com";

const PUNTO_VENTA_ENV = Number(process.env.PUNTO_VENTA || 0);
const PRODUCTION = String(process.env.PRODUCTION || "true").toLowerCase() === "true";
const PORT = Number(process.env.PORT || 3000);

const CBTE_TIPO_REAL = 1; // Factura A (hasta oct-2026 se emitía Factura M = 51)
const ITEMS_POR_FACTURA = 25;
const PUBLIC_URL = String(process.env.PUBLIC_URL || "https://api-mercadolimpio.onrender.com").replace(/\/+$/, "");
const ENABLE_PADRON_10 = String(process.env.ENABLE_PADRON_10 || "false").toLowerCase() === "true";

const GEMINI_API_KEY = process.env.GEMINI_API_KEY;
let genAI = null;
let geminiModel = null;
if (GEMINI_API_KEY) {
  genAI = new GoogleGenerativeAI(GEMINI_API_KEY);
  geminiModel = genAI.getGenerativeModel({
    model: "gemini-2.5-flash",
    generationConfig: { responseMimeType: "application/json", temperature: 0.1 }
  });
}

const EMISOR = {
  nombreVisible: "MERCADO LIMPIO DISTRIBUIDORA",
  razonSocial: "SANTAMARIA PABLO DANIEL",
  domicilio: "Languenhein 1095 - Longchamps, Buenos Aires",
  condicionIVA: "IVA Responsable Inscripto",
  condicionVentaDefault: "Transferencia Bancaria",
};

// Letra y código ARCA de cada tipo de comprobante que maneja el sistema
const TIPOS_CBTE = {
  1:  { letra: "A", cod: "01", nombre: "FACTURA",          prefijo: "FA" },
  3:  { letra: "A", cod: "03", nombre: "NOTA DE CRÉDITO",  prefijo: "NC" },
  6:  { letra: "B", cod: "06", nombre: "FACTURA",          prefijo: "FA" },
  8:  { letra: "B", cod: "08", nombre: "NOTA DE CRÉDITO",  prefijo: "NC" },
  51: { letra: "M", cod: "51", nombre: "FACTURA",          prefijo: "FA" },
  53: { letra: "M", cod: "53", nombre: "NOTA DE CRÉDITO",  prefijo: "NC" },
};
function infoTipoCbte(tipo) {
  return TIPOS_CBTE[Number(tipo)] || TIPOS_CBTE[CBTE_TIPO_REAL];
}
// RG 1575: leyenda obligatoria sólo en comprobantes clase M
const LEYENDA_CLASE_M = "OPERACIÓN SUJETA A RETENCIÓN";
// RG 5003 (Ley 27.618): leyenda obligatoria en Factura A emitida a monotributistas
const LEYENDA_MONOTRIBUTO = "El crédito fiscal discriminado en el presente comprobante, sólo podrá ser computado a efectos del Régimen de Sostenimiento e Inclusión Fiscal para Pequeños Contribuyentes de la Ley Nº 27.618";
// 16/12/2026 — Ley 13.987 (Prov. de Buenos Aires), texto del art. 2, con el número que fijó la Res. 386/2026 del Ministerio de
// Producción (Línea 148 en lugar del 0800-222-9042, obligatoria desde el 21/11/2026): en todo comprobante a consumidor final,
// «legible y destacada». Los comprobantes a consumidor final son los clase B.
const LEYENDA_CONSUMIDOR_PBA = { texto: "Orientación al Consumidor Provincia de Buenos Aires · Línea 148", destacada: true };
function leyendasComprobante(tipo, condicionIvaReceptorId) {
  const out = [];
  if (infoTipoCbte(tipo).letra === "B") out.push(LEYENDA_CONSUMIDOR_PBA);
  if (infoTipoCbte(tipo).letra === "M") out.push(LEYENDA_CLASE_M);
  if (Number(condicionIvaReceptorId) === 6) out.push(LEYENDA_MONOTRIBUTO);
  return out;
}

function log(...args) { if (DEBUG) console.log(...args); }
function errlog(...args) { console.error(...args); }

// --- HELPERS ---
const pad = (n, len) => String(n).padStart(len, "0");
const onlyDigits = (s) => String(s ?? "").replace(/\D/g, "");
// 14/12/2026: link público del comprobante para WhatsApp (vista previa con logo, cliente y total, y botón al PDF).
// 16/12/2026: ahora corto (facturas.mercadolimpio.ar/<pv>-<nro>-<clave>) y con el bloque «Ver en línea + Pagá por transferencia» de los mails: mail-pago.js.
const { linkPublicoFactura, bloqueLinkYPagoMail } = require("./mail-pago");
// Mails al cliente: salen de facturas@ y las respuestas van a ventas@ (Email Routing → Gmail de la distribuidora).
const FROM_CLIENTE = `"Mercado Limpio Distribuidora" <facturas@mercadolimpio.ar>`;
const REPLY_CLIENTE = "ventas@mercadolimpio.ar";
function safeText(s) { return String(s ?? "").replace(/[<>]/g, ""); }
const round2 = (n) => Math.round((Number(n || 0) + Number.EPSILON) * 100) / 100;

function todayISO() {
  return new Date(Date.now() - new Date().getTimezoneOffset() * 60000).toISOString().split("T")[0];
}
function yyyymmdd(iso) { return Number(String(iso).replace(/-/g, "")); }

function parseMoneyArToNumber(v) {
  const s = String(v ?? "").trim().replace(/\./g, "").replace(",", ".");
  const n = Number(s);
  return Number.isFinite(n) ? round2(n) : 0;
}
function formatMoneyAR(n) {
  return new Intl.NumberFormat("es-AR", { minimumFractionDigits: 2, maximumFractionDigits: 2 }).format(Number(n || 0));
}

function cleanupTempFile(p) { try { if (p && fs.existsSync(p)) fs.unlinkSync(p); } catch {} }

async function downloadToBuffer(url) {
  if (typeof fetch === "function") {
    const r = await fetch(url);
    if (!r.ok) throw new Error(`No pude descargar: ${r.status}`);
    return Buffer.from(await r.arrayBuffer());
  }
  return new Promise((resolve, reject) => {
    https.get(url, (resp) => {
      if (resp.statusCode !== 200) return reject(new Error(`Status: ${resp.statusCode}`));
      const chunks = [];
      resp.on("data", (c) => chunks.push(c));
      resp.on("end", () => resolve(Buffer.concat(chunks)));
    }).on("error", reject);
  });
}

const afip = new Afip({
  CUIT: CUIT_DISTRIBUIDORA,
  cert: fs.readFileSync("certificado.crt", "utf-8"),
  key: fs.readFileSync("privada.key", "utf-8"),
  access_token: AFIPSDK_ACCESS_TOKEN,
  production: PRODUCTION,
});

const transporter = nodemailer.createTransport({
  host: "smtp.gmail.com",
  port: 587,
  secure: false, // ⚠️ Cambia a false para este puerto
  requireTLS: true, // ⚠️ Obliga a usar conexión segura igual
  family: 4, // Esto dejalo, está perfecto
  auth: { user: GMAIL_USER, pass: GMAIL_APP_PASS }
});

if (!GMAIL_USER || !GMAIL_APP_PASS) {
  console.warn("⚠️ [Email] Faltan credenciales Gmail en variables de entorno");
} else {
  console.log(`✅ [Email] Gmail configurado para: ${GMAIL_USER}`);
}

// Gmail configurado como fallback (envíos van por Resend)

const uploadDir = path.join(process.cwd(), "uploads");
if (!fs.existsSync(uploadDir)) fs.mkdirSync(uploadDir, { recursive: true });

const publicPdfDir = path.join(uploadDir, "public_pdfs");
if (!fs.existsSync(publicPdfDir)) fs.mkdirSync(publicPdfDir, { recursive: true });

app.use("/public_pdfs", express.static(publicPdfDir, {
  setHeaders(res, filePath) {
    if (String(filePath || "").toLowerCase().endsWith(".pdf")) {
      res.setHeader("Content-Type", "application/pdf");
      res.setHeader("Content-Disposition", "inline");
      res.setHeader("Cache-Control", "public, max-age=3600");
    }
  }
}));

function safeFileName(s) {
  return String(s || "")
    .replace(/\s+/g, "_")
    .replace(/[^a-zA-Z0-9._-]/g, "_")
    .replace(/_+/g, "_")
    .slice(0, 80);
}
function guessPdfContentType() {
  return "application/pdf";
}

async function savePdfToSupabaseStorage(buffer, baseNameNoExt) {
  if (!supabase) {
    throw new Error("Supabase no está configurado");
  }

  const stamp = Date.now().toString(36) + "_" + crypto.randomBytes(4).toString("hex");
  const fname = `${safeFileName(baseNameNoExt)}_${stamp}.pdf`;
  const storagePath = `pdf/${fname}`;

  const { error: uploadError } = await supabase.storage
    .from(SUPABASE_STORAGE_BUCKET)
    .upload(storagePath, buffer, {
      contentType: guessPdfContentType(),
      upsert: false
    });

  if (uploadError) {
    throw uploadError;
  }

  const { data: publicData } = supabase.storage
    .from(SUPABASE_STORAGE_BUCKET)
    .getPublicUrl(storagePath);

  const publicUrl = publicData?.publicUrl || "";
  if (!publicUrl) {
    throw new Error("No se pudo obtener la URL pública del PDF");
  }

  return publicUrl;
}

async function savePublicPdf(buffer, baseNameNoExt) {
  if (supabase) {
    try {
      const url = await savePdfToSupabaseStorage(buffer, baseNameNoExt);
      console.log(`✅ [Storage] PDF subido a Supabase Storage: ${url}`);
      return url;
    } catch (e) {
      console.error("⚠️ [Storage] Falló subida a Supabase Storage, uso disco local:", e?.message || e);
    }
  }

  const stamp = Date.now().toString(36) + "_" + crypto.randomBytes(4).toString("hex");
  const fname = `${safeFileName(baseNameNoExt)}_${stamp}.pdf`;
  const fpath = path.join(publicPdfDir, fname);
  fs.writeFileSync(fpath, buffer);
  return `${PUBLIC_URL}/public_pdfs/${fname}`;
}

function cleanupOldPublicPdfs(maxAgeMs = 7 * 24 * 60 * 60 * 1000) {
  try {
    const now = Date.now();
    const files = fs.readdirSync(publicPdfDir);
    for (const f of files) {
      if (!String(f).toLowerCase().endsWith(".pdf")) continue;
      const fp = path.join(publicPdfDir, f);
      const st = fs.statSync(fp);
      if (now - st.mtimeMs > maxAgeMs) { try { fs.unlinkSync(fp); } catch {} }
    }
  } catch {}
}
setInterval(() => cleanupOldPublicPdfs(), 6 * 60 * 60 * 1000).unref?.();

const upload = multer({ dest: uploadDir, limits: { fileSize: 50 * 1024 * 1024 } });

// Multer en memoria para el mailer de proveedores (no necesita disco)
const mailerUpload = multer({
  storage: multer.memoryStorage(),
  limits: { fileSize: 25 * 1024 * 1024 }
});

let pvCache = null;
async function getPtoVentaSeguro() {
  if (pvCache) return pvCache;
  const puntos = await afip.ElectronicBilling.getSalesPoints();
  const habilitados = (Array.isArray(puntos) ? puntos : [])
    .map((p) => Number(p.Nro))
    .filter((n) => n > 0);
  if (!habilitados.length) throw new Error("No hay PV habilitados.");
  if (habilitados.includes(PUNTO_VENTA_ENV)) return (pvCache = PUNTO_VENTA_ENV);
  return (pvCache = habilitados[0]);
}

// ============================
// PADRÓN A13 + Constancia
// ============================
function buildDomicilioString(df) {
  if (!df) return "";
  const calle = df.calle || df.direccion || df.domicilio || df.nombreCalle || df.street || "";
  const nro   = df.numero || df.nro || df.num || df.numeroCalle || "";
  const piso  = df.piso || "";
  const dpto  = df.departamento || df.dpto || "";
  const loc   = df.localidad || df.descripcionLocalidad || "";
  const prov  = df.descripcionProvincia || df.provincia || df.descProvincia || "";
  const cp    = df.codPostal || df.codigoPostal || df.cp || "";
  const linea1 = [calle, nro].filter(Boolean).join(" ").trim();
  const linea2 = [piso ? `Piso ${piso}` : "", dpto ? `Dto ${dpto}` : ""].filter(Boolean).join(" ").trim();
  const out = [linea1, linea2, loc, prov, cp ? `CP: ${cp}` : ""].filter(Boolean).join(" - ");
  return String(out || "").replace(/\s{2,}/g, " ").trim();
}

function normalizePadronDetails(padron, cuitCliente) {
  const base = { nombre: `CUIT ${cuitCliente}`, domicilioAfip: "", condicionIVA: "IVA Responsable Inscripto" };
  if (!padron) return base;
  const dg = padron?.datosGenerales || padron;
  const nombre =
    (dg ? [dg.apellido, dg.nombre].filter(Boolean).join(" ").trim() : "") ||
    dg?.razonSocial || dg?.denominacion || dg?.nombre || dg?.razonSocialNombre || "";
  const df =
    padron?.datosGenerales?.domicilioFiscal || padron?.domicilioFiscal ||
    dg?.domicilioFiscal || dg?.domicilio || padron?.domicilio || null;
  let domicilio = buildDomicilioString(df);
  if (!domicilio) {
    const arr = padron?.datosGenerales?.domicilios || padron?.domicilios || dg?.domicilios || [];
    if (Array.isArray(arr) && arr.length) domicilio = buildDomicilioString(arr[0]);
  }
  return { nombre: nombre || base.nombre, domicilioAfip: domicilio || "", condicionIVA: "IVA Responsable Inscripto" };
}

// Códigos ARCA de CondicionIVAReceptorId (FEParamGetCondicionIvaReceptor)
const CONDICION_IVA_TXT = {
  1: "IVA Responsable Inscripto",
  4: "IVA Sujeto Exento",
  5: "Consumidor Final",
  6: "Responsable Monotributo",
};
const CONDICION_IVA_ID_POR_TXT = Object.fromEntries(Object.entries(CONDICION_IVA_TXT).map(([id, t]) => [t, Number(id)]));
const CONDICIONES_VALIDAS_CLASE_A = new Set([1, 6]);

// Lee la constancia de inscripción (getPersona_v2) y determina la condición IVA.
// id null = no se pudo determinar (constancia con error o incompleta).
function condicionIvaDesdeConstancia(p) {
  const arr = (x) => (x == null ? [] : Array.isArray(x) ? x : [x]);
  if (!p) return { id: null, detalle: "sin constancia" };
  const dm = p.datosMonotributo;
  const rg = p.datosRegimenGeneral;
  const impMono = arr(dm?.impuesto).map((i) => Number(i?.idImpuesto));
  const impRG = arr(rg?.impuesto).map((i) => Number(i?.idImpuesto));
  const errores = arr(p.errorConstancia?.error).map(String);
  if (dm && (impMono.includes(20) || dm.categoriaMonotributo)) {
    const cat = dm.categoriaMonotributo?.descripcionCategoria || "";
    return { id: 6, detalle: `Monotributo ${cat}`.trim() };
  }
  if (impRG.includes(30)) return { id: 1, detalle: "IVA (impuesto 30)" };
  if (impRG.includes(32)) return { id: 4, detalle: "IVA exento (impuesto 32)" };
  if (errores.length) return { id: null, detalle: `constancia con error: ${errores.join(" | ")}` };
  if (p.datosGenerales) return { id: 5, detalle: "sin IVA ni monotributo" };
  return { id: null, detalle: "constancia incompleta" };
}

const CBTE_TIPO_B = 6;
const CONDICIONES_VALIDAS_CLASE_B = new Set([4, 5]);

// Qué comprobante corresponde según la condición IVA del receptor en ARCA:
// RI / monotributo → Factura A; consumidor final / exento → Factura B.
// Si el padrón no permite determinarlo se asume RI → A (criterio histórico).
function comprobanteParaReceptor(rec) {
  const id = Number(rec?.condicionIvaId || 0);
  if (!rec?.condicionConfirmada || !id) return { tipo: CBTE_TIPO_REAL, condId: 1 };
  if (CONDICIONES_VALIDAS_CLASE_A.has(id)) return { tipo: CBTE_TIPO_REAL, condId: id };
  if (CONDICIONES_VALIDAS_CLASE_B.has(id)) return { tipo: CBTE_TIPO_B, condId: id };
  return { tipo: CBTE_TIPO_REAL, condId: 1 };
}

// NC: misma clase que el comprobante que anula; la condición tiene que ser válida para esa clase
function condicionIvaParaNC(rec, tipoNC) {
  const id = Number(rec?.condicionIvaId || 0);
  if (infoTipoCbte(tipoNC).letra === "B") return CONDICIONES_VALIDAS_CLASE_B.has(id) ? id : 5;
  return CONDICIONES_VALIDAS_CLASE_A.has(id) ? id : 1;
}

const padronCache = new Map();
const PADRON_TTL_MS = 12 * 60 * 60 * 1000;

async function getReceptorDesdePadron(cuitCliente, { fresco = false } = {}) {
  const cuitStr = onlyDigits(cuitCliente);
  const cuitNum = Number(cuitStr);
  const nombreBase = `CUIT ${cuitCliente}`;
  const base = { nombre: nombreBase, domicilioAfip: "", condicionIVA: CONDICION_IVA_TXT[1], condicionIvaId: null, condicionConfirmada: false, detallePadron: "" };
  if (!cuitStr || cuitStr.length !== 11) return base;

  // 1) Caché en memoria (12hs) — evita viajes a Supabase dentro de la misma corrida
  const cached = padronCache.get(cuitStr);
  if (!fresco && cached && Date.now() < cached.exp) return { ...cached.data };

  // 2) Caché persistente en Supabase (30 días) — evita requests a AFIPSDK entre corridas.
  //    Sólo se guardan ahí datos con condición IVA confirmada por la constancia.
  if (supabase && !fresco) {
    try {
      const hace30dias = new Date(Date.now() - 30 * 24 * 60 * 60 * 1000).toISOString();
      const { data: row } = await supabase
        .from("padron_cache")
        .select("nombre, domicilio_afip, condicion_iva")
        .eq("cuit", cuitStr)
        .gte("cached_at", hace30dias)
        .maybeSingle();
      const idCache = CONDICION_IVA_ID_POR_TXT[row?.condicion_iva];
      if (row && row.nombre && idCache) {
        const fromDb = { nombre: row.nombre, domicilioAfip: row.domicilio_afip || "", condicionIVA: row.condicion_iva, condicionIvaId: idCache, condicionConfirmada: true, detallePadron: "caché" };
        padronCache.set(cuitStr, { data: fromDb, exp: Date.now() + PADRON_TTL_MS });
        return { ...fromDb };
      }
    } catch (e) { /* fallo silencioso: continúa con AFIPSDK */ }
  }

  // 3) Constancia de inscripción: nombre, domicilio fiscal y condición IVA en un solo request
  const final = { ...base };
  try {
    const svc = afip.RegisterInscriptionProof || afip.InscriptionProof || afip.RegistrationProof || null;
    if (svc && typeof svc.getTaxpayerDetails === "function") {
      const pc = await svc.getTaxpayerDetails(cuitNum);
      const rc = normalizePadronDetails(pc, cuitCliente);
      if (rc.nombre && rc.nombre !== nombreBase) final.nombre = rc.nombre;
      if (rc.domicilioAfip) final.domicilioAfip = rc.domicilioAfip;
      const cond = condicionIvaDesdeConstancia(pc);
      final.detallePadron = cond.detalle;
      if (cond.id) {
        final.condicionIvaId = cond.id;
        final.condicionIVA = CONDICION_IVA_TXT[cond.id];
        final.condicionConfirmada = true;
      }
    }
  } catch (e) {
    final.detallePadron = `constancia falló: ${e?.message || e}`;
    errlog(`CONSTANCIA error ${cuitStr}:`, e?.message || e);
  }

  // 4) Padrón A13 como respaldo si la constancia no trajo nombre o domicilio
  //    30/12/2026: también cuando la constancia no dejó determinar la condición. Una clave que el padrón informa como CUIL
  //    (persona sin inscripción) no puede ser responsable inscripta: es consumidor final → Factura B. Antes se asumía RI.
  if (final.nombre === nombreBase || !final.domicilioAfip || !final.condicionConfirmada) {
    try {
      const p13 = await afip.RegisterScopeThirteen.getTaxpayerDetails(cuitNum);
      const r13 = normalizePadronDetails(p13, cuitCliente);
      if (final.nombre === nombreBase && r13.nombre && r13.nombre !== nombreBase) final.nombre = r13.nombre;
      if (!final.domicilioAfip && r13.domicilioAfip) final.domicilioAfip = r13.domicilioAfip;
      if (!final.condicionConfirmada && String(p13?.tipoClave || "").toUpperCase() === "CUIL") {
        final.condicionIvaId = 5; final.condicionIVA = CONDICION_IVA_TXT[5]; final.condicionConfirmada = true;
        final.detallePadron = "CUIL sin inscripción en IVA ni monotributo (padrón A13)";
      }
    } catch (e) { errlog(`PADRON A13 error ${cuitStr}:`, e?.message || e); }
  }

  if (!final.condicionConfirmada) {
    console.warn(`⚠️ [Padrón] ${cuitStr}: condición IVA no determinada (${final.detallePadron}) → se asume RI`);
  }

  padronCache.set(cuitStr, { data: final, exp: Date.now() + PADRON_TTL_MS });

  if (supabase && final.condicionConfirmada && final.nombre !== nombreBase) {
    supabase.from("padron_cache").upsert({
      cuit: cuitStr,
      nombre: final.nombre,
      domicilio_afip: final.domicilioAfip || "",
      condicion_iva: final.condicionIVA,
      cached_at: new Date().toISOString()
    }, { onConflict: "cuit" }).then(({ error }) => {
      if (error) console.warn(`⚠️ [padron_cache] ${cuitStr}:`, error.message);
    });
  }

  return { ...final };
}

// ============================
// TEXTO PDF
// ============================
function normalizePdfText(texto) {
  return String(texto || "")
    .replace(/\u00A0/g, " ").replace(/\t/g, " ").replace(/\r/g, "")
    .replace(/[ ]{2,}/g, " ").trim();
}

function extractAllCuitts(texto) {
  const a = new Set();
  for (const m of String(texto).matchAll(/(?<!\d)(\d{2})-(\d{8})-(\d)(?!\d)/g)) a.add(`${m[1]}${m[2]}${m[3]}`);   // 22/12/2026: «30-57872298-6Consumidor final» (pegado a la palabra siguiente) también cuenta
  for (const m of String(texto).matchAll(/\b(20|23|24|27|30|33|34)\d{9}\b/g)) a.add(m[0]);
  return [...a];
}
function pickCuitCliente(texto) {
  const cuits = extractAllCuitts(texto);
  if (!cuits.length) return "";
  const emisor = String(CUIT_DISTRIBUIDORA || "");
  return cuits.find((c) => c !== emisor) || cuits[0];
}

// ============================
// DESCUENTO GLOBAL + TOTALES
// ============================
const MONEY_RX = "\\d{1,3}(?:\\.\\d{3})*(?:,\\d{2})";

function extractDocPricingSummary(texto) {
  const lines = String(texto || "").split(/\n/).map(l => l.trim()).filter(Boolean);
  const tail = lines.slice(-180);
  const rxMoneyOnlyLine = new RegExp(`^(${MONEY_RX})$`);
  const moneyOnly = [];
  for (let i = 0; i < tail.length; i++) {
    const mm = tail[i].match(rxMoneyOnlyLine);
    if (mm) moneyOnly.push({ v: parseMoneyArToNumber(mm[1]), pos: i });
  }

  let descuentoPct = 0, descuentoImporte = 0, discStrategy = "none";
  const rxPctFirst = new RegExp(`^\\s*(\\d{1,2}(?:[\\.,]\\d{1,2})?)\\s*%\\s*(${MONEY_RX})\\s*$`);
  const rxAmtFirst = new RegExp(`^\\s*(${MONEY_RX})\\s*(\\d{1,2}(?:[\\.,]\\d{1,2})?)\\s*%\\s*$`);
  const discCandidates = [];

  for (const lnRaw of tail) {
    const ln = String(lnRaw || "").trim();
    if (!ln.includes("%") || ln.includes("(") || /saldo/i.test(ln) || ln.length > 60) continue;
    let m = ln.match(rxPctFirst);
    if (m) { const pct = Number(String(m[1]).replace(",", ".")); const imp = parseMoneyArToNumber(m[2]); if (pct > 0 && pct < 80 && imp > 0) discCandidates.push({ pct, imp, why: "pct_first" }); continue; }
    m = ln.match(rxAmtFirst);
    if (m) { const imp = parseMoneyArToNumber(m[1]); const pct = Number(String(m[2]).replace(",", ".")); if (pct > 0 && pct < 80 && imp > 0) discCandidates.push({ pct, imp, why: "amt_first" }); continue; }
    const mPct = ln.match(/(\d{1,2}(?:[.,]\d{1,2})?)\s*%/);
    const mAmt = ln.match(new RegExp(`(${MONEY_RX})`));
    if (mPct && mAmt) { const pct = Number(String(mPct[1]).replace(",", ".")); const imp = parseMoneyArToNumber(mAmt[1]); if (pct > 0 && pct < 80 && imp > 0) discCandidates.push({ pct, imp, why: "fallback_mixed" }); }
  }

  if (discCandidates.length) {
    discCandidates.sort((a, b) => b.imp - a.imp);
    descuentoPct = round2(discCandidates[0].pct);
    descuentoImporte = round2(discCandidates[0].imp);
    discStrategy = discCandidates[0].why;
  }

  let subtotalBruto = moneyOnly.length ? moneyOnly[moneyOnly.length - 1].v : 0;
  let subStrategy = moneyOnly.length ? "tail_last_money_only" : "none";
  let totalFinal = 0, totStrategy = "none", verified = false;
  const findNear = (arr, target, tol = 0.06) => arr.find(x => Math.abs(x.v - target) <= tol);

  if (subtotalBruto > 0 && descuentoImporte > 0) {
    const expected = round2(subtotalBruto - descuentoImporte);
    const found = findNear(moneyOnly, expected);
    if (found) { totalFinal = found.v; totStrategy = "subtotal_minus_desc_found_in_tail"; verified = true; }
    else {
      const maxMoney = moneyOnly.reduce((m, x) => Math.max(m, x.v), 0);
      const found2 = findNear(moneyOnly, round2(maxMoney - descuentoImporte));
      if (found2) { subtotalBruto = maxMoney; subStrategy = "tail_max_money_only"; totalFinal = found2.v; totStrategy = "max_minus_desc_found_in_tail"; verified = true; }
      else { totalFinal = expected; totStrategy = "subtotal_minus_desc_calc_only"; }
    }
  } else if (moneyOnly.length) {
    const vals = moneyOnly.map(x => x.v).sort((a, b) => a - b);
    const groups = [];
    for (const v of vals) {
      const g = groups[groups.length - 1];
      if (!g || Math.abs(g.v - v) > 0.05) groups.push({ v, n: 1 }); else g.n++;
    }
    const dup = groups.filter(g => g.n >= 2).sort((a, b) => (b.n - a.n) || (b.v - a.v))[0];
    if (dup) { totalFinal = dup.v; totStrategy = "dup_money_only"; verified = true; }
    else { totalFinal = subtotalBruto; totStrategy = "no_discount_total_equals_subtotal"; verified = true; }
  }

  return { subtotalBruto, descuentoPct, descuentoImporte, totalFinal, verified, strategies: { discStrategy, subStrategy, totStrategy } };
}

function sumItemsBruto(items) {
  return round2((items || []).reduce((acc, it) => {
    const sub = Number(it.subtotalConIva || 0);
    if (sub > 0) return acc + sub;
    const c = Number(it.cantidad || 0), p = Number(it.precioConIva || 0);
    return acc + (c > 0 && p > 0 ? c * p : 0);
  }, 0));
}

function applyFactorAndReconcile(items, factor, totalTarget) {
  const out = (items || []).map((it) => {
    const qty = Number(it.cantidad || 0);
    const sub = Number(it.subtotalConIva || 0);
    const baseSub = sub > 0 ? sub : (qty * Number(it.precioConIva || 0));
    const newSub = round2(baseSub * factor);
    const newUnit = qty > 0 ? round2(newSub / qty) : round2(Number(it.precioConIva || 0) * factor);
    return { ...it, precioConIva: newUnit, subtotalConIva: newSub };
  });
  const sumNow = round2(out.reduce((a, x) => a + Number(x.subtotalConIva || 0), 0));
  const diff = round2(totalTarget - sumNow);
  if (out.length && Math.abs(diff) >= 0.01) {
    const last = out[out.length - 1];
    const qty = Number(last.cantidad || 0) || 1;
    last.subtotalConIva = round2(Number(last.subtotalConIva || 0) + diff);
    last.precioConIva = round2(last.subtotalConIva / qty);
  }
  return out;
}

function escapeRegExp(s) { return String(s || "").replace(/[.*+?^${}()|[\]\\]/g, "\\$&"); }

function extractDomicilioLocalidadSmart(texto) {
  const lines = String(texto || "").split(/\n/).map(l => l.trim()).filter(Boolean);
  const head = lines.slice(0, 40), tail = lines.slice(-160);
  let domicilio = "", domStrategy = "none";
  for (const ln of head) {
    if (/\bCP\s*:/i.test(ln) && /[A-Za-zÁÉÍÓÚÑáéíóúñüÜ]/.test(ln) && /\d/.test(ln)) {
      if (/(Saldo|Subtotal|Total)\b/i.test(ln)) continue;
      domicilio = ln; domStrategy = "head_cp"; break;
    }
  }
  domicilio = String(domicilio || "").replace(/\bCP\s*:\s*\d+\b/gi, "").replace(/\s{2,}/g, " ").trim();
  let localidad = "", locStrategy = "none";
  for (let i = tail.length - 1; i >= 0; i--) {
    if (/^[A-Za-zÁÉÍÓÚÑáéíóúñüÜ ]{4,}$/.test(tail[i])) { localidad = tail[i].trim(); locStrategy = "tail_plain_text"; break; }
  }
  const domicilioRemito = [domicilio, localidad].filter(Boolean).join(", ").trim();
  return { domicilio, localidad, domicilioRemito, domStrategy, locStrategy };
}

async function extractCabeceraIA(texto) {
  try {
    const prompt = `Sos un especialista en lectura de cabeceras de remitos. Tu ÚNICO trabajo es extraer el CUIT y la DIRECCIÓN de este texto desordenado extraído de un PDF.
Reglas:
1. CUIT: 11 números seguidos.
2. Domicilio: Uní dirección + localidad. Ignorá basura como "CP: 0".
Devolvé ÚNICAMENTE JSON: {"cuitCliente":"...","domicilioRemito":"..."}
TEXTO: ${String(texto).slice(0, 4000)}`;
    const result = await geminiModel.generateContent(prompt);
    let txt = result.response.text().replace(/```json/gi, "").replace(/```/g, "").trim();
    const parsed = JSON.parse(txt);
    let domLimpio = String(parsed.domicilioRemito || "").replace(/CP:\s*0/gi, "").replace(/\s{2,}/g, " ").replace(/\s+,/g, ",").trim();
    return { cuitCliente: parsed.cuitCliente || "", domicilioRemito: domLimpio };
  } catch { return { cuitCliente: "", domicilioRemito: "" }; }
}

function splitQtyUnitFromMoneyToken(tokenMoney, subtotal) {
  const t = String(tokenMoney || "").replace(/\./g, "").trim();
  const m = t.match(/^(\d+),(\d{2})$/);
  if (!m) return null;
  const intPart = m[1], decPart = m[2];
  let best = null;
  const maxQtyLen = Math.min(4, intPart.length - 1);
  for (let qtyLen = 1; qtyLen <= maxQtyLen; qtyLen++) {
    const qty = Number(intPart.slice(0, qtyLen));
    const unit = parseMoneyArToNumber(intPart.slice(qtyLen) + "," + decPart);
    if (!Number.isInteger(qty) || qty <= 0 || qty > 5000 || !(unit > 0)) continue;
    const diff = Math.abs(round2(qty * unit) - subtotal);
    const tol = Math.max(2.0, subtotal * 0.003);
    if (diff <= tol && (!best || diff < best.diff)) best = { qty, unit, diff };
  }
  return best ? { qty: best.qty, unit: best.unit } : null;
}

function extractItemsSmartRegex(texto) {
  const lines = String(texto || "").split(/\n/).map(l => l.trim()).filter(Boolean);
  const items = [];
  const rxMoney = new RegExp(MONEY_RX, "g");
  for (const ln0 of lines) {
    if (!ln0.includes("%") || !/[A-Za-zÁÉÍÓÚÑáéíóúñüÜ]/.test(ln0)) continue;
    if (/(saldo\s+actual|saldo\s+anterior|subtotal\b|total\b|observaciones|firma|fecha\s+vto)/i.test(ln0)) continue;
    let desc = "";
    const idxClose = ln0.lastIndexOf(")");
    if (idxClose >= 0 && idxClose < ln0.length - 1) {
      const after = ln0.slice(idxClose + 1).trim();
      if (/[A-Za-zÁÉÍÓÚÑáéíóúñüÜ]/.test(after)) desc = after;
    }
    if (!desc) desc = ln0.replace(/\(.*?\)/g, " ").replace(rxMoney, " ").replace(/\b\d+\b/g, " ").replace(/[^\p{L}\s]/gu, " ").replace(/\s{2,}/g, " ").trim();
    if (!desc) continue;
    const ln = ln0.replace(/\(.*?\)/g, " ").replace(/\s{2,}/g, " ").trim();
    const moneyTokens = ln.match(rxMoney) || [];
    if (moneyTokens.length < 2) continue;
    const subtotal = parseMoneyArToNumber(moneyTokens[moneyTokens.length - 1]);
    if (!(subtotal > 0)) continue;
    let qty = 0, unit = 0;
    const lead = ln.match(/^(\d{1,5})\s/);
    if (lead) {
      const q = Number(lead[1]);
      if (q > 0 && q <= 5000) {
        qty = q;
        let bestU = null;
        for (let j = 0; j < moneyTokens.length - 1; j++) {
          const u = parseMoneyArToNumber(moneyTokens[j]);
          if (!(u > 0)) continue;
          const diff = Math.abs(round2(qty * u) - subtotal);
          const tol = Math.max(2.0, subtotal * 0.003);
          if (diff <= tol && (!bestU || diff < bestU.diff)) bestU = { u, diff };
        }
        if (bestU) unit = bestU.u;
      }
    }
    if (!qty || !unit) { const split = splitQtyUnitFromMoneyToken(moneyTokens[0], subtotal); if (split) { qty = split.qty; unit = split.unit; } }
    if (!qty || !unit) {
      // 22/12/2026: «1211.222,95134.675,35» (12 × 11.222,95): el buscador de importes arranca en «211.222,95» y deja el «1» afuera.
      // Se vuelven a pegar las cifras sueltas que quedaron antes del primer importe y se reparte de nuevo cantidad × unitario.
      const idx0 = ln.indexOf(moneyTokens[0]);
      const pref = idx0 > 0 ? (ln.slice(0, idx0).match(/(\d{1,4})$/) || [])[1] : "";
      if (pref) { const split = splitQtyUnitFromMoneyToken(pref + moneyTokens[0], subtotal); if (split) { qty = split.qty; unit = split.unit; } }
    }
    if (!qty || !unit) {
      for (let j = 0; j < moneyTokens.length - 1 && (!qty || !unit); j++) {
        const u = parseMoneyArToNumber(moneyTokens[j]);
        if (!(u > 0)) continue;
        const q = Math.round(subtotal / u);
        if (q >= 1 && q <= 5000 && Math.abs(round2(q * u) - subtotal) <= Math.max(2.0, subtotal * 0.003)) { qty = q; unit = u; }
      }
    }
    if (qty > 0 && unit > 0) {
      if (Math.abs(round2(qty * unit) - subtotal) > Math.max(2.0, subtotal * 0.003)) unit = round2(subtotal / qty);
      items.push({ cantidad: qty, descripcion: desc, precioConIva: unit, subtotalConIva: subtotal });
    }
  }
  return items;
}

async function extractItemsIA(texto) {
  const smart = extractItemsSmartRegex(texto);
  if (smart.length >= 3) { if (DEBUG) log("🧾 ITEMS smartRegex count:", smart.length); return { items: smart }; }
  try {
    const prompt = `Sos un auditor matemático. Extraé SOLO los artículos de este remito.
Reglas:
- Ignorá domicilios/cuits.
- Tomá el IMPORTE (columna final) como subtotalConIva (IVA incluido).
- Convertí números AR (19.200,00) a JSON (19200.00).
Devolvé JSON: {"items":[{"cantidad":1,"descripcion":"...","precioConIva":100.00,"subtotalConIva":100.00}]}
TEXTO: ${String(texto).slice(0, 15000)}`;
    const result = await geminiModel.generateContent(prompt);
    let txt = result.response.text().replace(/```json/gi, "").replace(/```/g, "").trim();
    const parsed = JSON.parse(txt);
    const items = Array.isArray(parsed.items) ? parsed.items : [];
    const clean = items.map((it) => ({
      cantidad: Number(it.cantidad || 0), descripcion: String(it.descripcion || "").trim(),
      precioConIva: Number(it.precioConIva || 0), subtotalConIva: Number(it.subtotalConIva || 0),
    })).filter((x) => x.descripcion && (x.subtotalConIva > 0 || x.precioConIva > 0));
    for (const x of clean) {
      if (x.subtotalConIva > 0 && x.precioConIva > 0) {
        const qInfer = Math.round(x.subtotalConIva / x.precioConIva);
        const tol = Math.max(2.0, x.subtotalConIva * 0.003);
        if ((!Number.isInteger(x.cantidad) || x.cantidad <= 0 || x.cantidad > 5000) && qInfer >= 1 && qInfer <= 5000 && Math.abs(round2(qInfer * x.precioConIva) - round2(x.subtotalConIva)) <= tol) x.cantidad = qInfer;
      }
      if (x.subtotalConIva > 0 && (!x.precioConIva || x.precioConIva <= 0) && x.cantidad > 0) x.precioConIva = round2(x.subtotalConIva / x.cantidad);
      if (x.precioConIva > 0 && (!x.subtotalConIva || x.subtotalConIva <= 0) && x.cantidad > 0) x.subtotalConIva = round2(x.precioConIva * x.cantidad);
    }
    const final = clean.filter(x => x.cantidad > 0 && x.precioConIva > 0 && x.subtotalConIva > 0);
    if (DEBUG) log("🧾 ITEMS gemini count:", final.length);
    return { items: final };
  } catch { return smart.length ? { items: smart } : { items: [] }; }
}

function extractDataRegex(texto) {
  const cuit = pickCuitCliente(texto);
  const textLimpio = String(texto || "").replace(/[\r\n",]/g, " ").replace(/\s{2,}/g, " ");
  let dom = "", loc = "";
  const matchDom = textLimpio.match(/Domicilio:\s*(.*?)\s*(?:CP:|I\.V\.A|Localidad|C\.U\.I\.T)/i);
  if (matchDom && matchDom[1]) dom = matchDom[1].trim();
  const matchLoc = textLimpio.match(/Localidad:\s*(.*?)\s*(?:C\.U\.I\.T|Remito|Condición)/i);
  if (matchLoc && matchLoc[1]) loc = matchLoc[1].trim();
  return { cuit, domicilioRemito: [dom, loc].filter(Boolean).join(", ").replace(/CP:\s*0/gi, "").trim(), items: [] };
}

async function extractData(texto) {
  let cuit = "", domicilioRemito = "", items = [];
  const smart = extractDomicilioLocalidadSmart(texto);
  if (geminiModel) {
    log("🚀 Iniciando Motor IA Bicefálico...");
    const [cabecera, detalle] = await Promise.all([extractCabeceraIA(texto), extractItemsIA(texto)]);
    cuit = String(cabecera.cuitCliente || "");
    domicilioRemito = String(cabecera.domicilioRemito || "");
    items = detalle.items;
    if (DEBUG) { log("🤖 IA cabecera:", cabecera); log("🤖 IA items count:", Array.isArray(items) ? items.length : 0); }
  }
  const fb = extractDataRegex(texto);
  if (!cuit || onlyDigits(cuit).length !== 11) cuit = fb.cuit || pickCuitCliente(texto);
  if (!domicilioRemito || domicilioRemito.length < 5) domicilioRemito = fb.domicilioRemito || smart.domicilioRemito || "";
  const loc = String(smart.localidad || "").trim();
  const smartFull = String(smart.domicilioRemito || "").trim();
  const hasLocComma = loc ? new RegExp(`,\\s*${escapeRegExp(loc)}\\b`, "i").test(domicilioRemito) : false;
  if (smartFull && loc && (!domicilioRemito || !hasLocComma)) domicilioRemito = smartFull;
  domicilioRemito = String(domicilioRemito || "").replace(/CP:\s*0/gi, "").replace(/\s+,/g, ",").replace(/\s{2,}/g, " ").trim();
  cuit = onlyDigits(cuit);
  if (cuit.length !== 11) cuit = pickCuitCliente(texto);
  return { cuit, domicilioRemito, items };
}

async function parseMultiplesRemitos(files) {
  let textoCombinado = "";
  const docsPricing = [], docCuitts = new Set();
  for (const file of files) {
    const dataBuffer = fs.readFileSync(file.path);
    const parsed = await pdfParse(dataBuffer);
    const textoDoc = normalizePdfText(parsed?.text || "");
    if (DEBUG) { log("📄 DOC:", file.originalname || file.filename, "| chars:", textoDoc.length); }
    const cDoc = onlyDigits(pickCuitCliente(textoDoc));
    if (cDoc && cDoc.length === 11 && String(cDoc) !== String(CUIT_DISTRIBUIDORA || "")) docCuitts.add(cDoc);
    docsPricing.push(extractDocPricingSummary(textoDoc));
    textoCombinado += "\n\n--- DOC ---\n\n" + textoDoc;
  }
  if (docCuitts.size > 1) throw new Error(`Se detectaron remitos de distintos CUIT (${[...docCuitts].join(", ")}). Subí remitos del mismo cliente.`);
  const extracted = await extractData(textoCombinado);
  const itemsRaw = extracted.items || [];
  const subtotalItems = sumItemsBruto(itemsRaw);
  const subtotalDocs = round2(docsPricing.reduce((a, x) => a + Number(x.subtotalBruto || 0), 0));
  const totalDocs = round2(docsPricing.reduce((a, x) => a + Number(x.totalFinal || 0), 0));
  const subtotalBruto = (subtotalDocs > 0 && totalDocs > 0) ? subtotalDocs : subtotalItems;
  const totalFinal = (totalDocs > 0) ? totalDocs : subtotalItems;
  if (subtotalDocs > 0 && subtotalItems > 0) {
    const delta = Math.abs(subtotalItems - subtotalDocs);
    if (delta > Math.max(1.0, subtotalDocs * 0.002)) throw new Error(`No coincide subtotal de ítems vs subtotal del remito. Ítems=$${formatMoneyAR(subtotalItems)} | Remito=$${formatMoneyAR(subtotalDocs)}.`);
  }
  const factor = (subtotalItems > 0 && totalFinal > 0 && totalFinal < subtotalItems - 0.01) ? (totalFinal / subtotalItems) : 1;
  let items = itemsRaw;
  if (factor > 0 && factor < 1 && totalFinal > 0) items = applyFactorAndReconcile(itemsRaw, factor, totalFinal);
  const descuentoImporte = round2(subtotalBruto - totalFinal);
  let descuentoPct = 0;
  const pcts = docsPricing.map(x => Number(x.descuentoPct || 0)).filter(x => x > 0);
  if (pcts.length && pcts.every(p => Math.abs(p - pcts[0]) <= 0.05)) descuentoPct = round2(pcts[0]);
  else if (subtotalBruto > 0 && descuentoImporte > 0) descuentoPct = round2((descuentoImporte / subtotalBruto) * 100);
  if (DEBUG) log("🧾 PRICING:", { subtotalItems, subtotalDocs, totalDocs, factor, descuentoPct, descuentoImporte });
  return { texto: textoCombinado, cuit: extracted.cuit, domicilioRemito: extracted.domicilioRemito, items, subtotalBruto, descuentoPct, descuentoImporte, totalFinal };
}

// ============================
// LOGO
// ============================
function findLogoPath() {
  const candidates = ["logo.jpeg","logo.jpg","logo.png","Logo.jpeg","Logo.jpg","Logo.png"].map(f => path.join(process.cwd(), f));
  for (const p of candidates) { try { if (fs.existsSync(p)) return p; } catch {} }
  return "";
}
function logoPathToDataUrl(p) {
  try {
    if (!p) return "";
    const ext = path.extname(p).toLowerCase();
    const mime = ext === ".png" ? "image/png" : "image/jpeg";
    return `data:${mime};base64,${fs.readFileSync(p).toString("base64")}`;
  } catch { return ""; }
}
const LOGO_PATH = findLogoPath();
const LOGO_DATA_URL = logoPathToDataUrl(LOGO_PATH);

// ============================
// HTML FACTURA
// ============================
// Datos del emisor que van en todos los comprobantes
function datosEmisorPdf() {
  return {
    nombreVisible: EMISOR.nombreVisible,
    razonSocial: EMISOR.razonSocial,
    domicilio: EMISOR.domicilio,
    condicionIVA: EMISOR.condicionIVA,
    cuit: String(CUIT_DISTRIBUIDORA || ""),
    iibb: String(CUIT_DISTRIBUIDORA || ""),
    inicioActividades: "01/01/2020",
  };
}

// Arma el modelo del comprobante y delega el diseño en lib/pdf-comprobante.js.
// Los importes llegan ya calculados (los mismos que se informan a ARCA).
function buildFacturaHtml({ receptor, fechaISO, pv, nro, items, neto, iva, total, cae, caeVtoISO, condicionVenta, qrDataUrl, isPreview = false, notaFactura = "", refBanco = "", refFechaTransf = "", subtotalBruto = 0, descuentoPct = 0, descuentoImporte = 0, totalFinal = 0, cbteTipo = CBTE_TIPO_REAL }) {
  const tipoInfo = infoTipoCbte(cbteTipo);
  const condIdRec = Number(receptor?.condicionIvaId || CONDICION_IVA_ID_POR_TXT[receptor?.condicionIVA] || 0);

  const domRemito = String(receptor?.domicilioRemito || "").trim();
  const domAfip = String(receptor?.domicilioAfip || "").trim();
  const normAddr = (s) => String(s || "").toLowerCase().replace(/\s+/g, " ").replace(/[.,;]+/g, "").trim();
  const domicilios = domRemito && domAfip && normAddr(domRemito) !== normAddr(domAfip)
    ? [{ etiqueta: "Domicilio (entrega / remito)", valor: domRemito }, { etiqueta: "Domicilio fiscal (ARCA)", valor: domAfip }]
    : [{ etiqueta: "Domicilio", valor: domRemito || domAfip || "Domicilio no informado" }];

  const conDescuento = Number(descuentoImporte || 0) > 0 && Number(subtotalBruto || 0) > 0;

  return renderComprobanteHtml({
    preview: !!isPreview,
    tipo: { letra: tipoInfo.letra, cod: tipoInfo.cod, nombre: tipoInfo.nombre, esB: tipoInfo.letra === "B", esNC: false },
    emisor: datosEmisorPdf(),
    comprobante: {
      pv: pad(pv, 5), nro: pad(nro, 8),
      fecha: fechaAR(fechaISO),
      cae: cae || (isPreview ? "VISTA PREVIA" : ""),
      caeVto: caeVtoISO ? fechaAR(caeVtoISO) : (isPreview ? "VISTA PREVIA" : ""),
      qr: qrDataUrl || "",
    },
    receptor: {
      cuit: receptor?.cuit || "",
      nombre: receptor?.nombre || "",
      condicionIVA: receptor?.condicionIVA || "",
      condicionVenta: condicionVenta || "",
      domicilios,
    },
    referencia: (refBanco || refFechaTransf) ? { ref: refBanco, fecha: refFechaTransf } : null,
    notaParte: notaFactura ? String(notaFactura).split("\n").slice(0, 2).join(" · ") : "",
    items: (items || []).map((it) => ({
      descripcion: it.descripcion, cantidad: it.cantidad, codigo: it.codigo || "",
      precioNeto: it.precioNeto, subtotalNeto: it.subtotalNeto,
      precioConIva: it.precioConIva, subtotalConIva: it.subtotalConIva,
    })),
    totales: {
      neto, iva, total,
      descuento: conDescuento ? { bruto: subtotalBruto, pct: descuentoPct, importe: descuentoImporte, totalFinal: totalFinal || total } : null,
    },
    leyendas: leyendasComprobante(cbteTipo, condIdRec),
  });
}

// ============================
// ROUTES
// ============================
app.get("/health", (req, res) => res.json({ ok: true, version: APP_VERSION, cbteTipo: CBTE_TIPO_REAL, iaIntegrada: !!geminiModel, supabase: !!supabase }));

// Diagnóstico: qué condición IVA ve el sistema para un CUIT (?fresco=1 saltea cachés)
app.get("/padron/:cuit", async (req, res) => {
  const cuit = onlyDigits(req.params.cuit);
  if (cuit.length !== 11) return res.status(400).json({ ok: false, message: "CUIT inválido" });
  try {
    const rec = await getReceptorDesdePadron(cuit, { fresco: req.query.fresco === "1" });
    const { tipo, condId } = comprobanteParaReceptor(rec);
    res.json({ ok: true, cuit, ...rec, comprobante: { cbteTipo: tipo, letra: infoTipoCbte(tipo).letra, condicionIvaReceptorId: condId } });
  } catch (e) {
    res.status(500).json({ ok: false, message: e?.message });
  }
});

// 30/12/2026: cliente que solo da el DNI → el CUIL que le corresponde (lib/padron-dni.js). Solo lectura.
PadronDni.montarPadronDni(app, {
  idsPorDocumento: dni => afip.RegisterScopeThirteen.getTaxIDByDocument(dni),
  receptor: cuit => getReceptorDesdePadron(cuit),
  comprobante: rec => ({ letra: infoTipoCbte(comprobanteParaReceptor(rec).tipo).letra }),
});

// ── POST /importar-comprobante-afip ────────────────────────────
// Importa a Supabase una factura que existe en AFIP pero no en la DB local
// (huérfana por fallo de PDF). Body: { nro, punto_venta?, cuit_cliente, total }
// Consulta el CAE real desde AFIP y guarda el registro para que aparezca en historial.
app.post("/importar-comprobante-afip", async (req, res) => {
  try {
    if (!supabase) return res.status(500).json({ ok: false, message: "Sin Supabase" });
    const nro   = Number(req.body.nro);
    const pv    = Number(req.body.punto_venta || 5);
    const cuit  = onlyDigits(String(req.body.cuit_cliente || ""));
    const total = Number(req.body.total || 0);
    if (!nro || !cuit || !total) return res.status(400).json({ ok: false, message: "Faltan nro, cuit_cliente o total" });

    const tipo  = Number(req.body.cbte_tipo || CBTE_TIPO_REAL);

    // Verificar que no existe ya
    const comp = buildComprobanteLabelByTipo(tipo, pv, nro);
    const { data: existe } = await supabase.from("facturas").select("comprobante").eq("comprobante", comp).limit(1);
    if (existe?.length) return res.json({ ok: true, message: "Ya existe en Supabase", comprobante: comp, ya_existia: true });

    // Obtener CAE desde AFIP
    let cae = "", caeVto = "";
    try {
      const info = await afip.ElectronicBilling.getVoucherInfo(nro, pv, tipo);
      cae    = String(info?.CAE || "");
      caeVto = info?.CAEFchVto
        ? `${info.CAEFchVto.slice(0,4)}-${info.CAEFchVto.slice(4,6)}-${info.CAEFchVto.slice(6,8)}`
        : "";
    } catch (e) {
      console.warn("⚠️ [importar] No pude obtener CAE de AFIP:", e?.message);
    }

    // Obtener nombre del receptor
    const rec = await getReceptorDesdePadron(cuit);

    const fecha = String(req.body.fecha || todayISO());
    const registro = {
      timestamp: new Date().toISOString(),
      fecha,
      anio: Number(fecha.split("-")[0]),
      mes:  Number(fecha.split("-")[1]),
      comprobante: comp,
      cbte_tipo: tipo,
      nro_factura: nro,
      punto_venta: pv,
      cae,
      cuit_cliente: cuit,
      nombre_cliente: rec.nombre || `CUIT ${cuit}`,
      domicilio: rec.domicilioAfip || "",
      condicion_venta: String(req.body.condicion_venta || "Transferencia Bancaria"),
      total,
      pdf_url: "",
      email_to: "",
      email_status: "pending",
      email_error: "importado manualmente — sin PDF",
      items: JSON.stringify([{ descripcion: "Importado desde AFIP", cantidad: 1, precio_con_iva: total, subtotal_con_iva: total }])
    };

    const { error: dbErr } = await supabase.from("facturas").upsert([registro], { onConflict: "comprobante" });
    if (dbErr) throw dbErr;

    console.log(`✅ [importar] ${comp} importado | CUIT ${cuit} | $${total} | CAE ${cae}`);
    return res.json({ ok: true, comprobante: comp, cae, nombre: rec.nombre });
  } catch (err) {
    console.error("❌ [/importar-comprobante-afip]", err?.message);
    return res.status(500).json({ ok: false, message: err?.message });
  }
});

// ── GET /ver-factura/:comprobante ───────────────────────────────
// Devuelve el HTML imprimible de una factura (Ctrl+P → Guardar como PDF)
// Útil cuando el límite de PDFs del SDK está agotado.
app.get("/ver-factura/:comprobante", async (req, res) => {
  try {
    if (!supabase) return res.status(500).send("Sin Supabase");
    const comp = req.params.comprobante.trim();
    const { data: rows } = await supabase.from("facturas").select("*")
      .eq("comprobante", comp).limit(1);
    if (!rows?.length) return res.status(404).send(`<h2>Factura ${comp} no encontrada</h2>`);

    const f = rows[0];
    const pv  = Number(f.punto_venta);
    const nro = Number(f.nro_factura);
    const impTotal = round2(Number(f.total || 0));
    const impNeto  = round2(impTotal / 1.21);
    const impIVA   = round2(impTotal - impNeto);
    const fecha    = String(f.fecha || todayISO());

    let rawItems = [];
    try { rawItems = JSON.parse(f.items || "[]"); } catch {}
    const itemsCalc = rawItems.map(it => {
      const sub = round2(Number(it.subtotal_con_iva || it.subtotalConIva || 0));
      const subNeto = round2(sub / 1.21);
      return {
        descripcion: it.descripcion, cantidad: Number(it.cantidad || 1),
        precioConIva: Number(it.precio_con_iva || it.precioConIva || 0),
        subtotalConIva: sub, subtotalNeto: subNeto,
        precioNeto: Number(it.cantidad || 1) > 0 ? round2(subNeto / Number(it.cantidad || 1)) : subNeto
      };
    });

    const tipoRow = Number(f.cbte_tipo || inferCbteTipoFromComprobante(f.comprobante));
    const qrPayload = {
      ver: 1, fecha, cuit: CUIT_DISTRIBUIDORA, ptoVta: pv,
      tipoCmp: tipoRow, nroCmp: nro, importe: impTotal,
      moneda: "PES", ctz: 1, tipoDocRec: 80, nroDocRec: Number(f.cuit_cliente),
      tipoCodAut: "E", codAut: Number(f.cae || 0)
    };
    const qrDataUrl = await QRCode.toDataURL(
      `https://www.arca.gob.ar/fe/qr/?p=${Buffer.from(JSON.stringify(qrPayload)).toString("base64")}`,
      { margin: 2, width: 360 }
    );

    const rec = await getReceptorDesdePadron(f.cuit_cliente);
    if (!rec.nombre || rec.nombre.startsWith("CUIT ")) rec.nombre = f.nombre_cliente || rec.nombre;

    const html = buildFacturaHtml({
      receptor: { cuit: f.cuit_cliente, nombre: rec.nombre, condicionIVA: rec.condicionIVA, domicilioAfip: rec.domicilioAfip || f.domicilio || "", domicilioRemito: "" },
      fechaISO: fecha, pv, nro, items: itemsCalc,
      neto: impNeto, iva: impIVA, total: impTotal,
      cae: f.cae || "", caeVtoISO: "",
      condicionVenta: f.condicion_venta || "Transferencia Bancaria",
      qrDataUrl, isPreview: false, cbteTipo: tipoRow,
      refBanco: String(f.referencia_bancaria || ""),
      refFechaTransf: f.fecha_transferencia_banco ? String(f.fecha_transferencia_banco).split("-").reverse().join("/") : ""
    });

    // Agregar estilo de impresión automática
    const htmlConPrint = html.replace("</head>",
      `<style>@media print { @page { margin: 0.5cm; } }</style>
       <script>window.onload = function(){ if(window.location.search.includes('print=1')) window.print(); }</script>
       </head>`
    );
    res.setHeader("Content-Type", "text/html; charset=utf-8");
    res.send(htmlConPrint);
  } catch (err) {
    console.error("❌ [/ver-factura]", err?.message);
    res.status(500).send(`<h2>Error: ${err?.message}</h2>`);
  }
});

app.get("/tipos", async (req, res) => {
  try { res.json({ pv: await getPtoVentaSeguro(), tipos: [{ id: CBTE_TIPO_REAL, name: "Factura A (WS)", habilitado: true }, { id: CBTE_TIPO_B, name: "Factura B (WS)", habilitado: true }] }); }
  catch (e) { res.status(500).json({ message: e.message }); }
});

app.post("/leer-remito", upload.array("remito", 10), async (req, res) => {
  const started = Date.now();
  try {
    const files = req.files || (req.file ? [req.file] : []);
    if (!files.length) return res.status(400).json({ message: "No llegó archivo PDF" });
    const parsed = await parseMultiplesRemitos(files);
    files.forEach(f => cleanupTempFile(f.path));
    res.json({ cuit: parsed.cuit, domicilioRemito: parsed.domicilioRemito, items: parsed.items, total: parsed.totalFinal, subtotalBruto: parsed.subtotalBruto, descuentoPct: parsed.descuentoPct, descuentoImporte: parsed.descuentoImporte, ms: Date.now() - started, version: APP_VERSION });
  } catch (err) {
    (req.files || []).forEach(f => cleanupTempFile(f.path));
    res.status(500).json({ message: "Error", detail: String(err?.message || err) });
  }
});

// Foto de remito (cámara del celular): devuelve los datos leídos para REVISIÓN.
// No emite nada; el frontend carga lo revisado en el circuito normal de /facturar.
app.post("/leer-remito-foto", upload.array("foto", 6), async (req, res) => {
  const files = req.files || [];
  try {
    if (!geminiModel) return res.status(503).json({ ok: false, message: "La IA no está configurada en el servidor" });
    if (!files.length) return res.status(400).json({ ok: false, message: "No llegó ninguna foto" });
    const invalida = files.find(f => !MIMES_FOTO_OK.has(String(f.mimetype).toLowerCase()));
    if (invalida) return res.status(400).json({ ok: false, message: `Formato no admitido: ${invalida.mimetype}. Usá JPG, PNG o HEIC.` });
    const archivos = files.map(f => ({ buffer: fs.readFileSync(f.path), mimetype: String(f.mimetype).toLowerCase() }));
    const out = await leerRemitoFoto({ archivos, geminiModel, cuitEmisor: CUIT_DISTRIBUIDORA });
    res.json({ ok: true, ...out, version: APP_VERSION });
  } catch (err) {
    errlog("❌ [/leer-remito-foto]", err?.message || err);
    res.status(500).json({ ok: false, message: err?.message || "No se pudo leer el remito" });
  } finally {
    files.forEach(f => cleanupTempFile(f.path));
  }
});

/* 17/12/2026 — Factura manual «confeccionada»: con el monto, el servidor arma los renglones con artículos reales (los mismos
   catálogos que el extracto). modo: "mezcla" (Make + Queruclor + Romyl/Samantha/Todoesponja), "make" o "queruclor".
   No emite nada: la app muestra los renglones y los manda tal cual al emitir, así la vista previa y la factura coinciden. */
app.post("/items-sugeridos", (req, res) => {
  try {
    const monto = round2(Number(req.body && req.body.monto));
    if (!(monto > 0) || monto > 1e9) return res.status(400).json({ ok: false, message: "Monto inválido" });
    const modo = ["mezcla", "make", "queruclor"].includes(req.body.modo) ? req.body.modo : "mezcla";
    const items = buildItemsParaMonto(monto, modo === "make" ? "habitual" : modo);
    const suma = round2(items.reduce((s, it) => s + Number(it.subtotalConIva || 0), 0));
    if (!items.length || Math.abs(suma - monto) > 0.005) throw new Error(`el armado no cierra (${suma} vs ${monto})`);
    res.json({ ok: true, modo, monto, items });
  } catch (e) { res.status(500).json({ ok: false, message: e?.message || String(e) }); }
});

app.post("/debug/preview", async (req, res) => {
  try {
    const pv = await getPtoVentaSeguro();
    const previewParteReq = (req.body.previewParte ?? 1);
    const cuitCliente = onlyDigits(req.body.cuitCliente);
    const domicilioRemitoIn = String(req.body.domicilioRemito || "").trim();
    const condicionVenta = String(req.body.condicionVenta || EMISOR.condicionVentaDefault);
    const subtotalBrutoIn = Number(req.body.subtotalBruto || 0);
    const descuentoPctIn = Number(req.body.descuentoPct || 0);
    const descuentoImporteIn = Number(req.body.descuentoImporte || 0);
    const totalFinalIn = Number(req.body.total || req.body.totalFinal || 0);
    const itemsIn = Array.isArray(req.body.items) ? req.body.items : [];

    let allItems = itemsIn.map((x) => {
      const cantidad = Number(x.cantidad || 0), descripcion = String(x.descripcion || "").trim();
      const precioConIva = Number(x.precioConIva || 0), subtotalConIva = Number(x.subtotalConIva || 0);
      if (!cantidad || !descripcion) return null;
      const sub = subtotalConIva > 0 ? round2(subtotalConIva) : round2(cantidad * precioConIva);
      const unit = precioConIva > 0 ? round2(precioConIva) : (cantidad > 0 ? round2(sub / cantidad) : 0);
      if (!sub || !unit) return null;
      return { cantidad, descripcion, codigo: String(x.codigo || "").trim(), precioConIva: unit, subtotalConIva: sub };
    }).filter(Boolean);

    if (!allItems.length && (!cuitCliente || cuitCliente.length < 11)) return res.status(204).end();

    const subtotalPre = sumItemsBruto(allItems);
    let factor = 1;
    if (totalFinalIn > 0 && subtotalPre > 0) factor = totalFinalIn / subtotalPre;
    else if (descuentoPctIn > 0) factor = 1 - (descuentoPctIn / 100);
    else if (descuentoImporteIn > 0 && subtotalPre > 0) factor = (subtotalPre - descuentoImporteIn) / subtotalPre;
    if (factor > 0 && factor < 1 && totalFinalIn > 0) allItems = applyFactorAndReconcile(allItems, factor, totalFinalIn);

    const chunks = [];
    for (let i = 0; i < allItems.length; i += ITEMS_POR_FACTURA) chunks.push(allItems.slice(i, i + ITEMS_POR_FACTURA));
    const partes = chunks.map(ch => round2(ch.reduce((a, it) => a + Number(it.subtotalConIva || 0), 0)));
    const totalRemitoGlobal = totalFinalIn > 0 ? round2(totalFinalIn) : round2(partes.reduce((a, x) => a + x, 0));

    // ── MODO ALL: todas las partes en iframes ──
    if (String(previewParteReq).toUpperCase() === "ALL") {
      const frames = [];
      for (let p = 1; p <= chunks.length; p++) {
        frames.push(`
          <div style="background:#0f172a;color:#fff;padding:10px 12px;font-family:Arial;font-weight:900;border-radius:12px;margin:12px 0 8px 0;">
            Parte ${p} de ${chunks.length} — Total remito: $ ${safeText(formatMoneyAR(totalRemitoGlobal))}
          </div>
          <iframe srcdoc="__SRC_${p}__" style="width:100%;height:900px;border:1px solid #e2e8f0;border-radius:12px;background:#fff;"></iframe>
        `);
      }

      const htmlsPorParte = [];
      for (let p = 1; p <= chunks.length; p++) {
        const itemsParte = chunks[p - 1] || [];
        const totalParte = round2(itemsParte.reduce((a, it) => a + Number(it.subtotalConIva || 0), 0));
        const factorUsado = (factor > 0 && factor < 1) ? factor : 1;
        let subBrutoParte = 0, descParte = 0, pctParte = 0;
        if (factorUsado < 1 && totalParte > 0) {
          subBrutoParte = round2(totalParte / factorUsado);
          descParte = round2(subBrutoParte - totalParte);
          pctParte = descuentoPctIn > 0 ? round2(descuentoPctIn) : 0;
        }
        let impTotal = 0, impNeto = 0, impIVA = 0;
        const itemsCalc = itemsParte.map((it) => {
          const subConIva = Number(it.subtotalConIva || 0);
          const subNeto = round2(subConIva / 1.21), subIva = round2(subConIva - subNeto);
          impTotal += subConIva; impNeto += subNeto; impIVA += subIva;
          return { ...it, subtotalNeto: subNeto, precioNeto: it.cantidad > 0 ? round2(subNeto / it.cantidad) : 0 };
        });
        impTotal = round2(impTotal); impNeto = round2(impNeto); impIVA = round2(impIVA);
        let rec = { nombre: "Completá el CUIT para ver al cliente...", domicilioAfip: "", condicionIVA: "-" };
        if (cuitCliente.length === 11) rec = await getReceptorDesdePadron(cuitCliente);
        let nota = "";
        if (chunks.length > 1) {
          nota = `FACTURA PARTE ${p} DE ${chunks.length}\nTotal remito: $ ${formatMoneyAR(totalRemitoGlobal)}\n`;
          partes.forEach((t, idx) => (nota += `Parte ${idx + 1}: $ ${formatMoneyAR(t)}\n`));
          nota = nota.trim();
        }
        const htmlParte = buildFacturaHtml({
          receptor: { cuit: cuitCliente || "00000000000", nombre: rec.nombre, condicionIVA: rec.condicionIVA, domicilioAfip: rec.domicilioAfip, domicilioRemito: domicilioRemitoIn },
          fechaISO: todayISO(), pv, nro: 0, items: itemsCalc, neto: impNeto, iva: impIVA, total: impTotal,
          cae: null, caeVtoISO: null, condicionVenta, qrDataUrl: null, isPreview: true, cbteTipo: comprobanteParaReceptor(rec).tipo, notaFactura: nota,
          subtotalBruto: subBrutoParte, descuentoPct: pctParte, descuentoImporte: descParte, totalFinal: totalParte
        });
        htmlsPorParte.push(htmlParte.replace(/&/g, "&amp;").replace(/"/g, "&quot;"));
      }

      let container = `<!doctype html><html><head><meta charset="utf-8"><title>Vista previa (Todas)</title></head>
      <body style="margin:0;padding:14px;background:#f8fafc;">
      ${frames.join("\n")}
      </body></html>`;
      for (let p = 1; p <= chunks.length; p++) {
        container = container.replace(`__SRC_${p}__`, htmlsPorParte[p - 1]);
      }
      return res.send(container);
    }

    // ── MODO PARTE ÚNICA ──
    const idxParte = Math.max(0, Number(previewParteReq || 1) - 1);
    const itemsParte = chunks[idxParte] || [];
    const totalParte = round2(itemsParte.reduce((a, it) => a + Number(it.subtotalConIva || 0), 0));
    const factorUsado = (factor > 0 && factor < 1) ? factor : 1;
    let subBrutoParte = 0, descParte = 0, pctParte = 0;
    if (factorUsado < 1 && totalParte > 0) {
      subBrutoParte = round2(totalParte / factorUsado);
      descParte = round2(subBrutoParte - totalParte);
      pctParte = descuentoPctIn > 0 ? round2(descuentoPctIn) : 0;
    }

    let impTotal = 0, impNeto = 0, impIVA = 0;
    const itemsCalc = itemsParte.map((it) => {
      const subConIva = Number(it.subtotalConIva || 0);
      const subNeto = round2(subConIva / 1.21), subIva = round2(subConIva - subNeto);
      impTotal += subConIva; impNeto += subNeto; impIVA += subIva;
      return { ...it, subtotalNeto: subNeto, precioNeto: it.cantidad > 0 ? round2(subNeto / it.cantidad) : 0 };
    });
    impTotal = round2(impTotal); impNeto = round2(impNeto); impIVA = round2(impIVA);

    let rec = { nombre: "Completá el CUIT para ver al cliente...", domicilioAfip: "", condicionIVA: "-" };
    if (cuitCliente.length === 11) rec = await getReceptorDesdePadron(cuitCliente);

    let nota = "";
    if (chunks.length > 1) {
      nota = `FACTURA PARTE ${idxParte + 1} DE ${chunks.length}\nTotal remito: $ ${formatMoneyAR(totalRemitoGlobal)}\n`;
      partes.forEach((t, i) => (nota += `Parte ${i + 1}: $ ${formatMoneyAR(t)}\n`));
      nota = nota.trim();
    }

    res.send(buildFacturaHtml({
      receptor: { cuit: cuitCliente || "00000000000", nombre: rec.nombre, condicionIVA: rec.condicionIVA, domicilioAfip: rec.domicilioAfip, domicilioRemito: domicilioRemitoIn },
      fechaISO: todayISO(), pv, nro: 0, items: itemsCalc, neto: impNeto, iva: impIVA, total: impTotal,
      cae: null, caeVtoISO: null, condicionVenta, qrDataUrl: null, isPreview: true, cbteTipo: comprobanteParaReceptor(rec).tipo, notaFactura: nota,
      subtotalBruto: subBrutoParte, descuentoPct: pctParte, descuentoImporte: descParte, totalFinal: totalParte
    }));
  } catch (err) { res.status(500).send("Error generando vista previa: " + err.message); }
});

async function enviarEmailFactura({ mailParts, mailAttachments, rec, cuitCliente, domicilioRemitoIn, condicionVenta, subtotalBrutoIn, descuentoPctIn, descuentoImporteIn, totalFinalIn, emailAEnviar, copiaOculta = "" }) {
  console.log("📨 [Email] Inicio envío vía Resend/Gmail...");

  try {
    const domRemitoMail = String(domicilioRemitoIn || "").trim();
    const domAfipMail = String(rec.domicilioAfip || "").trim();
    const normAddr = s => String(s || "").toLowerCase().replace(/\s+/g, " ").replace(/[.,;]+/g, "").trim();

    const showBothDom = domRemitoMail && domAfipMail && normAddr(domRemitoMail) !== normAddr(domAfipMail);
    
    // FORMATO DOMICILIO
    let domicilioHtml = "";
    if (showBothDom) {
      domicilioHtml = `
        <div style="margin-bottom: 5px;"><strong>Domicilio de Entrega/Remito:</strong> ${safeText(domRemitoMail)}</div>
        <div><strong>Domicilio Fiscal (ARCA):</strong> ${safeText(domAfipMail)}</div>`;
    } else {
      domicilioHtml = `<div><strong>Domicilio:</strong> ${safeText(domRemitoMail || domAfipMail || "Domicilio no informado")}</div>`;
    }

    const showDescGlobal = descuentoImporteIn > 0 && subtotalBrutoIn > 0 && totalFinalIn > 0;
    
    // FILAS DE LA TABLA DE COMPROBANTES
    const partsRows = mailParts.map(p => `
      <tr style="border-bottom: 1px solid #e2e8f0;">
        <td style="padding: 12px; color: #475569;">Parte ${p.parte}/${p.totalPartes}</td>
        <td style="padding: 12px; font-weight: bold; color: #0f172a;">${p.comprobante}</td>
        <td style="padding: 12px; color: #475569;">${safeText(p.cae)}</td>
        <td style="padding: 12px; text-align: right; font-weight: 900; color: #0f172a;">$ ${formatMoneyAR(p.total)}</td>
      </tr>
    `).join("");
    
    const totalMail = round2(mailParts.reduce((a, x) => a + x.total, 0));

    const subject = mailParts.length > 1
      ? `Facturas emitidas (${mailParts.length} partes) - ${EMISOR.nombreVisible}`
      : `Factura ${mailParts[0].comprobante} - ${EMISOR.nombreVisible}`;

    // NUEVO DISEÑO HTML PROFESIONAL Y LIMPIO (Igual a la NC)
    const mailHtml = `
      <div style="font-family: 'Segoe UI', Helvetica, Arial, sans-serif; color: #1a1a1a; max-width: 600px; margin: 20px auto; border: 1px solid #e2e8f0; border-radius: 12px; overflow: hidden; box-shadow: 0 4px 6px -1px rgba(0, 0, 0, 0.1);">
        
        <div style="background-color: #0f172a; padding: 30px; text-align: center;">
          <h1 style="color: #ffffff; margin: 0; font-size: 24px; letter-spacing: 1px; font-weight: 900;">${safeText(EMISOR.nombreVisible)}</h1>
          <p style="color: #94a3b8; margin: 5px 0 0 0; font-size: 12px; text-transform: uppercase; letter-spacing: 0.5px;">Comprobante Electrónico</p>
        </div>
        
        <div style="padding: 30px;">
          <p style="font-size: 15px; line-height: 1.6; color: #334155; margin-top: 0;">Estimado/a <strong>${safeText(rec.nombre)}</strong>,</p>
          <p style="font-size: 15px; line-height: 1.6; color: #334155;">
            Adjuntamos a este correo el/los comprobante(s) oficial(es) correspondiente(s) a su última operación.
          </p>
          
          <div style="background-color: #f8fafc; border: 1px solid #e2e8f0; border-radius: 8px; padding: 20px; margin: 25px 0; border-left: 4px solid #3b82f6;">
            <h3 style="margin: 0 0 10px 0; font-size: 14px; color: #0f172a; text-transform: uppercase;">Datos de Facturación</h3>
            <div style="font-size: 13px; color: #475569; line-height: 1.8;">
              <div><strong>CUIT:</strong> ${safeText(cuitCliente)}</div>
              ${domicilioHtml}
              <div style="margin-top: 5px;"><strong>Condición de Venta:</strong> ${safeText(condicionVenta)}</div>
              
              ${showDescGlobal ? `
                <div style="margin-top: 15px; padding-top: 10px; border-top: 1px dashed #cbd5e1;">
                  <div><strong>Subtotal Bruto:</strong> $ ${formatMoneyAR(subtotalBrutoIn)}</div>
                  <div><strong>Descuento (${formatMoneyAR(descuentoPctIn)}%):</strong> -$ ${formatMoneyAR(descuentoImporteIn)}</div>
                  <div style="font-size: 15px; color: #0f172a; font-weight: bold; margin-top: 5px;">
                    <strong>Total a pagar:</strong> $ ${formatMoneyAR(totalFinalIn)}
                  </div>
                </div>
              ` : ""}
            </div>
          </div>
          
          <div style="margin-top: 25px; border: 1px solid #e2e8f0; border-radius: 8px; overflow: hidden;">
            <div style="background-color: #1e293b; color: #ffffff; padding: 12px 15px; font-size: 13px; font-weight: bold; text-transform: uppercase; letter-spacing: 0.5px;">
              Detalle de Comprobantes
            </div>
            <table style="width: 100%; border-collapse: collapse; font-size: 13px;">
              <thead>
                <tr style="background-color: #f1f5f9; text-transform: uppercase; font-size: 11px; color: #64748b;">
                  <th style="padding: 10px 12px; text-align: left;">Parte</th>
                  <th style="padding: 10px 12px; text-align: left;">Comprobante</th>
                  <th style="padding: 10px 12px; text-align: left;">CAE</th>
                  <th style="padding: 10px 12px; text-align: right;">Total</th>
                </tr>
              </thead>
              <tbody>
                ${partsRows}
              </tbody>
              <tfoot>
                <tr style="background-color: #f8fafc;">
                  <td colspan="3" style="padding: 15px 12px; text-align: right; font-weight: 900; color: #334155; text-transform: uppercase; font-size: 12px;">Total Facturado</td>
                  <td style="padding: 15px 12px; text-align: right; font-weight: 900; color: #3b82f6; font-size: 16px;">$ ${formatMoneyAR(totalMail)}</td>
                </tr>
              </tfoot>
            </table>
          </div>
          
${bloqueLinkYPagoMail(mailParts.map(p => ({ comprobante: p.comprobante, link: linkPublicoFactura(p.pdfUrl) })), formatMoneyAR(totalMail))}
          <p style="font-size: 14px; color: #64748b; line-height: 1.6; background: #f1f5f9; padding: 12px; border-radius: 6px; text-align: center; margin-top: 25px;">
            📎 <strong>Importante:</strong> Adjunto a este correo encontrará el/los archivo(s) PDF oficial(es) autorizado(s) por ARCA/AFIP.
          </p>
          
          <p style="font-size: 15px; line-height: 1.6; color: #334155; margin-top: 30px;">
            Atentamente,<br>
            <strong>Administración Mercado Limpio</strong>
          </p>
        </div>
        
        <div style="background-color: #f1f5f9; padding: 20px; text-align: center; font-size: 11px; color: #64748b; border-top: 1px solid #e2e8f0;">
          <p style="margin: 0;">Este es un envío automático desde el sistema de facturación.</p>
          <p style="margin: 5px 0 0 0;">Buenos Aires, Argentina</p>
        </div>
      </div>`;

    // --- LÓGICA DE ENVÍO ---
    if (!resendClient) throw new Error("Resend no configurado — revisar RESEND_API_KEY en variables de entorno");
    console.log("🚀 Enviando por Resend API...");
    const { data: resendData, error: resendError } = await resendClient.emails.send({
      from: FROM_CLIENTE,
      to: EmailCliente.listaDestinos(emailAEnviar),
      ...(copiaOculta ? { bcc: copiaOculta } : {}),
      reply_to: REPLY_CLIENTE,
      subject: subject,
      html: mailHtml,
      attachments: mailAttachments.map(at => ({
        filename: at.filename,
        content: Buffer.isBuffer(at.content) ? at.content.toString("base64") : at.content
      }))
    });

    if (resendError) throw new Error(`Resend error: ${resendError.message || JSON.stringify(resendError)}`);
    console.log(`✅ [Email] Enviado a ${emailAEnviar} | id=${resendData?.id}`);

    for (const p of mailParts) {
      await actualizarEstadoEmail(p.comprobante, "sent", "", emailAEnviar);
    }
    return { sent: true, error: "" };

  } catch (err) {
    console.error("❌ [Email] Error crítico:", err.message);
    for (const p of mailParts) {
      await actualizarEstadoEmail(p.comprobante, "failed", err.message, emailAEnviar);
    }
    return { sent: false, error: err.message };
  }
}

// ================================================================
// ✅ RUTA /facturar — EMAIL SINCRÓNICO antes de responder
// La factura se autoriza en AFIP, se envía el email, y LUEGO
// se responde al frontend. Esto evita que Render mate el proceso.
// ================================================================
/* ── Núcleo de la emisión manual / por remito (19/11/2026) ──────────────────────────────────────
   Antes vivía dentro del manejador de POST /facturar. Se separó para que la Caja de Queruclor pueda facturar remitos por un
   trabajo en segundo plano (lib/facturar-remito.js) reutilizando EXACTAMENTE la misma emisión: padrón → tipo A/B → CAE con
   reintento 10016 → PDF → guardado → email. Devuelve { status, json } y POST /facturar lo responde tal cual.
   extra.onPaso(nombre) informa el avance; extra.remitoRef / extra.origen viajan al registro de la factura.
   Con remitoRef además: anti-duplicado ANTES del CAE y registro de intención en afip_vouchers_pendientes (como el extracto). */
async function facturarCore(body, extra = {}) {
  const req = { body: body || {} };
  const paso = typeof extra.onPaso === "function" ? extra.onPaso : () => {};
  const remitoRef = extra.remitoRef ? String(extra.remitoRef) : "";
  /* 24/11/2026: con remito, cada intento se anota en la marca del remito ANTES de pedir el CAE (lib/facturar-remito.js).
     Si no se puede anotar, no se pide: sin esa constancia, un corte dejaría sin saber si ARCA autorizó. */
  const intentoRemito = typeof extra.onIntento === "function" ? extra.onIntento : async () => {};
  let _pendienteId = null;
  try {
    paso("preparando");
    const pv = await getPtoVentaSeguro();
    const cuitCliente = onlyDigits(req.body.cuitCliente);
    if (!cuitCliente || cuitCliente.length !== 11) {
      return { status: 400, json: { message: "CUIT inválido" } };
    }

    const domicilioRemitoIn = String(req.body.domicilioRemito || "").trim();
    const condicionVenta = String(req.body.condicionVenta || EMISOR.condicionVentaDefault);
    /* 18/12/2026: sin email escrito se busca el de la ficha única por CUIT (antes iba directo a la casilla propia).
       Escrito a mano: se usa ese y, si el cliente no tenía, queda guardado en la ficha para la próxima. */
    const emailTipeado = String(req.body.emailCliente || "").trim();
    const dest = EmailCliente.destinoFactura({ tipeado: emailTipeado, base: emailTipeado ? [] : await EmailCliente.emailsPorCuit(supabase, cuitCliente), defecto: DEFAULT_EMAIL });
    const emailAEnviar = dest.emailAEnviar;
    const copiaOculta = dest.fuente === "ficha" && EmailCliente.copiaOcultaActiva() ? DEFAULT_EMAIL : "";
    if (dest.fuente === "tipeado") {
      EmailCliente.completarEmailPorCuit(supabase, cuitCliente, emailTipeado, extra.origen ? String(extra.origen).toUpperCase() : "FACTURACION", [DEFAULT_EMAIL])
        .then(r => { if (r && r.ok && !r.sin_cambios) console.log(`📧 [Email cliente] ${cuitCliente}: email guardado en la ficha`); })
        .catch(() => {});
    }
    const subtotalBrutoIn = Number(req.body.subtotalBruto || 0);
    const descuentoPctIn = Number(req.body.descuentoPct || 0);
    const descuentoImporteIn = Number(req.body.descuentoImporte || 0);
    const totalFinalIn = Number(req.body.total || req.body.totalFinal || 0);
    const itemsIn = Array.isArray(req.body.items) ? req.body.items : [];

    let allItems = itemsIn.map((x) => {
      const cantidad = Number(x.cantidad || 0);
      const descripcion = String(x.descripcion || "").trim();
      const precioConIva = Number(x.precioConIva || 0);
      const subtotalConIva = Number(x.subtotalConIva || 0);

      if (!cantidad || !descripcion) return null;

      const sub = subtotalConIva > 0 ? round2(subtotalConIva) : round2(cantidad * precioConIva);
      const unit = precioConIva > 0 ? round2(precioConIva) : (cantidad > 0 ? round2(sub / cantidad) : 0);

      if (!sub || !unit) return null;

      return {
        cantidad,
        descripcion,
        codigo: String(x.codigo || "").trim(),   // 19/11/2026: código de barras (opcional; lo manda la Caja)
        precioConIva: unit,
        subtotalConIva: sub
      };
    }).filter(Boolean);

    if (!allItems.length) {
      return { status: 400, json: { message: "Ítems inválidos" } };
    }

    const rec = await getReceptorDesdePadron(cuitCliente);
    paso("padron");
    const { tipo: tipoFactura, condId: condIvaReceptorId } = comprobanteParaReceptor(rec);

    const subtotalCalc = sumItemsBruto(allItems);
    /* Remito: si ya está facturado se devuelve esa factura (nunca una segunda). Si la consulta falla, se frena (mejor que duplicar).
       24/11/2026: ya no se frena por «mismo cliente e importe» (bloqueaba un remito NUEVO idéntico a otro): la emisión
       interrumpida de ESTE remito la resuelve su marca, que guarda el comprobante pedido a ARCA. */
    if (remitoRef) {
      const dup = await facturaRemitoExistente(remitoRef);
      if (dup.facturas.length) {
        return { status: 200, json: { ok: true, yaFacturado: true, remito: remitoRef, facturas: dup.facturas, receptor: { cuit: cuitCliente, nombre: rec.nombre },
          mensaje: "Este remito ya estaba facturado: " + dup.facturas.map(f => f.comprobante).join(", ") + ". No se emitió otra." } };
      }
      if (dup.pendiente) {
        return { status: 409, json: { message: "ARCA ya autorizó una factura de este cliente por el mismo importe (CAE " + dup.pendiente.cae + ") que no terminó de guardarse. Revisala en el historial de Facturación antes de volver a emitir.", pendiente: dup.pendiente } };
      }
    }
    let factor = 1;
    if (totalFinalIn > 0 && subtotalCalc > 0) factor = totalFinalIn / subtotalCalc;
    else if (descuentoPctIn > 0) factor = 1 - (descuentoPctIn / 100);
    else if (descuentoImporteIn > 0 && subtotalCalc > 0) factor = (subtotalCalc - descuentoImporteIn) / subtotalCalc;

    if (factor > 0 && factor < 1 && totalFinalIn > 0) {
      allItems = applyFactorAndReconcile(allItems, factor, totalFinalIn);
    }

    const chunks = [];
    for (let i = 0; i < allItems.length; i += ITEMS_POR_FACTURA) {
      chunks.push(allItems.slice(i, i + ITEMS_POR_FACTURA));
    }

    const partes = chunks.map(ch => round2(ch.reduce((a, it) => a + Number(it.subtotalConIva || 0), 0)));
    const totalRemitoGlobal = totalFinalIn > 0
      ? round2(totalFinalIn)
      : round2(partes.reduce((a, x) => a + x, 0));

    const resultados = [];
    const fecha = req.body.fechaNC || todayISO();
    const cbteFch = yyyymmdd(fecha);
    const factorUsado = (factor > 0 && factor < 1) ? factor : 1;
    let acumuladoSubBruto = 0;
    const mailParts = [];
    const mailAttachments = [];

    for (let i = 0; i < chunks.length; i++) {
      const chunkItems = chunks[i];

      let notaFactura = "";
      if (chunks.length > 1) {
        notaFactura = `FACTURA PARTE ${i + 1} DE ${chunks.length}\n`;
        notaFactura += `Total remito: $ ${formatMoneyAR(totalRemitoGlobal)}\n`;
        partes.forEach((t, idx) => {
          notaFactura += `Parte ${idx + 1}: $ ${formatMoneyAR(t)}\n`;
        });
        notaFactura = notaFactura.trim();
      }

      let impTotal = 0;
      let impNeto = 0;
      let impIVA = 0;

      const itemsCalc = chunkItems.map((it) => {
        const subConIva = Number(it.subtotalConIva || 0);
        const subNeto = round2(subConIva / 1.21);
        const subIva = round2(subConIva - subNeto);
        impTotal += subConIva;
        impNeto += subNeto;
        impIVA += subIva;

        return {
          ...it,
          subtotalNeto: subNeto,
          precioNeto: it.cantidad > 0 ? round2(subNeto / it.cantidad) : 0
        };
      });

      impTotal = round2(impTotal);
      impNeto = round2(impNeto);
      impIVA = round2(impIVA);

      let subBrutoParte = 0;
      let descParte = 0;
      let pctParte = 0;

      if (factorUsado < 1 && impTotal > 0) {
        pctParte = descuentoPctIn > 0 ? round2(descuentoPctIn) : 0;

        if (i < chunks.length - 1) {
          subBrutoParte = round2(impTotal / factorUsado);
        } else if (subtotalBrutoIn > 0) {
          subBrutoParte = round2(subtotalBrutoIn - acumuladoSubBruto);
          if (subBrutoParte < 0) subBrutoParte = round2(impTotal / factorUsado);
        } else {
          subBrutoParte = round2(impTotal / factorUsado);
        }

        descParte = round2(subBrutoParte - impTotal);
        acumuladoSubBruto = round2(acumuladoSubBruto + subBrutoParte);
      }

      // ── Obtener número y emitir con retry ante error 10016 / 400 ──
      paso("cae");
      /* Remito: intención registrada ANTES del CAE (si ARCA autoriza y después falla el guardado, queda en 'afip_ok'). */
      _pendienteId = null;
      if (remitoRef && supabase) {
        try {
          const { data: ins } = await supabase.from("afip_vouchers_pendientes")
            .insert({ cuit_cliente: cuitCliente, mes: Number(String(fecha).split("-")[1]), anio: Number(String(fecha).split("-")[0]), total: impTotal, estado: "iniciado", cbte_tipo: tipoFactura })
            .select("id").single();
          if (ins) _pendienteId = ins.id;
        } catch (insErr) { console.warn("⚠️ [Remito] intención:", insErr?.message); }
      }
      let nro, result;
      for (let intento = 0; intento <= 2; intento++) {
        nro = (await afip.ElectronicBilling.getLastVoucher(pv, tipoFactura)) + 1;
        if (remitoRef) await intentoRemito({ nro, pv, tipo: tipoFactura, parte: i + 1, pendienteId: _pendienteId, en: new Date().toISOString() });
        const voucherData = {
          CantReg: 1, PtoVta: pv, CbteTipo: tipoFactura, Concepto: 1,
          DocTipo: 80, DocNro: Number(cuitCliente),
          CbteDesde: nro, CbteHasta: nro, CbteFch: cbteFch,
          ImpTotal: impTotal, ImpTotConc: 0, ImpNeto: impNeto,
          ImpOpEx: 0, ImpIVA: impIVA, ImpTrib: 0,
          MonId: "PES", MonCotiz: 1,
          Iva: [{ Id: 5, BaseImp: impNeto, Importe: impIVA }],
          CondicionIVAReceptorId: condIvaReceptorId  // RG 5.616
        };
        try {
          result = await afip.ElectronicBilling.createVoucher(voucherData);
          if (_pendienteId && supabase) {
            try { await supabase.from("afip_vouchers_pendientes").update({ estado: "afip_ok", cae: String(result.CAE), nro_comprobante: nro, punto_venta: pv, updated_at: new Date().toISOString() }).eq("id", _pendienteId); }
            catch (uErr) { console.warn("⚠️ [Remito] marca afip_ok:", uErr?.message); }
          }
          /* Con el CAE en la mano nada puede cortar la emisión: si la marca no se actualiza, igual se guarda la factura. */
          if (remitoRef) { try { await intentoRemito({ autorizado: true, cae: String(result.CAE), nro, pv, tipo: tipoFactura }); } catch (mErr) { console.warn("⚠️ [Remito] marca autorizado:", mErr?.message); } }
          break; // éxito
        } catch (afipErr) {
          const msg = String(afipErr?.message || "");
          // Log del detalle para diagnóstico
          const detail = afipErr?.response?.data || afipErr?.data;
          if (detail) console.error("⚠️ [AFIP] Detalle error:", JSON.stringify(detail));
          if (intento < 2 && (msg.includes("10016") || msg.includes("400"))) {
            console.warn(`⚠️ [AFIP] /facturar intento ${intento + 1}/2 (${msg}), reintentando en 800ms...`);
            await new Promise(r => setTimeout(r, 800));
            continue;
          }
          throw afipErr;
        }
      }

      const qrPayload = {
        ver: 1,
        fecha,
        cuit: CUIT_DISTRIBUIDORA,
        ptoVta: pv,
        tipoCmp: tipoFactura,
        nroCmp: nro,
        importe: impTotal,
        moneda: "PES",
        ctz: 1,
        tipoDocRec: 80,
        nroDocRec: Number(cuitCliente),
        tipoCodAut: "E",
        codAut: Number(result.CAE)
      };

      const qrDataUrl = await QRCode.toDataURL(
        `https://www.arca.gob.ar/fe/qr/?p=${Buffer.from(JSON.stringify(qrPayload)).toString("base64")}`,
        { margin: 2, width: 360 }
      );

      const htmlPDF = buildFacturaHtml({
        receptor: {
          cuit: cuitCliente,
          nombre: rec.nombre,
          condicionIVA: CONDICION_IVA_TXT[condIvaReceptorId],
          domicilioAfip: rec.domicilioAfip,
          domicilioRemito: domicilioRemitoIn
        },
        fechaISO: fecha,
        pv,
        nro,
        items: itemsCalc,
        neto: impNeto,
        iva: impIVA,
        total: impTotal,
        cae: result.CAE,
        caeVtoISO: result.CAEFchVto,
        condicionVenta,
        qrDataUrl,
        isPreview: false,
        notaFactura,
        subtotalBruto: subBrutoParte,
        descuentoPct: pctParte,
        descuentoImporte: descParte,
        totalFinal: impTotal,
        cbteTipo: tipoFactura
      });

      // ── PDF: envuelto en try/catch para que un fallo de límite de plan
      //    no impida guardar la factura en DB (ya tiene CAE válido de AFIP)
      paso("pdf");
      const nombrePdf = `FA${infoTipoCbte(tipoFactura).letra}_${pad(pv, 5)}-${pad(nro, 8)}`;
      let pdfBuffer = null;
      let pdfPublicUrl = "";
      try {
        pdfBuffer = await crearPdfLocal(htmlPDF, nombrePdf);
        pdfPublicUrl = await savePublicPdf(pdfBuffer, nombrePdf);
        console.log(`✅ [PDF] Generado y guardado: ${nombrePdf} (${pdfBuffer.length} bytes)`);
      } catch (pdfErr) {
        console.warn(`⚠️ [PDF] Falló generación local (factura ya tiene CAE): ${pdfErr?.message}`);
      }

      paso("guardado");
      const comprobante = await guardarFacturaEnDB({
        cbteTipo: tipoFactura,
        cuitCliente,
        rec,
        nro,
        pv,
        cae: result.CAE,
        impTotal,
        pdfPublicUrl,
        condicionVenta,
        fecha,
        chunkItems,
        emailAEnviar,
        remitoRef,
        origen: extra.origen || ""
      });
      if (_pendienteId && supabase) {
        try { await supabase.from("afip_vouchers_pendientes").update({ estado: "completo", updated_at: new Date().toISOString() }).eq("id", _pendienteId); }
        catch (uErr) { console.warn("⚠️ [Remito] marca completo:", uErr?.message); }
        _pendienteId = null;
      }

      mailParts.push({
        parte: i + 1,
        totalPartes: chunks.length,
        pv,
        nro,
        cae: result.CAE,
        total: impTotal,
        pdfUrl: pdfPublicUrl,
        comprobante
      });

      if (pdfBuffer?.length) {
        mailAttachments.push({
          filename: nombreArchivoComprobante(comprobante, rec.nombre),
          content: pdfBuffer,
          contentType: "application/pdf"
        });
      }

      resultados.push({
        nroFactura: nro,
        cae: result.CAE,
        total: impTotal,
        pdfUrl: pdfPublicUrl,
        comprobante
      });
    }

    // ── EMAIL SINCRÓNICO — se envía ANTES de responder al frontend ──
    paso("email");
    let emailResult = { sent: false, error: "no intentado" };
    try {
      emailResult = await enviarEmailFactura({
        mailParts,
        mailAttachments,
        rec,
        cuitCliente,
        domicilioRemitoIn,
        condicionVenta,
        subtotalBrutoIn,
        descuentoPctIn,
        descuentoImporteIn,
        totalFinalIn,
        emailAEnviar,
        copiaOculta
      });
    } catch (emailErr) {
      emailResult = { sent: false, error: emailErr?.message || "Error inesperado" };
      console.error("⚠️ [Email] Error no capturado:", emailErr?.message || emailErr);
    }

    // ── Ahora sí responder al frontend ──
    let finalMsg = resultados.length > 1
      ? `¡Factura dividida! Se emitieron ${resultados.length} comprobantes con éxito.`
      : `Factura autorizada con éxito.`;

    if (emailResult.sent) {
      finalMsg += ` Email enviado a ${emailAEnviar}.`;
    } else {
      finalMsg += ` ⚠️ Email no pudo enviarse: ${emailResult.error}. Podés descargar el PDF manualmente.`;
    }

    let waText = `Factura de Mercado Limpio\nCliente: ${rec.nombre}\nCUIT: ${cuitCliente}\n\n`;
    resultados.forEach((r, idx) => {
      waText += `Parte ${idx + 1}: Comp. Nro ${pad(r.nroFactura, 8)} | Total: $ ${formatMoneyAR(r.total)} | CAE: ${r.cae}\n`;
      if (r.pdfUrl) waText += `${linkPublicoFactura(r.pdfUrl)}\n`;
      waText += "\n";
    });

    return { status: 200, json: {
      ok: true,
      version: APP_VERSION,
      puntoDeVenta: pv,
      remito: remitoRef || undefined,
      mensaje: finalMsg,
      emailEnviado: emailResult.sent,
      emailError: emailResult.error || "",
      facturas: resultados,
      receptor: {
        cuit: cuitCliente,
        nombre: rec.nombre,
        domicilio: domicilioRemitoIn || rec.domicilioAfip
      },
      waLink: `https://wa.me/?text=${encodeURIComponent(waText)}`
    } };

  } catch (err) {
    const detail = err?.response?.data || err?.data || null;
    console.error("❌ [/facturar]", err?.message || err, detail ? JSON.stringify(detail) : "");
    return { status: 500, json: { message: err.message, detail } };
  }
}

app.post("/facturar", async (req, res) => {
  const r = await facturarCore(req.body);
  if (!res.headersSent) res.status(r.status).json(r.json);
});

/* Facturación de remitos desde la Caja de Queruclor (19/11/2026): trabajo en segundo plano + anti-duplicado por remito. */
montarFacturarRemito(app, { facturarCore, supabase: () => supabase, bucket: () => SUPABASE_STORAGE_BUCKET, condicionVentaDefault: "Cuenta Corriente",
  /* Emisión interrumpida: ¿ARCA tiene ESE comprobante? (una sola consulta, solo en ese caso raro) */
  comprobanteEnArca: async (pv, tipo, nro) => {
    const info = await afip.ElectronicBilling.getVoucherInfo(Number(nro), Number(pv), Number(tipo));
    return info ? { existe: true, docNro: String(info.DocNro || ""), total: Number(info.ImpTotal || 0), cae: String(info.CodAutorizacion || info.CAE || "") } : { existe: false };
  } });

/* 21/12/2026 — Nota de crédito en ARCA desde la Caja (lib/nc-remito.js): total o parcial, asociada a la factura del remito, con
   el detalle de artículos en el PDF y email al cliente (emails de la ficha por CUIT, copia oculta mientras dure EXTRACTO_COPIA_HASTA). */
montarNcRemito(app, {
  supabase: () => supabase,
  padron: cuit => getReceptorDesdePadron(cuit),
  ncTipoDe: inferNcTipoFromOriginal,
  condIvaNC: condicionIvaParaNC,
  condIvaTexto: id => CONDICION_IVA_TXT[id] || CONDICION_IVA_TXT[1],
  ptoVenta: () => getPtoVentaSeguro(),
  ultimoNro: (pv, tipo) => afip.ElectronicBilling.getLastVoucher(pv, tipo),
  crearVoucher: vd => afip.ElectronicBilling.createVoucher(vd),
  labelDe: buildComprobanteLabelByTipo,
  guardar: async p => { await guardarComprobanteGeneralEnDB(p); return { origen: p.origen }; },
  guardarPdfUrl: async (comprobante, url) => { if (supabase) await supabase.from("facturas").update({ pdf_url: url }).eq("comprobante", comprobante); },
  htmlNC: async p => {
    const qrDataUrl = await QRCode.toDataURL(`https://www.arca.gob.ar/fe/qr/?p=${Buffer.from(JSON.stringify(p.qrPayload)).toString("base64")}`, { margin: 2, width: 360 });
    return buildNotaCreditoHtml({ emisor: EMISOR, receptor: p.receptor, fechaISO: p.fechaISO, pv: p.pv, nro: p.nro, cae: p.cae, caeVtoISO: p.caeVtoISO, qrDataUrl,
      total: p.total, originalComprobante: p.originalComprobante, originalCae: p.originalCae, motivo: p.motivo, cbteTipo: p.cbteTipo, items: p.items, condicionVenta: p.condicionVenta });
  },
  pdf: async (html, nombre) => { const buffer = await crearPdfLocal(html, nombre); const url = await savePublicPdf(buffer, nombre); return { buffer, url }; },
  destino: ({ tipeado, cuit, defecto }) => Promise.resolve(tipeado ? [] : EmailCliente.emailsPorCuit(supabase, cuit)).then(base => {
    const d = EmailCliente.destinoFactura({ tipeado, base, defecto });
    return { lista: EmailCliente.listaDestinos(d.emailAEnviar), copiaOculta: d.fuente === "ficha" && EmailCliente.copiaOcultaActiva() ? DEFAULT_EMAIL : "" };
  }),
  enviarEmail: async ({ to, bcc, subject, html, attachments }) => {
    if (!resendClient) throw new Error("Resend no configurado — revisar RESEND_API_KEY en variables de entorno");
    const { error } = await resendClient.emails.send({ from: FROM_CLIENTE, to, ...(bcc ? { bcc } : {}), reply_to: REPLY_CLIENTE, subject, html, attachments });
    if (error) throw new Error("Resend error: " + (error.message || JSON.stringify(error)));
  },
  estadoEmail: (comprobante, estado, err, a) => actualizarEstadoEmail(comprobante, estado, err, a),
  marcarAnulada: (original, nc, cae) => marcarComprobanteComoAnulado(original, nc, cae),
  nombreArchivo: nombreArchivoComprobante,
  defaultEmail: DEFAULT_EMAIL, cuitEmisor: CUIT_DISTRIBUIDORA, nombreVisible: EMISOR.nombreVisible,
});

// ── POST /regenerar-pdf ─────────────────────────────────────────
// Regenera el PDF de una factura que quedó sin PDF (ej: límite de plan SDK).
// Body: { comprobante: "M-00005-00000217" }  (o nro_factura + punto_venta)
// Llama a createPDF con los datos de Supabase, actualiza pdf_url y envía email.
app.post("/regenerar-pdf", async (req, res) => {
  try {
    if (!supabase) return res.status(500).json({ ok: false, message: "Sin Supabase" });

    const comprobante = String(req.body.comprobante || "").trim();
    const nroQuery    = Number(req.body.nro_factura || 0);
    const pvQuery     = Number(req.body.punto_venta || 5);

    let query = supabase.from("facturas").select("*");
    if (comprobante) query = query.eq("comprobante", comprobante);
    else if (nroQuery) query = query.eq("nro_factura", nroQuery).eq("punto_venta", pvQuery).eq("cbte_tipo", Number(req.body.cbte_tipo || CBTE_TIPO_REAL));
    else return res.status(400).json({ ok: false, message: "Indicá comprobante o nro_factura" });

    const { data: rows, error: dbErr } = await query.limit(1);
    if (dbErr || !rows?.length) return res.status(404).json({ ok: false, message: "Factura no encontrada en Supabase" });

    const f = rows[0];
    const pv  = Number(f.punto_venta);
    const nro = Number(f.nro_factura);
    const cae = String(f.cae || "");

    // Reconstruir items al formato de buildFacturaHtml
    let rawItems = [];
    try { rawItems = JSON.parse(f.items || "[]"); } catch {}
    const itemsCalc = rawItems.map(it => {
      const subConIva = Number(it.subtotal_con_iva || it.subtotalConIva || 0);
      const subNeto   = round2(subConIva / 1.21);
      return {
        descripcion:    it.descripcion,
        cantidad:       Number(it.cantidad || 1),
        precioConIva:   Number(it.precio_con_iva || it.precioConIva || 0),
        subtotalConIva: subConIva,
        subtotalNeto:   subNeto,
        precioNeto:     Number(it.cantidad || 1) > 0 ? round2(subNeto / Number(it.cantidad || 1)) : subNeto
      };
    });

    const impTotal = round2(Number(f.total || 0));
    const impNeto  = round2(impTotal / 1.21);
    const impIVA   = round2(impTotal - impNeto);
    const fecha    = String(f.fecha || todayISO());

    const tipoRow = Number(f.cbte_tipo || inferCbteTipoFromComprobante(f.comprobante));

    // Consultar vencimiento CAE en AFIP (best-effort)
    let caeVtoISO = "";
    try {
      const info = await afip.ElectronicBilling.getVoucherInfo(nro, pv, tipoRow);
      caeVtoISO = info?.CAEFchVto
        ? `${info.CAEFchVto.slice(0,4)}-${info.CAEFchVto.slice(4,6)}-${info.CAEFchVto.slice(6,8)}`
        : "";
    } catch {}

    // Reconstruir QR
    const qrPayload = {
      ver: 1, fecha, cuit: CUIT_DISTRIBUIDORA, ptoVta: pv,
      tipoCmp: tipoRow, nroCmp: nro, importe: impTotal,
      moneda: "PES", ctz: 1, tipoDocRec: 80, nroDocRec: Number(f.cuit_cliente),
      tipoCodAut: "E", codAut: Number(cae)
    };
    const qrDataUrl = await QRCode.toDataURL(
      `https://www.arca.gob.ar/fe/qr/?p=${Buffer.from(JSON.stringify(qrPayload)).toString("base64")}`,
      { margin: 2, width: 360 }
    );

    // Datos del receptor (padron o fallback desde Supabase)
    const rec = await getReceptorDesdePadron(f.cuit_cliente);
    if (!rec.nombre || rec.nombre.startsWith("CUIT ")) rec.nombre = f.nombre_cliente || rec.nombre;

    const htmlPDF = buildFacturaHtml({
      receptor: { cuit: f.cuit_cliente, nombre: rec.nombre, condicionIVA: rec.condicionIVA, domicilioAfip: rec.domicilioAfip || f.domicilio || "", domicilioRemito: "" },
      fechaISO: fecha, pv, nro,
      items: itemsCalc,
      neto: impNeto, iva: impIVA, total: impTotal,
      cae, caeVtoISO,
      condicionVenta: f.condicion_venta || "Transferencia Bancaria",
      qrDataUrl, isPreview: false, cbteTipo: tipoRow,
      refBanco: String(f.referencia_bancaria || ""),
      refFechaTransf: f.fecha_transferencia_banco ? String(f.fecha_transferencia_banco).split("-").reverse().join("/") : ""
    });

    const pdfBuffer = await crearPdfLocal(htmlPDF, `FA${infoTipoCbte(tipoRow).letra}_${pad(pv, 5)}-${pad(nro, 8)}`);
    const pdfPublicUrl = await savePublicPdf(pdfBuffer, `FA${infoTipoCbte(tipoRow).letra}_${pad(pv, 5)}-${pad(nro, 8)}`);
    console.log(`✅ [regenerar-pdf] PDF generado: ${pdfBuffer.length} bytes`);

    // Actualizar pdf_url en Supabase
    await supabase.from("facturas").update({ pdf_url: pdfPublicUrl }).eq("comprobante", f.comprobante);
    console.log(`✅ [regenerar-pdf] PDF regenerado: ${f.comprobante} → ${pdfPublicUrl}`);

    // Enviar email con el PDF
    const emailDest = String(req.body.email || f.email_to || DEFAULT_EMAIL);
    if (resendClient && emailDest && pdfBuffer?.length) {
      try {
        await resendClient.emails.send({
          from: FROM_CLIENTE,
          to: emailDest,
          reply_to: REPLY_CLIENTE,
          subject: `Factura ${f.comprobante} — ${rec.nombre}`,
          html: `<p style="font-family:sans-serif">Adjunto el PDF de la factura <strong>${f.comprobante}</strong> por $${formatMoneyAR(impTotal)}.</p>`,
          attachments: [{ filename: nombreArchivoComprobante(f.comprobante, rec.nombre), content: pdfBuffer.toString("base64") }]
        });
        console.log(`✅ [regenerar-pdf] Email enviado a ${emailDest}`);
      } catch (mailErr) {
        console.warn("⚠️ [regenerar-pdf] Email falló:", mailErr?.message);
      }
    }

    return res.json({ ok: true, comprobante: f.comprobante, pdfUrl: pdfPublicUrl });
  } catch (err) {
    const detail = err?.response?.data || err?.data;
    console.error("❌ [/regenerar-pdf]", err?.message, detail ? JSON.stringify(detail) : "");
    return res.status(500).json({ ok: false, message: err?.message, detail });
  }
});

// ================================================================
// 📅 REPORTE MENSUAL AUTOMÁTICO — se ejecuta el 1° de cada mes
// ================================================================
async function generarYEnviarReporteMensual() {
  if (!supabase) {
    console.error("❌ [Reporte Mensual] Sin conexión a Supabase");
    return;
  }
  if (!resendClient) {
    console.error("❌ [Reporte Mensual] Sin Resend configurado");
    return;
  }

  const emailDestino = process.env.ANALYTICS_REPORT_EMAIL || "santamariapablodaniel@gmail.com";
  const ahora = new Date();

  // Calculamos el mes anterior (el que acaba de terminar)
  const mesAnterior   = ahora.getMonth() === 0 ? 12 : ahora.getMonth();
  const anioAnterior  = ahora.getMonth() === 0 ? ahora.getFullYear() - 1 : ahora.getFullYear();
  const inicioPrevMes = new Date(anioAnterior, mesAnterior - 1, 1).toISOString();
  const finPrevMes    = new Date(ahora.getFullYear(), ahora.getMonth(), 1).toISOString();

  // Mes anterior al anterior (para comparar)
  const mes2Anterior  = mesAnterior === 1 ? 12 : mesAnterior - 1;
  const anio2Anterior = mesAnterior === 1 ? anioAnterior - 1 : anioAnterior;
  const inicioMes2    = new Date(anio2Anterior, mes2Anterior - 1, 1).toISOString();

  const MESES = ["Enero","Febrero","Marzo","Abril","Mayo","Junio","Julio","Agosto","Septiembre","Octubre","Noviembre","Diciembre"];
  const nombreMes = MESES[mesAnterior - 1];

  try {
    console.log(`📊 [Reporte Mensual] Generando reporte de ${nombreMes} ${anioAnterior}...`);

    // Pedidos del mes anterior
    const { data: pedidosMes } = await supabase
      .from("pedidos")
      .select("id, estado, vendedor, created_at")
      .gte("created_at", inicioPrevMes)
      .lt("created_at", finPrevMes);

    // Pedidos del mes previo (para comparar)
    const { data: pedidosMes2 } = await supabase
      .from("pedidos")
      .select("id, estado, vendedor")
      .gte("created_at", inicioMes2)
      .lt("created_at", inicioPrevMes);

    // Faltantes del mes anterior
    const idsPedidosMes = (pedidosMes || []).map(p => p.id);
    let faltantesMes = [];
    if (idsPedidosMes.length) {
      const { data: faltData } = await supabase
        .from("items_pedido")
        .select("descripcion, pedido_id")
        .eq("es_faltante", true)
        .in("pedido_id", idsPedidosMes.slice(0, 400)); // límite seguro
      faltantesMes = faltData || [];
    }

    const totalPed  = (pedidosMes  || []).length;
    const totalPed2 = (pedidosMes2 || []).length;
    const totalFact = (pedidosMes  || []).filter(p => p.estado === "facturado").length;
    const totalFalt = faltantesMes.length;
    const difPed    = totalPed - totalPed2;
    const tasaFact  = totalPed > 0 ? Math.round((totalFact / totalPed) * 100) : 0;

    // Top faltantes
    const faltCounts = {};
    faltantesMes.forEach(i => {
      const k = (i.descripcion || "").trim().toLowerCase();
      if (k) faltCounts[k] = (faltCounts[k] || 0) + 1;
    });
    const topFalt = Object.entries(faltCounts).sort((a, b) => b[1] - a[1]).slice(0, 8);

    // Por vendedor
    const porVend = {};
    (pedidosMes || []).forEach(p => {
      const v = (p.vendedor || "Sin asignar").trim();
      if (!porVend[v]) porVend[v] = { pedidos: 0, facturados: 0 };
      porVend[v].pedidos++;
      if (p.estado === "facturado") porVend[v].facturados++;
    });
    const vendedoresRanking = Object.entries(porVend)
      .sort((a, b) => b[1].pedidos - a[1].pedidos);

    // Veredicto ventas
    const medallas = ["🥇", "🥈", "🥉"];
    const vVentas = difPed > 0
      ? `✅ Vendiste MÁS que en ${MESES[mes2Anterior - 1]} (${difPed} pedidos más)`
      : difPed < 0
        ? `⚠️ Vendiste MENOS que en ${MESES[mes2Anterior - 1]} (${Math.abs(difPed)} pedidos menos)`
        : `➡️ Igual que en ${MESES[mes2Anterior - 1]}`;

    const vendFilas = vendedoresRanking.map(([nombre, d], i) => {
      const tasaV = d.pedidos > 0 ? Math.round((d.facturados / d.pedidos) * 100) : 0;
      return `
        <tr style="border-bottom:1px solid #f1f5f9">
          <td style="padding:10px 12px;font-weight:700;color:#0f172a">${medallas[i] ?? (i + 1) + "°"} ${nombre}</td>
          <td style="padding:10px 12px;text-align:center;font-weight:800;font-size:15px">${d.pedidos}</td>
          <td style="padding:10px 12px;text-align:center;color:#64748b">${d.facturados} (${tasaV}%)</td>
        </tr>`;
    }).join("");

    const faltFilas = topFalt.map(([desc, n], i) => `
      <tr style="border-bottom:1px solid #f1f5f9">
        <td style="padding:8px 12px;color:#64748b">${i + 1}</td>
        <td style="padding:8px 12px;color:#0f172a;font-weight:500">${desc.slice(0, 55)}</td>
        <td style="padding:8px 12px;font-weight:700;color:#ef4444">${n}x</td>
      </tr>`).join("");

    const htmlEmail = `
      <div style="font-family:'Segoe UI',Helvetica,Arial,sans-serif;color:#1a1a1a;max-width:600px;margin:20px auto;border:1px solid #e2e8f0;border-radius:12px;overflow:hidden">

        <div style="background:linear-gradient(135deg,#6366f1,#8b5cf6);padding:32px;text-align:center">
          <div style="font-size:40px;margin-bottom:8px">📊</div>
          <h1 style="color:#fff;margin:0;font-size:22px;font-weight:900">Reporte de ${nombreMes} ${anioAnterior}</h1>
          <p style="color:rgba(255,255,255,.75);margin:6px 0 0;font-size:13px">Mercado Limpio · Resumen mensual automático</p>
        </div>

        <div style="padding:28px">

          <!-- RESUMEN EJECUTIVO -->
          <div style="background:#f8fafc;border-radius:10px;padding:20px;margin-bottom:24px;border-left:4px solid #6366f1">
            <div style="font-size:11px;color:#64748b;text-transform:uppercase;letter-spacing:.05em;margin-bottom:8px">Resumen del mes</div>
            <div style="font-size:15px;color:#0f172a;line-height:1.7">
              <div>📦 <strong>${totalPed} pedidos</strong> recibidos en ${nombreMes}</div>
              <div>✅ <strong>${totalFact} facturados</strong> (${tasaFact}% del total)</div>
              <div>⚠️ <strong>${totalFalt} artículos faltantes</strong> en el mes</div>
              <div style="margin-top:10px;font-size:14px;color:${difPed >= 0 ? '#16a34a' : '#dc2626'};font-weight:700">${vVentas}</div>
            </div>
          </div>

          <!-- VENDEDORES -->
          <h3 style="font-size:14px;font-weight:700;color:#0f172a;text-transform:uppercase;letter-spacing:.04em;margin:0 0 10px">Ranking de vendedores</h3>
          <table style="width:100%;border-collapse:collapse;border:1px solid #e2e8f0;border-radius:8px;overflow:hidden;margin-bottom:24px">
            <thead>
              <tr style="background:#f8fafc">
                <th style="padding:10px 12px;text-align:left;color:#64748b;font-size:11px;text-transform:uppercase">Vendedor</th>
                <th style="padding:10px 12px;text-align:center;color:#64748b;font-size:11px;text-transform:uppercase">Pedidos</th>
                <th style="padding:10px 12px;text-align:center;color:#64748b;font-size:11px;text-transform:uppercase">Facturados</th>
              </tr>
            </thead>
            <tbody>${vendFilas || "<tr><td colspan='3' style='padding:12px;text-align:center;color:#94a3b8'>Sin datos</td></tr>"}</tbody>
          </table>

          <!-- FALTANTES -->
          ${topFalt.length ? `
          <h3 style="font-size:14px;font-weight:700;color:#0f172a;text-transform:uppercase;letter-spacing:.04em;margin:0 0 10px">Artículos que más faltaron</h3>
          <table style="width:100%;border-collapse:collapse;border:1px solid #e2e8f0;border-radius:8px;overflow:hidden;margin-bottom:24px">
            <thead>
              <tr style="background:#f8fafc">
                <th style="padding:10px 12px;text-align:left;color:#64748b;font-size:11px">#</th>
                <th style="padding:10px 12px;text-align:left;color:#64748b;font-size:11px;text-transform:uppercase">Artículo</th>
                <th style="padding:10px 12px;text-align:left;color:#64748b;font-size:11px;text-transform:uppercase">Veces</th>
              </tr>
            </thead>
            <tbody>${faltFilas}</tbody>
          </table>` : ""}

          <p style="font-size:12px;color:#94a3b8;text-align:center;margin-top:16px">
            Este reporte fue generado automáticamente el 1° de ${MESES[ahora.getMonth()]} · Mercado Limpio
          </p>
        </div>
      </div>`;

    const { error: repError } = await resendClient.emails.send({
      from: `"Mercado Limpio" <ventas@mercadolimpio.ar>`,
      to: emailDestino,
      reply_to: GMAIL_USER,
      subject: `📊 Resumen de ${nombreMes} ${anioAnterior} — Mercado Limpio`,
      html: htmlEmail
    });
    if (repError) throw new Error(`Resend error: ${repError.message || JSON.stringify(repError)}`);

    console.log(`✅ [Reporte Mensual] Enviado a ${emailDestino} — ${totalPed} pedidos, ${totalFalt} faltantes`);
  } catch (err) {
    console.error("❌ [Reporte Mensual] Error:", err?.message || err);
  }
}

// Cron: todos los días a las 8:00 AM Argentina (UTC-3 = 11:00 UTC)
// Solo ejecuta la lógica si es el 1° del mes
cron.schedule("0 11 * * *", () => {
  const hoy = new Date();
  if (hoy.getDate() === 1) {
    console.log("📅 [Cron] Hoy es 1° del mes — generando reporte mensual...");
    generarYEnviarReporteMensual();
  }
}, { timezone: "UTC" });

// Endpoint para disparar el reporte manualmente (para testear)
app.get("/reporte-mensual-manual", async (req, res) => {
  try {
    await generarYEnviarReporteMensual();
    res.json({ ok: true, mensaje: "Reporte mensual enviado" });
  } catch (err) {
    res.status(500).json({ ok: false, message: err?.message });
  }
});

// ================================================================
// 📊 REPORTE ANALÍTICO POR EMAIL
// ================================================================
app.post("/enviar-reporte-analitica", async (req, res) => {
  try {
    const {
      periodo = "semana",
      comparativa_semana = {},
      comparativa_mes = {},
      proyeccion_semanal = [],
      vendedores = [],
      top_faltantes = [],
      fecha = new Date().toLocaleDateString("es-AR")
    } = req.body || {};

    const emailDestino = process.env.ANALYTICS_REPORT_EMAIL || "santamariapablodaniel@gmail.com";

    const cs = comparativa_semana;
    const cm = comparativa_mes;

    function varBadge(val, invert = false) {
      if (val === null || val === undefined) return "";
      const sign = val > 0 ? "+" : "";
      const color = invert
        ? (val > 0 ? "#ef4444" : val < 0 ? "#22c55e" : "#94a3b8")
        : (val > 0 ? "#22c55e" : val < 0 ? "#ef4444" : "#94a3b8");
      const arrow = val > 0 ? "↑" : val < 0 ? "↓" : "→";
      return `<span style="color:${color};font-weight:700;margin-left:6px">${arrow} ${sign}${val}%</span>`;
    }

    function metricRow(label, actual, anterior, varPct, invert = false) {
      return `
        <tr style="border-bottom:1px solid #e2e8f0">
          <td style="padding:10px 12px;color:#475569;font-size:13px">${label}</td>
          <td style="padding:10px 12px;font-weight:800;font-size:16px;color:#0f172a">${actual}</td>
          <td style="padding:10px 12px;color:#64748b;font-size:13px">${anterior} ${varBadge(varPct, invert)}</td>
        </tr>`;
    }

    const tasaSemActual  = cs.items_actual  > 0 ? Math.round((cs.faltantes_actual  / cs.items_actual)  * 100) : 0;
    const tasaSemAnterior= cs.items_anterior > 0 ? Math.round((cs.faltantes_anterior / cs.items_anterior) * 100) : 0;
    const tasaMesActual  = cm.items_actual  > 0 ? Math.round((cm.faltantes_actual  / cm.items_actual)  * 100) : 0;
    const tasaMesAnterior= cm.items_anterior > 0 ? Math.round((cm.faltantes_anterior / cm.items_anterior) * 100) : 0;
    const varTasaSem = tasaSemAnterior > 0 ? +(((tasaSemActual - tasaSemAnterior)/tasaSemAnterior)*100).toFixed(1) : null;
    const varTasMes  = tasaMesAnterior > 0 ? +(((tasaMesActual  - tasaMesAnterior) /tasaMesAnterior) *100).toFixed(1) : null;

    // Proyección
    let proyTitle = "Sin datos de proyección";
    if (proyeccion_semanal.length >= 2) {
      const rec = proyeccion_semanal.slice(-3);
      const avgRec = rec.reduce((s, r) => s + r.pedidos, 0) / rec.length;
      const hoy = new Date();
      const diasEnMes = new Date(hoy.getFullYear(), hoy.getMonth() + 1, 0).getDate();
      const diasRestantes = diasEnMes - hoy.getDate();
      const tasaDiaria = avgRec / 5;
      const pedidosMes = cm.pedidos_actual || 0;
      const proy = Math.round(pedidosMes + tasaDiaria * diasRestantes);
      proyTitle = `Proyección fin de mes: <strong>${proy} pedidos</strong> (quedan ${diasRestantes} días)`;
    }

    // Top faltantes rows
    const faltantesRows = top_faltantes.map(([desc, n], i) =>
      `<tr style="border-bottom:1px solid #f1f5f9">
         <td style="padding:8px 12px;color:#64748b;font-size:12px">${i+1}</td>
         <td style="padding:8px 12px;color:#0f172a;font-size:13px;font-weight:500">${String(desc).slice(0,50)}</td>
         <td style="padding:8px 12px;font-weight:700;color:#ef4444;font-size:13px">${n}x</td>
       </tr>`
    ).join("");

    // Vendedores rows
    const vendedoresRows = vendedores.slice(0, 6).map(v =>
      `<tr style="border-bottom:1px solid #f1f5f9">
         <td style="padding:8px 12px;font-weight:600;color:#0f172a;font-size:13px">${String(v.vendedor || "—")}</td>
         <td style="padding:8px 12px;text-align:center;font-weight:700;font-size:14px">${v.pedidos_semana_actual}</td>
         <td style="padding:8px 12px;text-align:center;color:#64748b;font-size:13px">${v.pedidos_semana_anterior}</td>
         <td style="padding:8px 12px;text-align:center;font-weight:700;font-size:14px">${v.pedidos_mes_actual}</td>
         <td style="padding:8px 12px;text-align:center;font-weight:700;color:#ef4444;font-size:13px">${v.faltantes_semana}</td>
       </tr>`
    ).join("");

    const htmlReporte = `
      <div style="font-family:'Segoe UI',Helvetica,Arial,sans-serif;color:#1a1a1a;max-width:640px;margin:20px auto;border:1px solid #e2e8f0;border-radius:12px;overflow:hidden;box-shadow:0 4px 6px -1px rgba(0,0,0,0.1)">

        <div style="background:linear-gradient(135deg,#6366f1,#8b5cf6);padding:32px;text-align:center">
          <div style="font-size:36px;margin-bottom:8px">📊</div>
          <h1 style="color:#fff;margin:0;font-size:22px;font-weight:900">Reporte Analítico</h1>
          <p style="color:rgba(255,255,255,.75);margin:6px 0 0;font-size:13px">Mercado Limpio · ${fecha}</p>
        </div>

        <div style="padding:28px">

          <p style="color:#475569;font-size:14px;margin:0 0 20px">
            Resumen ejecutivo de ventas, faltantes y proyección del negocio.
          </p>

          <!-- PROYECCIÓN -->
          <div style="background:#0f172a;border-radius:10px;padding:18px 20px;margin-bottom:24px">
            <div style="font-size:11px;color:rgba(255,255,255,.5);text-transform:uppercase;letter-spacing:.05em;margin-bottom:4px">Proyección</div>
            <p style="color:#fff;font-size:15px;margin:0">${proyTitle}</p>
          </div>

          <!-- SEMANA ACTUAL VS ANTERIOR -->
          <h3 style="font-size:14px;font-weight:700;color:#0f172a;text-transform:uppercase;letter-spacing:.04em;margin:0 0 10px">Semana actual vs anterior</h3>
          <table style="width:100%;border-collapse:collapse;border:1px solid #e2e8f0;border-radius:8px;overflow:hidden;margin-bottom:24px;font-size:13px">
            <thead>
              <tr style="background:#f8fafc">
                <th style="padding:10px 12px;text-align:left;color:#64748b;font-size:11px;text-transform:uppercase">Métrica</th>
                <th style="padding:10px 12px;text-align:left;color:#64748b;font-size:11px;text-transform:uppercase">Esta sem.</th>
                <th style="padding:10px 12px;text-align:left;color:#64748b;font-size:11px;text-transform:uppercase">Sem. ant.</th>
              </tr>
            </thead>
            <tbody>
              ${metricRow("Pedidos",    cs.pedidos_actual   ?? "—", cs.pedidos_anterior   ?? "—", cs.var_pedidos_pct)}
              ${metricRow("Facturados", cs.facturados_actual ?? "—", cs.facturados_anterior ?? "—", cs.var_facturados_pct)}
              ${metricRow("Faltantes",  cs.faltantes_actual  ?? "—", cs.faltantes_anterior  ?? "—", cs.var_faltantes_pct,  true)}
              ${metricRow("Tasa falt.", `${tasaSemActual}%`, `${tasaSemAnterior}%`, varTasaSem, true)}
            </tbody>
          </table>

          <!-- MES ACTUAL VS ANTERIOR -->
          <h3 style="font-size:14px;font-weight:700;color:#0f172a;text-transform:uppercase;letter-spacing:.04em;margin:0 0 10px">Mes actual vs anterior</h3>
          <table style="width:100%;border-collapse:collapse;border:1px solid #e2e8f0;border-radius:8px;overflow:hidden;margin-bottom:24px;font-size:13px">
            <thead>
              <tr style="background:#f8fafc">
                <th style="padding:10px 12px;text-align:left;color:#64748b;font-size:11px;text-transform:uppercase">Métrica</th>
                <th style="padding:10px 12px;text-align:left;color:#64748b;font-size:11px;text-transform:uppercase">Este mes</th>
                <th style="padding:10px 12px;text-align:left;color:#64748b;font-size:11px;text-transform:uppercase">Mes ant.</th>
              </tr>
            </thead>
            <tbody>
              ${metricRow("Pedidos",    cm.pedidos_actual   ?? "—", cm.pedidos_anterior   ?? "—", cm.var_pedidos_pct)}
              ${metricRow("Facturados", cm.facturados_actual ?? "—", cm.facturados_anterior ?? "—", cm.var_facturados_pct)}
              ${metricRow("Faltantes",  cm.faltantes_actual  ?? "—", cm.faltantes_anterior  ?? "—", cm.var_faltantes_pct,  true)}
              ${metricRow("Tasa falt.", `${tasaMesActual}%`, `${tasaMesAnterior}%`, varTasMes, true)}
            </tbody>
          </table>

          <!-- RENDIMIENTO VENDEDORES -->
          ${vendedoresRows ? `
          <h3 style="font-size:14px;font-weight:700;color:#0f172a;text-transform:uppercase;letter-spacing:.04em;margin:0 0 10px">Rendimiento vendedores</h3>
          <table style="width:100%;border-collapse:collapse;border:1px solid #e2e8f0;border-radius:8px;overflow:hidden;margin-bottom:24px;font-size:13px">
            <thead>
              <tr style="background:#f8fafc">
                <th style="padding:10px 12px;text-align:left;color:#64748b;font-size:11px;text-transform:uppercase">Vendedor</th>
                <th style="padding:10px 12px;text-align:center;color:#64748b;font-size:11px;text-transform:uppercase">Sem.</th>
                <th style="padding:10px 12px;text-align:center;color:#64748b;font-size:11px;text-transform:uppercase">Sem. ant.</th>
                <th style="padding:10px 12px;text-align:center;color:#64748b;font-size:11px;text-transform:uppercase">Mes</th>
                <th style="padding:10px 12px;text-align:center;color:#64748b;font-size:11px;text-transform:uppercase">Faltantes</th>
              </tr>
            </thead>
            <tbody>${vendedoresRows}</tbody>
          </table>` : ""}

          <!-- TOP FALTANTES -->
          ${faltantesRows ? `
          <h3 style="font-size:14px;font-weight:700;color:#0f172a;text-transform:uppercase;letter-spacing:.04em;margin:0 0 10px">Top artículos faltantes (30 días)</h3>
          <table style="width:100%;border-collapse:collapse;border:1px solid #e2e8f0;border-radius:8px;overflow:hidden;margin-bottom:24px;font-size:13px">
            <thead>
              <tr style="background:#f8fafc">
                <th style="padding:10px 12px;text-align:left;color:#64748b;font-size:11px">#</th>
                <th style="padding:10px 12px;text-align:left;color:#64748b;font-size:11px;text-transform:uppercase">Artículo</th>
                <th style="padding:10px 12px;text-align:left;color:#64748b;font-size:11px;text-transform:uppercase">Veces</th>
              </tr>
            </thead>
            <tbody>${faltantesRows}</tbody>
          </table>` : ""}

          <p style="font-size:13px;color:#64748b;text-align:center;background:#f8fafc;padding:12px;border-radius:8px;margin-top:8px">
            Reporte generado automáticamente desde Analytics · Mercado Limpio
          </p>
        </div>

        <div style="background:#f1f5f9;padding:16px;text-align:center;font-size:11px;color:#94a3b8;border-top:1px solid #e2e8f0">
          <p style="margin:0">Mercado Limpio · Buenos Aires, Argentina</p>
        </div>
      </div>`;

    if (!resendClient) throw new Error("Resend no configurado — revisar RESEND_API_KEY");

    const { error: analyticsError } = await resendClient.emails.send({
      from: `"Mercado Limpio Analytics" <ventas@mercadolimpio.ar>`,
      to: emailDestino,
      reply_to: GMAIL_USER,
      subject: `📊 Reporte Analítico — ${fecha}`,
      html: htmlReporte
    });
    if (analyticsError) throw new Error(`Resend error: ${analyticsError.message || JSON.stringify(analyticsError)}`);

    console.log(`✅ [Analytics] Reporte enviado a ${emailDestino}`);
    return res.json({ ok: true, enviado_a: emailDestino });

  } catch (err) {
    console.error("❌ [/enviar-reporte-analitica]", err?.message || err);
    return res.status(500).json({ ok: false, message: err?.message || "Error al enviar reporte" });
  }
});

app.listen(PORT, () => {
  console.log(`🚀 Motor listo en puerto ${PORT} | v: ${APP_VERSION}`);
  console.log(`   PRODUCTION=${PRODUCTION} | PV_ENV=${PUNTO_VENTA_ENV || "(auto)"}`);
  console.log(`   DEBUG=${DEBUG ? "1" : "0"} | ITEMS_POR_FACTURA=${ITEMS_POR_FACTURA}`);
  console.log(`   Uploads: ${uploadDir} | Public PDFs: ${publicPdfDir}`);
  console.log(`   PUBLIC_URL: ${PUBLIC_URL}`);
  console.log(`   Logo: ${LOGO_PATH || "(no encontrado)"}`);
  console.log(`   PADRON10: ${ENABLE_PADRON_10 ? "YES" : "NO"}`);
  console.log(`   Supabase: ${supabase ? "✅ CONECTADO" : "⚠️  SOLO ARCHIVO LOCAL"}`);
});

process.on("unhandledRejection", (reason) => { console.error("❌ unhandledRejection:", reason); });
process.on("uncaughtException", (err) => { console.error("❌ uncaughtException:", err); });

// ================================================================
// ✅ BASE DE DATOS — Supabase (primario) + archivo local (backup)
// ================================================================
const DB_FACTURAS = path.join(process.cwd(), "facturas_db.jsonl");

/* Facturas ya emitidas de un remito (facturas.remito_ref) y, si no hay, un voucher del mismo cliente e importe que ARCA autorizó
   y no se terminó de guardar (afip_vouchers_pendientes, estado 'afip_ok', mes en curso). Si la consulta falla, lanza: se frena. */
async function facturaRemitoExistente(remitoRef, { cuitCliente = "", total = 0 } = {}) {
  const out = { facturas: [], pendiente: null };
  if (!supabase) return out;
  const { data, error } = await supabase.from("facturas")
    .select("comprobante, nro_factura, punto_venta, cae, cbte_tipo, total, pdf_url, fecha, email_to, email_status, email_error")
    .eq("remito_ref", String(remitoRef)).order("nro_factura", { ascending: true });
  if (error) throw new Error("No se pudo consultar si el remito ya estaba facturado: " + (error.message || error));
  /* 21/12/2026 — una factura ANULADA (email_error «ANULADA POR …») no cuenta: el remito se puede volver a facturar (a otro CUIT). Caso real
     QR-2026-000078: la Caja pidió refacturar y este control devolvía la 283 anulada como «ya estaba facturado». */
  out.facturas = (data || []).filter(f => !/^ANULADA POR /i.test(String(f.email_error || ""))).map(f => ({ comprobante: f.comprobante, nroFactura: f.nro_factura, puntoVenta: f.punto_venta, cae: f.cae, cbteTipo: f.cbte_tipo,
    total: Number(f.total), pdfUrl: f.pdf_url || "", fecha: f.fecha, emailTo: f.email_to || "", emailStatus: f.email_status || "", emailError: f.email_error || "" }));
  if (!out.facturas.length && cuitCliente && total > 0) {
    const hoy = new Date();
    const { data: p, error: e2 } = await supabase.from("afip_vouchers_pendientes")
      .select("id, cae, nro_comprobante, punto_venta, cbte_tipo, total")
      .eq("cuit_cliente", cuitCliente).eq("mes", hoy.getMonth() + 1).eq("anio", hoy.getFullYear())
      .gte("total", round2(total) - 2).lte("total", round2(total) + 2).eq("estado", "afip_ok").limit(1);
    if (e2) throw new Error("No se pudo consultar los vouchers pendientes: " + (e2.message || e2));
    if (p && p.length) out.pendiente = p[0];
  }
  return out;
}

async function guardarFacturaEnDB({
  cbteTipo = CBTE_TIPO_REAL,
  cuitCliente,
  rec,
  nro,
  pv,
  cae,
  impTotal,
  pdfPublicUrl,
  condicionVenta,
  fecha,
  chunkItems,
  emailAEnviar = "",
  emailStatus = "pending",
  emailError = "",
  remitoRef = "",
  origen = ""
}) {
  const registro = {
    timestamp: new Date().toISOString(),
    fecha,
    anio: Number(String(fecha).split("-")[0]),
    mes: Number(String(fecha).split("-")[1]),
    comprobante: buildComprobanteLabelByTipo(cbteTipo, pv, nro),
    cbte_tipo: Number(cbteTipo),
    nro_factura: nro,
    punto_venta: pv,
    cae: String(cae),
    cuit_cliente: String(cuitCliente),
    nombre_cliente: rec?.nombre || `CUIT ${cuitCliente}`,
    domicilio: rec?.domicilioAfip || "",
    condicion_venta: String(condicionVenta || ""),
    total: impTotal,
    pdf_url: pdfPublicUrl || "",
    email_to: String(emailAEnviar || ""),
    email_status: String(emailStatus || "pending"),
    email_error: String(emailError || ""),
    ...(remitoRef ? { remito_ref: String(remitoRef) } : {}),
    ...(origen ? { origen: String(origen) } : {}),
    items: JSON.stringify((Array.isArray(chunkItems) ? chunkItems : []).map(it => ({
      descripcion: it.descripcion,
      cantidad: it.cantidad,
      ...(it.codigo ? { codigo: it.codigo } : {}),
      precio_con_iva: it.precioConIva,
      subtotal_con_iva: it.subtotalConIva
    })))
  };

  if (supabase) {
    try {
      const { error } = await supabase.from("facturas").upsert([registro], {
        onConflict: "comprobante"
      });
      if (error) throw error;
      if (DEBUG) log("✅ [Supabase] Factura guardada:", registro.comprobante);
    } catch (e) {
      console.error("❌ [Supabase] Error guardando factura:", e?.message || e);
      _guardarEnArchivoLocal(registro);
    }
  } else {
    _guardarEnArchivoLocal(registro);
  }

  return registro.comprobante;
}

function _guardarEnArchivoLocal(registro) {
  try {
    const local = {
      ...registro,
      nroFactura: registro.nro_factura,
      puntoVenta: registro.punto_venta,
      cuitCliente: registro.cuit_cliente,
      nombreCliente: registro.nombre_cliente,
      condicionVenta: registro.condicion_venta,
      pdfUrl: registro.pdf_url,
      items: typeof registro.items === "string" ? JSON.parse(registro.items) : registro.items
    };
    fs.appendFileSync(DB_FACTURAS, JSON.stringify(local) + "\n", "utf-8");
  } catch (e) {
    console.error("❌ [DB Local] Error guardando:", e?.message || e);
  }
}

async function actualizarEstadoEmail(comprobante, status, errorMsg = "", emailTo = "") {
  if (!supabase) return;

  try {
    const payload = {
      email_status: String(status || ""),
      email_error: String(errorMsg || "")
    };

    if (emailTo) payload.email_to = String(emailTo);

    const { error } = await supabase
      .from("facturas")
      .update(payload)
      .eq("comprobante", comprobante);

    if (error) throw error;
  } catch (e) {
    console.error("❌ [Supabase] Error actualizando email_status:", e?.message || e);
  }
}

async function leerFacturasDelMes(anio, mes) {
  if (supabase) {
    try {
      const { data, error } = await supabase
        .from("facturas")
        .select("*")
        .eq("anio", anio)
        .eq("mes", mes)
        .order("fecha", { ascending: true });

      if (error) throw error;
      if (DEBUG) log(`✅ [Supabase] ${data.length} facturas leídas para ${mes}/${anio}`);

      return data.map(f => ({
        ...f,
        nroFactura: f.nro_factura,
        puntoVenta: f.punto_venta,
        cuitCliente: f.cuit_cliente,
        nombreCliente: f.nombre_cliente,
        condicionVenta: f.condicion_venta,
        pdfUrl: f.pdf_url,
        items: typeof f.items === "string" ? JSON.parse(f.items || "[]") : (f.items || [])
      }));
    } catch (e) {
      console.error("❌ [Supabase] Error leyendo facturas, usando archivo local:", e?.message || e);
    }
  }

  if (!fs.existsSync(DB_FACTURAS)) return [];
  return fs.readFileSync(DB_FACTURAS, "utf-8")
    .split("\n")
    .filter(Boolean)
    .map(l => { try { return JSON.parse(l); } catch { return null; } })
    .filter(f => f && f.anio === anio && f.mes === mes);
}

// Una factura tal como la ven la app y la PWA (lo usan /admin/facturas-mes y /admin/emails-fallidos)
function facturaParaApp(f) {
  const puntoVenta = Number(f.puntoVenta || f.punto_venta || 0);
  const nroFactura = Number(f.nroFactura || f.nro_factura || 0);
  const cbteTipo = Number(f.cbteTipo || f.cbte_tipo || inferCbteTipoFromComprobante(f.comprobante || "") || 0);

  const comprobante =
    f.comprobante ||
    buildComprobanteLabelByTipo(cbteTipo || CBTE_TIPO_REAL, puntoVenta, nroFactura);

  const tipoCbte =
    String(comprobante).startsWith("NC-") || cbteTipo === 3 || cbteTipo === 8 || cbteTipo === 13 || cbteTipo === 53
      ? "NC"
      : "FA";

  const emailError = String(f.email_error || "");
  const anulado =
    /ANULADA POR/i.test(emailError) ||
    Boolean(f.anulado);

  return {
    fecha: f.fecha || "",
    comprobante,
    tipoCbte,
    puntoVenta,
    nroFactura,
    nro: nroFactura,
    cae: String(f.cae || ""),
    cuit: String(f.cuitCliente || f.cuit_cliente || ""),
    nombre: String(f.nombreCliente || f.nombre_cliente || ""),
    total: Number(f.total || 0),
    pdfUrl: String(f.pdfUrl || f.pdf_url || ""),
    emailTo: String(f.email_to || ""),
    emailStatus: String(f.email_status || ""),
    anulado
  };
}

// ================================================================
// ✅ API RESUMEN MES PARA APP / PWA
// ================================================================
app.get("/admin/facturas-mes", async (req, res) => {
  try {
    const anio = Number(req.query.anio);
    const mes = Number(req.query.mes);

    if (!anio || !mes || mes < 1 || mes > 12) {
      return res.status(400).json({
        ok: false,
        message: "Parámetros inválidos. Debés enviar anio y mes."
      });
    }

    const facturasRaw = await leerFacturasDelMes(anio, mes);

    const facturas = (Array.isArray(facturasRaw) ? facturasRaw : []).map(facturaParaApp);

    const total = round2(facturas.reduce((acc, f) => acc + Number(f.total || 0), 0));

    return res.json({
      ok: true,
      anio,
      mes,
      cantidad: facturas.length,
      total,
      facturas
    });
  } catch (err) {
    console.error("❌ [/admin/facturas-mes]", err?.message || err);
    return res.status(500).json({
      ok: false,
      message: err?.message || "Error al leer facturas del mes"
    });
  }
});

// ================================================================
// Facturas autorizadas cuyo email falló (centro de Pendientes de la PWA)
// 22/12/2026: UNA consulta liviana (solo email_status=failed de los dos meses) en vez de traer
// los dos meses enteros con /admin/facturas-mes. Si falla, devuelve error: la app conserva lo que tenía.
// ================================================================
app.get("/admin/emails-fallidos", async (req, res) => {
  try {
    const anio = Number(req.query.anio);
    const mes = Number(req.query.mes);
    if (!anio || !mes || mes < 1 || mes > 12) {
      return res.status(400).json({ ok: false, message: "Parámetros inválidos. Debés enviar anio y mes." });
    }
    const anioAnt = mes === 1 ? anio - 1 : anio;
    const mesAnt = mes === 1 ? 12 : mes - 1;
    if (!supabase) return res.status(503).json({ ok: false, message: "Base no disponible" });

    const { data, error } = await supabase
      .from("facturas")
      .select("*")
      .eq("email_status", "failed")
      .or(`and(anio.eq.${anio},mes.eq.${mes}),and(anio.eq.${anioAnt},mes.eq.${mesAnt})`)
      .order("fecha", { ascending: true });
    if (error) throw error;

    const facturas = emailsFallidosParaApp(data, anio, mes);
    return res.json({ ok: true, anio, mes, cantidad: facturas.length, facturas });
  } catch (err) {
    console.error("❌ [/admin/emails-fallidos]", err?.message || err);
    return res.status(500).json({ ok: false, message: err?.message || "Error al leer emails fallidos" });
  }
});

// Mismo criterio y mismo orden que usaba la PWA con /admin/facturas-mes: primero el mes actual, después el anterior;
// solo facturas (no NC), no anuladas, con email fallido.
function emailsFallidosParaApp(filas, anio, mes) {
  const lista = (Array.isArray(filas) ? filas : []).map(f => ({ ...f, nroFactura: f.nro_factura, puntoVenta: f.punto_venta,
    cuitCliente: f.cuit_cliente, nombreCliente: f.nombre_cliente, pdfUrl: f.pdf_url }));
  const delMes = (a, m) => lista.filter(f => Number(f.anio) === a && Number(f.mes) === m).map(facturaParaApp)
    .filter(f => f.emailStatus === "failed" && !f.anulado && f.tipoCbte === "FA");
  const anioAnt = mes === 1 ? anio - 1 : anio;
  const mesAnt = mes === 1 ? 12 : mes - 1;
  return delMes(anio, mes).concat(delMes(anioAnt, mesAnt));
}


// ── GET /historial ─────────────────────────────────────────────
// Búsqueda de comprobantes por mes/año + término libre (CUIT o nombre).
// Query params: mes, anio, q (opcional), page (default 1), limit (default 40)
// 24/11/2026: lista de «nunca facturar» (empleados, familia, personal) — lib/nunca-facturar.js
Nunca.montarNuncaFacturar(app, { supabase: () => supabase });

app.get("/historial", async (req, res) => {
  try {
    if (!supabase) return res.status(503).json({ ok: false, message: "Supabase no disponible" });

    const mes  = Number(req.query.mes)  || new Date().getMonth() + 1;
    const anio = Number(req.query.anio) || new Date().getFullYear();
    const q    = String(req.query.q || "").trim();
    const page  = Math.max(1, Number(req.query.page)  || 1);
    const limit = Math.min(500, Math.max(1, Number(req.query.limit) || 200));
    const from  = (page - 1) * limit;

    let query = supabase
      .from("facturas")
      .select("comprobante, cbte_tipo, nro_factura, punto_venta, cae, cuit_cliente, nombre_cliente, total, pdf_url, fecha, condicion_venta, email_to, email_status, email_error, origen, remito_ref", { count: "exact" })
      .eq("mes",  mes)
      .eq("anio", anio)
      .order("nro_factura", { ascending: false })
      .range(from, from + limit - 1);

    // Búsqueda: si es solo dígitos → buscar por CUIT; si no → por nombre
    if (q) {
      const soloDigitos = /^\d+$/.test(q);
      if (soloDigitos) {
        query = query.ilike("cuit_cliente", `${q}%`);
      } else {
        query = query.ilike("nombre_cliente", `%${q}%`);
      }
    }

    const { data, error, count } = await query;
    if (error) throw error;

    const facturas = (data || []).map(f => {
      const cbteTipo = Number(f.cbte_tipo || inferCbteTipoFromComprobante(f.comprobante || "") || 0);
      const tipoCbte = (cbteTipo === 3 || cbteTipo === 8 || cbteTipo === 13 || cbteTipo === 53 ||
                        String(f.comprobante).startsWith("NC-")) ? "NC" : "FA";
      const anulado  = /ANULADA POR/i.test(String(f.email_error || ""));
      return {
        comprobante:   String(f.comprobante || ""),
        tipoCbte,
        nroFactura:    Number(f.nro_factura || 0),
        puntoVenta:    Number(f.punto_venta || 0),
        cae:           String(f.cae || ""),
        cuit:          String(f.cuit_cliente || ""),
        nombre:        String(f.nombre_cliente || ""),
        total:         Number(f.total || 0),
        pdfUrl:        String(f.pdf_url || ""),
        fecha:         String(f.fecha || ""),
        condicionVenta: String(f.condicion_venta || ""),
        emailTo:       String(f.email_to || ""),
        origen:        String(f.origen || ""),          // 19/11/2026: 'caja' cuando la emitió la Caja por remito
        remito:        String(f.remito_ref || ""),
        anulado
      };
    });

    return res.json({ ok: true, mes, anio, page, total: count || 0, facturas });
  } catch (err) {
    console.error("❌ [/historial]", err?.message || err);
    return res.status(500).json({ ok: false, message: err?.message || "Error al buscar historial" });
  }
});

// ================================================================
// ✅ REENVIAR EMAIL DE FACTURA
// ================================================================
app.post("/reenviar-email", async (req, res) => {
  try {
    const comprobante = String(req.body.comprobante || "").trim();
    const emailDestino = String(req.body.emailDestino || "").trim();

    if (!comprobante) return res.status(400).json({ ok: false, message: "Falta comprobante" });
    if (!emailDestino) return res.status(400).json({ ok: false, message: "Falta email de destino" });
    if (!resendClient) return res.status(500).json({ ok: false, message: "Resend no configurado — revisar RESEND_API_KEY" });

    // Buscar la factura en Supabase
    if (!supabase) return res.status(500).json({ ok: false, message: "Supabase no configurado" });
    const { data: rows, error: dbErr } = await supabase
      .from("facturas")
      .select("*")
      .eq("comprobante", comprobante)
      .limit(1);

    if (dbErr) throw new Error(dbErr.message);
    if (!rows || rows.length === 0) return res.status(404).json({ ok: false, message: `Comprobante ${comprobante} no encontrado` });

    const f = rows[0];
    const pdfUrl = String(f.pdfUrl || f.pdf_url || "");
    const nombre = String(f.nombreCliente || f.nombre_cliente || "Cliente");
    const cuit = String(f.cuitCliente || f.cuit_cliente || "");
    const totalNum = Number(f.total || 0);
    const cae = String(f.cae || "");

    // Descargar el PDF
    let pdfBuffer = null;
    if (pdfUrl) {
      try {
        const pdfResp = await fetch(pdfUrl);
        if (pdfResp.ok) {
          const arrayBuf = await pdfResp.arrayBuffer();
          pdfBuffer = Buffer.from(arrayBuf);
          console.log(`✅ [Reenvio] PDF descargado | bytes=${pdfBuffer.length}`);
        } else {
          console.warn(`⚠️ [Reenvio] PDF no disponible (${pdfResp.status})`);
        }
      } catch (e) {
        console.warn(`⚠️ [Reenvio] Error descargando PDF:`, e?.message);
      }
    }

    // Construir email HTML
    const subject = `Factura ${comprobante} - ${EMISOR.nombreVisible} (reenvío)`;
    const mailHtml = `
      <div style="font-family:'Segoe UI',Helvetica,Arial,sans-serif;color:#1a1a1a;max-width:600px;margin:20px auto;border:1px solid #e2e8f0;border-radius:12px;overflow:hidden;box-shadow:0 4px 6px -1px rgba(0,0,0,0.1);">
        <div style="background-color:#0f172a;padding:30px;text-align:center;">
          <h1 style="color:#ffffff;margin:0;font-size:24px;letter-spacing:1px;font-weight:900;">${safeText(EMISOR.nombreVisible)}</h1>
          <p style="color:#94a3b8;margin:5px 0 0 0;font-size:12px;text-transform:uppercase;letter-spacing:0.5px;">Comprobante Electrónico · Reenvío</p>
        </div>
        <div style="padding:30px;">
          <p style="font-size:15px;line-height:1.6;color:#334155;margin-top:0;">Estimado/a <strong>${safeText(nombre)}</strong>,</p>
          <p style="font-size:15px;line-height:1.6;color:#334155;">Le reenviamos el comprobante oficial correspondiente a su última operación.</p>
          <div style="background-color:#f8fafc;border:1px solid #e2e8f0;border-radius:8px;padding:20px;margin:25px 0;border-left:4px solid #3b82f6;">
            <h3 style="margin:0 0 10px 0;font-size:14px;color:#0f172a;text-transform:uppercase;">Datos del Comprobante</h3>
            <div style="font-size:13px;color:#475569;line-height:1.8;">
              <div><strong>Comprobante:</strong> ${safeText(comprobante)}</div>
              <div><strong>CUIT:</strong> ${safeText(cuit)}</div>
              <div><strong>CAE:</strong> ${safeText(cae)}</div>
              <div style="margin-top:10px;padding-top:10px;border-top:1px dashed #cbd5e1;font-size:15px;color:#0f172a;font-weight:bold;">
                Total: $ ${formatMoneyAR(totalNum)}
              </div>
            </div>
          </div>
${bloqueLinkYPagoMail([{ comprobante, link: linkPublicoFactura(pdfUrl) }], formatMoneyAR(Math.abs(totalNum)), { sinPago: /^NC/i.test(comprobante) || [3, 8, 53].includes(Number(f.cbte_tipo || f.cbteTipo || 0)) })}
          <p style="font-size:14px;color:#64748b;line-height:1.6;background:#f1f5f9;padding:12px;border-radius:6px;text-align:center;margin-top:25px;">
            📎 <strong>Importante:</strong> Adjunto a este correo encontrará el archivo PDF oficial autorizado por ARCA/AFIP.
          </p>
          <p style="font-size:15px;line-height:1.6;color:#334155;margin-top:30px;">Atentamente,<br><strong>Administración Mercado Limpio</strong></p>
        </div>
        <div style="background-color:#f1f5f9;padding:20px;text-align:center;font-size:11px;color:#64748b;border-top:1px solid #e2e8f0;">
          <p style="margin:0;">Este es un reenvío automático desde el sistema de facturación.</p>
          <p style="margin:5px 0 0 0;">Buenos Aires, Argentina</p>
        </div>
      </div>`;

    const attachments = pdfBuffer ? [{
      filename: nombreArchivoComprobante(comprobante, nombre),
      content: Buffer.isBuffer(pdfBuffer) ? pdfBuffer.toString("base64") : pdfBuffer
    }] : [];

    console.log(`🚀 [Reenvio] Enviando ${comprobante} a ${emailDestino}...`);
    const { data: sendData, error: sendError } = await resendClient.emails.send({
      from: FROM_CLIENTE,
      to: emailDestino,
      reply_to: REPLY_CLIENTE,
      subject,
      html: mailHtml,
      attachments
    });

    if (sendError) throw new Error(`Resend error: ${sendError.message || JSON.stringify(sendError)}`);
    console.log(`✅ [Reenvio] Email enviado a ${emailDestino} | id=${sendData?.id}`);

    await actualizarEstadoEmail(comprobante, "sent", "", emailDestino);

    return res.json({ ok: true, message: `Email reenviado a ${emailDestino}` });
  } catch (err) {
    console.error("❌ [/reenviar-email]", err?.message || err);
    return res.status(500).json({ ok: false, message: err?.message || "Error al reenviar email" });
  }
});

// ================================================================
// ✅ RESUMEN MENSUAL (igual que antes, ahora con datos de Supabase)
// ================================================================
function buildResumenHTMLProfesional(anio, mes, facturas) {
  const MESES = ["","Enero","Febrero","Marzo","Abril","Mayo","Junio","Julio","Agosto","Septiembre","Octubre","Noviembre","Diciembre"];
  const nombreMes = MESES[mes] || `Mes ${mes}`;
  const totalGeneral = facturas.reduce((a, f) => a + Number(f.total || 0), 0);
  const porCliente = {};
  for (const f of facturas) {
    const k = f.cuitCliente || f.cuit_cliente;
    if (!porCliente[k]) porCliente[k] = { nombre: f.nombreCliente || f.nombre_cliente, cuit: k, total: 0, cant: 0 };
    porCliente[k].total += Number(f.total || 0);
    porCliente[k].cant++;
  }
  const clientes = Object.values(porCliente).sort((a, b) => b.total - a.total);
  const fmtAR = n => new Intl.NumberFormat("es-AR", { minimumFractionDigits: 2, maximumFractionDigits: 2 }).format(Number(n || 0));
  const safe  = s => String(s || "").replace(/[<>]/g, "");

  const filasFacturas = facturas
    .sort((a, b) => String(a.fecha).localeCompare(String(b.fecha)))
    .map((f, i) => {
      const comp   = f.comprobante || `A-${String(f.puntoVenta||f.punto_venta||"").padStart(5,"0")}-${String(f.nroFactura||f.nro_factura||"").padStart(8,"0")}`;
      const nombre = f.nombreCliente || f.nombre_cliente || "";
      const cuit   = f.cuitCliente   || f.cuit_cliente   || "";
      const pdfUrl = f.pdfUrl        || f.pdf_url        || "";
      return `<tr style="background:${i % 2 === 0 ? "#ffffff" : "#f8fafc"};">
        <td style="padding:11px 14px;border-bottom:1px solid #e2e8f0;font-weight:700;color:#3b82f6;">${safe(f.fecha)}</td>
        <td style="padding:11px 14px;border-bottom:1px solid #e2e8f0;font-weight:900;font-family:monospace;">${safe(comp)}</td>
        <td style="padding:11px 14px;border-bottom:1px solid #e2e8f0;font-weight:700;">${safe(nombre)}</td>
        <td style="padding:11px 14px;border-bottom:1px solid #e2e8f0;color:#64748b;font-size:12px;">${safe(cuit)}</td>
        <td style="padding:11px 14px;border-bottom:1px solid #e2e8f0;color:#64748b;font-size:12px;font-family:monospace;">${safe(f.cae)}</td>
        <td style="padding:11px 14px;border-bottom:1px solid #e2e8f0;text-align:right;font-weight:900;font-size:15px;color:#0f172a;">$ ${fmtAR(f.total)}</td>
        <td style="padding:11px 14px;border-bottom:1px solid #e2e8f0;text-align:center;">${pdfUrl ? `<a href="${safe(pdfUrl)}" style="background:#3b82f6;color:#fff;padding:5px 12px;border-radius:6px;text-decoration:none;font-size:12px;font-weight:900;">📄 Ver</a>` : '<span style="color:#cbd5e1;">—</span>'}</td>
      </tr>`;
    }).join("");

  const filasClientes = clientes.map(c => `
    <tr>
      <td style="padding:11px 14px;border-bottom:1px solid #e2e8f0;font-weight:800;">${safe(c.nombre)}</td>
      <td style="padding:11px 14px;border-bottom:1px solid #e2e8f0;color:#64748b;font-size:12px;font-family:monospace;">${safe(c.cuit)}</td>
      <td style="padding:11px 14px;border-bottom:1px solid #e2e8f0;text-align:center;font-weight:700;">${c.cant}</td>
      <td style="padding:11px 14px;border-bottom:1px solid #e2e8f0;text-align:right;font-weight:900;color:#10b981;">$ ${fmtAR(c.total)}</td>
    </tr>`).join("");

  return `<!DOCTYPE html><html lang="es"><head><meta charset="UTF-8"/><title>Resumen ${nombreMes} ${anio}</title></head>
<body style="margin:0;padding:0;background:#0f172a;font-family:'Segoe UI',Arial,sans-serif;">
<div style="max-width:900px;margin:0 auto;padding:30px 20px;">
  <div style="background:linear-gradient(135deg,#1e3a5f 0%,#0f172a 100%);border-radius:16px 16px 0 0;padding:32px 36px;border-bottom:3px solid #3b82f6;">
    <div style="display:flex;justify-content:space-between;align-items:flex-start;">
      <div>
        <div style="font-size:11px;font-weight:900;color:#3b82f6;letter-spacing:2px;text-transform:uppercase;margin-bottom:6px;">Reporte Interno</div>
        <div style="font-size:26px;font-weight:900;color:#ffffff;">MERCADO LIMPIO</div>
        <div style="font-size:13px;color:#94a3b8;font-weight:700;margin-top:3px;">Distribuidora · Facturación Electrónica ARCA/AFIP</div>
      </div>
      <div style="text-align:right;">
        <div style="font-size:13px;color:#64748b;font-weight:700;">Período</div>
        <div style="font-size:22px;font-weight:900;color:#3b82f6;">${nombreMes}</div>
        <div style="font-size:18px;font-weight:900;color:#94a3b8;">${anio}</div>
      </div>
    </div>
  </div>
  <div style="display:flex;background:#1e293b;border-left:1px solid #334155;border-right:1px solid #334155;">
    <div style="flex:1;padding:22px 20px;text-align:center;border-right:1px solid #334155;"><div style="font-size:36px;font-weight:900;color:#3b82f6;">${facturas.length}</div><div style="font-size:12px;color:#94a3b8;font-weight:700;margin-top:4px;text-transform:uppercase;letter-spacing:1px;">Facturas emitidas</div></div>
    <div style="flex:2;padding:22px 20px;text-align:center;border-right:1px solid #334155;"><div style="font-size:32px;font-weight:900;color:#10b981;">$ ${fmtAR(totalGeneral)}</div><div style="font-size:12px;color:#94a3b8;font-weight:700;margin-top:4px;text-transform:uppercase;letter-spacing:1px;">Total facturado del mes</div></div>
    <div style="flex:1;padding:22px 20px;text-align:center;"><div style="font-size:36px;font-weight:900;color:#f59e0b;">${clientes.length}</div><div style="font-size:12px;color:#94a3b8;font-weight:700;margin-top:4px;text-transform:uppercase;letter-spacing:1px;">Clientes distintos</div></div>
  </div>
  <div style="background:#ffffff;border-left:1px solid #e2e8f0;border-right:1px solid #e2e8f0;">
    <div style="background:#1e293b;padding:16px 20px;"><div style="font-size:13px;font-weight:900;color:#ffffff;letter-spacing:0.5px;">📋 DETALLE COMPLETO DE FACTURAS</div></div>
    <div style="overflow-x:auto;"><table style="width:100%;border-collapse:collapse;font-size:13px;color:#334155;">
      <thead><tr style="background:#f1f5f9;"><th style="padding:12px 14px;text-align:left;font-size:11px;text-transform:uppercase;letter-spacing:0.5px;color:#475569;">Fecha</th><th style="padding:12px 14px;text-align:left;font-size:11px;text-transform:uppercase;color:#475569;">Comprobante</th><th style="padding:12px 14px;text-align:left;font-size:11px;text-transform:uppercase;color:#475569;">Cliente</th><th style="padding:12px 14px;text-align:left;font-size:11px;text-transform:uppercase;color:#475569;">CUIT</th><th style="padding:12px 14px;text-align:left;font-size:11px;text-transform:uppercase;color:#475569;">CAE</th><th style="padding:12px 14px;text-align:right;font-size:11px;text-transform:uppercase;color:#475569;">Total</th><th style="padding:12px 14px;text-align:center;font-size:11px;text-transform:uppercase;color:#475569;">PDF</th></tr></thead>
      <tbody>${filasFacturas || `<tr><td colspan="7" style="padding:30px;text-align:center;color:#94a3b8;font-style:italic;">Sin facturas registradas este mes.</td></tr>`}</tbody>
      <tfoot><tr style="background:#0f172a;"><td colspan="5" style="padding:14px 18px;font-weight:900;color:#fff;font-size:13px;text-align:right;text-transform:uppercase;">TOTAL DEL MES</td><td style="padding:14px 18px;font-weight:900;color:#10b981;font-size:17px;text-align:right;">$ ${fmtAR(totalGeneral)}</td><td></td></tr></tfoot>
    </table></div>
  </div>
  <div style="background:#ffffff;border-left:1px solid #e2e8f0;border-right:1px solid #e2e8f0;border-top:4px solid #f1f5f9;">
    <div style="background:#1e293b;padding:16px 20px;"><div style="font-size:13px;font-weight:900;color:#ffffff;letter-spacing:0.5px;">👥 RESUMEN POR CLIENTE</div></div>
    <table style="width:100%;border-collapse:collapse;font-size:13px;color:#334155;">
      <thead><tr style="background:#f1f5f9;"><th style="padding:12px 14px;text-align:left;font-size:11px;text-transform:uppercase;color:#475569;">Cliente</th><th style="padding:12px 14px;text-align:left;font-size:11px;text-transform:uppercase;color:#475569;">CUIT</th><th style="padding:12px 14px;text-align:center;font-size:11px;text-transform:uppercase;color:#475569;">Facturas</th><th style="padding:12px 14px;text-align:right;font-size:11px;text-transform:uppercase;color:#475569;">Total</th></tr></thead>
      <tbody>${filasClientes || `<tr><td colspan="4" style="padding:20px;text-align:center;color:#94a3b8;">Sin datos.</td></tr>`}</tbody>
    </table>
  </div>
  <div style="background:#1e293b;border-radius:0 0 16px 16px;padding:18px 28px;text-align:center;border:1px solid #334155;border-top:none;">
    <div style="font-size:11px;color:#475569;font-weight:700;">Reporte generado automáticamente · Sistema Mercado Limpio · ARCA/AFIP</div>
    <div style="font-size:11px;color:#334155;margin-top:4px;">Solo para uso interno — distribuidoramercadolimpio@gmail.com</div>
  </div>
</div></body></html>`;
}

async function enviarResumenMensual(anioForzar, mesForzar, toForzar) {
  const hoy  = new Date(Date.now() - 3 * 60 * 60 * 1000);
  const anio = anioForzar || (hoy.getUTCMonth() === 0 ? hoy.getUTCFullYear() - 1 : hoy.getUTCFullYear());
  const mes  = mesForzar  || (hoy.getUTCMonth() === 0 ? 12 : hoy.getUTCMonth());
  const MESES = ["","Enero","Febrero","Marzo","Abril","Mayo","Junio","Julio","Agosto","Septiembre","Octubre","Noviembre","Diciembre"];
  const facturas     = await leerFacturasDelMes(anio, mes);
  const totalGeneral = facturas.reduce((a, f) => a + Number(f.total || 0), 0);
  const fmtAR        = n => new Intl.NumberFormat("es-AR", { minimumFractionDigits: 2, maximumFractionDigits: 2 }).format(Number(n || 0));
  console.log(`📊 [Resumen] ${MESES[mes]} ${anio}: ${facturas.length} facturas | $ ${fmtAR(totalGeneral)}`);
  const htmlMail  = buildResumenHTMLProfesional(anio, mes, facturas);
  const subject   = `📊 Resumen ${MESES[mes]} ${anio} — ${facturas.length} facturas | $ ${fmtAR(totalGeneral)}`;
  const toAddress = toForzar || (process.env.RESEND_API_KEY ? "santamariapablodaniel@gmail.com" : "distribuidoramercadolimpio@gmail.com");
  if (!resendClient) throw new Error("Resend no configurado — revisar RESEND_API_KEY en variables de entorno");
  const { error: resumenError } = await resendClient.emails.send({ from: "Mercado Limpio <ventas@mercadolimpio.ar>", to: toAddress, subject, html: htmlMail });
  if (resumenError) throw new Error(`Resend error: ${resumenError.message || JSON.stringify(resumenError)}`);
  console.log(`✅ [Resumen] Enviado vía Resend a ${toAddress}`);
}

let _ultimoResumenEnviado = null;
setInterval(async () => {
  try {
    const ahora = new Date(Date.now() - 3 * 60 * 60 * 1000);
    const dia = ahora.getUTCDate(), hora = ahora.getUTCHours();
    const clave = `${ahora.getUTCFullYear()}-${String(ahora.getUTCMonth() + 1).padStart(2, "0")}`;
    if (dia === 1 && hora === 8 && _ultimoResumenEnviado !== clave) {
      _ultimoResumenEnviado = clave;
      console.log(`🗓️  [Cron] Enviando resumen mensual...`);
      await enviarResumenMensual();
    }
  } catch (e) { console.error("❌ [Cron]", e?.message || e); }
}, 30 * 60 * 1000).unref?.();

console.log("🗓️  [Cron] Resumen mensual activado → 1° de cada mes a las 08:00 AR");

app.get("/admin/test-resumen", async (req, res) => {
  if (req.query.token !== "mercadolimpio") return res.status(401).send("No autorizado.");
  try {
    const anio = req.query.anio ? Number(req.query.anio) : null;
    const mes  = req.query.mes  ? Number(req.query.mes)  : null;
    const to   = req.query.to   ? String(req.query.to)   : null;
    await enviarResumenMensual(anio, mes, to);
    res.send("✅ Resumen enviado" + (to ? ` a ${to}` : ""));
  } catch (e) { res.status(500).send("❌ Error: " + (e?.message || e)); }
});

// ── POST /enviar-resumen ────────────────────────────────────────
// Envía el resumen mensual desde la app a uno o más destinatarios.
// Body: { mes, anio, destinatarios: ["email1@...", "email2@..."] }
app.post("/enviar-resumen", async (req, res) => {
  try {
    if (!resendClient) return res.status(503).json({ ok: false, message: "Email no configurado en el servidor" });
    const mes  = Number(req.body.mes)  || new Date().getMonth() + 1;
    const anio = Number(req.body.anio) || new Date().getFullYear();
    const destinatarios = (Array.isArray(req.body.destinatarios) ? req.body.destinatarios : [])
      .map(e => String(e || "").trim())
      .filter(e => e.includes("@") && e.includes("."))
      .slice(0, 5);
    if (destinatarios.length === 0)
      return res.status(400).json({ ok: false, message: "Sin destinatarios válidos. Enviá al menos un email." });

    const MESES_NOM = ["","Enero","Febrero","Marzo","Abril","Mayo","Junio","Julio","Agosto","Septiembre","Octubre","Noviembre","Diciembre"];
    const facturas     = await leerFacturasDelMes(anio, mes);
    const totalGeneral = facturas.reduce((a, f) => a + Number(f.total || 0), 0);
    const fmtAR        = n => new Intl.NumberFormat("es-AR", { minimumFractionDigits: 2, maximumFractionDigits: 2 }).format(Number(n || 0));
    const htmlMail = buildResumenHTMLProfesional(anio, mes, facturas);
    const subject  = `📊 Resumen ${MESES_NOM[mes]} ${anio} — ${facturas.length} comprobantes | $ ${fmtAR(totalGeneral)}`;

    const resultados = [];
    for (const to of destinatarios) {
      try {
        const { error } = await resendClient.emails.send({
          from: "Mercado Limpio <ventas@mercadolimpio.ar>",
          to, subject, html: htmlMail
        });
        if (error) throw new Error(error.message || JSON.stringify(error));
        resultados.push({ email: to, ok: true });
        console.log(`✅ [/enviar-resumen] Enviado a ${to}`);
      } catch (emailErr) {
        console.warn(`⚠️ [/enviar-resumen] Error enviando a ${to}:`, emailErr?.message);
        resultados.push({ email: to, ok: false, error: emailErr?.message || "Error desconocido" });
      }
    }

    const alguno = resultados.some(r => r.ok);
    return res.json({ ok: alguno, resultados, mes, anio, facturas: facturas.length, monto: totalGeneral });
  } catch (err) {
    console.error("❌ [/enviar-resumen]", err?.message || err);
    return res.status(500).json({ ok: false, message: err?.message || "Error al enviar resumen" });
  }
});

// ================================================================
// ✅ ANULACIÓN CON NOTA DE CRÉDITO ASOCIADA
// ================================================================

const NC_TIPO_MAP = {
  1: 3,    // Factura A  -> Nota de Crédito A
  6: 8,    // Factura B  -> Nota de Crédito B
  11: 13,  // Factura C  -> Nota de Crédito C
  51: 53   // Factura M  -> Nota de Crédito M
};

function inferCbteTipoFromComprobante(comp = "") {
  const s = String(comp || "").toUpperCase().replace(/^FA-/, "");
  if (s.startsWith("NC-M")) return 53;
  if (s.startsWith("NC-B")) return 8;
  if (s.startsWith("NC-")) return 3;
  if (s.startsWith("A-")) return 1;
  if (s.startsWith("M-")) return 51;
  if (s.startsWith("B-")) return 6;
  if (s.startsWith("C-")) return 11;
  return CBTE_TIPO_REAL;
}

function inferNcTipoFromOriginal(originalCbteTipo) {
  return NC_TIPO_MAP[Number(originalCbteTipo)] || NC_TIPO_MAP[CBTE_TIPO_REAL];
}

// Rótulo del extracto: "A-00005-00000001" / "M-00005-00000632"
function labelExtracto(cbteTipo, pv, nro) {
  return `${infoTipoCbte(cbteTipo).letra}-${pad(pv, 5)}-${pad(nro, 8)}`;
}

function buildComprobanteLabelByTipo(cbteTipo, pv, nro) {
  const map = {
    1: "FA-A",
    3: "NC-A",
    6: "FA-B",
    8: "NC-B",
    11: "FA-C",
    13: "NC-C",
    51: "FA-M",
    53: "NC-M"
  };
  const pref = map[Number(cbteTipo)] || "CBTE";
  return `${pref}-${pad(pv, 5)}-${pad(nro, 8)}`;
}

async function buscarComprobanteGuardado({ comprobante, pv, nro, tipo }) {
  const compNorm = String(comprobante || "").trim();

  if (supabase) {
    try {
      let data = null;
      let error = null;

      if (compNorm) {
        const q = await supabase
          .from("facturas")
          .select("*")
          .eq("comprobante", compNorm)
          .limit(1)
          .maybeSingle();
        data = q.data;
        error = q.error;
      } else if (pv && nro) {
        // El mismo PV+nro existe en la serie M (histórica) y en la A: priorizar el tipo pedido
        const q = await supabase
          .from("facturas")
          .select("*")
          .eq("punto_venta", Number(pv))
          .eq("nro_factura", Number(nro))
          .eq("cbte_tipo", Number(tipo || CBTE_TIPO_REAL))
          .limit(1)
          .maybeSingle();
        data = q.data;
        error = q.error;
        if (!data && !error && !tipo) {
          const q2 = await supabase
            .from("facturas")
            .select("*")
            .eq("punto_venta", Number(pv))
            .eq("nro_factura", Number(nro))
            .gt("total", 0)
            .limit(1)
            .maybeSingle();
          data = q2.data;
          error = q2.error;
        }
      }

      if (error) throw error;
      if (data) {
        return {
          ...data,
          nroFactura: data.nro_factura,
          puntoVenta: data.punto_venta,
          cuitCliente: data.cuit_cliente,
          nombreCliente: data.nombre_cliente,
          condicionVenta: data.condicion_venta,
          pdfUrl: data.pdf_url,
          cbteTipo: Number(data.cbte_tipo || inferCbteTipoFromComprobante(data.comprobante))
        };
      }
    } catch (e) {
      console.error("❌ [NC] Error buscando comprobante en Supabase:", e?.message || e);
    }
  }

  if (!fs.existsSync(DB_FACTURAS)) return null;

  const rows = fs.readFileSync(DB_FACTURAS, "utf-8")
    .split("\n")
    .filter(Boolean)
    .map(l => { try { return JSON.parse(l); } catch { return null; } })
    .filter(Boolean);

  let found = null;

  if (compNorm) {
    found = rows.find(r => String(r.comprobante || "").trim() === compNorm) || null;
  } else if (pv && nro) {
    found = rows.find(r =>
      Number(r.puntoVenta || r.punto_venta) === Number(pv) &&
      Number(r.nroFactura || r.nro_factura) === Number(nro)
    ) || null;
  }

  if (!found) return null;

  return {
    ...found,
    nroFactura: found.nroFactura || found.nro_factura,
    puntoVenta: found.puntoVenta || found.punto_venta,
    cuitCliente: found.cuitCliente || found.cuit_cliente,
    nombreCliente: found.nombreCliente || found.nombre_cliente,
    condicionVenta: found.condicionVenta || found.condicion_venta,
    pdfUrl: found.pdfUrl || found.pdf_url,
    cbteTipo: Number(found.cbteTipo || found.cbte_tipo || inferCbteTipoFromComprobante(found.comprobante))
  };
}

async function guardarComprobanteGeneralEnDB({
  comprobante,
  cbteTipo,
  cuitCliente,
  nombreCliente,
  domicilio,
  nro,
  pv,
  cae,
  impTotal,
  pdfPublicUrl,
  condicionVenta,
  fecha,
  items,
  emailAEnviar = "",
  emailStatus = "pending",
  emailError = "",
  referenciaBancaria = "",
  fechaTransferenciaBanco = "",
  origen = "",            // 21/12/2026: NC desde la Caja (caja-nc~remito~op~nc interna)
  remitoRef = ""
}) {
  const registro = {
    timestamp: new Date().toISOString(),
    fecha,
    anio: Number(String(fecha).split("-")[0]),
    mes: Number(String(fecha).split("-")[1]),
    comprobante: String(comprobante || ""),
    cbte_tipo: Number(cbteTipo || 0),
    nro_factura: Number(nro || 0),
    punto_venta: Number(pv || 0),
    cae: String(cae || ""),
    cuit_cliente: String(cuitCliente || ""),
    nombre_cliente: String(nombreCliente || ""),
    domicilio: String(domicilio || ""),
    condicion_venta: String(condicionVenta || ""),
    total: Number(impTotal || 0),
    pdf_url: String(pdfPublicUrl || ""),
    email_to: String(emailAEnviar || ""),
    email_status: String(emailStatus || "pending"),
    email_error: String(emailError || ""),
    items: JSON.stringify(Array.isArray(items) ? items : []),
    ...(referenciaBancaria    ? { referencia_bancaria:      String(referenciaBancaria) }    : {}),
    ...(fechaTransferenciaBanco ? { fecha_transferencia_banco: String(fechaTransferenciaBanco) } : {}),
    ...(origen    ? { origen: String(origen) }         : {}),
    ...(remitoRef ? { remito_ref: String(remitoRef) }  : {})
  };

  if (supabase) {
    try {
      const { error } = await supabase
        .from("facturas")
        .upsert([registro], { onConflict: "comprobante" });

      if (error) throw error;
      if (DEBUG) log("✅ [Supabase] Comprobante guardado:", registro.comprobante);
    } catch (e) {
      console.error("❌ [Supabase] Error guardando comprobante general:", e?.message || e);
      _guardarEnArchivoLocal(registro);
    }
  } else {
    _guardarEnArchivoLocal(registro);
  }

  return registro.comprobante;
}

async function marcarComprobanteComoAnulado(comprobanteOriginal, ncComprobante, ncCae) {
  if (!supabase) return;

  try {
    const payload = {
      email_error: `ANULADA POR ${ncComprobante} | CAE ${ncCae}`
    };

    const { error } = await supabase
      .from("facturas")
      .update(payload)
      .eq("comprobante", comprobanteOriginal);

    if (error) throw error;
  } catch (e) {
    console.error("❌ [Supabase] Error marcando anulación:", e?.message || e);
  }
}

function buildNotaCreditoHtml({
  emisor,
  receptor,
  fechaISO,
  pv,
  nro,
  cae,
  caeVtoISO,
  qrDataUrl,
  total,
  originalComprobante,
  originalCae,
  motivo,
  cbteTipo = NC_TIPO_MAP[CBTE_TIPO_REAL],
  items = null,            // 21/12/2026: renglones reales (NC parcial desde la Caja); sin ellos, el renglón «Anulación de …» de siempre
  condicionVenta = ""
}) {
  const tipoInfo = infoTipoCbte(cbteTipo);
  const condIdRec = CONDICION_IVA_ID_POR_TXT[receptor?.condicionIVA];
  // Mismos importes que se informan a ARCA en la NC (neto = total / 1,21)
  const totalNum = Number(total || 0);
  const neto = round2(totalNum / 1.21);
  const iva = round2(totalNum - neto);
  return renderComprobanteHtml({
    preview: false,
    tipo: { letra: tipoInfo.letra, cod: tipoInfo.cod, nombre: tipoInfo.nombre, esB: tipoInfo.letra === "B", esNC: true },
    emisor: { ...datosEmisorPdf(), nombreVisible: emisor?.nombreVisible || EMISOR.nombreVisible },
    comprobante: { pv: pad(pv, 5), nro: pad(nro, 8), fecha: fechaAR(fechaISO), cae: cae || "", caeVto: caeVtoISO ? fechaAR(caeVtoISO) : "", qr: qrDataUrl || "" },
    receptor: {
      cuit: receptor?.cuit || "",
      nombre: receptor?.nombre || "",
      condicionIVA: receptor?.condicionIVA || "",
      condicionVenta: condicionVenta || "Anulación mediante nota de crédito",
      domicilios: [{ etiqueta: "Domicilio", valor: String(receptor?.domicilioAfip || receptor?.domicilioRemito || "Domicilio no informado") }],
    },
    asociado: { comprobante: originalComprobante || "", cae: originalCae || "", motivo: motivo || "Anulación por error / duplicación" },
    items: Array.isArray(items) && items.length ? items : [{
      descripcion: `Anulación de ${originalComprobante || "comprobante"}`,
      cantidad: 1, precioNeto: neto, subtotalNeto: neto, precioConIva: totalNum, subtotalConIva: totalNum,
    }],
    totales: { neto, iva, total: totalNum, descuento: null },
    leyendas: leyendasComprobante(cbteTipo, condIdRec),
  });
}

app.post("/anular-comprobante", async (req, res) => {
  try {
    const comprobanteOriginal = String(req.body.comprobante || "").trim();
    const pvOriginal = Number(req.body.puntoVenta || 0);
    const nroOriginal = Number(req.body.nroFactura || 0);
    const motivo = String(req.body.motivo || "Anulación por error / comprobante duplicado").trim();

    if (!comprobanteOriginal && (!pvOriginal || !nroOriginal)) {
      return res.status(400).json({
        ok: false,
        message: "Debés informar comprobante o puntoVenta + nroFactura"
      });
    }

    const tipoPedido = Number(req.body.cbteTipo || 0) || (comprobanteOriginal ? inferCbteTipoFromComprobante(comprobanteOriginal) : 0);
    let original = await buscarComprobanteGuardado({
      comprobante: comprobanteOriginal,
      pv: pvOriginal,
      nro: nroOriginal,
      tipo: tipoPedido || undefined
    });

    // Si no está en Supabase, creamos un objeto mínimo y consultamos padrón ARCA
    if (!original) {
      console.log("⚠️ Comprobante no en base, procediendo con datos manuales e integrando Padrón ARCA...");
      
      const cuitManual = onlyDigits(req.body.cuitCliente);
      let datosPadron = { nombre: "Cliente Externo", domicilioAfip: "" };

      // Buscamos en el padrón de AFIP/ARCA usando el CUIT que pusiste en el modal
      if (cuitManual && cuitManual.length === 11) {
        datosPadron = await getReceptorDesdePadron(cuitManual);
      }

      original = {
        puntoVenta: pvOriginal || 5,
        nroFactura: nroOriginal,
        cuitCliente: cuitManual,
        nombreCliente: datosPadron.nombre, // ¡Acá toma el nombre real de AFIP!
        domicilio: datosPadron.domicilioAfip, // ¡Acá toma el domicilio de AFIP!
        total: req.body.montoTotal || 0,
        // Fuera de la base sólo pueden quedar comprobantes viejos (serie M)
        cbteTipo: tipoPedido || 51
      };

      if (!original.nroFactura || !original.total || !original.cuitCliente) {
        return res.status(400).json({
          ok: false,
          message: "Para facturas antiguas no registradas, debés indicar Nro, CUIT y Monto Total en el modal."
        });
      }
    }

    const cbteTipoOriginal = Number(original.cbteTipo || CBTE_TIPO_REAL);
    const cbteTipoNC = inferNcTipoFromOriginal(cbteTipoOriginal);

    // La NC no se bloquea por padrón (anula algo ya emitido): sólo se ajusta la condición a la clase
    const recNC = await getReceptorDesdePadron(original.cuitCliente);
    const condIvaNC = condicionIvaParaNC(recNC, cbteTipoNC);

    console.log(`🔍 [NC] Buscando PV para NC tipo ${cbteTipoNC} (original tipo ${cbteTipoOriginal})...`);
    const pvNc = await getPtoVentaSeguro();
    console.log(`🔍 [NC] PV obtenido: ${pvNc}`);

    // Acá tomamos la fecha que pongas en el modal, sino usa la de hoy
    const fecha = req.body.fechaNC || todayISO();
    const cbteFch = yyyymmdd(fecha);

    const totalOriginal = Math.abs(Number(original.total || 0));
    if (!(totalOriginal > 0)) {
      return res.status(400).json({
        ok: false,
        message: "El comprobante original no tiene un total válido para anular"
      });
    }

    console.log(`🔍 [NC] CUIT ${original.cuitCliente} | Total $${totalOriginal} | Fecha ${fecha}`);
    const impNeto = round2(totalOriginal / 1.21);
    const impIVA = round2(totalOriginal - impNeto);

    // ── Crear NC con retry ante 10016 / HTTP 400 del SDK ────────────
    // El proxy api.afipsdk.com devuelve HTTP 400 cuando AFIP rechaza
    // el número de comprobante (10016). Re-consultamos el número real
    // y reintentamos hasta 2 veces con 800 ms de espera.
    let nroNC, result;
    for (let intento = 0; intento <= 2; intento++) {
      console.log(`🔍 [NC] getLastVoucher(pv=${pvNc}, tipo=${cbteTipoNC}) intento ${intento}...`);
      nroNC = (await afip.ElectronicBilling.getLastVoucher(pvNc, cbteTipoNC)) + 1;
      console.log(`🔍 [NC] nroNC calculado: ${nroNC}`);
      const vd = {
        CantReg: 1,
        PtoVta: pvNc,
        CbteTipo: cbteTipoNC,
        Concepto: 1,
        DocTipo: 80,
        DocNro: Number(original.cuitCliente),
        CbteDesde: nroNC,
        CbteHasta: nroNC,
        CbteFch: cbteFch,
        ImpTotal: totalOriginal,
        ImpTotConc: 0,
        ImpNeto: impNeto,
        ImpOpEx: 0,
        ImpIVA: impIVA,
        ImpTrib: 0,
        MonId: "PES",
        MonCotiz: 1,
        Iva: [{ Id: 5, BaseImp: impNeto, Importe: impIVA }],
        CondicionIVAReceptorId: condIvaNC,  // RG 5.616
        CbtesAsoc: [{
          Tipo: cbteTipoOriginal,
          PtoVta: Number(original.puntoVenta),
          Nro: Number(original.nroFactura)
        }]
      };
      try {
        result = await afip.ElectronicBilling.createVoucher(vd);
        console.log(`✅ [NC] createVoucher OK | CAE: ${result.CAE} | nro: ${nroNC}`);
        break; // éxito
      } catch (ncErr) {
        const msg = String(ncErr?.message || "");
        console.error(`❌ [NC] createVoucher falló intento ${intento}: "${msg}"`);
        const es400o10016 = msg.includes("400") || msg.includes("10016");
        if (intento < 2 && es400o10016) {
          console.warn(`⚠️ [AFIP NC] intento ${intento + 1}/2 (${msg.slice(0, 80)}), reintentando...`);
          await new Promise(r => setTimeout(r, 800));
          continue;
        }
        throw ncErr;
      }
    }

    // Guardar en DB ANTES del PDF — si el PDF falla la NC queda registrada igual
    const ncComprobante = buildComprobanteLabelByTipo(cbteTipoNC, pvNc, nroNC);
    await guardarComprobanteGeneralEnDB({
      comprobante: ncComprobante,
      cbteTipo: cbteTipoNC,
      cuitCliente: original.cuitCliente,
      nombreCliente: original.nombreCliente,
      domicilio: original.domicilio || "",
      nro: nroNC,
      pv: pvNc,
      cae: result.CAE,
      impTotal: -totalOriginal,
      pdfPublicUrl: "",
      condicionVenta: `ANULACIÓN / NC ASOCIADA A ${original.comprobante || buildComprobanteLabelByTipo(cbteTipoOriginal, original.puntoVenta, original.nroFactura)}`,
      fecha,
      items: [{
        descripcion: `Anulación de ${original.comprobante || buildComprobanteLabelByTipo(cbteTipoOriginal, original.puntoVenta, original.nroFactura)}`,
        cantidad: 1,
        precio_con_iva: totalOriginal,
        subtotal_con_iva: totalOriginal
      }],
      emailAEnviar: original.email_to || DEFAULT_EMAIL
    });
    await marcarComprobanteComoAnulado(
      original.comprobante || buildComprobanteLabelByTipo(cbteTipoOriginal, original.puntoVenta, original.nroFactura),
      ncComprobante,
      result.CAE
    );
    console.log(`✅ [NC] Guardada en DB: ${ncComprobante} | CAE: ${result.CAE}`);

    const qrPayload = {
      ver: 1,
      fecha,
      cuit: CUIT_DISTRIBUIDORA,
      ptoVta: pvNc,
      tipoCmp: cbteTipoNC,
      nroCmp: nroNC,
      importe: totalOriginal,
      moneda: "PES",
      ctz: 1,
      tipoDocRec: 80,
      nroDocRec: Number(original.cuitCliente),
      tipoCodAut: "E",
      codAut: Number(result.CAE)
    };

    const qrDataUrl = await QRCode.toDataURL(
      `https://www.arca.gob.ar/fe/qr/?p=${Buffer.from(JSON.stringify(qrPayload)).toString("base64")}`,
      { margin: 2, width: 360 }
    );

    const htmlNC = buildNotaCreditoHtml({
      emisor: EMISOR,
      receptor: {
        cuit: original.cuitCliente,
        nombre: original.nombreCliente,
        domicilioAfip: original.domicilio || recNC.domicilioAfip || "",
        condicionIVA: CONDICION_IVA_TXT[condIvaNC]
      },
      fechaISO: fecha,
      pv: pvNc,
      nro: nroNC,
      cae: result.CAE,
      caeVtoISO: result.CAEFchVto,
      qrDataUrl,
      total: totalOriginal,
      originalComprobante: original.comprobante || buildComprobanteLabelByTipo(cbteTipoOriginal, original.puntoVenta, original.nroFactura),
      originalCae: original.cae || "",
      motivo,
      cbteTipo: cbteTipoNC
    });

    // ── PDF es opcional: si falla, la NC ya está guardada en DB ─────
    let pdfPublicUrl = "";
    let pdfBuffer = null; // fuera del try para que el email lo pueda usar
    try {
      pdfBuffer = await crearPdfLocal(htmlNC, `NC_${pad(pvNc, 5)}-${pad(nroNC, 8)}`);
      pdfPublicUrl = await savePublicPdf(pdfBuffer, `NC_${pad(pvNc, 5)}-${pad(nroNC, 8)}`);
      if (supabase && pdfPublicUrl) {
        await supabase.from("facturas").update({ pdf_url: pdfPublicUrl }).eq("comprobante", ncComprobante);
      }
      console.log(`✅ [NC] PDF generado y guardado: ${pdfPublicUrl}`);
    } catch (pdfErr) {
      console.warn(`⚠️ [NC] PDF falló (NC igual guardada): ${pdfErr?.message || pdfErr}`);
    }

    // ── Email NC vía Resend / Gmail (Sincrónico) ──
    const emailDestino = String(original.email_to || DEFAULT_EMAIL).trim();
    let ncEmailSent = false;

    if (emailDestino) {
      try {
        const subjectNC = `Nota de Crédito ${ncComprobante} - ${EMISOR.nombreVisible}`;
        const originalCompText = original.comprobante || buildComprobanteLabelByTipo(cbteTipoOriginal, original.puntoVenta, original.nroFactura);
        
        // NUEVO DISEÑO HTML PROFESIONAL Y LIMPIO (Tonos azules y grises)
        const mailHtmlNC = `
          <div style="font-family: 'Segoe UI', Helvetica, Arial, sans-serif; color: #1a1a1a; max-width: 600px; margin: 20px auto; border: 1px solid #e2e8f0; border-radius: 12px; overflow: hidden; box-shadow: 0 4px 6px -1px rgba(0, 0, 0, 0.1);">
            <div style="background-color: #0f172a; padding: 30px; text-align: center;">
              <h1 style="color: #ffffff; margin: 0; font-size: 24px; letter-spacing: 1px; font-weight: 900;">${safeText(EMISOR.nombreVisible)}</h1>
              <p style="color: #94a3b8; margin: 5px 0 0 0; font-size: 12px; text-transform: uppercase; letter-spacing: 0.5px;">Comprobante de Ajuste (Anulación)</p>
            </div>
            
            <div style="padding: 30px;">
              <p style="font-size: 15px; line-height: 1.6; color: #334155; margin-top: 0;">Estimado/a <strong>${safeText(original.nombreCliente)}</strong>,</p>
              <p style="font-size: 15px; line-height: 1.6; color: #334155;">
                Le informamos que se ha generado una <strong>Nota de Crédito</strong> a su favor. Este documento legal anula o ajusta el comprobante emitido anteriormente.
              </p>
              
              <div style="background-color: #f8fafc; border: 1px solid #e2e8f0; border-radius: 8px; padding: 20px; margin: 25px 0; border-left: 4px solid #3b82f6;">
                <h3 style="margin: 0 0 10px 0; font-size: 14px; color: #0f172a; text-transform: uppercase;">Detalle de la operación</h3>
                <div style="font-size: 13px; color: #475569; line-height: 1.8;">
                  <div><strong>Razón Social:</strong> ${safeText(original.nombreCliente)}</div>
                  <div><strong>CUIT:</strong> ${safeText(original.cuitCliente)}</div>
                  ${original.domicilio ? `<div><strong>Domicilio Fiscal:</strong> ${safeText(original.domicilio)}</div>` : ""}
                  <div><strong>Comprobante Original:</strong> ${safeText(originalCompText)}</div>
                  <div><strong>Nota de Crédito:</strong> <span style="color: #0f172a; font-weight: bold;">${safeText(ncComprobante)}</span></div>
                  <div><strong>Motivo:</strong> ${safeText(motivo)}</div>
                  <div style="margin-top: 10px; padding-top: 10px; border-top: 1px dashed #cbd5e1; font-size: 15px; color: #0f172a;">
                    <strong>Total Ajustado:</strong> $ ${formatMoneyAR(totalOriginal)}
                  </div>
                </div>
              </div>
              
              <p style="font-size: 14px; color: #64748b; line-height: 1.6; background: #f1f5f9; padding: 12px; border-radius: 6px; text-align: center;">
                📎 <strong>Importante:</strong> Adjunto a este correo encontrará el archivo PDF oficial autorizado por ARCA/AFIP.
              </p>
              
              <p style="font-size: 15px; line-height: 1.6; color: #334155; margin-top: 30px;">
                Atentamente,<br>
                <strong>Administración Mercado Limpio</strong>
              </p>
            </div>
            
            <div style="background-color: #f1f5f9; padding: 20px; text-align: center; font-size: 11px; color: #64748b; border-top: 1px solid #e2e8f0;">
              <p style="margin: 0;">Este es un envío automático desde el sistema de facturación.</p>
              <p style="margin: 5px 0 0 0;">Buenos Aires, Argentina</p>
            </div>
          </div>`;

        if (!resendClient) throw new Error("Resend no configurado — revisar RESEND_API_KEY en variables de entorno");
        console.log("🚀 [NC] Enviando vía Resend API...");
        const { data: ncResendData, error: ncResendError } = await resendClient.emails.send({
          from: FROM_CLIENTE,
          to: emailDestino,
          reply_to: REPLY_CLIENTE,
          subject: subjectNC,
          html: mailHtmlNC,
          attachments: pdfBuffer?.length ? [{
            filename: nombreArchivoComprobante(ncComprobante, original.nombreCliente),
            content: pdfBuffer.toString("base64")
          }] : []
        });
        if (ncResendError) throw new Error(`Resend error: ${ncResendError.message || JSON.stringify(ncResendError)}`);
        ncEmailSent = true;
        await actualizarEstadoEmail(ncComprobante, "sent", "", emailDestino);
        console.log(`✅ [NC] Email enviado a ${emailDestino} | id=${ncResendData?.id}`);
      } catch (mailErr) {
        await actualizarEstadoEmail(ncComprobante, "failed", mailErr?.message, emailDestino);
        console.error("⚠️ [NC] Falló envío de mail:", mailErr?.message);
      }
    }

    return res.json({
      ok: true,
      message: `Nota de Crédito emitida correctamente.${ncEmailSent ? ` Email enviado a ${emailDestino}.` : " ⚠️ Email no enviado."}`,
      original: {
        comprobante: original.comprobante,
        cae: original.cae,
        total: Number(original.total || 0)
      },
      notaCredito: {
        comprobante: ncComprobante,
        puntoVenta: pvNc,
        nroFactura: nroNC,
        cae: result.CAE,
        total: totalOriginal,
        pdfUrl: pdfPublicUrl
      }
    });

  } catch (err) {
    console.error("❌ [/anular-comprobante]", err?.message || err);
    return res.status(500).json({
      ok: false,
      message: err?.message || "Error al anular comprobante"
    });
  }
});

// ================================================================
// MÓDULO EXTRACTO BANCARIO — Catálogo + algoritmo + endpoints
// ================================================================

const CATALOGO_MAKE = [
  { desc: "Make trapo piso blanco profesional", precio: 5200 },
  { desc: "Make trapo piso nido abeja blanco", precio: 5500 },
  { desc: "Make trapo piso gris suave", precio: 4900 },
  { desc: "Make trapo rayado", precio: 4800 },
  { desc: "Make franela naranja", precio: 3200 },
  { desc: "Make paño microfibra", precio: 3600 },
  { desc: "Make paño amarillo x 3 un", precio: 4100 },
  { desc: "Make rejilla americana", precio: 3100 },
  { desc: "Make rejilla cocina", precio: 2900 },
  { desc: "Make rejilla multicolor rayadita", precio: 2600 },
  { desc: "Make rejilla toalla color", precio: 2800 },
  { desc: "Make esponja acero 12 gr", precio: 2100 },
  { desc: "Make esponja acero 15 gr", precio: 2400 },
  { desc: "Make esponja bronce 12 gr", precio: 2300 },
  { desc: "Make fibra esponja c/salvauñas", precio: 2800 },
  { desc: "Make fibra esponja lisa", precio: 2400 },
  { desc: "Make fibra esponja x 3 un", precio: 6500 },
  { desc: "Make esponja fibra extra fuerte rosa", precio: 2600 },
  { desc: "Make balde 13 Lts", precio: 12500 },
  { desc: "Make balde 17 Lts", precio: 15800 },
  { desc: "Make balde traslucido 10 lt", precio: 9200 },
  { desc: "Make balde plastico 11 L", precio: 8800 },
  { desc: "Make bolsa consorcio 60 x 90", precio: 3500 },
  { desc: "Make bolsa consorcio 80 x 110", precio: 4800 },
  { desc: "Make bolsa consorcio 90 x 120", precio: 5800 },
  { desc: "Make bolsa de residuos 45 x 60 en rollo", precio: 2900 },
  { desc: "Make bolsa residuo 50 x 70", precio: 3200 },
  { desc: "Make guante classic M", precio: 4200 },
  { desc: "Make guante classic G", precio: 4500 },
  { desc: "Make guante soft M", precio: 5100 },
  { desc: "Make guante soft G", precio: 5400 },
  { desc: "Make escoba recta exterior", precio: 7800 },
  { desc: "Make escobillon 5 hileras", precio: 8500 },
  { desc: "Make escobillon 6 hileras", precio: 9200 },
  { desc: "Make escobillon Black", precio: 9800 },
  { desc: "Make secador doble goma 34cm", precio: 6800 },
  { desc: "Make secador doble goma 41cm", precio: 7900 },
  { desc: "Make secador Gold", precio: 8200 },
  { desc: "Make lampazo algodon blanco", precio: 9800 },
  { desc: "Make lampazo microfibra bicolor", precio: 12500 },
  { desc: "Make lampazo sintetico", precio: 11200 },
  { desc: "Make pulverizador 1 lts", precio: 5600 },
  { desc: "Make pulverizador 750 cc", precio: 4800 },
  { desc: "Make cepillo mano anatomico", precio: 3800 },
  { desc: "Make vela blanca larga", precio: 2800 },
  { desc: "Make vela roja parafina", precio: 2900 },
  { desc: "Make bolsa ecologica", precio: 1800 },
  { desc: "Make sopapa c/cabo", precio: 3200 },
  { desc: "Make cepillo lava jean", precio: 4200 },
  { desc: "Make escobilla c/base", precio: 3500 },
  { desc: "Make bolsas plasticas c/cierre grande", precio: 2100 },
  { desc: "Make canasto c/tapa 17 lt", precio: 14200 },
];

const CATALOGO_ROMYL = [
  { desc: "Romyl trapo piso blanco", precio: 4900 },
  { desc: "Romyl trapo piso gris", precio: 4600 },
  { desc: "Romyl trapo piso rayado", precio: 4400 },
  { desc: "Romyl rejilla multiuso", precio: 2800 },
  { desc: "Romyl rejilla color nido abeja", precio: 2700 },
  { desc: "Romyl rejilla microfibra", precio: 3100 },
  { desc: "Romyl esponja acero 13 gr", precio: 2200 },
  { desc: "Romyl esponja bronce 13 gr", precio: 2400 },
  { desc: "Romyl fibra esponja", precio: 2500 },
  { desc: "Romyl fibra esponja 3 un", precio: 6800 },
  { desc: "Romyl paño amarillo 1 un", precio: 1800 },
  { desc: "Romyl franela naranja", precio: 3100 },
  { desc: "Romyl balde 12 lt", precio: 11800 },
  { desc: "Romyl balde ovalado 14l c/escurridor", precio: 14500 },
  { desc: "Romyl secador negro 30 cm", precio: 5800 },
  { desc: "Romyl secador negro 40 cm", precio: 6900 },
  { desc: "Romyl lampazo algodon blanco", precio: 9200 },
  { desc: "Romyl lampazo algodon gris", precio: 9200 },
  { desc: "Romyl sopapa roja", precio: 2800 },
  { desc: "Romyl cepillo piso", precio: 5800 },
  { desc: "Romyl vela larga", precio: 2700 },
  { desc: "Romyl escobilla baño palito", precio: 3200 },
];

const CATALOGO_SAMANTHA = [
  { desc: "Samantha balde 10 lts", precio: 10200 },
  { desc: "Samantha balde oval c/escurridor", precio: 13500 },
  { desc: "Samantha escoba Super", precio: 7200 },
  { desc: "Samantha escobillon interior multiuso", precio: 8800 },
  { desc: "Samantha secador plastico 30 cm", precio: 4800 },
  { desc: "Samantha secador plastico 40 cm", precio: 5900 },
  { desc: "Samantha escobillon bicolor con cabo", precio: 9500 },
];

const CATALOGO_TODOESPONJA = [
  { desc: "Todoesponja esponja acero 15 gr", precio: 2400 },
  { desc: "Todoesponja esponja bronce 15 gr", precio: 2600 },
  { desc: "Todoesponja fibra esponja", precio: 2700 },
  { desc: "Todoesponja fibra esponja c/salvauñas", precio: 3100 },
  { desc: "Todoesponja rejilla americana", precio: 3200 },
  { desc: "Todoesponja trapo piso blanco clasico", precio: 4800 },
  { desc: "Todoesponja trapo piso gris clasico", precio: 4600 },
];

// Apellidos chinos más comunes en Argentina
const APELLIDOS_CHINOS = new Set([
  "li","wang","zhang","chen","liu","yang","huang","zhao","wu","zhou",
  "xu","sun","ma","zhu","hu","guo","he","lin","luo","zheng","xie",
  "tang","han","cao","deng","xiao","jiang","cai","peng","lu","ye",
  "su","cheng","wei","feng","dai","yin","dong","yu","qi","qian",
  "rong","fang","wen","hua","ding","yan","gao","shi","liang","jia",
  "mao","cui","qiu","du","yuan","wan","ni","lei","zhong","hao",
  "fan","tao","yao","meng","xiong","kang","long","shen","bao",
  "shao","niu","zeng","qin","gui","zhan","ling","jin","yue","pan",
  "lai","gong","gu","fu","huo","tian","bai","hou","yin","kong",
  "sheng","chai","zou","lv","mu","weng","xun","ren","ming","zuo",
  "piao","bian","cui","chao","nong","duan","fu","lu","xue",
  "song","tan","liao","xia","mo","xiang","hong","ning"
]);

function detectarNombreChino(nombre) {
  const n = String(nombre || "").toLowerCase().replace(/[^a-záéíóúüñ\s]/gi, "");
  return n.split(/\s+/).some(w => APELLIDOS_CHINOS.has(w));
}

// 01/12/2026: artículos de Queruclor (data/catalogo-queruclor.json: los de las facturas de compra, con el precio de venta
// publicado en el catálogo de la app). Se facturan por CAJA completa: precio = precio unitario × unidades por caja.
let CATALOGO_QUERUCLOR = [];
try {
  CATALOGO_QUERUCLOR = (require("./data/catalogo-queruclor.json").items || []).map(p => ({ desc: p.desc, precio: round2(Number(p.precio) * Number(p.uc)), pack: 1, ean: p.ean }));
} catch (e) { console.warn("⚠️ [Items] Sin data/catalogo-queruclor.json:", e?.message); }

// Ítems de las facturas de extracto: precios de lista reales y cantidades mayoristas (ver lib/items-extracto.js)
// catalogo: "habitual" (Make/Romyl/…, cuenta única), "queruclor" (cuenta corriente) o "mezcla" (17/12/2026, factura manual:
// Make + Queruclor + Romyl/Samantha/Todoesponja en la misma factura).
function buildItemsParaMonto(montoTotal, catalogo) {
  if (catalogo === "mezcla") {
    return armarItemsMayoristas(montoTotal, {
      otros: [...CATALOGO_ROMYL, ...CATALOGO_SAMANTHA, ...CATALOGO_TODOESPONJA],
      makeFallback: CATALOGO_MAKE,
      mezcla: CATALOGO_QUERUCLOR
    });
  }
  if (catalogo === "queruclor") {
    if (!CATALOGO_QUERUCLOR.length) throw new Error("No está cargado el catálogo de Queruclor (data/catalogo-queruclor.json)");
    return armarItemsMayoristas(montoTotal, { principal: CATALOGO_QUERUCLOR, otros: [] });
  }
  return armarItemsMayoristas(montoTotal, {
    otros: [...CATALOGO_ROMYL, ...CATALOGO_SAMANTHA, ...CATALOGO_TODOESPONJA],
    makeFallback: CATALOGO_MAKE
  });
}

// ── Parseo directo de PDF Santander (sin Gemini) ─────────────────
// Extrae transferencias recibidas del texto plano del PDF exportado
// desde la app Santander. CUIT: todo después del último '/', sin dígitos.
function parseSantanderPdfText(text) {
  const lines = text.split(/\r?\n/).map(l => l.trim()).filter(l => l.length > 0);
  const movimientos = [];
  let currentFecha = "";

  for (let i = 0; i < lines.length; i++) {
    const line = lines[i];

    // Rastrear fecha actual: DD/MM/YY o DD/MM/YYYY al inicio de línea
    const dateMatch = line.match(/^(\d{2})\/(\d{2})\/(\d{2,4})/);
    if (dateMatch) {
      const day = dateMatch[1], mon = dateMatch[2];
      const yr  = dateMatch[3].length === 2 ? "20" + dateMatch[3] : dateMatch[3];
      currentFecha = `${yr}-${mon}-${day}`;
    }

    // Detectar línea de transferencia recibida (no "realizada")
    const esRecibida = /transf[^a-z]*recibid/i.test(line) && !/realizada/i.test(line);
    if (!esRecibida) continue;

    // La línea siguiente: "De [nombre] / [medio] /[CUIT con posibles espacios]"
    const descLine = lines[i + 1] || "";
    if (!/^\s*de\s+/i.test(descLine)) continue;

    const nombreMatch = descLine.match(/^de\s+(.+?)\s*\//i);
    if (!nombreMatch) continue;
    const nombre = nombreMatch[1].trim().replace(/\s+/g, " ");

    // CUIT: todo lo que hay después del ÚLTIMO '/', quitando no-dígitos
    const lastSlashIdx = descLine.lastIndexOf("/");
    if (lastSlashIdx < 0) continue;
    const cuit = descLine.slice(lastSlashIdx + 1).replace(/\D/g, "");
    if (cuit.length !== 11) continue;

    // Monto: buscar en las 3 líneas siguientes "$ X.XXX,XX" positivo (sin guión previo)
    let monto = 0;
    for (let j = i + 2; j <= i + 4 && j < lines.length; j++) {
      const montoMatch = lines[j].match(/^\$\s*([\d.]+,\d{2})\s*$/);
      if (montoMatch) {
        monto = parseFloat(montoMatch[1].replace(/\./g, "").replace(",", "."));
        break;
      }
      // Formato alternativo sin símbolo: número con coma decimal
      const altMatch = lines[j].match(/^([\d.]+,\d{2})\s*$/);
      if (altMatch && !lines[j].startsWith("-")) {
        monto = parseFloat(altMatch[1].replace(/\./g, "").replace(",", "."));
        break;
      }
    }
    if (!monto || monto <= 0) continue;

    // Referencia: buscar en las líneas cercanas "Nro", "Ref", "operaci" + dígitos
    let referencia = "";
    for (let j = i - 1; j <= i + 6 && j < lines.length; j++) {
      if (j < 0) continue;
      const refMatch = lines[j].match(/(?:nro\.?\s*(?:de\s*)?(?:oper|ref)|referencia|comprobante)[^\d]*(\d{6,})/i);
      if (refMatch) { referencia = refMatch[1]; break; }
    }

    movimientos.push({ fecha: currentFecha, nombre, monto, cuit, descripcion: descLine, referencia });
  }
  return movimientos;
}

// ── Store de jobs de análisis de extracto ─────────────────────
const jobsProcesar = new Map();

async function procesarExtractoArchivo(jobId, { filePath, mimeType, origName }) {
  const job    = jobsProcesar.get(jobId);
  const isXlsx = origName.endsWith(".xlsx") || origName.endsWith(".xls") ||
                 mimeType.includes("spreadsheet") || mimeType.includes("excel");
  const isPdf  = mimeType === "application/pdf" || origName.endsWith(".pdf");

  let movimientos = [];
  let impuestosLeidos = null;   // retenciones, percepciones, impuestos y pagos a ARBA/AFIP (lib/impuestos-bancarios.js)
  let cuentaInfo = null;        // 01/12/2026: { tipo, numero, nombre, corta, catalogo } — la app lo devuelve al facturar
  let esCtaCte = false;
  try { esCtaCte = CtaCte.esCuentaCorriente(fs.readFileSync(filePath)); } catch {}
  try {
    if (esCtaCte) {
      /* 01/12/2026: cuenta corriente Santander. Es texto tabulado con extensión .xls: si entrara por el lector de Excel
         se leería mal (importes ÷1000, referencias sin ceros). Lector propio con control de saldo encadenado. */
      const lect = CtaCte.leer(fs.readFileSync(filePath));
      if (!lect.control.encadena) throw new Error(`El extracto de la cuenta corriente no cierra: los saldos no encadenan en ${lect.control.roturas} fila(s). Volvé a descargarlo del banco.`);
      if (!lect.movimientos.length) throw new Error("El extracto de la cuenta corriente no trae movimientos.");
      cuentaInfo = lect.cuenta;
      impuestosLeidos = lect.impuestos;
      movimientos = lect.transferencias.map(t => ({ fecha: t.fecha, nombre: t.nombre, monto: t.monto, descripcion: t.descripcion, cuit: t.cuit, referencia: t.referencia }));
      console.log(`✅ [Extracto CC ${lect.cuenta.numero}] ${lect.movimientos.length} movimientos (saldo encadena) · transferencias ${lect.transferencias.length} (propias ${lect.transferencias.filter(t => t.propia).length}) · impuestos/gastos ${lect.impuestos.movimientos.length} (a revisar ${lect.impuestos.aRevisar.length})`);
    } else if (isXlsx) {
      const wb   = XLSX.readFile(filePath);
      const sh   = wb.Sheets[wb.SheetNames[0]];
      const rows = XLSX.utils.sheet_to_json(sh, { header: 1, defval: "" });
      try { impuestosLeidos = ImpBanco.leerImpuestosExtracto(rows); console.log(`✅ [Extracto XLSX] Impuestos/retenciones/pagos: ${impuestosLeidos.movimientos.length} (a revisar: ${impuestosLeidos.aRevisar.length})`); }
      catch (eImp) { console.warn("⚠️ [Extracto] No se pudieron leer las retenciones:", eImp?.message); }
      let dataStart = 0;
      for (let i = 0; i < rows.length; i++) {
        const row = rows[i].map(c => String(c).toLowerCase());
        if (row.some(c => c.includes("fecha")) && row.some(c => c.includes("descripci"))) { dataStart = i + 1; break; }
      }
      for (let i = dataStart; i < rows.length; i++) {
        const r = rows[i];
        const desc = String(r[3] || "");
        const descLow = desc.toLowerCase();
        if (!descLow.includes("transf") || !descLow.includes("recibid")) continue;
        const cellVal = String(r[5] || "0").trim();
        const monto   = cellVal.includes(",")
          ? parseFloat(cellVal.replace(/\./g, "").replace(",", "."))
          : parseFloat(cellVal);
        if (!monto || monto <= 0) continue;
        const fechaRaw = String(r[1] || "");
        let fecha = "";
        const fm = fechaRaw.match(/(\d{2})\/(\d{2})\/(\d{4})/);
        if (fm) fecha = `${fm[3]}-${fm[2]}-${fm[1]}`;
        let nombre = "";
        const nm = desc.match(/\bde\s+(.+?)\s*\//i);
        if (nm) nombre = nm[1].trim().replace(/\s+/g, " ");
        let cuit = null;
        const cm = desc.match(/\/\s*(\d{10,11})\s*$/);
        if (cm) cuit = cm[1];
        const referencia = String(r[4] || "").trim();
        movimientos.push({ fecha, nombre, monto, descripcion: desc, cuit, referencia });
      }
      console.log(`✅ [Extracto XLSX] Movimientos entrantes: ${movimientos.length}`);

    } else if (isPdf) {
      const fileBuffer = fs.readFileSync(filePath);
      let textoPdf = "";
      try { const p = await pdfParse(fileBuffer); textoPdf = p.text || ""; } catch {}
      if (textoPdf.trim().length > 50) {
        const directResult = parseSantanderPdfText(textoPdf);
        if (directResult.length > 0) {
          movimientos = directResult;
          console.log(`✅ [Extracto PDF directo] Movimientos encontrados: ${movimientos.length}`);
        }
      }
      if (movimientos.length === 0) {
        if (!geminiModel) throw new Error("IA no configurada (GEMINI_API_KEY)");
        const PROMPT = `Sos un asistente contable argentino. Analizá este extracto bancario y devolvé ÚNICAMENTE un JSON válido con todos los MOVIMIENTOS DE CRÉDITO (transferencias entrantes, acreditaciones, depósitos).\n\nPara cada movimiento incluí:\n- fecha: formato YYYY-MM-DD\n- nombre: nombre completo del remitente\n- monto: número positivo sin símbolo ni puntos de miles\n- descripcion: descripción del movimiento\n- cuit: CUIT del remitente si aparece (null si no)\n- referencia: número de referencia/operación bancaria si aparece (string vacío si no)\n\nIgnorá débitos, comisiones y movimientos negativos.\nDevolvé SOLO el JSON: {"movimientos":[{"fecha":"...","nombre":"...","monto":0,"descripcion":"...","cuit":null,"referencia":""}]}`;
        console.log(`ℹ️ [Extracto PDF] Enviando a Gemini...`);
        let result;
        if (textoPdf.trim().length > 50) {
          result = await geminiModel.generateContent(`${PROMPT}\n\nEXTRACTO BANCARIO:\n${textoPdf}`);
        } else {
          const b64 = fileBuffer.toString("base64");
          result = await geminiModel.generateContent([PROMPT, { inlineData: { data: b64, mimeType: "application/pdf" } }]);
        }
        const raw    = result.response.text().trim().replace(/```json|```/gi, "").trim();
        const parsed = JSON.parse(raw);
        movimientos  = Array.isArray(parsed.movimientos) ? parsed.movimientos : [];
        console.log(`✅ [Extracto PDF Gemini] Movimientos encontrados: ${movimientos.length}`);
      }

    } else {
      if (!geminiModel) throw new Error("IA no configurada (GEMINI_API_KEY)");
      const PROMPT = `Sos un asistente contable argentino. Analizá este extracto bancario y devolvé ÚNICAMENTE un JSON válido con todos los MOVIMIENTOS DE CRÉDITO.\n\nPara cada movimiento:\n- fecha: YYYY-MM-DD\n- nombre: nombre del remitente\n- monto: número positivo\n- descripcion: descripción\n- cuit: CUIT si aparece (null si no)\n- referencia: número de referencia/operación bancaria si aparece (string vacío si no)\n\nIgnorá débitos. JSON: {"movimientos":[{"fecha":"...","nombre":"...","monto":0,"descripcion":"...","cuit":null,"referencia":""}]}`;
      console.log(`ℹ️ [Extracto Imagen] Enviando a Gemini...`);
      const b64    = fs.readFileSync(filePath).toString("base64");
      const result = await geminiModel.generateContent([PROMPT, { inlineData: { data: b64, mimeType } }]);
      const raw    = result.response.text().trim().replace(/```json|```/gi, "").trim();
      const parsed = JSON.parse(raw);
      movimientos  = Array.isArray(parsed.movimientos) ? parsed.movimientos : [];
    }
  } finally {
    try { fs.unlinkSync(filePath); } catch {}
  }

  const todas = movimientos.map(m => ({
    fecha:       String(m.fecha || ""),
    nombre:      String(m.nombre || ""),
    monto:       (() => {
      const raw = String(m.monto || "0").trim();
      if (raw.includes(",")) return Math.abs(parseFloat(raw.replace(/\./g, "").replace(",", ".")) || 0);
      return Math.abs(parseFloat(raw) || 0);
    })(),
    descripcion: String(m.descripcion || ""),
    cuit:        m.cuit ? onlyDigits(String(m.cuit)) : null,
    referencia:  String(m.referencia || ""),
    esChino:     detectarNombreChino(m.nombre)
  })).filter(m => m.monto > 0);

  let facturasDelPeriodo = [];
  if (supabase) {
    // Cargamos facturas del mes actual Y del mes anterior para detectar
    // el caso de subir un extracto del mes pasado (ej: junio subido en julio)
    const ahora = new Date();
    const mesActual  = ahora.getMonth() + 1;
    const anioActual = ahora.getFullYear();
    const mesPasado  = mesActual === 1 ? 12 : mesActual - 1;
    const anioPasado = mesActual === 1 ? anioActual - 1 : anioActual;
    try {
      const { data: fac } = await supabase
        .from("facturas")
        .select("cuit_cliente, total, mes, anio, referencia_bancaria")
        .or(`and(mes.eq.${mesActual},anio.eq.${anioActual}),and(mes.eq.${mesPasado},anio.eq.${anioPasado})`)
        .gt("total", 0);
      if (fac) facturasDelPeriodo = fac;
      console.log(`ℹ️ [Extracto] Facturas en periodo ${mesPasado}/${anioPasado} + ${mesActual}/${anioActual}: ${facturasDelPeriodo.length}`);
    } catch (e) {
      console.warn("⚠️ [Extracto] No se pudo cargar facturas del periodo:", e?.message);
    }
  }

  const todasConEstado = todas.map(m => {
    let yaFacturado = false;
    if (facturasDelPeriodo.length > 0) {
      // Comparar usando el mes/año de la transferencia para evitar falsos negativos
      // al subir un extracto del mes pasado
      const fechaT = m.fecha ? new Date(m.fecha) : null;
      const mesT  = fechaT ? fechaT.getMonth() + 1 : null;
      const anioT = fechaT ? fechaT.getFullYear() : null;
      // Con referencia bancaria se compara exacto: un mismo cliente puede transferir
      // varias veces en el mes y cada transferencia es una factura distinta.
      // Facturas viejas sin referencia guardada: CUIT + monto + mes.
      if (m.cuit && m.cuit.length === 11) {
        /* 01/12/2026: con dos cuentas, la referencia sola podría repetirse entre bancos: se exige también el mismo CUIT. */
        yaFacturado =
          (!!m.referencia && facturasDelPeriodo.some(f => String(f.referencia_bancaria || "") === m.referencia && (!f.cuit_cliente || f.cuit_cliente === m.cuit))) ||
          facturasDelPeriodo.some(f =>
            f.cuit_cliente === m.cuit &&
            (!m.referencia || !f.referencia_bancaria) &&
            Math.abs(f.total - m.monto) <= 2 &&
            (mesT == null || (Number(f.mes) === mesT && Number(f.anio) === anioT))
          );
      } else {
        yaFacturado = facturasDelPeriodo.some(f =>
          Math.abs(f.total - m.monto) <= 2 &&
          (mesT == null || (Number(f.mes) === mesT && Number(f.anio) === anioT))
        );
      }
    }
    return { ...m, yaFacturado };
  });

  /* 24/11/2026: transferencias que son alquileres de Ornella (ya facturados por ella): se marcan y no se ofrecen para facturar. */
  let ornellaInfo;
  try {
    const v = await Ornella.verificar(todasConEstado);
    todasConEstado.forEach((m, i) => { if (v.marcas[i]) m.ornella = v.marcas[i]; });
    ornellaInfo = { ok: true, deOrnella: v.marcas.filter(x => x && x.tipo === "ornella").length, posibles: v.marcas.filter(x => x && x.tipo === "posible").length, consultado: v.consultado };
    console.log(`ℹ️ [Extracto] Ornella: ${ornellaInfo.deOrnella} de ella · ${ornellaInfo.posibles} posibles`);
  } catch (eO) {
    ornellaInfo = { ok: false, error: eO?.message || String(eO) };
    console.warn("⚠️ [Extracto] No se pudo verificar contra la facturación de Ornella:", ornellaInfo.error);
  }

  const chinos = todasConEstado.filter(m => m.esChino);
  const yaFact = todasConEstado.filter(m => m.yaFacturado).length;
  console.log(`✅ [Extracto] Total: ${todasConEstado.length} | Chinos: ${chinos.length} | Ya facturados: ${yaFact}`);

  /* 24/11/2026: transferencias que pagan facturas YA emitidas desde la Caja (o a mano): pago en partes, importe distinto,
     o quien transfiere coincide con el email de la factura. Se marcan y no se ofrecen (las «posibles» quedan para revisar). */
  let otroCanalInfo;
  try {
    const v = await OtroCanal.verificar(supabase, todasConEstado);
    todasConEstado.forEach((m, i) => { if (v.marcas[i] && !m.yaFacturado && !m.ornella) m.otroCanal = v.marcas[i]; });
    otroCanalInfo = { ok: true, seguras: todasConEstado.filter(m => m.otroCanal && m.otroCanal.tipo !== "posible").length, posibles: todasConEstado.filter(m => m.otroCanal && m.otroCanal.tipo === "posible").length, facturas: v.facturas, consultado: v.consultado };
    console.log(`ℹ️ [Extracto] Caja/manual: ${otroCanalInfo.seguras} seguras · ${otroCanalInfo.posibles} posibles (${v.facturas} facturas de otro canal en el rango)`);
  } catch (eC) {
    otroCanalInfo = { ok: false, error: eC?.message || String(eC) };
    console.warn("⚠️ [Extracto] No se pudo verificar contra las facturas de la Caja:", otroCanalInfo.error);
  }
  job.otroCanal     = otroCanalInfo;
  /* 01/12/2026: transferencias desde otra cuenta del mismo titular (cuenta única ↔ cuenta corriente): no son ventas.
     Se marcan como excluidas (la app las muestra «Cuenta propia») y el trabajo de facturación también las saltea. */
  todasConEstado.forEach(m => { if (onlyDigits(String(m.cuit || "")) === CUIT_PROPIO_TXT) m.excluido = { motivo: "propia", texto: "Cuenta propia", nombre: "transferencia entre tus cuentas" }; });
  /* 24/11/2026: lista de «nunca facturar» (empleados, familia, personal): se marcan y no se ofrecen. */
  try {
    const lista = await Nunca.leer(supabase);
    todasConEstado.forEach(m => { const x = Nunca.marca(lista, m.cuit); if (x && !m.excluido) m.excluido = x; });
    job.nuncaFacturar = { ok: true, marcadas: todasConEstado.filter(m => m.excluido).length, enLista: Object.keys(lista.cuits).length };
  } catch (eN) {
    job.nuncaFacturar = { ok: false, error: eN?.message || String(eN) };
    console.warn("⚠️ [Extracto] No se pudo leer la lista de nunca facturar:", job.nuncaFacturar.error);
  }

  /* 24/11/2026: «terminado» va AL FINAL, después de todos los controles que esperan a la base (Caja, nunca facturar).
     Antes se marcaba antes: si la app preguntaba en ese intervalo, recibía la lista sin esas marcas. */
  job.ok            = true;
  job.total         = todasConEstado.length;
  job.detectados    = chinos.length;
  job.transferencias = chinos;
  job.todas         = todasConEstado;
  job.impuestos     = impuestosLeidos;   // null si el extracto no era el Excel del banco (PDF/imagen)
  job.cuenta        = cuentaInfo || { tipo: "unica", numero: String((impuestosLeidos && impuestosLeidos.cuenta) || ""), nombre: (impuestosLeidos && impuestosLeidos.cuenta) || "Cuenta única", corta: "Cta. única", catalogo: "habitual" };
  job.ornella       = ornellaInfo;
  job.estado        = "terminado";
}

// ── POST /procesar-extracto ─────────────────────────────────────
// Soporta XLSX (parseo directo) + PDF/imagen (Gemini).
// Devuelve jobId inmediatamente; el análisis corre en background.
// El celu puede guardarse — usar GET /estado-procesar/:jobId para el resultado.
app.post("/procesar-extracto", upload.single("extracto"), async (req, res) => {
  try {
    if (!req.file) return res.status(400).json({ ok: false, message: "No se recibió archivo" });

    const jobId = `proc_${Date.now()}_${Math.random().toString(36).slice(2, 8)}`;
    jobsProcesar.set(jobId, { jobId, estado: "procesando", inicio: new Date().toISOString() });

    res.json({ ok: true, jobId, estado: "procesando" });
    Corridas.renovar();   // 16/12/2026: probablemente sea la otra cuenta: el mail al contador espera para salir junto

    procesarExtractoArchivo(jobId, {
      filePath: req.file.path,
      mimeType: req.file.mimetype,
      origName: (req.file.originalname || "").toLowerCase()
    }).catch(e => {
      const job = jobsProcesar.get(jobId);
      if (job) { job.estado = "error"; job.errorMsg = e?.message; }
      console.error("❌ [Job Procesar] Error:", e?.message);
      try { fs.unlinkSync(req.file.path); } catch {}
    });

  } catch (err) {
    console.error("❌ [/procesar-extracto]", err?.message || err);
    if (!res.headersSent) res.status(500).json({ ok: false, message: err?.message || "Error al procesar extracto" });
  }
});

// ── GET /estado-procesar/:jobId ─────────────────────────────────
app.get("/estado-procesar/:jobId", (req, res) => {
  const job = jobsProcesar.get(req.params.jobId);
  if (!job) return res.status(404).json({ ok: false, message: "Job no encontrado" });
  if (job.estado === "terminado") {
    return res.json({ ok: true, jobId: job.jobId, estado: "terminado",
      total: job.total, detectados: job.detectados,
      transferencias: job.transferencias, todas: job.todas, impuestos: job.impuestos || null, ornella: job.ornella || null, otroCanal: job.otroCanal || null, nuncaFacturar: job.nuncaFacturar || null, cuenta: job.cuenta || null });
  }
  if (job.estado === "error") {
    return res.json({ ok: false, jobId: job.jobId, estado: "error", message: job.errorMsg });
  }
  res.json({ ok: true, jobId: job.jobId, estado: "procesando" });
});

// ── generarReporteExtracto ────────────────────────────────────────
// Genera y envía el Excel de conciliación del extracto mensual.
/* 16/12/2026: acepta VARIAS corridas (`corridas`: cuenta única + cuenta corriente) y arma un solo Excel y un solo mail. Con una
   sola (o con los parámetros sueltos de siempre) el Excel es el de siempre. Devuelve true si el mail salió. */
async function generarReporteExtracto({ corridas, resultados, todasTransferencias, emailReporte, fecha, totalFacturado, impuestos, fechaCorrida, cuenta }) {
  const lista = (Array.isArray(corridas) && corridas.length ? corridas : [{ resultados, todasTransferencias, totalFacturado, impuestos, cuenta }]).map(c => {
    const cc = c.cuenta && (c.cuenta.tipo === "corriente" || c.cuenta.tipo === "ahorro");
    /* rótulo: «Cta. cte. 533-027576/1» / «Cta. única»; corto: nombre de hoja (Excel no admite «/») */
    const corto = cc ? (c.cuenta.tipo === "ahorro" ? "Caja de ahorro" : "Cta. cte.") : "Cta. única";
    return { ...c, resultados: c.resultados || [], corto, rotulo: cc ? `${corto} ${c.cuenta.numero || ""}`.trim() : corto };
  });
  /* La cuenta única va primero; si hubiera dos corridas de la misma cuenta, la segunda se numera. */
  lista.sort((a, b) => (a.corto === "Cta. única" ? 0 : 1) - (b.corto === "Cta. única" ? 0 : 1));
  lista.forEach((c, i) => { const n = lista.slice(0, i).filter(x => x.corto === c.corto).length; c.hoja = n ? `${c.corto} (${n + 1})` : c.corto; });
  const varias = lista.length > 1;
  const cuentasTxt = [...new Set(lista.map(c => c.corto))].join(" + ");
  resultados = lista.flatMap(c => c.resultados);
  totalFacturado = round2(lista.reduce((s, c) => s + Number(c.totalFacturado || 0), 0));
  try {
    const wb = new ExcelJS.Workbook();
    wb.creator = "Mercado Limpio";
    wb.created = new Date();

    const mesFecha  = Number(fecha.slice(5, 7));
    const anioFecha = Number(fecha.slice(0, 4));
    const mesNombre = new Date(fecha + "T12:00:00").toLocaleString("es-AR", { month: "long", year: "numeric" });
    const mesNombreCap = mesNombre.charAt(0).toUpperCase() + mesNombre.slice(1);

    // ── Cargar datos desde Supabase ────────────────────────────
    let todasFacturasMes = [];
    let ncsDelMes = [];
    if (supabase) {
      try {
        const { data: fAll } = await supabase
          .from("facturas")
          .select("comprobante, cuit_cliente, nombre_cliente, total, cae, pdf_url")
          .eq("mes", mesFecha).eq("anio", anioFecha)
          .gt("total", 0)
          .order("nro_factura", { ascending: true });
        if (fAll) todasFacturasMes = fAll;
      } catch (e) { console.warn("[Reporte] Error cargando facturas:", e?.message); }
      try {
        const { data: ncs } = await supabase
          .from("facturas")
          .select("comprobante, cuit_cliente, nombre_cliente, total, fecha")
          .eq("mes", mesFecha).eq("anio", anioFecha)
          .lt("total", 0)
          .order("fecha", { ascending: true });
        if (ncs) ncsDelMes = ncs;
      } catch (e) { console.warn("[Reporte] Error cargando NCs:", e?.message); }
    }
    if (todasFacturasMes.length === 0) {
      todasFacturasMes = resultados.filter(r => r.ok && !r.skipped).map(r => ({
        comprobante: r.comprobante, cuit_cliente: r.cuit,
        nombre_cliente: r.nombre, total: r.total, cae: r.cae, pdf_url: r.pdfUrl
      }));
    }
    const totalMesCompleto = todasFacturasMes.reduce((s, f) => s + Number(f.total || 0), 0);

    // ── Paleta y helpers ────────────────────────────────────────
    const C = {
      navy:      { argb: "FF1E3A5F" },
      navyDark:  { argb: "FF142A47" },
      amber:     { argb: "FFC97A3A" },
      white:     { argb: "FFFFFFFF" },
      textDark:  { argb: "FF1A2530" },
      textMuted: { argb: "FF8BA4BC" },
      rowAlt:    { argb: "FFF4F7FA" },
      grnBg:     { argb: "FFC6EFCE" },
      grnFg:     { argb: "FF375623" },
      grnTotal:  { argb: "FFE2F0D9" },
      grnTotalFg:{ argb: "FF1F4E2B" },
      grayBg:    { argb: "FFF3F3F3" },
      grayFg:    { argb: "FF888888" },
      blueBg:    { argb: "FFDCE6F1" },
      blueFg:    { argb: "FF17375E" },
      hairLine:  { argb: "FFD8E3EE" },
      amberLine: { argb: "FFC97A3A" },
    };

    function applyTitle(ws, numCols, text) {
      ws.getRow(1).height = 44;
      ws.mergeCells(1, 1, 1, numCols);
      const cell = ws.getCell(1, 1);
      cell.value = text;
      cell.fill  = { type: "pattern", pattern: "solid", fgColor: C.navy };
      cell.font  = { bold: true, size: 15, color: C.white, name: "Calibri" };
      cell.alignment = { vertical: "middle", horizontal: "center" };
    }

    function applyKPIBand(ws, numCols, kpis) {
      // kpis: array of { label, value } — split evenly across numCols
      const perKPI = Math.floor(numCols / kpis.length);
      ws.getRow(2).height = 12;
      ws.getRow(3).height = 36;
      ws.getRow(4).height = 5;
      kpis.forEach((kpi, idx) => {
        const c1 = idx * perKPI + 1;
        const c2 = idx === kpis.length - 1 ? numCols : (idx + 1) * perKPI;
        // label row
        ws.mergeCells(2, c1, 2, c2);
        const lc = ws.getCell(2, c1);
        lc.value = kpi.label;
        lc.fill  = { type: "pattern", pattern: "solid", fgColor: C.navyDark };
        lc.font  = { size: 7, bold: true, color: C.textMuted, name: "Calibri" };
        lc.alignment = { vertical: "bottom", horizontal: "center" };
        // value row
        ws.mergeCells(3, c1, 3, c2);
        const vc = ws.getCell(3, c1);
        vc.value = kpi.value;
        vc.fill  = { type: "pattern", pattern: "solid", fgColor: C.navyDark };
        vc.font  = { bold: true, size: 17, color: C.white, name: "Calibri" };
        vc.alignment = { vertical: "middle", horizontal: "center" };
        // amber accent row
        ws.mergeCells(4, c1, 4, c2);
        const ac = ws.getCell(4, c1);
        ac.fill = { type: "pattern", pattern: "solid", fgColor: C.amber };
        // vertical divider between KPIs via right border on last KPI cell
      });
      // Row 5: thin spacer
      ws.getRow(5).height = 6;
      ws.mergeCells(5, 1, 5, numCols);
      ws.getCell(5, 1).fill = { type: "pattern", pattern: "solid", fgColor: { argb: "FFF0F4F8" } };
    }

    function applyColHeaders(ws, row, headers) {
      ws.getRow(row).height = 26;
      headers.forEach((h, i) => {
        const cell = ws.getCell(row, i + 1);
        cell.value = h;
        cell.fill  = { type: "pattern", pattern: "solid", fgColor: C.navy };
        cell.font  = { bold: true, color: C.white, size: 10, name: "Calibri" };
        cell.alignment = { vertical: "middle", horizontal: "center", wrapText: false };
        cell.border = { bottom: { style: "medium", color: C.amber } };
      });
    }

    function applyDataCell(cell, value, isAlt, opts = {}) {
      cell.value = value;
      cell.fill  = { type: "pattern", pattern: "solid", fgColor: isAlt ? C.rowAlt : C.white };
      cell.font  = { size: 10, name: "Calibri", color: C.textDark, ...(opts.bold ? { bold: true } : {}) };
      cell.alignment = { vertical: "middle", horizontal: opts.align || "center", wrapText: false };
      cell.border = { bottom: { style: "hair", color: C.hairLine } };
      if (opts.numFmt) cell.numFmt = opts.numFmt;
    }

    // ══════════════════════════════════════════════════════════════
    // HOJA 1: FACTURAS EMITIDAS
    // ══════════════════════════════════════════════════════════════
    const wsF = wb.addWorksheet("Facturas Emitidas");
    wsF.properties.tabColor = C.navy;
    wsF.properties.defaultRowHeight = 17;
    wsF.columns = [
      { key: "comprobante", width: 22 },
      { key: "cuit",        width: 16 },
      { key: "nombre",      width: 36 },
      { key: "total",       width: 18 },
      { key: "cae",         width: 20 },
      { key: "pdf",         width: 54 },
    ];

    const clientesUnicos = new Set(todasFacturasMes.map(f => f.cuit_cliente).filter(Boolean)).size;
    const promedio = todasFacturasMes.length > 0 ? round2(totalMesCompleto / todasFacturasMes.length) : 0;

    applyTitle(wsF, 6, `MERCADO LIMPIO  ·  Conciliación Bancaria  ·  ${mesNombreCap}`);
    applyKPIBand(wsF, 6, [
      { label: "FACTURAS EMITIDAS", value: String(todasFacturasMes.length) },
      { label: "TOTAL DEL MES",     value: `$${formatMoneyAR(totalMesCompleto)}` },
      { label: "CLIENTES ÚNICOS",   value: String(clientesUnicos) },
    ]);
    applyColHeaders(wsF, 6, ["Comprobante", "CUIT", "Cliente", "Total ($)", "CAE", "Enlace PDF"]);

    const DATA_START_F = 7;
    todasFacturasMes.forEach((f, idx) => {
      const rn = DATA_START_F + idx;
      wsF.getRow(rn).height = 17;
      const alt = idx % 2 === 1;
      applyDataCell(wsF.getCell(rn, 1), f.comprobante || "",        alt, { align: "center" });
      applyDataCell(wsF.getCell(rn, 2), f.cuit_cliente || "",       alt, { align: "center" });
      applyDataCell(wsF.getCell(rn, 3), f.nombre_cliente || "",     alt, { align: "left" });
      applyDataCell(wsF.getCell(rn, 4), Number(f.total || 0),       alt, { align: "right", numFmt: "#,##0.00" });
      applyDataCell(wsF.getCell(rn, 5), f.cae || "",                alt, { align: "center" });
      applyDataCell(wsF.getCell(rn, 6), f.pdf_url || "",            alt, { align: "left" });
    });

    // Fila total
    const totalFRowNum = DATA_START_F + todasFacturasMes.length;
    wsF.getRow(totalFRowNum).height = 24;
    ["TOTAL DEL MES", "", "", totalMesCompleto, "", ""].forEach((val, i) => {
      const cell = wsF.getCell(totalFRowNum, i + 1);
      cell.value = val;
      cell.fill  = { type: "pattern", pattern: "solid", fgColor: C.grnTotal };
      cell.font  = { bold: true, size: 11, name: "Calibri", color: C.grnTotalFg };
      cell.alignment = { vertical: "middle", horizontal: i === 0 ? "left" : i === 3 ? "right" : "center" };
      cell.border = { top: { style: "medium", color: C.grnFg }, bottom: { style: "medium", color: C.grnFg } };
      if (i === 3) cell.numFmt = "#,##0.00";
    });

    wsF.views = [{ state: "frozen", ySplit: 6, xSplit: 0, showGridLines: false }];
    wsF.autoFilter = { from: { row: 6, column: 1 }, to: { row: 6, column: 6 } };

    // ══════════════════════════════════════════════════════════════
    // HOJA 2: NOTAS DE CRÉDITO
    // ══════════════════════════════════════════════════════════════
    const wsNC = wb.addWorksheet("Notas de Crédito");
    wsNC.properties.tabColor = C.blueFg;
    wsNC.properties.defaultRowHeight = 17;
    wsNC.columns = [
      { key: "comprobante", width: 22 },
      { key: "cuit",        width: 16 },
      { key: "nombre",      width: 36 },
      { key: "total",       width: 18 },
      { key: "fecha",       width: 14 },
    ];

    const totalNCs = ncsDelMes.reduce((s, nc) => s + Math.abs(Number(nc.total || 0)), 0);
    applyTitle(wsNC, 5, `NOTAS DE CRÉDITO  ·  ${mesNombreCap}`);
    applyKPIBand(wsNC, 5, [
      { label: "NOTAS DE CRÉDITO", value: String(ncsDelMes.length) },
      { label: "IMPORTE TOTAL NCs", value: `$${formatMoneyAR(totalNCs)}` },
    ]);
    applyColHeaders(wsNC, 6, ["Comprobante", "CUIT", "Cliente", "Importe ($)", "Fecha"]);

    const DATA_START_NC = 7;
    ncsDelMes.forEach((nc, idx) => {
      const rn = DATA_START_NC + idx;
      wsNC.getRow(rn).height = 17;
      const alt = idx % 2 === 1;
      applyDataCell(wsNC.getCell(rn, 1), nc.comprobante || "",      alt, { align: "center" });
      applyDataCell(wsNC.getCell(rn, 2), nc.cuit_cliente || "",     alt, { align: "center" });
      applyDataCell(wsNC.getCell(rn, 3), nc.nombre_cliente || "",   alt, { align: "left" });
      applyDataCell(wsNC.getCell(rn, 4), Math.abs(Number(nc.total || 0)), alt, { align: "right", numFmt: "#,##0.00" });
      applyDataCell(wsNC.getCell(rn, 5), nc.fecha || "",            alt, { align: "center" });
    });

    if (ncsDelMes.length === 0) {
      const emptyRn = DATA_START_NC;
      wsNC.getRow(emptyRn).height = 30;
      wsNC.mergeCells(emptyRn, 1, emptyRn, 5);
      const ec = wsNC.getCell(emptyRn, 1);
      ec.value = "Sin notas de crédito en el período";
      ec.font  = { italic: true, color: C.grayFg, size: 10, name: "Calibri" };
      ec.alignment = { vertical: "middle", horizontal: "center" };
      ec.fill  = { type: "pattern", pattern: "solid", fgColor: C.grayBg };
    } else {
      const ncTotalRn = DATA_START_NC + ncsDelMes.length;
      wsNC.getRow(ncTotalRn).height = 24;
      ["TOTAL", "", "", totalNCs, ""].forEach((val, i) => {
        const cell = wsNC.getCell(ncTotalRn, i + 1);
        cell.value = val;
        cell.fill  = { type: "pattern", pattern: "solid", fgColor: C.blueBg };
        cell.font  = { bold: true, size: 11, name: "Calibri", color: C.blueFg };
        cell.alignment = { vertical: "middle", horizontal: i === 3 ? "right" : i === 0 ? "left" : "center" };
        cell.border = { top: { style: "medium", color: C.blueFg }, bottom: { style: "medium", color: C.blueFg } };
        if (i === 3) cell.numFmt = "#,##0.00";
      });
    }

    wsNC.views = [{ state: "frozen", ySplit: 6, xSplit: 0, showGridLines: false }];
    wsNC.autoFilter = { from: { row: 6, column: 1 }, to: { row: 6, column: 5 } };

    // ══════════════════════════════════════════════════════════════
    // HOJA 3: EXTRACTO BANCARIO — solo muestra lo facturado en esta corrida
    // ══════════════════════════════════════════════════════════════
    // Con varias corridas, una hoja por cuenta.
    for (const corr of lista) {
    const { resultados, todasTransferencias, rotulo: rotuloCuenta } = corr;
    const wsE = wb.addWorksheet(varias ? `Extracto ${corr.hoja}` : "Extracto Bancario");
    wsE.properties.tabColor = C.grnFg;
    wsE.properties.defaultRowHeight = 17;
    wsE.columns = [
      { key: "fecha",       width: 14 },
      { key: "nombre",      width: 36 },
      { key: "cuit",        width: 16 },
      { key: "monto",       width: 18 },
      { key: "comprobante", width: 24 },
      { key: "total",       width: 18 },
    ];

    // Índice de transferencias bancarias por CUIT para cruzar con resultados
    const transfPorCuit = new Map();
    for (const t of (todasTransferencias || [])) {
      const k = onlyDigits(String(t.cuit || ""));
      if (k && !transfPorCuit.has(k)) transfPorCuit.set(k, t);
    }

    // Solo las emitidas en esta corrida (excluye skipped y errores)
    const emitidas = resultados.filter(r => r.ok && !r.skipped);
    const totalEmitidas = emitidas.reduce((s, r) => s + Number(r.total || 0), 0);

    applyTitle(wsE, 6, `EXTRACTO BANCARIO  ·  ${mesNombreCap}  ·  ${rotuloCuenta}`);
    applyKPIBand(wsE, 6, [
      { label: "EMITIDAS ESTA CORRIDA", value: String(emitidas.length) },
      { label: "TOTAL FACTURADO",       value: `$${formatMoneyAR(totalEmitidas)}` },
    ]);
    applyColHeaders(wsE, 7, ["Fecha Transf.", "Nombre / Empresa", "CUIT", "Monto Transf. ($)", "Comprobante", "Total c/IVA ($)"]);

    const DATA_START_E = 8;
    emitidas.forEach((r, idx) => {
      const rn  = DATA_START_E + idx;
      const cuitR = onlyDigits(String(r.cuit || ""));
      /* 24/11/2026: el resultado trae SU transferencia (fecha y monto). Antes se tomaba la primera transferencia del
         CUIT: un cliente con dos transferencias mostraba dos veces la misma fecha y el mismo monto. */
      const t   = r.fechaTransf ? { fecha: r.fechaTransf, monto: r.montoTransf } : transfPorCuit.get(cuitR);
      wsE.getRow(rn).height = 17;
      [
        t?.fecha  || "",
        r.nombre  || "",
        r.cuit    || "",
        t?.monto  || round2(Number(r.total || 0) / 1.21),
        r.comprobante || "",
        Number(r.total || 0),
      ].forEach((val, i) => {
        const cell = wsE.getCell(rn, i + 1);
        cell.value = val;
        cell.fill  = { type: "pattern", pattern: "solid", fgColor: C.grnBg };
        cell.font  = { size: 10, name: "Calibri", color: C.grnFg, bold: i === 4 };
        cell.alignment = { vertical: "middle", horizontal: i === 1 || i === 4 ? "left" : "center", wrapText: false };
        cell.border = { bottom: { style: "hair", color: C.hairLine } };
        if (i === 3 || i === 5) cell.numFmt = "#,##0.00";
      });
    });

    // Fila resumen de totales al final
    const summaryRn = DATA_START_E + emitidas.length + 1;
    wsE.getRow(summaryRn - 1).height = 6; // spacer
    wsE.getRow(summaryRn).height = 24;
    ["", "TOTAL FACTURADO", "", "", "", totalEmitidas].forEach((val, i) => {
      const cell = wsE.getCell(summaryRn, i + 1);
      cell.value = val;
      cell.fill  = { type: "pattern", pattern: "solid", fgColor: C.grnTotal };
      cell.font  = { bold: true, size: 11, name: "Calibri", color: C.grnTotalFg };
      cell.alignment = { vertical: "middle", horizontal: i === 1 ? "left" : i === 5 ? "right" : "center" };
      cell.border = { top: { style: "medium", color: C.grnFg }, bottom: { style: "medium", color: C.grnFg } };
      if (i === 5) cell.numFmt = "#,##0.00";
    });

    wsE.views = [{ state: "frozen", ySplit: 7, xSplit: 0, showGridLines: false }];
    wsE.autoFilter = { from: { row: 7, column: 1 }, to: { row: 7, column: 6 } };
    }

    // ── HOJA 4: INGRESOS NO FACTURADOS Y POR QUÉ (24/11/2026) ────
    // Cada transferencia recibida con su situación (facturada, Ornella, Caja, personal, a revisar, sin facturar) y respaldo.
    /* Una falla acá NUNCA frena el reporte: la hoja se omite. */
    for (const corr of lista) {
      const nombreHoja = varias ? `No facturado ${corr.hoja}` : "Ingresos no facturados";
      try {
        corr.ingresos = await Ingresos.armar({ supabase, Ornella, OtroCanal, Nunca }, corr.todasTransferencias, corr.resultados);
        Ingresos.agregarHoja(wb, { ...corr.ingresos, nombreHoja, hojaExtracto: varias ? `Extracto ${corr.hoja}` : "Extracto Bancario", periodo: `${mesNombreCap} · ${corr.rotulo}`, fechaCorrida: fechaCorrida || todayISO() });
      } catch (eIng) {
        console.error("⚠️ [Reporte] No se pudo armar la hoja de ingresos no facturados (el reporte sale igual):", eIng?.message);
        corr.ingresos = null;
        try { const w = wb.getWorksheet(nombreHoja); if (w) wb.removeWorksheet(w.id); } catch {}
      }
    }

    // ── HOJA 5: RETENCIONES E IMPUESTOS BANCO (24/11/2026) ──────
    // Lo que el banco retuvo/percibió/cobró + pagos a ARBA y AFIP, sin repetir lo informado en corridas anteriores.
    /* Una falla acá NUNCA frena el reporte de facturación: la hoja se omite y no se registra nada como enviado. */
    let impClas = { nuevos: [], yaEnviados: [] };
    try {
    const conImp = lista.map(c => c.impuestos).filter(Boolean);
    const unir = k => [...new Set(conImp.map(i => i[k]).filter(Boolean))].join(" + ");
    const impMovs = ImpBanco.normalizarMovimientos(conImp.flatMap(i => Array.isArray(i.movimientos) ? i.movimientos : []));
    impClas = await ImpBanco.clasificar(supabase, impMovs);
    ImpBanco.agregarHojaImpuestos(wb, {
      cuenta: unir("cuenta"), periodoExtracto: unir("periodoExtracto"), fechaCorrida: fechaCorrida || todayISO(),
      nuevos: impClas.nuevos, yaEnviados: impClas.yaEnviados, historial: impClas.historial,
      aRevisar: conImp.flatMap(i => Array.isArray(i.aRevisar) ? i.aRevisar : []).slice(0, 50).map(d => ({ fecha: String(d.fecha || ""), descripcion: String(d.descripcion || "").slice(0, 200), referencia: String(d.referencia || ""), importe: Number(d.importe) || 0 })),
      anteriores: conImp.reduce((s, i) => s + (Number(i.anteriores) || 0), 0),
      aviso: conImp.length === lista.length ? impClas.aviso : conImp.length ? "Uno de los extractos no era el archivo del banco (PDF o imagen): sus retenciones no se pudieron leer." : "Este extracto no era el Excel del banco (PDF o imagen): las retenciones se leen solo del Excel «Últimos movimientos».",
    });
    } catch (eImp) {
      console.error("⚠️ [Reporte] No se pudo armar la hoja de retenciones (el reporte sale igual):", eImp?.message);
      impClas = { nuevos: [], yaEnviados: [] };
      try { const w = wb.getWorksheet("Retenciones e Impuestos Banco"); if (w) wb.removeWorksheet(w.id); } catch {}
    }
    const impRes = ImpBanco.resumen(impClas.nuevos, impClas.yaEnviados);

    // ── Generar buffer y enviar por email ───────────────────────
    const xlsxBuffer = await wb.xlsx.writeBuffer();
    if (!resendClient) throw new Error("Resend no configurado");
    /* 24/11/2026 (Pablo): directo al contador, con copia a Pablo. */
    const paraContador = String(process.env.REPORTE_CONTADOR_EMAIL || "Sticcoj@estudiosticco.com.ar").split(",").map(x => x.trim()).filter(Boolean);

    const corrida = resultados.filter(r => r.ok && !r.skipped).length;
    const { error: rErr } = await resendClient.emails.send({
      from: `"${EMISOR.nombreVisible}" <ventas@mercadolimpio.ar>`,
      to: paraContador,
      cc: [emailReporte].filter(e => e && !paraContador.includes(e)),
      reply_to: emailReporte || GMAIL_USER,
      subject: `📊 Conciliación ${mesNombreCap} · ${cuentasTxt} — ${todasFacturasMes.length} facturas · $${formatMoneyAR(totalMesCompleto)}`,
      html: `
<div style="font-family:'Segoe UI',Arial,sans-serif;background:#f4f7fb;padding:32px 0;">
  <div style="max-width:580px;margin:0 auto;background:#fff;border-radius:12px;overflow:hidden;box-shadow:0 2px 12px rgba(0,0,0,0.08);">

    <div style="background:#1E3A5F;padding:28px 32px 20px;">
      <div style="font-size:11px;color:#8BA4BC;text-transform:uppercase;letter-spacing:1px;margin-bottom:6px;">Mercado Limpio</div>
      <div style="font-size:22px;font-weight:700;color:#fff;">Reporte de Conciliación</div>
      <div style="font-size:14px;color:#8BA4BC;margin-top:4px;">${mesNombreCap} · ${cuentasTxt}</div>
    </div>

    <table width="100%" cellpadding="0" cellspacing="0" style="background:#142A47;">
      <tr>
        <td width="33%" style="padding:14px 0;text-align:center;border-right:1px solid #1E3A5F;">
          <div style="font-size:10px;color:#8BA4BC;margin-bottom:4px;">FACTURAS</div>
          <div style="font-size:24px;font-weight:700;color:#fff;">${todasFacturasMes.length}</div>
        </td>
        <td width="34%" style="padding:14px 0;text-align:center;border-right:1px solid #1E3A5F;">
          <div style="font-size:10px;color:#8BA4BC;margin-bottom:4px;">TOTAL DEL MES</div>
          <div style="font-size:18px;font-weight:700;color:#fff;">$${formatMoneyAR(totalMesCompleto)}</div>
        </td>
        <td width="33%" style="padding:14px 0;text-align:center;">
          <div style="font-size:10px;color:#8BA4BC;margin-bottom:4px;">ESTA CORRIDA</div>
          <div style="font-size:24px;font-weight:700;color:#C97A3A;">${corrida}</div>
        </td>
      </tr>
    </table>
    <div style="height:3px;background:#C97A3A;"></div>

    <div style="padding:24px 32px;">
      <p style="margin:0 0 16px;color:#4A6A8A;font-size:13px;">Adjunto encontrás el Excel con el detalle completo${varias ? " de las dos cuentas, en un solo envío" : ` de la ${cuentasTxt}`}. El total del mes incluye todo lo facturado hasta este envío: si recibís otro reporte del mismo mes, vale el último.</p>

      <table style="width:100%;border-collapse:collapse;">
        <tr>
          <td style="padding:10px 12px;background:#F0F4F8;border-radius:8px 8px 0 0;border-bottom:1px solid #D8E3EE;">
            <span style="font-size:15px;">📄</span>
            <strong style="color:#1E3A5F;margin-left:8px;">Facturas Emitidas</strong>
            <span style="color:#6B8CAD;font-size:12px;margin-left:4px;">— ${todasFacturasMes.length} comprobantes · $${formatMoneyAR(totalMesCompleto)}</span>
          </td>
        </tr>
        <tr>
          <td style="padding:10px 12px;background:#F0F4F8;border-bottom:1px solid #D8E3EE;">
            <span style="font-size:15px;">🔵</span>
            <strong style="color:#1E3A5F;margin-left:8px;">Notas de Crédito</strong>
            <span style="color:#6B8CAD;font-size:12px;margin-left:4px;">— ${ncsDelMes.length} NC${ncsDelMes.length !== 1 ? "s" : ""}</span>
          </td>
        </tr>${lista.map(c => `
        <tr>
          <td style="padding:10px 12px;background:#F0F4F8;border-bottom:1px solid #D8E3EE;">
            <span style="font-size:15px;">🟢</span>
            <strong style="color:#1E3A5F;margin-left:8px;">${varias ? `Extracto ${c.hoja}` : "Extracto Bancario"}</strong>
            <span style="color:#6B8CAD;font-size:12px;margin-left:4px;">— ${c.resultados.filter(r => r.ok && !r.skipped).length} emitidas en esta corrida · $${formatMoneyAR(c.totalFacturado)} · ${c.rotulo}</span>
          </td>
        </tr>${c.ingresos ? `
        <tr>
          <td style="padding:10px 12px;background:#F0F4F8;border-bottom:1px solid #D8E3EE;">
            <span style="font-size:15px;">🟣</span>
            <strong style="color:#1E3A5F;margin-left:8px;">${varias ? `No facturado ${c.hoja}` : "Ingresos no facturados"}</strong>
            <span style="color:#6B8CAD;font-size:12px;margin-left:4px;">— ${Ingresos.textoEmail(c.ingresos.resumen)} · $${formatMoneyAR(c.ingresos.resumen.noFacturado.importe)}</span>
          </td>
        </tr>` : ""}`).join("")}
        <tr>
          <td style="padding:10px 12px;background:#F0F4F8;border-radius:0 0 8px 8px;">
            <span style="font-size:15px;">🏦</span>
            <strong style="color:#1E3A5F;margin-left:8px;">Retenciones e Impuestos Banco</strong>
            <span style="color:#6B8CAD;font-size:12px;margin-left:4px;">— ${impRes.nuevos} nuevos · deducible $${formatMoneyAR(impRes.retenidoNuevo)}${impRes.gastosNuevos ? ` · gastos bancarios $${formatMoneyAR(impRes.gastosNuevos)}` : ""} · pagos ARBA/AFIP/préstamos $${formatMoneyAR(impRes.pagosNuevos)}</span>
          </td>
        </tr>
      </table>

      <div style="margin-top:20px;padding:14px 16px;background:#F0F4F8;border-left:3px solid #C97A3A;border-radius:0 6px 6px 0;">
        <div style="font-size:11px;color:#6B8CAD;margin-bottom:2px;">Emitidas en esta corrida</div>
        <div style="font-size:15px;font-weight:600;color:#1E3A5F;">${corrida} facturas · $${formatMoneyAR(totalFacturado)}</div>
      </div>
    </div>

    <div style="padding:12px 32px 20px;color:#8BA4BC;font-size:11px;border-top:1px solid #E8EFF7;">
      Generado el ${(() => { const f = String(fechaCorrida || todayISO()).slice(0, 10).split("-"); return f.length === 3 ? `${f[2]}/${f[1]}/${f[0]}` : String(fechaCorrida || ""); })()} · Mercado Limpio
    </div>
  </div>
</div>`,
      attachments: [{
        /* 24/11/2026: el nombre del mes ya trae el año («Noviembre de 2026») → antes salía «…_2026_2026.xlsx». */
        filename: `Conciliacion_${mesNombreCap.replace(/\s+/g, "_")}${/\d{4}/.test(mesNombreCap) ? "" : "_" + anioFecha}.xlsx`,
        content: Buffer.from(xlsxBuffer).toString("base64")
      }]
    });
    if (rErr) throw new Error(`Resend: ${rErr.message || JSON.stringify(rErr)}`);
    console.log(`✅ [Reporte] Excel de conciliación enviado a ${paraContador.join(", ")} (copia ${emailReporte})`);
    /* Recién con el email enviado se registra lo informado: si el envío falla, entra en la próxima corrida. */
    if (supabase && impClas.nuevos.length) {
      try { await ImpBanco.registrarEnviados(supabase, impClas.nuevos, { id: `rep_${Date.now()}`, en: new Date().toISOString() }); console.log(`✅ [Reporte] Retenciones registradas como enviadas: ${impClas.nuevos.length}`); }
      catch (eReg) { console.error("⚠️ [Reporte] No se pudo registrar lo enviado (la próxima corrida puede repetirlo):", eReg?.message); }
    }
    return true;
  } catch (e) {
    console.error("⚠️ [Reporte] Error generando reporte:", e?.message);
    return false;
  }
}

// ── Store de jobs de extracto (in-memory + Supabase Storage al terminar) ──
const jobsExtracto = new Map();

/* 16/12/2026: las corridas se hacen de a una y el reporte sale en un solo mail con las dos cuentas (lib/corridas-extracto.js). */
const Corridas = crearCorridas({
  supabase: () => supabase,
  enviar: (corridas, fecha) => generarReporteExtracto({ corridas, fecha, emailReporte: corridas[0].emailReporte, fechaCorrida: corridas[corridas.length - 1].fechaCorrida }),
});
setTimeout(() => Corridas.recuperar(), 5000);

async function persistirJobExtracto(jobId, estado) {
  if (!supabase) return;
  try {
    const buf = Buffer.from(JSON.stringify(estado));
    await supabase.storage
      .from(SUPABASE_STORAGE_BUCKET)
      .upload(`jobs/extracto_${jobId}.json`, buf, { contentType: "application/json", upsert: true });
  } catch (e) {
    console.warn("⚠️ [Job] No se pudo persistir en Storage:", e?.message);
  }
}

async function cargarJobExtracto(jobId) {
  if (!supabase) return null;
  try {
    const { data, error } = await supabase.storage
      .from(SUPABASE_STORAGE_BUCKET)
      .download(`jobs/extracto_${jobId}.json`);
    if (error || !data) return null;
    return JSON.parse(await data.text());
  } catch { return null; }
}

async function procesarExtractoEnBackground(jobId, { transferencias, todasTransferencias, condicionVenta, emailReporte, fecha, cbteFch, pv, impuestos, cuenta }) {
  const job = jobsExtracto.get(jobId);
  cuenta = cuenta || { tipo: "unica", catalogo: "habitual" };
  job.cuenta = cuenta;
  const esCC = cuenta.tipo === "corriente" || cuenta.tipo === "ahorro";
  job.enCola = false;
  console.log(`ℹ️ [Extracto] Cuenta ${cuenta.tipo}${cuenta.numero ? " " + cuenta.numero : ""} · artículos: ${cuenta.catalogo}`);

  // ── Ventana de fechas de AFIP (WSFEv1, Concepto 1 = productos) ────────────
  // AFIP acepta CbteFch hasta 5 días CORRIDOS hacia atrás respecto de la fecha
  // de envío. Ese es el piso real — NO "hoy". Gracias a esto, una transferencia
  // de un mes ya cerrado, facturada dentro de los primeros 5 días del mes
  // siguiente, queda con fecha del mes vencido y pertenece a ese período.
  const AFIP_MAX_DIAS_ATRAS = 5;
  const fechaMinAfip = (() => {
    const d = new Date(fecha + "T12:00:00");
    d.setDate(d.getDate() - AFIP_MAX_DIAS_ATRAS);
    return d.toISOString().slice(0, 10);
  })();

  // Consultar la fecha de la última factura emitida para no retroceder dentro
  // de la misma secuencia (PV + tipo) — AFIP lo rechaza con error 10016.
  let pisoFecha = fechaMinAfip; // piso = lo más atrás que AFIP permite hoy
  if (supabase) {
    try {
      const { data: ultFac } = await supabase
        .from("facturas")
        .select("fecha")
        .eq("punto_venta", pv)
        .in("cbte_tipo", [CBTE_TIPO_REAL, CBTE_TIPO_B])
        .gt("total", 0)
        .order("nro_factura", { ascending: false })
        .limit(1);
      if (ultFac?.[0]?.fecha) {
        const ultFechaStr = String(ultFac[0].fecha).slice(0, 10);
        if (ultFechaStr > pisoFecha) pisoFecha = ultFechaStr;
        console.log(`ℹ️ [Extracto] Última fecha factura en DB: ${ultFechaStr} → piso: ${pisoFecha}`);
      }
    } catch (e) {
      console.warn("⚠️ [Extracto] No se pudo leer última fecha de factura:", e?.message);
    }
  }

  // Ordenar por fecha de transferencia ascendente para procesar primero
  // las más antiguas y así preservar fechas reales sin retroceder
  const transferenciasOrdenadas = [...transferencias].sort((a, b) =>
    String(a.fecha || "").localeCompare(String(b.fecha || ""))
  );

  // Aviso si el período que se concilia ya quedó fuera de la ventana de AFIP
  // (se subió el extracto demasiado tarde): las facturas no podrán llevar
  // fecha del mes vencido.
  const primeraTransf = transferenciasOrdenadas.find(t => t.fecha)?.fecha || fecha;
  if (String(primeraTransf).slice(0, 7) < String(fechaMinAfip).slice(0, 7)) {
    console.warn(`⚠️ [Extracto] El extracto es del período ${String(primeraTransf).slice(0, 7)} pero AFIP sólo permite fechas desde ${fechaMinAfip} (${AFIP_MAX_DIAS_ATRAS}d corridos). Las facturas quedarán en el período ${String(fechaMinAfip).slice(0, 7)}.`);
  } else if (String(pisoFecha).slice(0, 7) > String(primeraTransf).slice(0, 7)) {
    console.warn(`⚠️ [Extracto] Ya hay una factura posterior en la secuencia (piso ${pisoFecha}). AFIP no deja retroceder: estas facturas NO quedarán en el período ${String(primeraTransf).slice(0, 7)}. Corré el extracto del mes vencido ANTES de emitir comprobantes del mes nuevo.`);
    job.avisoSecuencia = `Ya había un comprobante con fecha ${pisoFecha}; las facturas del extracto no pudieron quedar en ${String(primeraTransf).slice(0, 7)}.`;
  }

  let maxFechaUsada = pisoFecha; // se actualiza después de cada emisión exitosa

  /* 24/11/2026: antes de emitir, se consulta la facturación de Ornella (cuenta compartida). Si no se puede, no se emite. */
  let verifOrnella = null, errorOrnella = "", verifCaja = null, errorCaja = "", listaNunca = null;
  try { listaNunca = await Nunca.leer(supabase); } catch (eN) { console.warn("⚠️ [Extracto] Lista de nunca facturar no disponible (se usa lo que eligió la app):", eN?.message); }
  try { verifCaja = await OtroCanal.verificar(supabase, transferenciasOrdenadas); }
  catch (eC) { errorCaja = eC?.message || String(eC); console.warn("⚠️ [Extracto] Facturas de la Caja no verificables, no se emite:", errorCaja); }
  try { verifOrnella = await Ornella.verificar(transferenciasOrdenadas); }
  catch (eO) { errorOrnella = eO?.message || String(eO); console.warn("⚠️ [Extracto] Ornella no verificable, no se emite:", errorOrnella); }

  for (const t of transferenciasOrdenadas) {
    const cuitCliente = onlyDigits(String(t.cuit || ""));
    const monto       = Math.abs(Number(t.monto || 0));
    const nombre      = String(t.nombre || "Cliente");
    const fechaTransf = String(t.fecha || fecha);
    /* 24/11/2026: cada resultado de esta transferencia (emitida, omitida o con error) se anota con SU transferencia
       (referencia, fecha y monto), para que el reporte la ubique exacta aunque el cliente haya transferido varias veces.
       El bloque finally corre también en cada «continue». */
    const resultadosAntes = job.resultados.length;
    try {

    // CbteFch: se respeta la fecha real de la transferencia, acotada a la
    // ventana [fechaMinAfip … hoy] y sin retroceder respecto de la última
    // factura ya emitida en esta secuencia (AFIP 10016).
    // Con esto, una transferencia del 24/8 facturada el 1/9 queda p.ej. 27/8:
    // fecha de agosto, período agosto — aunque no coincida con la transferencia.
    let fechaFact = fechaTransf;
    if (fechaFact < fechaMinAfip) {
      console.warn(`⚠️ [Extracto] ${nombre}: transferencia ${fechaTransf} fuera de la ventana AFIP (${AFIP_MAX_DIAS_ATRAS}d corridos) → facturando con ${fechaMinAfip}`);
      fechaFact = fechaMinAfip;
    }
    if (fechaFact > fecha) fechaFact = fecha; // nunca postdatar más allá de hoy
    if (fechaFact < maxFechaUsada) {
      console.warn(`⚠️ [Extracto] ${nombre}: fecha ${fechaFact} < piso secuencia ${maxFechaUsada} → ajustando`);
      fechaFact = maxFechaUsada;
    }

    if (cuitCliente.length !== 11 || monto <= 0) {
      job.resultados.push({ ok: false, nombre, cuit: cuitCliente, monto, error: "CUIT inválido o monto cero" });
      job.errores++;
      job.progreso++;
      continue;
    }

    /* 01/12/2026: transferencia desde otra cuenta del mismo titular: no es venta, nunca se factura. */
    if (cuitCliente === CUIT_PROPIO_TXT) {
      console.warn(`⚠️ [Extracto] NO EMITIDO (cuenta propia): ${nombre} | $${monto}`);
      job.resultados.push({ ok: true, skipped: true, propia: true, nombre, cuit: cuitCliente, monto, total: monto, pdfUrl: "", comprobante: "Cuenta propia", motivo: "Transferencia entre cuentas propias (mismo CUIT): no es una venta" });
      job.progreso++;
      continue;
    }
    const dNunca = Nunca.decidir(t, listaNunca);
    if (!dNunca.emitir) {
      console.warn(`⚠️ [Extracto] NO EMITIDO (nunca facturar): ${nombre} | $${monto}`);
      job.resultados.push(Object.assign({ nombre, cuit: cuitCliente, monto, total: monto, pdfUrl: "" }, dNunca.resultado));
      job.progreso++;
      continue;
    }
    const dCaja = OtroCanal.decidir(t, verifCaja && verifCaja.marcas[transferenciasOrdenadas.indexOf(t)], errorCaja);
    if (!dCaja.emitir) {
      console.warn(`⚠️ [Extracto] NO EMITIDO (ya facturada desde la Caja/otro canal): ${nombre} | $${monto} | ${dCaja.resultado.motivo || dCaja.resultado.error}`);
      job.resultados.push(Object.assign({ nombre, cuit: cuitCliente, monto, pdfUrl: "" }, dCaja.resultado));
      if (!dCaja.resultado.ok) job.errores++;
      job.progreso++;
      continue;
    }
    const dOrn = Ornella.decidir(t, verifOrnella && verifOrnella.marcas[transferenciasOrdenadas.indexOf(t)], errorOrnella);
    if (!dOrn.emitir) {
      console.warn(`⚠️ [Extracto] NO EMITIDO (Ornella): ${nombre} | $${monto} | ${dOrn.resultado.motivo || dOrn.resultado.error}`);
      job.resultados.push(Object.assign({ nombre, cuit: cuitCliente, monto, total: monto, pdfUrl: "" }, dOrn.resultado));
      if (!dOrn.resultado.ok) job.errores++;
      job.progreso++;
      continue;
    }

    // Deduplicación: evitar doble facturación.
    // 1) Por referencia bancaria (exacto: dos transferencias del mismo cliente por el
    //    mismo monto son facturas distintas).
    // 2) Contra facturas guardadas SIN referencia (anteriores a sep-2026): CUIT + monto
    //    (total facturado = monto transferido) en el mes de la transferencia o el siguiente.
    const referencia = String(t.referencia || "").trim();
    if (supabase) {
      try {
        let dup = null;
        if (referencia) {
          ({ data: dup } = await supabase
            .from("facturas")
            .select("comprobante, total")
            .eq("cuit_cliente", cuitCliente)
            .eq("referencia_bancaria", referencia)
            .gt("total", 0)
            .limit(1));
        }
        // Sin referencia, o facturas viejas guardadas sin referencia: CUIT + monto
        if (!dup?.length) {
          const [anioTransf, mesTransf] = fechaTransf.split("-").map(Number);
          const desde = `${anioTransf}-${pad(mesTransf, 2)}-01`;
          const hastaD = new Date(anioTransf, mesTransf + 1, 0);
          const hasta = `${hastaD.getFullYear()}-${pad(hastaD.getMonth() + 1, 2)}-${pad(hastaD.getDate(), 2)}`;
          ({ data: dup } = await supabase
            .from("facturas")
            .select("comprobante, total")
            .eq("cuit_cliente", cuitCliente)
            .gte("fecha", desde)
            .lte("fecha", hasta)
            .gte("total", monto - 2)
            .lte("total", monto + 2)
            .is("referencia_bancaria", null)
            .limit(1));
        }
        if (dup && dup.length > 0) {
          console.warn(`⚠️ [Extracto] OMITIDO (ya facturado): CUIT ${cuitCliente} | $${monto} | ${dup[0].comprobante}`);
          job.resultados.push({ ok: true, skipped: true, nombre, cuit: cuitCliente, comprobante: dup[0].comprobante, total: dup[0].total, pdfUrl: "" });
          job.progreso++;
          continue;
        }
      } catch (dupErr) {
        console.warn("⚠️ [Extracto] No se pudo verificar duplicado:", dupErr?.message);
      }
    }

    // Dedup robusto: si AFIP lo autorizó pero Supabase falló, queda en afip_vouchers_pendientes
    if (supabase) {
      try {
        const [anioT, mesT] = fechaTransf.split("-").map(Number);
        const montoConIvaP  = round2(monto * 1.21);
        const { data: pendiente } = await supabase
          .from("afip_vouchers_pendientes")
          .select("id, cae, nro_comprobante, punto_venta, cbte_tipo")
          .eq("cuit_cliente", cuitCliente)
          .eq("mes",  mesT  || (new Date().getMonth() + 1))
          .eq("anio", anioT || new Date().getFullYear())
          .gte("total", montoConIvaP - 2)
          .lte("total", montoConIvaP + 2)
          // "completo" ya está en facturas (lo cubre el dedup de arriba); acá sólo
          // los que AFIP autorizó pero no llegaron a guardarse
          .eq("estado", "afip_ok")
          .limit(1);
        if (pendiente && pendiente.length > 0) {
          const p = pendiente[0];
          const compPnd = labelExtracto(p.cbte_tipo || CBTE_TIPO_REAL, p.punto_venta || pv, p.nro_comprobante || 0);
          console.warn(`⚠️ [Extracto] OMITIDO (pendiente AFIP OK): CUIT ${cuitCliente} | CAE ${p.cae} | ${compPnd}`);
          job.resultados.push({ ok: true, skipped: true, nombre, cuit: cuitCliente, comprobante: compPnd, total: montoConIvaP, pdfUrl: "" });
          job.progreso++;
          continue;
        }
      } catch (pErr) {
        console.warn("⚠️ [Extracto] No se pudo verificar pendientes:", pErr?.message);
      }
    }

    try {
      const items    = buildItemsParaMonto(monto, cuenta.catalogo);
      const impTotal = round2(items.reduce((a, x) => a + Number(x.subtotalConIva || 0), 0));
      const impNeto  = round2(impTotal / 1.21);
      const impIVA   = round2(impTotal - impNeto);
      const rec      = await getReceptorDesdePadron(cuitCliente);
      const { tipo: tipoFactura, condId: condIvaReceptorId } = comprobanteParaReceptor(rec);

      // Registrar intención ANTES de llamar a AFIP: si createVoucher OK pero Supabase falla,
      // el registro queda en 'afip_ok' y el dedup lo detecta en la próxima corrida.
      let _pendienteId = null;
      if (supabase) {
        try {
          const [anioT, mesT] = fechaTransf.split("-").map(Number);
          const { data: ins } = await supabase
            .from("afip_vouchers_pendientes")
            .insert({
              cuit_cliente: cuitCliente,
              mes:  mesT  || (new Date().getMonth() + 1),
              anio: anioT || new Date().getFullYear(),
              total: round2(monto * 1.21),
              estado: "iniciado",
              cbte_tipo: tipoFactura
            })
            .select("id").single();
          if (ins) _pendienteId = ins.id;
        } catch (insErr) {
          console.warn("⚠️ [Pendiente] insert intent:", insErr?.message);
        }
      }

      let nro, afipResult;
      let fechaFactEfectiva = fechaFact, choques = 0;
      for (let intento = 0; intento <= 3; intento++) {
        nro = (await afip.ElectronicBilling.getLastVoucher(pv, tipoFactura)) + 1;
        const vd = {
          CantReg: 1, PtoVta: pv, CbteTipo: tipoFactura, Concepto: 1,
          DocTipo: 80, DocNro: Number(cuitCliente),
          CbteDesde: nro, CbteHasta: nro, CbteFch: yyyymmdd(fechaFactEfectiva),
          ImpTotal: impTotal, ImpTotConc: 0, ImpNeto: impNeto,
          ImpOpEx: 0, ImpIVA: impIVA, ImpTrib: 0,
          MonId: "PES", MonCotiz: 1,
          Iva: [{ Id: 5, BaseImp: impNeto, Importe: impIVA }],
          CondicionIVAReceptorId: condIvaReceptorId  // RG 5.616
        };
        try {
          afipResult = await afip.ElectronicBilling.createVoucher(vd);
          break;
        } catch (afipErr) {
          const msg = String(afipErr?.message || "");
          if (intento < 3 && msg.includes("10016")) {
            /* 16/12/2026: si mientras tanto otro emitió (cambió el último número), el rechazo fue por el NÚMERO: se reintenta con
               la misma fecha. Antes pasaba directo a la fecha de hoy y a fin de mes la factura se iba al mes siguiente. */
            if (!choques && (await afip.ElectronicBilling.getLastVoucher(pv, tipoFactura)) + 1 !== nro) {
              choques++;
              console.warn(`⚠️ [AFIP] 10016 por número (otro comprobante tomó el ${nro}): se reintenta con la misma fecha`);
              continue;
            }
            // En el reintento usamos hoy: puede ser error de número O de fecha (si el último
            // comprobante fue emitido con fecha posterior a fechaFact, AFIP rechaza la fecha vieja)
            fechaFactEfectiva = todayISO();
            console.warn(`⚠️ [AFIP] 10016 intento ${intento + 1}/2 para CUIT ${cuitCliente}, reintentando con fecha ${fechaFactEfectiva}...`);
            await new Promise(r => setTimeout(r, 800));
            continue;
          }
          throw afipErr;
        }
      }

      // PDF, QR y base deben llevar la fecha con la que ARCA autorizó (puede haber cambiado en el reintento)
      fechaFact = fechaFactEfectiva;

      // AFIP autorizó — marcar como afip_ok para que el dedup lo detecte si Supabase falla abajo
      if (supabase && _pendienteId) {
        supabase.from("afip_vouchers_pendientes")
          .update({ estado: "afip_ok", cae: String(afipResult.CAE), nro_comprobante: nro, punto_venta: pv, updated_at: new Date().toISOString() })
          .eq("id", _pendienteId)
          .then(() => {}).catch(e => console.warn("⚠️ [Pendiente] update afip_ok:", e?.message));
      }

      const qrPayload = {
        ver: 1, fecha: fechaFact, cuit: CUIT_DISTRIBUIDORA, ptoVta: pv,
        tipoCmp: tipoFactura, nroCmp: nro, importe: impTotal,
        moneda: "PES", ctz: 1, tipoDocRec: 80, nroDocRec: Number(cuitCliente),
        tipoCodAut: "E", codAut: Number(afipResult.CAE)
      };
      const qrDataUrl = await QRCode.toDataURL(
        `https://www.arca.gob.ar/fe/qr/?p=${Buffer.from(JSON.stringify(qrPayload)).toString("base64")}`,
        { margin: 2, width: 360 }
      );

      const itemsCalc = items.map(it => ({
        ...it,
        subtotalNeto: round2(Number(it.subtotalConIva) / 1.21),
        precioNeto:   round2((Number(it.subtotalConIva) / 1.21) / it.cantidad)
      }));

      const htmlPDF = buildFacturaHtml({
        receptor: { cuit: cuitCliente, nombre: rec.nombre, condicionIVA: CONDICION_IVA_TXT[condIvaReceptorId], domicilioAfip: rec.domicilioAfip, domicilioRemito: "" },
        fechaISO: fechaFact, pv, nro, items: itemsCalc,
        neto: impNeto, iva: impIVA, total: impTotal,
        cae: afipResult.CAE, caeVtoISO: afipResult.CAEFchVto,
        condicionVenta, qrDataUrl, isPreview: false,
        refBanco: String(t.referencia || ""),
        refFechaTransf: fechaTransf.split("-").reverse().join("/"),
        cbteTipo: tipoFactura
      });

      let pdfPublicUrl = "", pdfMail = null;
      try {
        const pdfBuffer = await crearPdfLocal(htmlPDF, `FA${infoTipoCbte(tipoFactura).letra}_${pad(pv, 5)}-${pad(nro, 8)}`);
        pdfMail = pdfBuffer;
        pdfPublicUrl = await savePublicPdf(pdfBuffer, `FA${infoTipoCbte(tipoFactura).letra}_${pad(pv, 5)}-${pad(nro, 8)}`);
        console.log(`✅ [PDF] Extracto ${pad(pv,5)}-${pad(nro,8)}: ${pdfBuffer.length} bytes`);
      } catch (pdfErr) {
        console.warn(`⚠️ [PDF] Extracto PDF falló (factura ya tiene CAE): ${pdfErr?.message}`);
      }

      const comprobante = labelExtracto(tipoFactura, pv, nro);

      await guardarComprobanteGeneralEnDB({
        comprobante, cbteTipo: tipoFactura,
        cuitCliente, nombreCliente: rec.nombre, domicilio: rec.domicilioAfip || "",
        nro, pv, cae: afipResult.CAE, impTotal,
        pdfPublicUrl, condicionVenta: `${condicionVenta} · EXTRACTO${esCC ? " CC" : ""}`,   // «EXTRACTO CC» = cuenta corriente (01/12/2026)
        fecha: fechaFact, items, emailAEnviar: DEFAULT_EMAIL,
        referenciaBancaria: String(t.referencia || ""),
        fechaTransferenciaBanco: fechaTransf
      });

      // Guardado en Supabase OK — marcar pendiente como completo
      if (supabase && _pendienteId) {
        supabase.from("afip_vouchers_pendientes")
          .update({ estado: "completo", updated_at: new Date().toISOString() })
          .eq("id", _pendienteId)
          .then(() => {}).catch(e => console.warn("⚠️ [Pendiente] update completo:", e?.message));
      }

      /* 18/12/2026: si el CUIT tiene email en la ficha única, la factura le llega sola al cliente (con copia oculta a la casilla
         propia la primera semana). Nunca frena el extracto: la factura ya tiene CAE y quedó guardada. */
      let mailCliente = { a: "", estado: "" };
      try {
        if (EmailCliente.extractoMailActivo()) {
          const ems = await EmailCliente.emailsPorCuit(supabase, cuitCliente);
          if (ems.length && pdfMail?.length && pdfPublicUrl) {
            const r = await enviarEmailFactura({
              mailParts: [{ parte: 1, totalPartes: 1, pv, nro, cae: afipResult.CAE, total: impTotal, pdfUrl: pdfPublicUrl, comprobante }],
              mailAttachments: [{ filename: nombreArchivoComprobante(comprobante, rec.nombre), content: pdfMail, contentType: "application/pdf" }],
              rec, cuitCliente, domicilioRemitoIn: "", condicionVenta,
              subtotalBrutoIn: 0, descuentoPctIn: 0, descuentoImporteIn: 0, totalFinalIn: 0,
              emailAEnviar: ems.join(", "),
              copiaOculta: EmailCliente.copiaOcultaActiva() ? DEFAULT_EMAIL : ""
            });
            mailCliente = { a: ems.join(", "), estado: r.sent ? "enviado" : "falló: " + r.error };
            await new Promise(r2 => setTimeout(r2, 600));   // Resend: no más de 2 envíos por segundo
          } else if (ems.length) {
            mailCliente = { a: ems.join(", "), estado: "sin PDF: no se mandó" };
          }
        }
      } catch (mErr) {
        mailCliente.estado = "falló: " + (mErr?.message || mErr);
        console.warn(`⚠️ [Extracto] Mail al cliente ${cuitCliente}: ${mailCliente.estado}`);
      }

      job.totalFacturado = round2(job.totalFacturado + impTotal);
      job.resultados.push({
        ok: true, nombre: rec.nombre, cuit: cuitCliente,
        comprobante, cae: afipResult.CAE, total: impTotal, pdfUrl: pdfPublicUrl,
        ...(mailCliente.a ? { emailCliente: mailCliente.a, emailClienteEstado: mailCliente.estado } : {})
      });
      job.progreso++;
      if (fechaFact > maxFechaUsada) maxFechaUsada = fechaFact; // mantener piso para próxima
      console.log(`✅ [Extracto] Factura emitida: ${comprobante} | CUIT ${cuitCliente} | $${impTotal}`);

    } catch (err) {
      const errStatus = err?.response?.status || err?.status;
      const errBody   = err?.response?.data || err?.data;
      console.error(`❌ [Extracto] Error en CUIT ${cuitCliente}: ${err?.message}${errStatus ? ` [HTTP ${errStatus}]` : ""}${errBody ? " | " + JSON.stringify(errBody).slice(0, 400) : ""}`);
      job.resultados.push({ ok: false, nombre, cuit: cuitCliente, monto, error: err?.message || "Error AFIP" });
      job.errores++;
      job.progreso++;
    }

    } finally {
      for (let k = resultadosAntes; k < job.resultados.length; k++) {
        Object.assign(job.resultados[k], { referencia: String(t.referencia || ""), fechaTransf, montoTransf: monto });
      }
    }

    // Persistir progreso tras cada transferencia: si Render recicla el proceso
    // a mitad de corrida, el polling recupera el estado desde Storage y no se
    // pierde el rastro de qué se emitió.
    await persistirJobExtracto(jobId, job);
  }

  /* 16/12/2026: el reporte no se manda acá: se suma a lo pendiente y sale junto con la otra cuenta (o solo, a los 10 minutos).
     El período conciliado es el de las transferencias del extracto (no "hoy"): el Excel mira agosto aunque la corrida sea el 1/9. */
  await Corridas.agregar({ jobId, resultados: job.resultados, todasTransferencias, emailReporte, fecha: `${String(primeraTransf).slice(0, 7)}-15`, totalFacturado: job.totalFacturado, impuestos, fechaCorrida: todayISO(), cuenta });

  job.estado = "terminado";
  job.fin    = new Date().toISOString();
  const emitidas = job.resultados.filter(r => r.ok && !r.skipped).length;
  const omitidas = job.resultados.filter(r => r.skipped).length;
  console.log(`✅ [Job ${jobId}] Terminado: ${emitidas} emitidas | ${omitidas} omitidas | $${job.totalFacturado} | ${job.errores} errores`);

  // Persistir en Storage para que sobreviva reinicios del servidor
  await persistirJobExtracto(jobId, job);

}

// ── POST /facturar-extracto ─────────────────────────────────────
// Inicia el job en background y devuelve jobId inmediatamente.
// El celu puede guardarse: usar GET /estado-extracto/:jobId para ver progreso.
app.post("/facturar-extracto", async (req, res) => {
  try {
    const transferencias = Array.isArray(req.body.transferencias) ? req.body.transferencias : [];
    if (transferencias.length === 0) return res.status(400).json({ ok: false, message: "Sin transferencias" });

    const todasTransferencias = Array.isArray(req.body.todasTransferencias) ? req.body.todasTransferencias : [];
    const condicionVenta = String(req.body.condicionVenta || "Transferencia Bancaria");
    const emailReporte   = String(req.body.emailReporte || "santamariapablodaniel@gmail.com");
    const impuestos = req.body.impuestos && typeof req.body.impuestos === "object" ? req.body.impuestos : null;
    /* 01/12/2026: de qué cuenta es el extracto (lo devuelve la app tal como lo dio el análisis). Decide el catálogo de los
       artículos: cuenta corriente → Queruclor; lo demás → habitual. Solo se aceptan valores conocidos. */
    const cuenta = (() => {
      const c = req.body.cuenta && typeof req.body.cuenta === "object" ? req.body.cuenta : {};
      const tipo = ["corriente", "ahorro", "unica"].includes(c.tipo) ? c.tipo : "unica";
      return { tipo, numero: String(c.numero || "").replace(/[^\d\-\/.]/g, "").slice(0, 20), nombre: String(c.nombre || "").slice(0, 60), corta: String(c.corta || "").slice(0, 20),
        catalogo: c.catalogo === "queruclor" ? "queruclor" : "habitual" };
    })();
    const fecha   = todayISO();
    const cbteFch = yyyymmdd(fecha);
    const pv      = await getPtoVentaSeguro();

    const jobId = `ext_${Date.now()}_${Math.random().toString(36).slice(2, 8)}`;
    jobsExtracto.set(jobId, {
      jobId, estado: "procesando",
      progreso: 0, total: transferencias.length,
      totalFacturado: 0, errores: 0,
      resultados: [],
      inicio: new Date().toISOString()
    });

    // Responder inmediatamente — el servidor sigue procesando aunque el celu se apague
    res.json({ ok: true, jobId, estado: "procesando", total: transferencias.length });

    /* 16/12/2026: si hay otra corrida emitiendo, esta espera su turno (nunca dos a la vez sobre el mismo punto de venta). */
    const turno = Corridas.encolar(() => procesarExtractoEnBackground(jobId, { transferencias, todasTransferencias, condicionVenta, emailReporte, fecha, cbteFch, pv, impuestos, cuenta }), jobId);
    if (turno.enCola) { const j = jobsExtracto.get(jobId); j.enCola = true; persistirJobExtracto(jobId, j); console.log(`ℹ️ [Extracto] ${jobId} en cola: hay otra corrida emitiendo`); }
    turno.fin.catch(e => {
        const job = jobsExtracto.get(jobId);
        if (job) { job.estado = "error"; job.errorMsg = e?.message; }
        console.error("❌ [Job Extracto] Error fatal:", e?.message);
      });

  } catch (err) {
    const status = err?.response?.status;
    const body   = err?.response?.data;
    console.error("❌ [/facturar-extracto]", err?.message || err, status ? `HTTP ${status}` : "", body ? JSON.stringify(body).slice(0, 300) : "");
    if (!res.headersSent) res.status(500).json({ ok: false, message: err?.message || "Error al facturar extracto" });
  }
});

// ── GET /estado-extracto/:jobId ─────────────────────────────────
// Polling endpoint: devuelve progreso y resultados del job.
// Si el servidor reinició, intenta recuperar el job desde Supabase Storage.
app.get("/estado-extracto/:jobId", async (req, res) => {
  const { jobId } = req.params;
  let job = jobsExtracto.get(jobId);
  let recuperadoDeStorage = false;
  if (!job) {
    job = await cargarJobExtracto(jobId);
    recuperadoDeStorage = !!job;
  }
  if (!job) return res.status(404).json({ ok: false, message: "Job no encontrado. El servidor pudo haberse reiniciado antes de completar." });

  // Si vino de Storage y sigue "procesando", el proceso que lo corría ya no
  // existe (Render recicló el worker). Lo marcamos interrumpido y devolvemos
  // lo emitido hasta ahí: volver a correr el extracto es seguro (dedup).
  if (recuperadoDeStorage && job.estado === "procesando") {
    job.estado = "interrumpido";
    job.fin = job.fin || new Date().toISOString();
  }
  jobsExtracto.set(jobId, job);

  const emitidas = job.resultados.filter(r => r.ok && !r.skipped).length;
  const omitidas = job.resultados.filter(r => r.skipped).length;
  const finalizado = job.estado === "terminado" || job.estado === "interrumpido";
  res.json({
    ok: true,
    jobId: job.jobId,
    estado: job.estado,
    interrumpido: job.estado === "interrumpido",
    enCola: !!job.enCola && job.estado === "procesando",
    reporte: Corridas.estado(jobId),
    avisoSecuencia: job.avisoSecuencia || null,
    progreso: job.progreso,
    total: job.total,
    porcentaje: job.total > 0 ? Math.round((job.progreso / job.total) * 100) : 0,
    totalFacturado: job.totalFacturado,
    facturasEmitidas: emitidas,
    omitidas,
    omitidasOrnella: job.resultados.filter(r => r.skipped && r.ornella).length,
    omitidasCaja: job.resultados.filter(r => r.skipped && r.otroCanal).length,
    omitidasNunca: job.resultados.filter(r => r.skipped && r.nuncaFacturar).length,
    errores: job.errores,
    inicio: job.inicio,
    fin: job.fin || null,
    resultados: finalizado ? job.resultados : []
  });
});

// ================================================================
// ✉️  MAILER PROVEEDORES
// ================================================================
const MAILER_SECRET      = process.env.MAILER_SECRET || "";
const MAILER_FROM_EMAIL  = process.env.MAILER_FROM_EMAIL  || "ventas@mercadolimpio.ar";
const MAILER_FROM_NAME   = process.env.MAILER_FROM_NAME   || "Mercado Limpio";
const MAILER_REPLY_TO    = process.env.MAILER_REPLY_TO    || GMAIL_USER || "distribuidoramercadolimpio@gmail.com";
const MAILER_CONTACTS_PATH = "mailer/contacts.json";

// Helpers para persistir contactos en Supabase Storage
async function loadMailerContacts() {
  if (!supabase) return [];
  try {
    const { data, error } = await supabase.storage
      .from(SUPABASE_STORAGE_BUCKET)
      .download(MAILER_CONTACTS_PATH);
    if (error || !data) return [];
    const text = await data.text();
    return JSON.parse(text);
  } catch { return []; }
}

async function saveMailerContacts(contacts) {
  if (!supabase) return;
  const blob = new Blob([JSON.stringify(contacts, null, 2)], { type: "application/json" });
  await supabase.storage
    .from(SUPABASE_STORAGE_BUCKET)
    .upload(MAILER_CONTACTS_PATH, blob, { upsert: true, contentType: "application/json" });
}

async function addMailerContact(email) {
  const e = email.trim().toLowerCase();
  let contacts = await loadMailerContacts();
  contacts = [e, ...contacts.filter(c => c !== e)].slice(0, 200);
  await saveMailerContacts(contacts);
}

// Middleware de autenticación del mailer (X-Mailer-Secret header)
function mailerAuth(req, res, next) {
  if (!MAILER_SECRET) return next(); // sin secret configurado = abierto (solo para desarrollo)
  const header = req.headers["x-mailer-secret"] || "";
  if (header !== MAILER_SECRET) {
    return res.status(401).json({ ok: false, error: "No autorizado" });
  }
  next();
}

// GET /mailer/contacts
app.get("/mailer/contacts", mailerAuth, async (_req, res) => {
  try {
    const contacts = await loadMailerContacts();
    res.json(contacts);
  } catch (err) {
    res.status(500).json({ ok: false, error: err.message });
  }
});

// POST /mailer/send
app.post("/mailer/send", mailerAuth, mailerUpload.array("archivos", 20), async (req, res) => {
  try {
    if (!resendClient) return res.status(500).json({ ok: false, error: "Resend no configurado en el worker" });

    const { to, subject, message } = req.body;
    if (!to || !subject || !message) {
      return res.status(400).json({ ok: false, error: "Faltan campos: to, subject, message" });
    }

    const emailRegex = /^[^\s@]+@[^\s@]+\.[^\s@]+$/;
    const destinatarios = to.split(",").map(e => e.trim()).filter(Boolean);
    for (const email of destinatarios) {
      if (!emailRegex.test(email)) {
        return res.status(400).json({ ok: false, error: `Email inválido: ${email}` });
      }
    }

    const attachments = (req.files || []).map(file => ({
      filename: file.originalname,
      content: file.buffer
    }));

    const htmlBody = `
      <div style="font-family:Arial,sans-serif;font-size:15px;color:#1e293b;line-height:1.6;max-width:680px">
        ${message
          .replace(/&/g,"&amp;").replace(/</g,"&lt;").replace(/>/g,"&gt;")
          .replace(/\n/g,"<br>")}
        <br><br>
        <hr style="border:none;border-top:1px solid #e2e8f0;margin:24px 0">
        <p style="font-size:12px;color:#94a3b8;margin:0">
          ${MAILER_FROM_NAME} · Buenos Aires, Argentina<br>
          Para responder a este email, usá Responder directamente.
        </p>
      </div>`;

    console.log(`📤 [Mailer] → ${destinatarios.join(", ")} | ${subject} | adjuntos: ${attachments.length}`);

    const { data, error } = await resendClient.emails.send({
      from:        `"${MAILER_FROM_NAME}" <${MAILER_FROM_EMAIL}>`,
      to:          destinatarios,
      reply_to:    MAILER_REPLY_TO,
      subject,
      html:        htmlBody,
      attachments
    });

    if (error) {
      console.error("❌ [Mailer] Resend error:", error);
      return res.status(500).json({ ok: false, error: error.message || JSON.stringify(error) });
    }

    // Guardar contactos de forma asíncrona (no bloquea la respuesta)
    destinatarios.forEach(e => addMailerContact(e).catch(() => {}));

    console.log(`✅ [Mailer] Enviado | id=${data?.id}`);
    res.json({ ok: true, id: data?.id });

  } catch (err) {
    console.error("❌ [Mailer]", err?.message || err);
    res.status(500).json({ ok: false, error: err.message });
  }
});

// ── POST /compras/chat ─────────────────────────────────────────────────────
// Chat de IA para el sistema de predicción de compras.
// Body: { messages: [{role:"user"|"assistant", content:string}], contexto?: string }
// El front-end puede enviar el contexto pre-armado (más eficiente)
// o el endpoint puede cargarlo desde Supabase si se omite.
app.post("/compras/chat", async (req, res) => {
  if (!geminiModel) {
    return res.status(503).json({ ok: false, error: "IA no configurada (GEMINI_API_KEY faltante)" });
  }

  const { messages = [], contexto = "" } = req.body || {};

  if (!messages.length) {
    return res.status(400).json({ ok: false, error: "Se requiere al menos un mensaje" });
  }

  // Último mensaje del usuario
  const lastMsg = [...messages].reverse().find(m => m.role === "user");
  if (!lastMsg) {
    return res.status(400).json({ ok: false, error: "No se encontró mensaje del usuario" });
  }

  // Historial reciente (últimas 10 interacciones)
  const recentHistory = messages.slice(-10);
  const histTxt = recentHistory
    .map(m => `${m.role === "user" ? "Usuario" : "Asistente"}: ${m.content}`)
    .join("\n");

  const prompt = `Sos el asistente de compras de Mercado Limpio Distribuidora.
Tu función es ayudar al dueño a decidir QUÉ comprar, CUÁNTO y CUÁNDO.
Respondé en español rioplatense. Sé directo, concreto y útil.
Usá los datos reales del negocio para dar recomendaciones específicas con números.
Máximo 150 palabras. Sin listas de más de 5 ítems. Sin asteriscos.

${contexto || "Contexto del negocio no disponible en este momento."}

CONVERSACIÓN:
${histTxt}

Asistente:`;

  try {
    // Usamos un modelo sin JSON forzado para respuestas conversacionales
    const chatModel = genAI.getGenerativeModel({
      model: "gemini-2.5-flash",
      generationConfig: { temperature: 0.4, maxOutputTokens: 300 }
    });
    const result = await chatModel.generateContent(prompt);
    const text = result.response.text().trim();
    console.log(`✅ [Compras Chat] ${text.slice(0, 80)}...`);
    res.json({ ok: true, text });
  } catch (err) {
    console.error("❌ [Compras Chat]", err?.message || err);
    res.status(500).json({ ok: false, error: err.message });
  }
});

// ── Error handler final ─────────────────────────────────────────
// Captura errores de subida (multer/busboy): "Unexpected end of form" cuando el
// cliente corta la conexión a mitad del upload, archivo demasiado grande, etc.
// Sin esto Express imprime un stack trace y responde un HTML de error.
// eslint-disable-next-line no-unused-vars
app.use((err, req, res, next) => {
  const msg = String(err?.message || err || "");
  const esUpload =
    err?.name === "MulterError" ||
    /unexpected end of form|multipart|file too large|LIMIT_FILE_SIZE/i.test(msg);

  if (esUpload) {
    console.warn(`⚠️ [Upload] ${req.method} ${req.path}: ${msg}`);
    if (!res.headersSent) {
      return res.status(400).json({
        ok: false,
        message: "La subida se interrumpió. Reintentá con el servidor activo."
      });
    }
    return;
  }

  console.error(`❌ [Error no manejado] ${req.method} ${req.path}:`, msg);
  if (!res.headersSent) res.status(500).json({ ok: false, message: "Error interno" });
});
