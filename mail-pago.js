/* 16/12/2026 · Link corto de la factura y bloque «Ver en línea + Pagá por transferencia» para los mails al cliente.
   El link corto es facturas.mercadolimpio.ar/<pv>-<nro>-<clave> (p. ej. /5-143-mwuncsj2): punto de venta y número sin ceros,
   y la clave es el primer sufijo aleatorio del nombre del PDF (FAA_00005-00000143_mwuncsj2_657c5ce2) — sin ella el número no alcanza.
   Si el nombre del PDF no tiene esa forma, va /f/<nombre>; si la URL no es la del storage conocido, va tal cual.
   Los datos de la cuenta son los mismos que muestra la página de la factura (Worker facturas-ml). */
const DOMINIO = "https://facturas.mercadolimpio.ar";
const PAGO = {
  alias: process.env.PAGO_ALIAS || "mercadolimpio.cs",
  cbu: process.env.PAGO_CBU || "0720533020000002757618",
  cuit: process.env.PAGO_CUIT || "23332382314",
  titular: process.env.PAGO_TITULAR || "PABLO DANIEL SANTAMARIA",
  banco: process.env.PAGO_BANCO || "Santander · Cuenta corriente en pesos",
};
const esc = s => String(s == null ? "" : s).replace(/[&<>"']/g, c => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[c]));
const cuitLindo = c => /^\d{11}$/.test(c) ? c.slice(0, 2) + "-" + c.slice(2, 10) + "-" + c.slice(10) : c;
const cbuLindo = c => /^\d{22}$/.test(c) ? c.replace(/(\d{4})(?=\d)/g, "$1 ") : c;

function linkPublicoFactura(pdfUrl) {
  const m = String(pdfUrl || "").match(/\/facturas-pdf\/pdf\/([A-Za-z0-9_-]+)\.pdf(?:$|\?)/);
  if (!m) return String(pdfUrl || "");
  const c = m[1].match(/^[A-Za-z]+_(\d{1,5})-(\d{1,8})_([A-Za-z0-9]{6,12})_[A-Za-z0-9]+$/);
  return c ? `${DOMINIO}/${Number(c[1])}-${Number(c[2])}-${c[3]}` : `${DOMINIO}/f/${m[1]}`;
}

/* links: [{ comprobante, link }] (solo los que tengan link propio). totalTxt: importe ya formateado, p. ej. "1.011.930,00".
   op.sinPago: true para una nota de crédito (no se le pide pagar nada al cliente; el botón dice «Ver la nota»). */
function bloqueLinkYPagoMail(links, totalTxt, op = {}) {
  const queEs = op.sinPago ? "la nota" : "la factura";
  const con = (links || []).filter(l => l && /^https:\/\/facturas\.mercadolimpio\.ar\//.test(String(l.link || "")));
  const botones = con.map(l => `
            <a href="${esc(l.link)}" style="display:inline-block;margin:4px 6px 4px 0;padding:12px 18px;background:#0f7a43;color:#ffffff;text-decoration:none;border-radius:10px;font-weight:bold;font-size:14px;">Ver ${queEs}${con.length > 1 ? " " + esc(l.comprobante) : ""} en línea</a>`).join("");
  const fila = (k, v) => `
              <tr><td style="padding:6px 10px 6px 0;color:#64748b;font-size:12px;text-transform:uppercase;letter-spacing:.5px;white-space:nowrap;">${k}</td><td style="padding:6px 0;font-weight:bold;color:#0f172a;font-size:14px;font-family:Consolas,Menlo,monospace;">${esc(v)}</td></tr>`;
  return `
          ${con.length ? `<div style="text-align:center;margin:22px 0 6px;">${botones}
            <p style="margin:8px 0 0;font-size:12px;color:#64748b;">Página propia del comprobante: datos y PDF${op.sinPago ? "" : ", y cómo pagarlo"}.</p>
          </div>` : ""}
          ${op.sinPago ? "" : `<div style="margin-top:22px;border:1px solid #e2e8f0;border-radius:10px;overflow:hidden;">
            <div style="background-color:#0f7a43;color:#ffffff;padding:10px 15px;font-size:13px;font-weight:bold;text-transform:uppercase;letter-spacing:.5px;">Pagá por transferencia</div>
            <table style="border-collapse:collapse;margin:10px 15px;">${fila("Alias", PAGO.alias)}${fila("CBU", cbuLindo(PAGO.cbu))}${fila("CUIT", cuitLindo(PAGO.cuit))}${fila("Titular", PAGO.titular)}${fila("Banco", PAGO.banco)}${totalTxt ? fila("Importe", "$ " + totalTxt) : ""}
            </table>
            <p style="margin:0;padding:10px 15px;background:#f8fafc;border-top:1px solid #e2e8f0;font-size:13px;color:#334155;">Cuando transfieras, respondé este correo o el WhatsApp con el comprobante y te mandamos el recibo.</p>
          </div>`}`;
}

module.exports = { linkPublicoFactura, bloqueLinkYPagoMail, PAGO, DOMINIO };
