/* Clientes que solo dan el DNI (30/12/2026).
   Hay clientes nuevos (venden desde la casa) que no saben su CUIL: dan el DNI y nada más. Toda la facturación trabaja con
   una clave de 11 dígitos (CUIT o CUIL), así que acá se resuelve el DNI → CUIL una sola vez y el resto del circuito no cambia:
     GET /padron/dni/:dni  →  { ok, dni, candidatos: [{ cuit, nombre, condicionIVA, letra, confirmada }], via }
   1) Se le pregunta a ARCA qué claves tiene ese documento (padrón A13, getIdPersonaListByDocumento).
   2) Si ARCA no devuelve ninguna (o falla), se arman los CUIL posibles (prefijos 20, 27, 23 y 24 con su dígito verificador)
      y se deja solo el que existe en el padrón con nombre.
   La pantalla muestra el nombre para que quien carga confirme que es la persona. Solo lectura: no emite ni guarda nada. */
const soloDig = v => String(v == null ? "" : v).replace(/\D/g, "");
const PESOS = [5, 4, 3, 2, 7, 6, 5, 4, 3, 2];

function verificador(diez) {
  let s = 0; for (let i = 0; i < 10; i++) s += Number(diez[i]) * PESOS[i];
  const v = 11 - (s % 11);
  return v === 11 ? 0 : v;          // 10 = combinación que no existe
}
function cuitValido(c) {
  const d = soloDig(c);
  if (d.length !== 11) return false;
  const v = verificador(d.slice(0, 10));
  return v !== 10 && v === Number(d[10]);
}
/* Los CUIL que puede tener un DNI: 20 (varón), 27 (mujer), 23 y 24 (cuando el verificador de los otros daría 10). */
function cuilesPosibles(dni) {
  const d = soloDig(dni);
  if (d.length < 7 || d.length > 8) return [];
  const ocho = d.padStart(8, "0");
  return ["20", "27", "23", "24"].map(p => { const v = verificador(p + ocho); return v === 10 ? null : p + ocho + v; }).filter(Boolean);
}
const dniDe = cuit => String(Number(soloDig(cuit).slice(2, 10)));

/* deps: { idsPorDocumento(dni) → [claves], receptor(cuit) → rec del padrón, comprobante(rec) → { letra } } */
async function buscarPorDni(dni, deps) {
  const d = soloDig(dni);
  if (d.length < 7 || d.length > 8) return { ok: false, status: 400, message: "El DNI tiene 7 u 8 números." };
  const propios = cuilesPosibles(d);
  let ids = [], via = "arca", aviso = "";
  try {
    const r = await deps.idsPorDocumento(Number(d));
    ids = [].concat(r == null ? [] : r).map(x => soloDig(x)).filter(cuitValido);
  } catch (e) { aviso = String((e && e.message) || e).slice(0, 160); }
  /* Solo claves de ESE documento (ARCA también puede devolver sociedades con ese número en otro campo). */
  ids = [...new Set(ids)].filter(c => dniDe(c) === String(Number(d)) && /^2[0347]/.test(c));
  let lista = ids;
  if (!lista.length) { via = "calculado"; lista = propios; }
  const candidatos = [];
  for (const c of lista) {
    let rec = null;
    try { rec = await deps.receptor(c); } catch (_) { rec = null; }
    const nombre = rec && rec.nombre && !/^CUIT\s/.test(rec.nombre) ? rec.nombre : "";
    if (via === "calculado" && !nombre) continue;                 // un CUIL calculado solo vale si el padrón lo conoce
    const comp = rec ? deps.comprobante(rec) : null;
    candidatos.push({ cuit: c, nombre, condicionIVA: (rec && rec.condicionIVA) || "", letra: (comp && comp.letra) || "", confirmada: !!(rec && rec.condicionConfirmada) });
  }
  return { ok: true, status: 200, dni: String(Number(d)), candidatos, via, aviso: candidatos.length ? "" : aviso };
}

function montarPadronDni(app, deps) {
  const cache = new Map(), TTL = 12 * 60 * 60 * 1000;
  app.get("/padron/dni/:dni", async (req, res) => {
    const d = soloDig(req.params.dni);
    try {
      const c = cache.get(d);
      if (c && Date.now() < c.exp) return res.json(c.data);
      const r = await buscarPorDni(d, deps);
      const { status, ...cuerpo } = r;
      if (r.ok && r.candidatos.length) cache.set(d, { data: cuerpo, exp: Date.now() + TTL });
      res.status(status).json(cuerpo);
    } catch (e) { res.status(500).json({ ok: false, message: (e && e.message) || String(e) }); }
  });
}

module.exports = { montarPadronDni, buscarPorDni, cuilesPosibles, cuitValido, verificador };
