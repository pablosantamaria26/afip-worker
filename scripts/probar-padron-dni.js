/* Prueba SIN red de lib/padron-dni.js (30/12/2026). ARCA y el padrón son dobles.
     node scripts/probar-padron-dni.js */
const P = require("../lib/padron-dni");
let ok = 0, mal = 0;
const t = (n, c, d) => { c ? ok++ : mal++; console.log((c ? "  ✓ " : "  ✗ ") + n + (!c && d != null ? " — " + JSON.stringify(d).slice(0, 300) : "")); };
function appFalsa() {
  const rutas = {}; const app = { get: (p, h) => { rutas["GET " + p] = h; } };
  const llamar = dni => new Promise(res => { let status = 200; const resp = { status(s) { status = s; return resp; }, json(j) { res({ status, json: j }); } }; rutas["GET /padron/dni/:dni"]({ params: { dni } }, resp); });
  return { app, llamar };
}
/* Padrón doble: cuit → { nombre, cond } ; lo que no está devuelve «CUIT x» sin confirmar (igual que el servidor real). */
function mundo(personas, porDoc) {
  const m = { llamadasDoc: 0, llamadasRec: 0, falla: false };
  m.deps = {
    idsPorDocumento: async dni => { m.llamadasDoc++; if (m.falla) throw new Error("ARCA no responde"); return porDoc ? porDoc(dni) : null; },
    receptor: async c => { m.llamadasRec++; const p = personas[c]; return p ? { nombre: p.nombre, condicionIVA: p.cond, condicionIvaId: p.id, condicionConfirmada: true } : { nombre: "CUIT " + c, condicionIVA: "IVA Responsable Inscripto", condicionConfirmada: false }; },
    comprobante: rec => ({ letra: rec.condicionConfirmada && (rec.condicionIvaId === 5 || rec.condicionIvaId === 4) ? "B" : "A" }),
  };
  return m;
}
(async () => {
  // Dígito verificador y CUIL posibles (casos reales de dominio público: formato, no personas)
  t("verificador de 20-12345678 es 6", P.verificador("2012345678") === 6);
  t("cuitValido acepta con guiones y rechaza un dígito cambiado", P.cuitValido("20-12345678-6") && !P.cuitValido("20-12345678-5") && !P.cuitValido("2012345678"));
  const pos = P.cuilesPosibles("12345678");
  t("un DNI arma hasta 4 CUIL, todos válidos y con el DNI adentro", pos.length >= 2 && pos.length <= 4 && pos.every(c => P.cuitValido(c) && c.slice(2, 10) === "12345678"), pos);
  t("un DNI de 7 números se completa con cero adelante", P.cuilesPosibles("5123456").every(c => c.slice(2, 10) === "05123456" && P.cuitValido(c)));
  t("no arma nada con 6 o con 9 números", P.cuilesPosibles("123456").length === 0 && P.cuilesPosibles("123456789").length === 0);
  let hay10 = false; for (let n = 30000000; n < 30000200 && !hay10; n++) if (P.cuilesPosibles(String(n)).length < 4) hay10 = true;
  t("las combinaciones con verificador 10 se descartan", hay10);

  const mujer = pos.find(c => c.startsWith("27")), varon = pos.find(c => c.startsWith("20"));
  // 1) ARCA devuelve la clave del documento
  let m = mundo({ [mujer]: { nombre: "PEREZ MARIA", cond: "Consumidor Final", id: 5 } }, () => [Number(mujer)]);
  let r = await P.buscarPorDni("12.345.678", m.deps);
  t("ARCA devuelve la clave: un candidato, con nombre y Factura B", r.ok && r.via === "arca" && r.candidatos.length === 1 && r.candidatos[0].cuit === mujer && r.candidatos[0].nombre === "PEREZ MARIA" && r.candidatos[0].letra === "B", r);
  t("  y consultó el padrón una sola vez", m.llamadasRec === 1, m.llamadasRec);
  // 2) ARCA devuelve una sola clave como número suelto (no lista)
  m = mundo({ [varon]: { nombre: "GOMEZ JUAN", cond: "Responsable Monotributo", id: 6 } }, () => Number(varon));
  r = await P.buscarPorDni("12345678", m.deps);
  t("clave suelta (no lista): monotributista → Factura A", r.candidatos.length === 1 && r.candidatos[0].letra === "A" && r.candidatos[0].condicionIVA === "Responsable Monotributo", r);
  // 3) ARCA no encuentra nada → se arman los CUIL y queda solo el que existe
  m = mundo({ [mujer]: { nombre: "PEREZ MARIA", cond: "Consumidor Final", id: 5 } }, () => null);
  r = await P.buscarPorDni("12345678", m.deps);
  t("ARCA sin resultado: se calcula y queda solo el que el padrón conoce", r.via === "calculado" && r.candidatos.length === 1 && r.candidatos[0].cuit === mujer, r);
  // 4) ARCA falla → mismo respaldo
  m = mundo({ [varon]: { nombre: "GOMEZ JUAN", cond: "Consumidor Final", id: 5 } }, null); m.falla = true;
  r = await P.buscarPorDni("12345678", m.deps);
  t("ARCA caída en la búsqueda por documento: respaldo calculado", r.ok && r.via === "calculado" && r.candidatos.length === 1 && r.candidatos[0].cuit === varon, r);
  // 5) nadie con ese DNI
  m = mundo({}, () => null);
  r = await P.buscarPorDni("12345678", m.deps);
  t("DNI que ARCA no conoce: lista vacía, sin inventar un CUIL", r.ok && r.candidatos.length === 0, r);
  // 6) ARCA devuelve claves de otro documento o una sociedad → se ignoran
  m = mundo({ [mujer]: { nombre: "PEREZ MARIA", cond: "Consumidor Final", id: 5 } }, () => ["30712345671", "20999999993", mujer]);
  r = await P.buscarPorDni("12345678", m.deps);
  t("claves de otro documento o de una sociedad se descartan", r.candidatos.length === 1 && r.candidatos[0].cuit === mujer, r);
  // 7) dos claves del mismo DNI (documentos viejos duplicados) → las dos, para elegir por el nombre
  m = mundo({ [mujer]: { nombre: "PEREZ MARIA", cond: "Consumidor Final", id: 5 }, [varon]: { nombre: "GOMEZ JUAN", cond: "Consumidor Final", id: 5 } }, () => [varon, mujer, varon]);
  r = await P.buscarPorDni("12345678", m.deps);
  t("dos personas con el mismo número: devuelve las dos, sin repetir", r.candidatos.length === 2 && new Set(r.candidatos.map(c => c.nombre)).size === 2, r);
  // 8) ARCA da la clave pero el padrón no trae el nombre → se devuelve igual, sin nombre
  m = mundo({}, () => [mujer]);
  r = await P.buscarPorDni("12345678", m.deps);
  t("clave informada por ARCA sin nombre en el padrón: se devuelve con nombre vacío", r.candidatos.length === 1 && r.candidatos[0].nombre === "" && r.candidatos[0].confirmada === false, r);
  // 9) entradas inválidas
  r = await P.buscarPorDni("1234", mundo({}).deps); t("DNI corto: 400 con mensaje claro", !r.ok && r.status === 400 && /7 u 8/.test(r.message), r);
  r = await P.buscarPorDni("20123456786", mundo({}).deps); t("11 números no es un DNI: 400", !r.ok && r.status === 400, r);

  // Ruta
  m = mundo({ [mujer]: { nombre: "PEREZ MARIA", cond: "Consumidor Final", id: 5 } }, () => [mujer]);
  const { app, llamar } = appFalsa(); P.montarPadronDni(app, m.deps);
  let x = await llamar("12345678");
  t("ruta: 200 con el candidato y sin el campo status", x.status === 200 && x.json.ok && x.json.candidatos[0].cuit === mujer && !("status" in x.json), x);
  x = await llamar("12.345.678");
  t("ruta: la segunda consulta del mismo DNI no vuelve a ARCA", m.llamadasDoc === 1 && x.json.candidatos.length === 1, m.llamadasDoc);
  x = await llamar("12");
  t("ruta: DNI inválido responde 400", x.status === 400 && x.json.ok === false, x);
  const m2 = mundo({}, () => null); const a2 = appFalsa(); P.montarPadronDni(a2.app, m2.deps);
  await a2.llamar("12345678"); await a2.llamar("12345678");
  t("ruta: un resultado vacío no se guarda (se puede reintentar)", m2.llamadasDoc === 2, m2.llamadasDoc);
  console.log("\n" + ok + "/" + (ok + mal)); process.exit(mal ? 1 : 0);
})();
