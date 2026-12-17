// Arma el detalle de ítems de una factura de extracto a partir del monto transferido.
// Criterio mayorista: precios de lista reales (Make = lista YASH × MARGEN_MAKE + IVA),
// cantidades en múltiplos de pack, y el total cierra exacto al centavo ajustando
// la cantidad y el precio de UN renglón dentro de ±DESVIO_MAX de su precio de lista.

const IVA = 1.21;
const MARGEN_MAKE = 2;      // precio de venta neto = precio de lista YASH × 2
const DESVIO_MAX = 0.12;    // el renglón de cierre puede apartarse ±12 % de su precio

let catalogoMake = [];
try {
  catalogoMake = require("../data/catalogo-make.json").items || [];
} catch (e) {
  console.warn("⚠️ [Items] Sin data/catalogo-make.json — se usa el catálogo Make interno");
}

function packMayorista(uxb) {
  if (uxb >= 24) return 12;
  if (uxb >= 12) return 6;
  return Math.max(1, uxb);
}

function armarPools({ otros = [], makeFallback = [], principal = null }) {
  // 01/12/2026: `principal` reemplaza al catálogo Make como pool principal (cuenta corriente → artículos de Queruclor,
  // precio por CAJA y pack 1: se vende siempre por caja completa).
  const make = principal && principal.length
    ? principal.map((p) => ({ desc: p.desc, unitC: Math.round(Number(p.precio) * 100), pack: Math.max(1, Number(p.pack) || 1) }))
    : catalogoMake.length
    ? catalogoMake.map((p) => ({ desc: p.desc, unitC: Math.round(p.lista * MARGEN_MAKE * IVA * 100), pack: packMayorista(p.uxb) }))
    : makeFallback.map((p) => ({ desc: p.desc, unitC: Math.round(p.precio * 100), pack: p.precio >= 3000 ? 6 : 12 }));
  const resto = otros.map((p) => ({ desc: p.desc, unitC: Math.round(p.precio * 100), pack: p.precio >= 3000 ? 6 : 12 }));
  return { make, otros: resto };
}

const rnd = (a, b) => a + Math.floor(Math.random() * (b - a + 1));
function shuffle(arr) {
  const a = [...arr];
  for (let i = a.length - 1; i > 0; i--) {
    const j = Math.floor(Math.random() * (i + 1));
    [a[i], a[j]] = [a[j], a[i]];
  }
  return a;
}

// Busca un artículo y cantidad cuyo precio unitario (en centavos, exacto) cierre el resto.
function renglonDeCierre(restoC, pool, usados) {
  const cands = [];
  for (const p of pool) {
    if (usados.has(p.desc)) continue;
    const qMin = Math.max(1, Math.ceil(restoC / (p.unitC * (1 + DESVIO_MAX))));
    const qMax = Math.min(600, Math.floor(restoC / (p.unitC * (1 - DESVIO_MAX))));
    for (let q = qMin; q <= qMax; q++) {
      if (restoC % q !== 0) continue;
      const u = restoC / q;
      const esPack = q % p.pack === 0;
      const score = Math.abs(u / p.unitC - 1) + (esPack ? 0 : 0.06) + (q === 1 && p.pack > 1 ? 0.1 : 0);
      cands.push({ p, q, u, score });
    }
  }
  if (!cands.length) return null;
  cands.sort((a, b) => a.score - b.score);
  return cands[Math.floor(Math.random() * Math.min(5, cands.length))];
}

const gcd = (a, b) => (b ? gcd(b, a % b) : a);

// Cierre con dos renglones: el 1º en múltiplo de pack con su precio movido a lo sumo
// q2 centavos; el 2º absorbe el resto exacto dentro de ±DESVIO_MAX.
function cierreDoble(restoC, pool, usados) {
  const libres = shuffle(pool.filter((p) => !usados.has(p.desc)));
  // 1ª pasada: el 2º renglón también tiene que llegar a un pack; 2ª: cualquier cantidad
  for (const exigirPack of [true, false])
  for (const p1 of libres.slice(0, 40)) {
    for (const p2 of libres) {
      if (p2 === p1) continue;
      const share = 0.35 + Math.random() * 0.3;
      const k1 = Math.max(1, Math.round((restoC * share) / (p1.unitC * p1.pack)));
      const q1 = k1 * p1.pack;
      const r2 = restoC - q1 * p1.unitC;
      if (r2 <= p2.unitC * (1 - DESVIO_MAX)) continue;
      const q2c = r2 / p2.unitC;
      if (exigirPack && q2c < p2.pack) continue;
      const q2s = [];
      for (let q = Math.max(1, Math.floor(q2c * 0.9)); q <= Math.ceil(q2c * 1.1); q++) q2s.push(q);
      q2s.sort((a, b) => (a % p2.pack === 0 ? 0 : 1) - (b % p2.pack === 0 ? 0 : 1));
      for (const q2 of q2s) {
        if (restoC % gcd(q1, q2) !== 0) continue;
        for (let d = 0; d < q2; d++) {
          const u1 = p1.unitC + d;
          const resto2 = restoC - q1 * u1;
          if (resto2 <= 0 || resto2 % q2 !== 0) continue;
          const u2 = resto2 / q2;
          if (Math.abs(u2 / p2.unitC - 1) <= DESVIO_MAX) {
            return [{ p: p1, q: q1, u: u1 }, { p: p2, q: q2, u: u2 }];
          }
        }
      }
    }
  }
  return null;
}

// El armado es al azar: se intenta hasta 30 veces y se devuelve el primero en que TODOS los renglones quedan dentro de
// ±DESVIO_MAX de su precio de lista. Si ninguno lo logra (montos menores que el artículo más barato), va el último: cierra igual.
function armarItemsMayoristas(montoTotal, catalogos = {}) {
  let items = [];
  for (let intento = 0; intento < 30; intento++) {
    items = armarUnaVez(montoTotal, catalogos);
    if (items.every((it) => it.ok)) break;
  }
  return items.map(({ ok, ...it }) => it);
}

function armarUnaVez(montoTotal, catalogos = {}) {
  const totalC = Math.round(Number(montoTotal) * 100);
  if (!(totalC > 0)) return [];
  const { make: makeBase, otros } = armarPools(catalogos);
  /* 17/12/2026 — MEZCLA (factura manual): `catalogos.mezcla` suma otro catálogo (Queruclor, precio por caja) al de Make.
     Reparto de renglones: el 1º de la mezcla, el 2º de los «otros» (Romyl, Samantha, Todoesponja) y el resto al azar entre
     los tres; el cierre exacto puede caer en Make o en la mezcla. Sin `mezcla`, todo queda como antes. */
  const mezcla = (catalogos.mezcla || []).map((p) => ({ desc: p.desc, unitC: Math.round(Number(p.precio) * 100), pack: Math.max(1, Number(p.pack) || 1) }));
  const make = mezcla.length ? [...makeBase, ...mezcla] : makeBase;   // pool de cierre y de respaldo
  const poolDe = (i, nOtros) => {
    if (!mezcla.length) return i < nOtros ? otros : makeBase;
    if (i === 0) return mezcla;
    if (i === 1 && otros.length) return otros;
    const r = Math.random(); return r < 0.3 ? mezcla : r < 0.5 && otros.length ? otros : makeBase;
  };
  const listaC = new Map([...make, ...otros].map((p) => [p.desc, p.unitC]));

  const nLineas =
    totalC < 100000_00 ? rnd(3, 4) :
    totalC < 300000_00 ? rnd(4, 6) :
    totalC < 800000_00 ? rnd(5, 8) : rnd(7, 10);
  const nOtros = otros.length && Math.random() < 0.6 ? rnd(1, Math.min(2, nLineas - 2)) : 0;
  const reservaC = Math.round(totalC / nLineas);

  const usados = new Set();
  const lineas = [];
  let restoC = totalC;
  // 01/12/2026: ningún renglón puede dejar un resto menor que el artículo más barato (−12 %): ese resto no tendría con qué
  // cerrarse y terminaba en un renglón con precio fuera de lista. Con precios por caja (Queruclor) pasaba en montos chicos.
  // (el más barato de los que todavía quedan libres, sin contar el candidato: es el que tendría que cerrar)
  const minLibreC = (excl) => { let m = Infinity; for (const p of make) if (!usados.has(p.desc) && p.desc !== excl && p.unitC < m) m = p.unitC; return m === Infinity ? 0 : Math.round(m * (1 - DESVIO_MAX)); };
  const dejaResto = (gastoC, excl) => { const r = restoC - gastoC; return r === 0 || r >= minLibreC(excl); };

  for (let i = 0; i < nLineas - 1; i++) {
    const pool = shuffle(poolDe(i, nOtros));
    const disponibleC = restoC - reservaC;
    if (disponibleC <= 0) break;
    const objetivoC = (totalC - reservaC) / (nLineas - 1) * (0.6 + Math.random() * 0.8);

    let elegido = null;
    for (const p of [...pool, ...shuffle(make)]) {
      if (usados.has(p.desc)) continue;
      const packC = p.unitC * p.pack;
      if (packC <= disponibleC) {
        let k = Math.max(1, Math.min(Math.round(objetivoC / packC), Math.floor(disponibleC / packC)));
        while (k >= 1 && !dejaResto(k * packC, p.desc)) k--;
        if (k < 1) continue;
        elegido = { p, q: k * p.pack };
        break;
      }
    }
    if (!elegido) {
      // Montos chicos: unidades sueltas de algo que entre
      const p = pool.find((x) => !usados.has(x.desc) && x.unitC <= disponibleC && dejaResto(x.unitC, x.desc));
      if (!p) break;
      let q = Math.max(1, Math.min(Math.round(objetivoC / p.unitC), Math.floor(disponibleC / p.unitC)));
      while (q >= 1 && !dejaResto(q * p.unitC, p.desc)) q--;
      if (q < 1) break;
      elegido = { p, q };
    }
    usados.add(elegido.p.desc);
    lineas.push({ desc: elegido.p.desc, q: elegido.q, u: elegido.p.unitC });
    restoC -= elegido.q * elegido.p.unitC;
  }

  // Cierre: un renglón exacto en múltiplo de pack; si no hay, dos renglones; si no, uno exacto cualquiera
  let simple = renglonDeCierre(restoC, make, usados);
  let cierres = simple && simple.q % simple.p.pack === 0 ? [simple] : cierreDoble(restoC, make, usados);
  if (!cierres && simple) cierres = [simple];
  if (!cierres) {
    // Montos ínfimos: una unidad del artículo de precio más cercano
    const p = [...make, ...otros].filter((x) => !usados.has(x.desc))
      .sort((a, b) => Math.abs(a.unitC - restoC) - Math.abs(b.unitC - restoC))[0];
    cierres = [{ p, q: 1, u: restoC }];
  }
  for (const c of cierres) lineas.push({ desc: c.p.desc, q: c.q, u: c.u });

  const items = shuffle(lineas).map((l) => ({
    descripcion: l.desc,
    cantidad: l.q,
    precioConIva: l.u / 100,
    subtotalConIva: (l.u * l.q) / 100,
    ok: Math.abs(l.u / (listaC.get(l.desc) || l.u) - 1) <= DESVIO_MAX + 1e-9,
  }));

  const sumaC = lineas.reduce((s, l) => s + l.u * l.q, 0);
  if (sumaC !== totalC) throw new Error(`Armado de ítems no cierra: ${sumaC} vs ${totalC}`);
  return items;
}

module.exports = { armarItemsMayoristas, MARGEN_MAKE, IVA };
