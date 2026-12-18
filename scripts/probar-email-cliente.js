/* Prueba SIN red de lib/email-cliente.js (18/12/2026), con datos INVENTADOS.
     node scripts/probar-email-cliente.js
   Corre contra la base de prueba de Queruclor en memoria (PGlite con TODAS las migraciones, incluida la 080): las mismas funciones
   qr_emails_por_cuit / qr_email_completar_por_cuit que va a llamar el Worker en producción. No toca nada real. */
const fs = require("fs"), path = require("path");
const { pathToFileURL } = require("url");
const E = require("../lib/email-cliente");
const SB_PRUEBA = path.join(__dirname, "..", "..", "..", "Queruclor", "supabase-prueba");
let ok = 0, mal = 0;
const t = (n, c, d) => { c ? ok++ : mal++; console.log((c ? "  ✓ " : "  ✗ ") + n + (!c && d != null ? " — " + JSON.stringify(d).slice(0, 400) : "")); };
const dv = c => { const p = [5, 4, 3, 2, 7, 6, 5, 4, 3, 2]; let s = 0; for (let i = 0; i < 10; i++) s += +c[i] * p[i]; let v = 11 - s % 11; if (v === 11) v = 0; return v === 10 ? null : c + v; };

(async () => {
  const { PGlite } = await import(pathToFileURL(path.join(SB_PRUEBA, "node_modules", "@electric-sql", "pglite", "dist", "index.js")).href);
  const db = new PGlite();
  const M = path.join(SB_PRUEBA, "migraciones");
  for (const f of fs.readdirSync(M).filter(x => x.endsWith(".sql")).sort()) {
    try { await db.exec(fs.readFileSync(path.join(M, f), "utf8")); } catch (e) { if (/role "anon" does not exist/.test(e.message)) continue; throw new Error(f + ": " + e.message); }
  }
  /* Cliente de Supabase de mentira: sb.rpc(fn, args) → select fn(arg) en PGlite, con la forma { data, error } de supabase-js. */
  let llamadas = 0, caida = false;
  const sb = { rpc: async (fn, args) => { llamadas++; if (caida) return { data: null, error: { message: "fetch failed" } };
    try { const v = Object.values(args)[0]; return { data: (await db.query(`select ${fn}($1) as r`, [v])).rows[0].r, error: null }; } catch (e) { return { data: null, error: { message: e.message } }; } } };
  const set = p => db.query("select qr_cliente_fiscal_set($1) as r", [p]);
  const C1 = dv("2032102356"), C2 = dv("3071234567"), C3 = dv("2044556677"), C4 = dv("2755667788");
  await set({ cliente_id: "900", cuit: C1, email: "Kiosco@Sol.com", quien: "PRUEBA" });
  await set({ cliente_id: "901", cuit: C2, email: "local1@super.com", quien: "PRUEBA" });
  await set({ cliente_id: "902", cuit: C2, email: "local2@super.com", quien: "PRUEBA" });
  await set({ cliente_id: "903", cuit: C2, email: "LOCAL1@super.com", quien: "PRUEBA" });
  await set({ cliente_id: "904", cuit: C3, quien: "PRUEBA" });

  console.log("\n1 · Buscar el email por CUIT (extracto y factura manual)");
  t("CUIT con email en la ficha → ese email (en minúsculas)", JSON.stringify(await E.emailsPorCuit(sb, C1)) === '["kiosco@sol.com"]', await E.emailsPorCuit(sb, C1));
  t("acepta el CUIT con guiones", (await E.emailsPorCuit(sb, C1.slice(0, 2) + "-" + C1.slice(2, 10) + "-" + C1[10])).length === 1);
  const varios = await E.emailsPorCuit(sb, C2);
  t("CUIT de tres locales → los emails distintos, sin repetir (LOCAL1 = local1)", varios.length === 2 && varios.includes("local1@super.com") && varios.includes("local2@super.com"), varios);
  t("CUIT con ficha pero sin email → ninguno", (await E.emailsPorCuit(sb, C3)).length === 0);
  t("CUIT que no está en ninguna ficha → ninguno", (await E.emailsPorCuit(sb, C4)).length === 0);
  const antes = llamadas;
  t("CUIT inválido o sin base → ninguno, y ni consulta", (await E.emailsPorCuit(sb, "123")).length === 0 && (await E.emailsPorCuit(null, C1)).length === 0 && llamadas === antes);
  caida = true;
  t("si la base no contesta → ninguno (la factura sigue y va a la casilla propia)", (await E.emailsPorCuit(sb, C1)).length === 0);
  caida = false;

  console.log("\n2 · A quién va la factura");
  let d = E.destinoFactura({ tipeado: "escrito@cliente.com", base: ["ficha@cliente.com"], defecto: "propia@ml.com" });
  t("si vino escrito, manda a ese (manda lo escrito)", d.emailAEnviar === "escrito@cliente.com" && d.fuente === "tipeado", d);
  d = E.destinoFactura({ tipeado: "", base: varios, defecto: "propia@ml.com" });
  t("sin escrito y con ficha → a los de la ficha", d.fuente === "ficha" && E.listaDestinos(d.emailAEnviar).length === 2, d);
  d = E.destinoFactura({ tipeado: "", base: [], defecto: "propia@ml.com" });
  t("sin nada → a la casilla propia, como siempre", d.emailAEnviar === "propia@ml.com" && d.fuente === "defecto", d);
  t("listaDestinos separa por coma o punto y coma", JSON.stringify(E.listaDestinos("a@x.com, b@y.com;c@z.com")) === '["a@x.com","b@y.com","c@z.com"]');

  console.log("\n3 · Email escrito a mano en la factura manual → queda en la ficha");
  await set({ cliente_id: "905", cuit: C4, quien: "PRUEBA" });
  let r = await E.completarEmailPorCuit(sb, C4, "Nuevo@Cliente.com", "FACTURACION", ["propia@ml.com"]);
  let fic = (await db.query("select qr_cliente_fiscal_get('905') as r")).rows[0].r;
  t("CUIT de un solo cliente sin email → se guarda en su ficha", r.ok && fic.email === "nuevo@cliente.com", { r, fic });
  r = await E.completarEmailPorCuit(sb, C1, "otro@mail.com", "FACTURACION");
  fic = (await db.query("select qr_cliente_fiscal_get('900') as r")).rows[0].r;
  t("si el cliente ya tenía email, no se pisa", fic.email === "kiosco@sol.com", { r, fic });
  r = await E.completarEmailPorCuit(sb, C2, "nuevo@super.com", "FACTURACION");
  t("CUIT de varios clientes → no se adivina a cuál", r.ok === false && /3 clientes/.test(r.motivo || ""), r);
  const n0 = llamadas;
  r = await E.completarEmailPorCuit(sb, C3, "propia@ml.com", "FACTURACION", ["propia@ml.com"]);
  const r2 = await E.completarEmailPorCuit(sb, C3, "ventas@mercadolimpio.ar", "FACTURACION");
  t("la casilla propia (o una @mercadolimpio.ar) nunca se guarda como email del cliente", r.ok === false && r2.ok === false && llamadas === n0);
  caida = true;
  r = await E.completarEmailPorCuit(sb, C3, "x@y.com", "FACTURACION");
  t("si la base no contesta, no rompe (devuelve ok:false)", r.ok === false);
  caida = false;

  console.log("\n4 · Llaves: envío desde el extracto y copia oculta de la primera semana");
  t("el envío desde el extracto está prendido por defecto y se apaga con EXTRACTO_MAIL_CLIENTES=0", E.extractoMailActivo({}) && !E.extractoMailActivo({ EXTRACTO_MAIL_CLIENTES: "0" }));
  const dia = s => new Date(s + "T15:00:00Z");
  t("copia oculta: prendida del 18/12 al 26/12 (inclusive) por defecto", E.copiaOcultaActiva({}, dia("2026-12-18")) && E.copiaOcultaActiva({}, dia("2026-12-26")) && !E.copiaOcultaActiva({}, dia("2026-12-27")));
  t("copia oculta: la hora argentina manda (26/12 a las 23:30 en Argentina = 27/12 02:30 UTC → todavía va)", E.copiaOcultaActiva({}, new Date("2026-12-27T02:30:00Z")));
  t("copia oculta: EXTRACTO_COPIA_HASTA la extiende o con «0» la apaga", E.copiaOcultaActiva({ EXTRACTO_COPIA_HASTA: "2027-01-10" }, dia("2027-01-05")) && !E.copiaOcultaActiva({ EXTRACTO_COPIA_HASTA: "0" }, dia("2026-12-18")));

  console.log("\n5 · El código del Worker usa todo esto");
  const idx = fs.readFileSync(path.join(__dirname, "..", "index.js"), "utf8");
  t("factura manual/Caja: busca por CUIT si no vino email, y guarda el escrito", /EmailCliente\.destinoFactura\(\{ tipeado: emailTipeado, base: emailTipeado \? \[\] : await EmailCliente\.emailsPorCuit\(supabase, cuitCliente\)/.test(idx) && /EmailCliente\.completarEmailPorCuit\(supabase, cuitCliente, emailTipeado/.test(idx));
  t("extracto: después de guardar la factura manda el mail al cliente con el PDF y la copia oculta", /EmailCliente\.extractoMailActivo\(\)[\s\S]{0,300}EmailCliente\.emailsPorCuit\(supabase, cuitCliente\)[\s\S]{0,900}copiaOculta: EmailCliente\.copiaOcultaActiva\(\) \? DEFAULT_EMAIL : ""/.test(idx));
  t("el envío por Resend acepta varios destinos y la copia oculta", /to: EmailCliente\.listaDestinos\(emailAEnviar\),\s*\.\.\.\(copiaOculta \? \{ bcc: copiaOculta \} : \{\}\)/.test(idx));

  console.log(`\n${ok} bien · ${mal} mal`);
  process.exit(mal ? 1 : 0);
})().catch(e => { console.error("ERROR:", e); process.exit(1); });
