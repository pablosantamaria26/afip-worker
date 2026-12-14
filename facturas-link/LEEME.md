# facturas.mercadolimpio.ar — link lindo de la factura para WhatsApp

Worker de Cloudflare que sirve `https://facturas.mercadolimpio.ar/f/<nombre-del-pdf>`:
WhatsApp muestra una vista previa con logo, «Factura A 00005-00000143 · Mercado Limpio» y
«cliente · fecha · total»; al tocar se abre una página con los datos y un botón al PDF.
El PDF sigue en Supabase Storage (`facturas-pdf/pdf/…`), no se mueve ni se copia.

## Archivos
- `worker.js` — todo el Worker (rutas, HTML, OG tags). Lee la factura con la RPC `factura_publica`.
- `assets.js` — imágenes en base64 (og.jpg 1200×630, logo.png, favicon.png). Fuentes en `assets/`.
- `factura_publica.sql` — función `security definer` que devuelve SOLO comprobante, tipo, cliente,
  total, fecha, CAE y pdf_url de la factura cuyo pdf_url termina en `<nombre>.pdf`. No expone nada más
  de la tabla (RLS sigue sin políticas).
- `wrangler.toml` — nombre `facturas-ml`, dominio personalizado, vars. Secreto: `SUPABASE_ANON_KEY`.
- `prueba.js` — `node prueba.js` → 34 comprobaciones (rutas, OG, escapes, redirecciones, 404) +
  capturas en `capturas/` a 390/360/1366 claro y oscuro sin desbordes. Usa Chrome instalado
  (`channel: "chrome"`), no descarga Chromium.

## Rutas
- `/f/<nombre>` página de la factura (cache 5 min). `/f/<nombre>.pdf` o `/pdf` → 302 al PDF real.
- `/og.jpg` `/logo.png` `/favicon.png` imágenes. `/robots.txt` (no indexar `/f/`). `/` portada.
- Solo GET/HEAD. Nombre válido: `^[A-Za-z0-9_-]{12,120}$` (el sufijo aleatorio del PDF hace de clave).

## Publicar (en este orden, cada paso verificado antes del siguiente)
1. **SQL** `factura_publica.sql` en Supabase (vía `sbq.js` o el editor SQL). Verificar:
   `select factura_publica('FAA_00005-00000143_mwuncsj2_657c5ce2')` devuelve la factura y
   `factura_publica('noexiste_000000')` devuelve null.
2. **Worker**: en `facturas-link/`, `wrangler secret put SUPABASE_ANON_KEY` (pegar la anon key, nunca
   imprimirla) y `wrangler deploy`. Si el dominio personalizado falla por permisos del token
   (el token OAuth de wrangler no tiene permiso DNS), agregarlo desde el panel: Workers & Pages →
   facturas-ml → Settings → Domains & Routes → Add → Custom domain `facturas.mercadolimpio.ar`
   (Cloudflare crea el registro DNS solo; la zona `mercadolimpio.ar` ya está en la cuenta).
   Verificar: `curl -A WhatsApp https://facturas.mercadolimpio.ar/f/FAA_00005-00000143_mwuncsj2_657c5ce2`
   muestra los `og:` con el cliente y el total; `/og.jpg` responde `image/jpeg`.
3. **Caja**: parche `Queruclor/produccion/caja-link-factura-parche.js laura.html sw.js` (ya aplicado
   en el worktree `wt-CajaMercadoLimpio`, SW `caja-ml-v82`), commit + push a `main` de CajaMercadoLimpio.
   El mensaje de WhatsApp pasa a llevar el link propio; el botón «Ver PDF» sigue abriendo el PDF directo.
   Verificar en Pages que `sw.js` diga `caja-ml-v82` y que `laura.html` tenga `qrFxLinkPublico`.

## Pendientes opcionales
- FacturacionML `app.js` (~línea 901) y Afip-Worker `index.js` (~línea 1738) también mandan el link
  crudo del PDF (email y WhatsApp de la app de facturación): se puede usar el mismo `/f/<nombre>`.
- `mercadolimpio.ar` no tiene registro MX: si un cliente responde a `ventas@mercadolimpio.ar`, el
  mail no llega a ningún lado. Resend solo envía.
