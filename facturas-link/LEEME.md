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
- `prueba.js` — `node prueba.js` → 60 comprobaciones (rutas, OG, escapes, redirecciones, 404, sección de
  pago, QR, copiado real del CBU) + capturas en `capturas/` a 320/360/390/430/768/1366 claro y oscuro sin
  desbordes ni solapes. Usa Chrome instalado
  (`channel: "chrome"`), no descarga Chromium.

## «Pagá por transferencia» (16/12/2026)
Debajo del botón del PDF, la factura muestra alias, CBU (agrupado de a 4), CUIT, titular y banco, cada uno
con botón **Copiar** (portapapeles; si el navegador no lo permite, `execCommand` de respaldo) y un botón
«Copiar todos los datos» que incluye el importe. En PC aparece además un **QR que abre esta misma página en
el celular** (`…#pagar`), para copiar los datos desde ahí; en celulares (≤ 430 px) el QR se oculta.
No es un «QR interoperable» de Transferencias 3.0: eso exige un aceptador de pagos (Mercado Pago, Getnet,
etc.) y no se puede generar desde un CBU. Los datos salen de las vars `PAGO_*` del `wrangler.toml`;
sin `PAGO_CBU` válido (22 dígitos) la sección no se muestra. Las notas de crédito no la muestran.
El QR se genera en el Worker con el núcleo de la librería `qrcode` (ya estaba en `../node_modules` por el
QR de ARCA del PDF; wrangler lo empaqueta, sin Node ni `nodejs_compat`).

## Links cortos, recibos y notas de crédito (16/12/2026)
- **Link corto de la factura**: `/<pv>-<nro>-<clave>` (p. ej. `/5-143-mwuncsj2`). Punto de venta y número
  sin ceros; la clave es el primer sufijo aleatorio del nombre del PDF (`FAA_00005-00000143_mwuncsj2_…`),
  sin ella el número solo no alcanza (no se puede adivinar la factura de otro). Lo resuelve la RPC
  `factura_publica_corta(pv, nro, clave)` (`factura_publica_corta.sql`). El link largo `/f/<nombre>`
  sigue andando y su `og:url` apunta al corto. Caja, FacturacionML y Afip-Worker ya mandan el corto.
- **Recibos y NC internas de Queruclor**: `/r/<pdf>` y `/nc/<pdf>`. Caja genera el PDF en el celular y lo
  publica por `PUT queruclor-api /local/documento/<recibo|nc>/<ref>` (bucket público `qr-documentos` +
  tabla `qr_documentos`, migración 073); la página lee `qr_documento_publico(pdf)`. Muestra cliente, fecha,
  forma de pago o motivo, «Aplicado a», importe y botón al PDF. Sin sección de pago.

## Catálogo Queruclor público (16/12/2026)
`https://facturas.mercadolimpio.ar/catalogo`: el mismo catálogo que Laura manda en PDF, como página siempre al día. Para el
mensaje de ausencia de WhatsApp, los anuncios y la bio de Instagram. `catalogo.js` lee la RPC `catalogo_publico()` (migración
076 en Queruclor/supabase-prueba/migraciones): solo artículos vendibles con nombre, marca, caja, precios y foto, y las ofertas
vigentes; `qr_publicados` sigue cerrada a anon (costos y márgenes no salen). Reglas de nombre, categoría y oferta copiadas
del Admin (`itemsPublicados` / `nombreLindo` / `categoria`, con las ofertas de familia por `FAMILIAS`). Buscador y chips de
categoría en el celular, botón fijo «Pedir por WhatsApp» con mensaje precargado, caché de 10 minutos, indexable. Las fotos
salen livianas (≈20 KB, 600 px) del bucket público `qr-fotos/mini/<ean>.jpg` (subidas el 16/12 desde
Queruclor/prototipo/fotos-livianas; un artículo nuevo sin mini cae a la foto original del proveedor). Si Supabase falla: 503
sin caché con el botón de WhatsApp. Prueba: `node prueba-catalogo.js [catalogo_pub.json ofertas.json]` (con los datos reales
compara contra el PDF del 16/12: 33 artículos, 10 ofertas) + capturas en 9 tamaños.

## Rutas
- `/catalogo` catálogo Queruclor público (ver arriba).
- `/<pv>-<nro>-<clave>` página de la factura (corto). `/f/<nombre>` ídem (largo). `.pdf` o `/pdf` → 302 al PDF.
- `/r/<pdf>` recibo, `/nc/<pdf>` nota de crédito interna (`.pdf`/`/pdf` → 302 al PDF del bucket).
- `/og.jpg` `/logo.png` `/favicon.png` imágenes. `/robots.txt` (no indexar nada de lo anterior). `/` portada.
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

## Publicación del 16/12/2026 (links cortos + recibos/NC + mail desde facturas@)
Orden y verificación en `Queruclor/docs/parches/2026-12-16-documentos-link/LEEME-PUBLICACION.md`.

## Pendientes opcionales
- (resueltos 14–16/12: MX de Email Routing, links de FacturacionML y Afip-Worker.)
