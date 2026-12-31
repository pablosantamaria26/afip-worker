# Bitácora — Sistema de Facturación ARCA · Mercado Limpio

Última actualización: **20/10/2026**

Este documento cuenta qué hace el sistema, cómo está armado, qué se cambió y por qué, y cómo se ve y se comporta la app en el celular.

---

## 1. Qué es

Sistema propio de facturación electrónica de **Mercado Limpio Distribuidora** (titular: **SANTAMARIA PABLO DANIEL**, CUIT **23-33238231-4**, IVA Responsable Inscripto, Punto de Venta **5**).

Hace tres cosas:

1. **Factura un remito o un monto** a un cliente (pestaña Facturar).
2. **Factura en lote las transferencias del extracto bancario** de Santander (pestaña Extracto).
3. **Lleva el historial**, emite **notas de crédito**, reenvía PDFs y manda el **resumen mensual** por email.

Cada factura se autoriza en ARCA (obtiene CAE), se genera su PDF con QR, se guarda en la base y se envía por email.

---

## 2. Cómo está armado

| Pieza | Dónde vive | Qué hace |
|---|---|---|
| App del celular (PWA) | Repo `pablosantamaria26/FacturacionML` (`index.html`, `app.js`, `sw.js`) | Pantallas, formularios, subida de archivos. Se instala como app en el celular. |
| Servidor | Repo `pablosantamaria26/afip-worker` (`index.js`) → **Render** (`https://api-mercadolimpio.onrender.com`) | Habla con ARCA, arma los PDFs, guarda en la base, manda emails. Se publica solo al hacer push a `main` (2–4 min). |
| Conexión con ARCA | **AFIPSDK** (`@afipsdk/afip.js`), plan Free | Intermediario para los web services de ARCA (facturación, padrón, constancia). **Límite: 1.000 consultas por período** (el período se renueva el día 24 de cada mes). |
| Base de datos | **Supabase** (proyecto `gjeyvbidomxzofcdycya`) | Tablas `facturas`, `padron_cache`, `afip_vouchers_pendientes`, `pedidos`, `items_pedido`. PDFs en Storage (`facturas-pdf`). RLS activado en todas. |
| Lectura de remitos y extractos | **Gemini** (IA de Google) | Lee el PDF del remito o el extracto y extrae CUIT, ítems, montos y referencias. |
| Emails | **Resend** (`ventas@mercadolimpio.ar`) | Factura al cliente, reporte de conciliación, resumen mensual. |

**Render Free se duerme** a los 15 minutos sin uso. La primera conexión del día tarda unos 30 segundos; la app lo maneja sola ("Servidor iniciando…").

---

## 3. Qué comprobantes emite y cuándo

Desde el **19/10/2026** el sistema decide solo qué letra corresponde, según lo que ARCA tiene registrado del cliente:

| El cliente en ARCA es… | Comprobante | Código ARCA | Condición IVA informada |
|---|---|---|---|
| IVA Responsable Inscripto | **Factura A** | 01 | 1 |
| Responsable Monotributo | **Factura A** (con leyenda Ley 27.618) | 01 | 6 |
| Consumidor Final (sin IVA ni monotributo) | **Factura B** | 06 | 5 |
| IVA Exento | **Factura B** | 06 | 4 |
| No se pudo consultar | Factura A (criterio histórico) | 01 | 1 |

Notas de crédito: misma letra que la factura que anulan — **NC A (03)**, **NC B (08)**, y **NC M (53)** si se anula una factura M vieja.

**Hasta el 14/10/2026 se emitía Factura M (código 51)**, que se mostraba como "A" en el PDF. Esas facturas siguen siendo válidas; en la base ahora figuran con su rótulo real (`M-…` / `FA-M-…`).

### Cómo sabe la condición del cliente
1. Busca en memoria (12 h) → 2. busca en la tabla `padron_cache` de Supabase (30 días) → 3. si no está, consulta la **constancia de inscripción** en ARCA (trae nombre, domicilio fiscal y si tiene IVA o monotributo) → 4. si la constancia no trae nombre o domicilio, completa con el **padrón A13**.

Lo que se confirma con la constancia se guarda en `padron_cache`, así el cliente no vuelve a gastar consultas de AFIPSDK por 30 días.

Para ver qué decide el sistema con un CUIT: `https://api-mercadolimpio.onrender.com/padron/<CUIT>` (agregar `?fresco=1` para forzar la consulta a ARCA).

---

## 4. Qué cumple el PDF (normativa ARCA)

- Letra en recuadro con **código de comprobante** debajo ("A · COD. 01", "B · COD. 06").
- Emisor: nombre de fantasía, **razón social legal** (SANTAMARIA PABLO DANIEL), domicilio comercial, condición IVA, CUIT, Ingresos Brutos, inicio de actividades.
- Receptor: CUIT, nombre o razón social, **condición IVA real según ARCA**, domicilio, condición de venta.
- Detalle de ítems:
  - **Factura A**: precio unitario neto, subtotal neto, alícuota 21 %, subtotal con IVA; totales con neto gravado e IVA discriminado.
  - **Factura B**: precios con IVA incluido (sin discriminar) y bloque **"Régimen de Transparencia Fiscal al Consumidor (Ley 27.743)"** con IVA contenido y otros impuestos nacionales indirectos.
- **CAE, vencimiento del CAE y QR de ARCA** (RG 4892).
- **Condición IVA del receptor enviada a ARCA** en cada comprobante (RG 5.616, obligatoria desde el 01/12/2026).
- Leyendas según el caso:
  - "OPERACIÓN SUJETA A RETENCIÓN": solo en comprobantes **M**.
  - Ley 27.618 (crédito fiscal para monotributistas): solo en **Factura A a monotributistas**.
- En facturas del extracto: **referencia y fecha de la transferencia bancaria**.

Datos a confirmar con el contador: el **inicio de actividades (01/01/2020)** y el **número de Ingresos Brutos (igual al CUIT)** están fijos en el sistema; si alguno no es correcto, avisar para cambiarlo.

---

## 4 bis. Cómo se arma el detalle de las facturas del extracto

La transferencia trae solo el monto, así que el sistema arma el detalle con criterio mayorista:

- **Artículos Make**: salen de la lista de precios de YASH (sección limpieza, 221 artículos, sin jardín). **Precio de venta = precio de lista × 2, más IVA.**
- **Otras marcas** (Romyl, Samantha, Todoesponja): 0 a 2 renglones con los precios fijos del catálogo interno.
- **Cantidades en múltiplos de pack**: 12 si el bulto trae 24 o más; 6 si trae entre 12 y 23; si trae menos, el bulto entero.
- El total **cierra exacto al centavo** ajustando uno o dos renglones, que pueden apartarse como máximo **±12 %** de su precio de lista.
- Cantidad de renglones según el monto: 3–4 (hasta $100.000), 4–6 (hasta $300.000), 5–8 (hasta $800.000), 7–10 (más).
- En facturas chicas (menos de $20.000) puede haber renglones de 1 unidad; en las grandes prácticamente no.

**Cuando llegue una lista nueva de YASH**, desde la carpeta `afip-worker`:

```
node scripts/importar-lista-make.js "C:\ruta\NUEVA LISTA DE PRECIOS YASH 2026 -13.xlsx"
```

Eso regenera `data/catalogo-make.json`. Después hay que subir el cambio (commit + push) para que Render lo tome. El margen (×2) se cambia en `lib/items-extracto.js` (`MARGEN_MAKE`).

---

## 5. Las reglas de fecha (importante para cerrar el mes)

- ARCA acepta facturas con fecha de hasta **5 días corridos hacia atrás**.
- Cada serie (A, B, M) tiene su numeración y **nunca puede retroceder en fecha**: si ya hay una A del 20/10, la siguiente A no puede ser del 18/10.
- El extracto respeta la fecha real de cada transferencia, acotada a esa ventana. Si ARCA rechaza la fecha (error 10016), reintenta con la fecha de hoy y **el PDF, el QR y la base quedan con la fecha que ARCA autorizó**.
- **Regla operativa:** correr el extracto del mes vencido **antes** de emitir cualquier comprobante del mes nuevo, y dentro de los primeros 5 días del mes.

---

## 6. Protección contra facturar dos veces

Al analizar el extracto y al emitir, cada transferencia se compara contra lo ya facturado:

1. **Por referencia bancaria** (exacto): si ya hay una factura con esa referencia, se omite.
2. Para facturas viejas guardadas **sin referencia** (antes de septiembre 2026): por CUIT + monto (±$2) en el mes.
3. Si ARCA autorizó una factura pero se cortó antes de guardarla, queda registrada en `afip_vouchers_pendientes` y la siguiente corrida la omite.

Dos transferencias del mismo cliente en el mes (aunque sean del mismo monto) son **dos facturas distintas** y se facturan las dos.

Volver a subir el mismo extracto es seguro: lo ya facturado aparece como "Ya facturada" y no se repite.

---

## 7. La app en el celular

Estética: fondo gris azulado claro con tarjetas tipo vidrio, acentos naranja (color de la marca) y verde para lo confirmado. Tipografía Sora. Barra de pestañas fija abajo con 4 pestañas y el botón de acción principal encima. Vibra al tocar botones importantes (en celulares que lo soportan).

### Arriba de todo
- Encabezado "🍋 Mercado Limpio" con botón **📊 Resumen**.
- Si el servidor está dormido aparece el aviso **"Servidor iniciando… listo en ~30 seg"**.
- Avisos cortos (toasts) arriba para confirmaciones y errores.

### Pestaña 🧾 Facturar
- **Tarjeta oscura** con la fecha, el estado del servidor (punto verde "Servidor activo" / rojo "Sin conexión") y tres números del mes: **Facturas**, **Total facturado** y **Clientes únicos**.
- **Subir Remito**: se elige uno o varios PDF; la IA lee CUIT, ítems, descuentos, total y domicilio de entrega, y muestra un resumen ("📋 Extracción del remito").
- **Datos de facturación**: CUIT, Monto total, Condición de venta (Transferencia, Efectivo, Cheque, Cuenta Corriente), Email (se recuerda por CUIT), atajos de descripción (Make, Romil, Varios) y Descripción libre.
- **👁 Vista previa del PDF**: se actualiza sola 1,5 s después de escribir; ya muestra la letra que va a salir (A o B según el cliente). Si hay más de 25 ítems la factura se divide en partes y la vista previa deja pasar de parte en parte.
- **⛔ Anular factura de otro mes**: abre un formulario con **Letra (A / B / M)**, Punto de venta, Número, CUIT, Monto, Fecha de la NC (máx. 5 días atrás) y Motivo.
- Botón grande abajo **⚡ EMITIR FACTURA**. Mientras emite cambia de color y va mostrando los pasos: Conectando → Preparando → Enviando a ARCA → ARCA procesando → Solicitando CAE → Generando PDF → Enviando email.
- Al terminar aparece **"¡Factura Autorizada!"** con: enviar resumen por WhatsApp, compartir PDF, abrir PDF, mandar el link del PDF por WhatsApp, **📲 Avisar a Oficina** (WhatsApp con los datos), el detalle de número/CAE/total y **📋 Emitir otra factura**.
- Si se cierra la app a mitad de una emisión, al volver ofrece reintentarla (avisando que si ya se emitió hay que cancelar para no duplicar). Si se emitió hace menos de 30 minutos, ofrece volver a ver el resultado.

### Pestaña 🏦 Extracto
1. **Subir extracto** (Excel de Santander, PDF o foto) → **🔍 ANALIZAR CON IA**. Primero despierta el servidor, sube el archivo y analiza en segundo plano (se puede guardar el celular).
2. **Lista de transferencias**: arriba la cantidad y el total a facturar. Cada tarjeta muestra inicial, nombre, fecha, descripción, monto, el CUIT editable y un botón **✓ Incluida / Excluida**. Las ya facturadas aparecen marcadas "✅ Ya facturada este mes — excluida por defecto". Sin CUIT se pide cargarlo.
   - **⚡ FACTURAR SELECCIONADAS** (verde): factura las incluidas.
   - **🏦 FACTURAR TODO (n)**: todas las del extracto con CUIT y sin facturar; antes abre la hoja **"Revisá antes de facturar"** donde se pueden quitar.
3. **Progreso**: barra verde con porcentaje, "x / total" y el conteo de emitidas, ya facturadas y errores. Se puede cerrar la app: el servidor sigue y al volver se ve el resultado.
4. **Resultado**: facturas emitidas y total; cada comprobante con nombre, rótulo (`A-00005-…` / `B-00005-…`), CAE, monto y botón **📄 PDF**; aparte las que tuvieron error con el motivo. Avisos si el proceso se cortó o si la secuencia de fechas no dejó facturar en el mes vencido.
5. Al terminar llega por email el **reporte de conciliación** (Excel) con la pestaña "Extracto Bancario" que muestra solo lo emitido en esa corrida.

### Pestaña 🔍 Historial
- Navegación por mes (‹ ›) y buscador por nombre o CUIT.
- Barra con cantidad de facturas, total y cantidad de notas de crédito.
- Tarjetas por comprobante con insignias: rótulo, "Nota de Crédito", "Anulada", "Extracto", "PDF ✓".
- Al tocar una se abre una hoja con **FACTURA A / FACTURA B / FACTURA M / NOTA DE CRÉDITO …**, total, fecha, comprobante, CUIT, CAE, condición, email y botones **📄 Ver/Descargar PDF**, **📧 Reenviar por Email** y **⛔ Emitir Nota de Crédito**.

### Pestaña 📧 Email
- Elegís el mes, ves comprobantes, total y clientes de ese mes.
- Destinatarios como tarjetas que se marcan/desmarcan; se pueden agregar emails nuevos.
- **📧 Enviar Resumen** manda el resumen del mes; abajo queda el historial de envíos (enviado ✓ / falló ✗ por destinatario).

### Botón 📊 Resumen (arriba)
- Ventana con el mes navegable: cantidad de comprobantes, total y clientes; lista de comprobantes con PDF, NC y Email; y ranking "Por cliente" con barras de porcentaje. Si no hay conexión usa lo guardado en el celular.

### Actualizaciones de la app
La app guarda una copia para abrir rápido. Cada vez que se cambia el frontend se sube la versión del Service Worker (`sw.js`, hoy **v46**); si después de una actualización algo se ve viejo, cerrar y volver a abrir la app.

---

## 8. Registro de cambios

### 20/10/2026 — PUBLICADO en producción: rediseño + PDF nuevo + foto de remito
- Backend `d5200e5` (Render, versión `2026-10-REDISENO-PDF`) y frontend `9a46960` (GitHub Pages, Service Worker v49). Detalle y verificaciones en la sección 12.

### 20/10/2026 — Nuevo diseño del PDF
- PDF nuevo para A, B, M y NC: logo original, paginación sin límite fijo de renglones, hojas de continuación, totales + CAE + QR siempre juntos en la última hoja, "Página X de N".
- Nombres de descarga y de adjuntos del tipo `FA-00005-00000001_YAN-XIUYU.pdf`.
- Ver sección 11.

### 20/10/2026 — Rediseño profesional
- Nueva interfaz celular + PC, foto de remito, clientes recientes, búsqueda avanzada, pendientes, íconos oficiales. Ver sección 10.

### 19/10/2026 (noche) — Detalle mayorista realista
- El precio unitario de cada renglón salía de repartir el total al azar (por ejemplo, un escobillón a $64.000). Ahora Make usa la **lista YASH 2026-12 × 2 + IVA** y cantidades en packs (ver sección 4 bis).
- PDF: la tabla de ítems ya no usa un recorte que algunos visores de celular dibujaban mal (se cortaba la primera fila).

### 19/10/2026 — Factura A real + Factura B automática
- El contador confirmó la habilitación para Factura A. **El sistema pasó de Factura M (51) a Factura A (01).**
- **Factura B automática** para consumidores finales y exentos (antes se les hacía M/A como si fueran inscriptos, cosa que ARCA puede objetar).
- La condición IVA del receptor ahora sale de la **constancia de inscripción** de ARCA y se informa con el código correcto (antes se mandaba siempre "Responsable Inscripto").
- PDF: código de comprobante bajo la letra, razón social legal, leyenda de retención solo en M, leyenda Ley 27.618 para monotributistas, Transparencia Fiscal en B.
- **Caché de padrón arreglado**: desde septiembre no guardaba nada por un error; ahora guarda y ahorra consultas de AFIPSDK.
- **205 facturas M viejas** que figuraban en la base como "A-…" se corrigieron a "M-…" / "FA-M-…" (con respaldo) para que no se pisen con la numeración nueva de A. Las facturas ya enviadas a clientes no cambian.
- **Deduplicación arreglada**: comparaba contra monto × 1,21 y nunca detectaba duplicados; ahora compara por referencia bancaria.
- **"Ya facturada" arreglado**: marcaba todas las transferencias de un cliente con solo tener una factura en el mes; ahora compara por referencia.
- Fecha efectiva: si ARCA obliga a usar la fecha de hoy, el PDF y la base usan esa fecha.
- App: el detalle del historial muestra la letra real; la anulación manual pide la letra.
- **Pruebas reales emitidas** (vía extracto, con referencia y fecha de transferencia):
  - **A-00005-00000001** · YAN XIUYU (Resp. Inscripta) · $317.138,75 · CAE 86428519907647 · 16/10/2026 · Ref. 14468573
  - **B-00005-00000009** · FERRUFINO VANESA SOLEDAD (Consumidor Final) · $263.434,00 · CAE 86428519929938 · 17/10/2026 · Ref. 13724964
- Observación: la serie **B del punto de venta 5 empezó en el número 9**, o sea que ya había 8 Facturas B emitidas desde otro lado (por ejemplo, desde la web de ARCA) que no están en este sistema. Conviene confirmarlo con el contador.

### 15/09/2026
- Se agregó la condición IVA del receptor a ARCA (RG 5.616).
- Reintento con fecha de hoy ante error 10016 de fecha.
- Pestaña "Extracto Bancario" del reporte: muestra solo lo emitido en la corrida.
- RLS activado en las tablas de Supabase (alerta de seguridad).
- Se descubrió el límite de 1.000 consultas del plan Free de AFIPSDK (7 facturas fallaron ese día); se creó la tabla `padron_cache` para ahorrar consultas.
- Service Worker v42: la referencia bancaria no llegaba al PDF porque el celular tenía la app vieja en caché.

### Agosto–septiembre 2026
- Fechas del extracto dentro de la ventana de 5 días para cerrar el mes vencido; aviso cuando una factura posterior impide cerrarlo.
- Referencia bancaria y fecha de transferencia guardadas y mostradas en el PDF.
- Arreglo de "Unexpected end of form" en iPhone (el Service Worker ya no intercepta la API).
- Rediseño del PDF.

---

## 9. Cosas a tener en cuenta

- **Límite de AFIPSDK**: 1.000 consultas por período (renueva el 24). Cada factura usa 2 consultas (número + autorización) más 1–2 de padrón si el cliente no está en caché. Si se agota, las facturas del extracto salen con error "Alcanzaste el límite de requests"; se vuelven a facturar cuando se renueva o subiendo de plan en `app.afipsdk.com`.
- **Clientes consumidores finales**: van a salir en Factura B. Si un cliente dice que es inscripto pero sale B, es porque en ARCA no tiene IVA ni monotributo activo; se puede verificar con `/padron/<CUIT>?fresco=1`.
- **Cierre de mes**: correr el extracto del mes vencido en los primeros 5 días del mes nuevo y antes de cualquier otra factura.
- **Respaldo de la corrección de rótulos** (19/10/2026): en `backups/relabel_cambios_2026-10-19.json` (id, rótulo anterior y nuevo de cada una de las 205 filas).

---

## 10. Rediseño profesional 2026

**Publicado en producción el 20/10/2026 (ver sección 12).** Lo que sigue describe cómo se preparó y probó. El sitio de prueba se conserva.

### Dónde está

| | Producción (sin cambios) | Prueba (rediseño) |
|---|---|---|
| Link | `https://pablosantamaria26.github.io/FacturacionML/` | **`https://pablosantamaria26.github.io/FacturacionML-prueba/`** |
| Frontend | repo `FacturacionML`, rama `main` (`a577d5f`) | repo `FacturacionML`, rama `rediseno-2026-10` + copia publicada en el repo `FacturacionML-prueba` |
| Backend | `afip-worker`, rama `main` (Render) | `afip-worker`, rama `rediseno-2026-10` (**no publicada**) |
| Punto de restauración | etiqueta `pre-rediseno-2026-10` en `main` de ambos repos | — |

En el link de prueba **emitir, facturar extracto, anular, reenviar email y enviar resumen se simulan**: no llegan a ARCA ni a clientes. Lo que es consulta (historial, indicadores, padrón, vista previa) usa datos reales. Los datos que la app guarda en el dispositivo van separados de los de producción (prefijo `prueba__`).

### Archivos

- `index.html`: nueva estructura, con los mismos 128 IDs que usa `app.js`; íconos SVG en lugar de emojis.
- `css/app.css` (**nuevo**): sistema de diseño (colores, tipografía, componentes). Celular primero, PC desde 1024 px.
- `app.js`: misma lógica. Solo cambiaron las plantillas visuales, la navegación y la URL base. **Ninguna regla fiscal.**
- `js/config.js` (**nuevo**): detecta producción o prueba; en prueba simula las escrituras y separa los datos locales.
- `js/ui.js` (**nuevo**): mes global, indicadores, clientes recientes, resumen de vista previa, pendientes y menú.
- `js/camara.js` (**nuevo**): foto de remito.
- `sw.js`: caché con prefijo por entorno (v48 desde el 20/10, por los nombres de descarga); solo borra sus propias cachés.
- `manifest.json` + `icons-mercado-limpio/`: íconos oficiales (limón + caja). Se quitó `icon.png` (6,7 MB).
- Backend: `lib/remito-foto.js` (**nuevo**) y ruta `POST /leer-remito-foto` en `index.js` (solo agrega, no cambia nada existente).
- Dependencias nuevas: **ninguna**.

### Qué cambia para el usuario

- **Diseño**: azul noche para la estructura, blanco para las superficies, naranja para las acciones, verde para lo autorizado, rojo para errores y violeta para la IA. Tipografía Sora. Íconos uniformes.
- **Celular (iPhone 14 Pro)**: estado del servidor con acceso al Resumen, selector de mes, 3 indicadores con comparación contra el mes anterior, accesos rápidos (Factura manual, Remito PDF, Foto de remito, Desde extracto), formulario, resumen de la vista previa y botón **Emitir** fijo sobre la barra inferior. Respeta las zonas seguras del iPhone y los campos no hacen zoom en Safari.
- **PC**: barra lateral (Facturar, Extracto bancario, Historial, Emails y resumen, Resumen mensual), barra superior con el mes y la campana de pendientes, formulario a la izquierda y vista previa con el botón Emitir a la derecha, tabla de últimas facturas. Extracto e Historial se ven como tablas y el detalle del comprobante en un panel lateral.
- **Vista previa**: antes de emitir muestra si sale **Factura A o B** y la condición IVA del cliente según ARCA.
- **Clientes recientes**: con la lupa del CUIT, o al empezar a escribirlo, sugiere los clientes facturados en los últimos dos meses (con su email, si está guardado).
- **Historial**: búsqueda por nombre, CUIT, número de comprobante, monto (ej. `263434`) o fecha (ej. `17/10`); filtros por letra (A, B, M, NC), origen (Extracto, Directa) y estado (Emitida, Anulada).
- **Pendientes (campana)**: solo situaciones reales: emisión interrumpida, factura autorizada cuyo email falló (`failed`, no `pending`) y extracto con errores o cortado.
- **Confirmación de emisión**: tipo, número, cliente, CUIT, monto, CAE, estado de la autorización y estado del email por separado. Acciones: abrir PDF, compartir, reenviar email, WhatsApp, Avisar a Oficina y emitir otra.

### Foto de remito

1. Facturar → **Foto de remito** → *Sacar foto* (abre la cámara trasera) o *Elegir de la galería* (JPG, PNG, HEIC).
2. Se pueden agregar varias hojas, quitar fotos o repetirlas. La app endereza la orientación y reduce la foto (lado mayor 2.200 px) sin perder legibilidad.
3. *Leer el remito con IA*: el servidor (Gemini) devuelve solo lo que figura en el remito; lo que no se lee queda vacío.
4. **Revisión**: cada dato aparece como *leído*, *revisar*, *dudoso* o *no figura*. Los ítems se pueden editar. Se muestran subtotal, descuento, **total calculado contra total leído** y la diferencia.
5. **Usar datos** queda bloqueado si falta el CUIT, si algún ítem está incompleto, si el total no coincide o si hay datos dudosos sin confirmar.
6. Al usar los datos se completa el formulario de Facturar y se emite con el **mismo circuito de siempre** (`/facturar`). No hay un segundo sistema de facturación.
7. El servidor controla el dígito verificador del CUIT, descarta el CUIT de Mercado Limpio si la IA lo leyó por error y marca los renglones cuyo subtotal no cierra.

### Pruebas realizadas (20/10/2026)

| Prueba | Resultado | Cómo |
|---|---|---|
| Factura manual a cliente RI (sale A) y a consumidor final (sale B) | OK | Padrón real; emisión simulada |
| Remito PDF con 30 ítems y descuento → 2 partes; datos enviados idénticos a los actuales | OK | Lectura del remito simulada |
| Vista previa (parte 1 y parte 2 de 2) | OK | Servidor real |
| Foto de remito: foto → revisión → bloqueo por diferencia → corrección → carga en el formulario | OK | Foto sintética; lectura con IA simulada |
| Extracto: ya facturada, sin CUIT, dos transferencias del mismo cliente con distinta referencia | OK | Análisis y facturación simulados |
| Historial real (septiembre: 141 facturas), búsqueda y filtros | OK | Servidor real |
| Reenviar email y NC desde el detalle; anulación manual con letra B | OK | Simulado (datos enviados verificados) |
| Recuperación de emisión interrumpida | OK | Simulado |
| Centro de pendientes | OK | Datos simulados |
| Email: resumen, destinatarios, historial de envíos | OK | Envío simulado |
| Sin superposiciones ni scroll horizontal en 12 tamaños (320×568 a 1920×1080) | OK | Verificador automático |
| Íconos de instalación, manifiesto y Service Worker en el sitio de prueba | OK | Sitio publicado |
| Validación de fotos en el backend (CUIT, totales) | OK | Prueba sin IA |

### Errores encontrados y corregidos

- **(Existe en producción)** En el detalle del Historial, *Reenviar por email* y *Emitir nota de crédito* no hacían nada: la factura seleccionada se borraba antes de usarla. Corregido en la rama.
- **(Existe en producción)** Si se cambiaba de mes rápido en Historial o Email, una respuesta vieja podía pisar a la nueva (decía "Septiembre" con datos de octubre). Corregido.
- **(Existe en producción)** El Service Worker borraba todas las cachés del dominio `github.io`, incluida la de otras apps (por ejemplo, Flota). El nuevo solo borra las suyas.
- La vista previa del PDF se veía apretada en el celular; ahora muestra la hoja real escalada.

### Pendiente de verificación

- **Cámara real del iPhone** (abrir la cámara, HEIC de la galería): probada con fotos sintéticas en el navegador; falta la prueba física.
- **Lectura real con IA de una foto**: requiere publicar `/leer-remito-foto` en Render (**pendiente de autorización**). Hasta entonces, en el link de prueba la foto muestra "La lectura de fotos todavía no está habilitada en el servidor".
- Instalación en la pantalla de inicio del iPhone (ícono y apertura).
- Emisión real con la nueva interfaz (en prueba todo se simula).

### Cómo probar

- **iPhone:** abrir `https://pablosantamaria26.github.io/FacturacionML-prueba/` en Safari → Compartir → *Agregar a pantalla de inicio* → abrir desde el ícono. Recorrer las 4 pestañas, el Resumen, la campana y la Foto de remito. Lo que se emite aparece como "Simulada".
- **PC:** abrir el mismo link en Chrome y probar con la ventana a distintos anchos.

### Para pasar a producción (requiere tu aprobación)

1. Publicar el backend: fusionar `afip-worker/rediseno-2026-10` en `main` (agrega `/leer-remito-foto` y el PDF nuevo de la sección 11).
2. Fusionar `FacturacionML/rediseno-2026-10` en `main`. Con el Service Worker v48, los celulares toman la versión nueva al reabrir la app.
3. En producción la simulación se apaga sola: la app detecta la ruta `/FacturacionML/`.

### Reversión

- Frontend: revertir el merge en `FacturacionML` (o volver `main` a la etiqueta `pre-rediseno-2026-10`) y subir `CACHE_NAME` en `sw.js` para forzar la actualización en los celulares.
- Backend: revertir el merge en `afip-worker`; Render vuelve a publicar `main`.
- El sitio de prueba se puede borrar sin afectar nada (repo `FacturacionML-prueba`).

### Limitaciones conocidas

- **Bloqueo con PIN o biometría**: no se implementó. Una protección real requiere validación en el servidor (por ejemplo, WebAuthn con registro de credenciales); un PIN guardado solo en el celular no protege nada. Queda como mejora futura.
- **Modo oscuro**: no implementado (mejora secundaria).
- La facturación no funciona sin conexión, porque ARCA tiene que autorizar cada comprobante. Sin servidor, la app lo indica y en producción no simula emisiones.
- Cada cambio del frontend necesita subir `CACHE_NAME` en `sw.js` para que los celulares lo tomen.

---

## 11. Nuevo diseño del PDF de comprobantes

**Publicado en producción el 20/10/2026 (ver sección 12).** Desde esa fecha, toda factura o NC nueva sale con este PDF. Las ya emitidas conservan el suyo.

### Dónde está

- Backend `afip-worker`, rama `rediseno-2026-10`, commit `2be32b0` (subido a GitHub, **sin fusionar a `main`**, Render no lo publica).
- Frontend `FacturacionML`, rama `rediseno-2026-10`, commit `887573e` (nombres de descarga). También está en el sitio de prueba `FacturacionML-prueba`.
- PDFs de prueba generados: carpeta local `C:\Users\Pablo Daniel\Proyectos\Afip-Worker\PDF-pruebas-2026-10\`.

### Archivos

- `lib/pdf-comprobante.js` (**nuevo**): plantilla, paginación, motor PDF y nombres de archivo.
- `index.js`: `buildFacturaHtml` y `buildNotaCreditoHtml` mantienen **la misma firma y los mismos datos de entrada**. Ahora solo arman los datos y llaman a la plantilla nueva. El QR se genera con más resolución y con borde blanco (zona de silencio). Los adjuntos de email usan el nombre amigable.
- `assets/logo-mercado-limpio.png`: logo original (`logo.jpeg`) recortado, con fondo transparente y sin deformar. Se guarda también una copia del original (`logo-mercado-limpio-original.jpeg`). Se cargan con una ruta relativa al repo, así funcionan en Render.
- `assets/fonts/`: tipografías Source Sans 3 y Barlow Semi Condensed (licencia libre OFL), embebidas en el PDF.
- `package.json`: se declara `puppeteer 10.4.0`, que ya venía instalado a través de `html-pdf-node`. Es el **mismo Chromium de siempre**: no se agrega nada nuevo al servidor.
- `scripts/probar-pdf.js` y `scripts/verificar-pdf.py`: pruebas automáticas (ver abajo).

### Cómo es el PDF

- **A4, con texto real** (se puede seleccionar y buscar) y QR real de ARCA.
- **Hoja 1**: logo | datos del emisor | recuadro con letra, código, tipo, punto de venta, número, fecha, CUIT, IIBB e inicio de actividades. Debajo va el panel **Datos del cliente** (CUIT, condición IVA, condición de venta, nombre y domicilio). La franja de **transferencia bancaria** (referencia y fecha) aparece solo si la factura tiene referencia real. Factura manual sin referencia: no aparece.
- **Tabla según el tipo**:
  - **B**: Producto, Cant., Precio unit., Subtotal (con IVA incluido).
  - **A, M y NC**: Producto, Cant., Precio unit., Subtotal neto, Alícuota IVA, Subtotal c/IVA.
- **Paginación dinámica**: el sistema mide la altura real de cada renglón (las descripciones largas ocupan dos líneas) y llena cada hoja. **No hay límite fijo de 20 o 25 renglones**, y **ningún renglón queda partido** entre dos hojas.
- **Hojas de continuación**: cabecera compacta con el logo, la letra, el tipo, "Continuación del detalle", el punto de venta, el número, el cliente y el CUIT. El encabezado de la tabla se repite.
- Al pie de cada hoja que continúa:
  - recuadro "Continuación de factura", con el aviso de que los totales, el CAE y el QR están en la última hoja;
  - **Subtotal acumulado**, marcado como *informativo*. Lo calcula el mismo PDF sumando los renglones ya impresos.
- **Última hoja**: QR + CAE + vencimiento del CAE + **Totales**, siempre juntos, y las leyendas que correspondan:
  - Ley 27.618 para monotributistas;
  - Transparencia Fiscal en B;
  - leyenda de retención en M;
  - nota "Factura parte X de Y".
- Si los totales no entran, pasan a una hoja nueva junto con los últimos renglones.
- **"Página X de N"** en todas las hojas.
- **Nota de crédito**: título "NOTA DE CRÉDITO", letra y código (03 / 08 / 53), franja "Comprobante asociado" con número, CAE del original y motivo.
- **Vista previa**: marca de agua "VISTA PREVIA" y recuadro del QR vacío.
- **Descuento**: subtotal, porcentaje e importe del descuento en el recuadro de totales.

### Nombres de los archivos

| Comprobante | Nombre de descarga / adjunto |
|---|---|
| Factura A 5-1 a YAN XIUYU | `FA-00005-00000001_YAN-XIUYU.pdf` |
| Factura B 5-9 | `FB-00005-00000009_FERRUFINO-VANESA-SOLEDAD.pdf` |
| Factura M histórica | `FM-00005-00000632_….pdf` |
| Nota de crédito A | `NC-A-00005-00000002_YAN-XIUYU.pdf` |

- Sin tildes ni símbolos. El nombre del cliente se corta a 40 caracteres. Una NC vieja sin letra en el rótulo queda `NC-00005-…` (no se le inventa la letra).
- **Solo cambia cómo se presenta**: el archivo en Supabase Storage sigue guardado con su ruta de siempre. La descarga agrega `?download=<nombre>` a la URL y Supabase responde con ese nombre (verificado: `Content-Disposition: attachment; filename=FB-00005-00000009_FERRUFINO-VANESA-SOLEDAD.pdf`).
- Dónde se aplica:
  - Email: adjunto de la factura, del reenvío, del PDF regenerado y de la NC.
  - App: botón de descarga del Historial, del detalle (*Ver PDF* y *Descargar PDF* ahora están separados), de las Últimas facturas y del resultado del Extracto; en la confirmación de emisión, *Compartir* (celular) y *Descargar PDF* (PC).
  - Los enlaces *Ver* y el link de WhatsApp siguen abriendo el PDF en el navegador.

### Pruebas (20/10/2026)

`node scripts/probar-pdf.js <carpeta>` arma 20 comprobantes con las **funciones reales** de `index.js`, sin levantar el servidor y **sin emitir nada en ARCA**. Después, `python scripts/verificar-pdf.py <carpeta>` revisa cada PDF:

- tamaño A4;
- "Página X de N" correcto en cada hoja;
- totales y CAE **solo** en la última hoja;
- aviso de continuación en las demás;
- QR presente;
- ningún texto pisado ni fuera de la hoja;
- **cada renglón presente una sola vez y en orden**;
- total y neto iguales a los datos de entrada.

Además se probó que el verificador detecta errores: con un total y un renglón alterados a propósito, marca los dos.

| Caso | Hojas | Resultado |
|---|---|---|
| A con 1 ítem / 5 ítems (factura real A-00005-00000001) | 1 / 1 | OK |
| A con 15 / 20 / 25 / 40 / 60 / 100 ítems | 2 / 2 / 3 / 4 / 5 / 8 | OK |
| A con razón social y domicilio muy largos | 2 | OK |
| A con descripciones largas (dos líneas) | 3 | OK |
| B consumidor final (factura real B-00005-00000009) / B con 30 ítems | 1 / 3 | OK |
| M histórica | 1 | OK |
| A a monotributista con descuento | 1 | OK |
| A manual sin referencia bancaria (sin franja) | 1 | OK |
| Vista previa (marca de agua, sin QR) | 1 | OK |
| A "parte 1 de 2" | 3 | OK |
| NC A / NC B / NC M | 1 / 1 / 1 | OK |

- **QR**: 19 de 19 se leyeron sobre la hoja completa (ZXing, el lector que usan muchas apps de celular) desde 100 dpi en adelante. En todos coinciden la URL oficial `www.arca.gob.ar/fe/qr/`, el CUIT del emisor, el punto de venta, el tipo, el número, el importe y el documento del receptor.
- **App**: los enlaces de descarga del Historial real llevan el nombre correcto. El detalle sigue siendo accesible, sin superposiciones, en 6 tamaños (320×568 a 1366×768).

### Errores encontrados y corregidos durante el trabajo

- La columna del medio de la cabecera quedaba muy angosta y una factura de 5 ítems ocupaba 2 hojas. Se reorganizó la cabecera.
- En las hojas de continuación, un nombre de cliente largo se pisaba con "FACTURA". Ahora corta en dos líneas.
- En el Chromium del servidor, un separador vacío de la tabla estiraba el bloque final. Se reemplazó por un borde.
- Chromium a veces cortaba la conexión al cerrar ("Target closed"). Se agregó una espera breve y un reintento.
- **El QR sin borde blanco no lo leían algunos lectores** (OpenCV leía 7 de 19). Con la zona de silencio lo leen todos.

### Pendiente de verificación (requiere publicar o tu autorización)

- Una **emisión real** con el PDF nuevo (generar, guardar en Storage, enviar por email). En las pruebas no se emitió nada en ARCA ni se envió ningún email.
- Abrir el PDF y escanear el QR con un **iPhone real**: probado con lectores automáticos, falta la prueba física.
- Tiempo de generación en Render (plan free): localmente se generan 20 PDFs en 19 s (alrededor de 1 s cada uno); en Render puede tardar algo más.

### Limitaciones

- Los PDFs pesan más que antes, por las tipografías y el logo embebidos: **265–440 KB** contra 47–53 KB del anterior (medido en facturas reales de octubre). Entran sin problema como adjunto de email y en Storage.
- La fecha de inicio de actividades y los Ingresos Brutos salen de los mismos datos que usaba el PDF anterior (`01/01/2020` y el CUIT). Si el contador indica otros valores, se cambian en `datosEmisorPdf()` en `index.js`.
- Las facturas ya emitidas **no se regeneran**: conservan el PDF con el que se enviaron.

### Para publicar (requiere tu aprobación)

Va junto con el rediseño (sección 10): al fusionar `afip-worker/rediseno-2026-10` en `main`, Render publica el PDF nuevo. No requiere migraciones ni cambios en Supabase.

### Reversión

- Revertir el commit `2be32b0` (o el merge) en `afip-worker`. Vuelve el PDF anterior y los nombres de adjunto anteriores. Las facturas emitidas mientras tanto conservan su PDF.
- Frontend: revertir `887573e` y subir `CACHE_NAME` en `sw.js`.

---

## 12. Publicación en producción — 20/10/2026

Autorizada por Pablo el 20/10/2026. Se publicaron el rediseño (sección 10), el PDF nuevo (sección 11) y la foto de remito.

### Qué se publicó

| | Antes (respaldo) | Publicado |
|---|---|---|
| Backend `afip-worker` (Render, publica `main`) | `aea3680` · versión `2026-10-ITEMS-MAYORISTA` | **`d5200e5`** · versión **`2026-10-REDISENO-PDF`** |
| Frontend `FacturacionML` (GitHub Pages, `main`) | `a577d5f` · Service Worker v46 | **`9a46960`** · Service Worker **v49** |
| Etiqueta de respaldo | `pre-rediseno-2026-10` en ambos repos (verificada en GitHub) | — |

- Las dos fusiones fueron directas (*fast-forward*): `main` no tenía cambios fuera de la rama, así que no hubo conflictos.
- Orden de publicación:
  1. Backend: Render tardó ~80 s.
  2. Frontend: Pages tardó ~30 s.
- El backend nuevo solo **agrega** la ruta `/leer-remito-foto` (25 rutas contra 24), así que la app vieja siguió funcionando durante el cambio.
- Link de siempre: `https://pablosantamaria26.github.io/FacturacionML/`. El sitio de prueba `FacturacionML-prueba` se conserva.
- No hizo falta tocar configuraciones ni credenciales de Render. La foto de remito usa la misma `GEMINI_API_KEY` que la lectura de extractos.

### Cambio hecho durante la publicación

- **Service Worker v49:** al instalarse y al abrir la app ahora pide los archivos al servidor, salteando la caché del navegador (GitHub Pages la guarda 10 minutos). Sin esto, un celular que abrió la app justo antes del cambio podía mezclar el HTML nuevo con el `app.js` viejo. Es una corrección de seguridad de la actualización, no una función nueva.

### Verificaciones en producción (sin emitir, anular ni enviar nada)

| Verificación | Resultado |
|---|---|
| `/health` de Render | OK: versión `2026-10-REDISENO-PDF`, Supabase e IA activos |
| Rutas | Las 24 de antes siguen; se suma `/leer-remito-foto` |
| Historial real | Octubre: 5 comprobantes (A, B y 3 M). Septiembre: las 141 M con su PDF |
| Padrón | OK (YAN XIUYU → Factura A, desde la caché, sin gastar consultas de AFIPSDK) |
| Vista previa en el servidor | Plantilla nueva con logo y tipografías. Responsable inscripta → A; consumidora final → B. Convertida con el motor PDF: A de 18 renglones en 2 hojas, B en 1 hoja, numeración correcta |
| Facturas históricas | Los PDF de M de septiembre y octubre y el de la B-00005-00000009 abren (HTTP 200). `/ver-factura` funciona sobre una M |
| Descarga con nombre | Supabase devuelve `Content-Disposition: attachment; filename=FB-00005-00000009_FERRUFINO-VANESA-SOLEDAD.pdf`. Historial y Últimas facturas generan `FA-…`, `FB-…` y `FM-…` |
| Foto de remito con Gemini (real) | Foto de un documento real (la factura A-00005-00000001) leída en 14–18 s: CUIT, razón social, fecha, domicilio, 5 ítems y total $317.138,75 correctos. "Usar datos" cargó el formulario y la vista previa salió Factura A por $317.138,75. **No se emitió.** |
| Modo producción | La app detecta producción: sin banner de prueba y con el `fetch` original del navegador (la simulación queda apagada del todo) |
| Actualización de la PWA | Un navegador con la v46 instalada pasó a v49; la caché vieja se borró y la nueva interfaz cargó al reabrir |
| Navegación celular (393×852) y PC (1366×800) | Facturar, Extracto, Historial, Email, detalle y vista previa sin errores de JavaScript ni scroll horizontal |
| Correcciones de la sección 10 | Presentes: botones del detalle (Reenviar email / NC), cambio rápido de mes (atrás-atrás-adelante dejó septiembre con sus 141 M, sin mezclar), caché del Service Worker aislada por prefijo |

### Funciones operativas y pendientes de comprobar

- **Verificadas en producción:**
  - historial y búsqueda;
  - descarga y visualización, con los nombres de descarga;
  - padrón y vista previa A/B;
  - foto de remito con Gemini;
  - PWA y Service Worker.
- **Sin cambios en su lógica** (mismo circuito, mismas rutas, mismas reglas fiscales; probadas antes en el sitio de prueba con escrituras simuladas):
  - factura manual y por remito PDF;
  - A/B automáticas;
  - extracto y control de duplicados;
  - NC;
  - reenvío y envío de emails;
  - resúmenes mensuales;
  - WhatsApp y Avisar a Oficina;
  - recuperación de emisiones interrumpidas.
- **Pendientes hasta la primera operación real autorizada:**
  1. **Primera emisión real**: que el PDF nuevo se genere en Render, se guarde en Storage y llegue por email con el nombre `FA-…_CLIENTE.pdf`. Si el PDF fallara, la factura con CAE **se guarda igual** (en los 4 circuitos el PDF va aparte) y se puede rehacer con "Regenerar PDF". No hay riesgo de perder ni de duplicar el comprobante.
  2. Primera NC real con el PDF nuevo.
  3. Primer extracto real con la interfaz nueva.
  4. Reenvío de email real.
  5. En el iPhone:
     - actualización de la app instalada (abrir, cerrar y volver a abrir);
     - cámara real y foto de un remito en papel;
     - escanear el QR de un PDF nuevo.

### Problemas encontrados

- **(Producción vieja, ya corregido)** Al activarse, el Service Worker v46 borró las cachés de las otras apps del dominio (en el navegador de prueba se borraron las de Flota y del sitio de prueba). Pasa una única vez, cuando cada celular se actualiza. Esas apps vuelven a descargar sus archivos la próxima vez que se abren y no se pierden datos. Desde la v49 ya no ocurre.
- La primera apertura después del cambio muestra todavía la interfaz vieja. Es el comportamiento normal de una PWA: la nueva aparece al reabrir.

### Reversión (si algo crítico falla)

1. **Backend:** `git revert` de los commits publicados (o volver `main` a `pre-rediseno-2026-10` = `aea3680`) y push. Render vuelve a publicar en ~1–2 min. Las facturas emitidas mientras tanto quedan como están.
2. **Frontend:** volver `main` a `pre-rediseno-2026-10` (= `a577d5f`), **pero subiendo `CACHE_NAME` a un número mayor que v49** (por ejemplo `mercadolimpio-v50`). Si no, los celulares no toman la vuelta atrás.
3. Para no dejar el frontend y el backend incompatibles:
   - Si se revierte el backend, revertir también el frontend (la foto de remito usa `/leer-remito-foto`).
   - Revertir solo el frontend es seguro, porque el backend nuevo es compatible con la app vieja.
4. El sitio de prueba y las etiquetas `pre-rediseno-2026-10` se conservan.

---

## 13. Facturar remitos desde la Caja de Queruclor — 19/11/2026 (rama `facturar-remito`, SIN publicar)

### Qué es
La Caja (donde se hacen los recibos de Queruclor) tiene en la ficha del cliente un botón **«Facturar en ARCA»**: elige un remito entregado y lo factura. La Caja **no** habla con ARCA: le pide la factura a este servidor, que hace exactamente lo mismo que `POST /facturar` (padrón → A/B → CAE con reintento 10016 → QR → PDF → `facturas` → email). Reglas acordadas con Pablo: un remito = una factura; se factura solo el remito cuyo botón se toca; precios finales con IVA incluido (el total del remito es el total de la factura); cantidad en cajas; **código de barras** de cada artículo; condición de venta «Cuenta Corriente»; sin email se emite igual (y la Caja ofrece mandar el PDF por WhatsApp); las notas de crédito se siguen haciendo desde la app de Facturación.

### Qué cambió en el servidor
- `facturarCore(body, extra)`: el cuerpo del manejador de `/facturar`, separado en una función que devuelve `{ status, json }`. `POST /facturar` la llama y responde igual que antes (mismos mensajes). `extra.onPaso` informa el avance; `extra.remitoRef` / `extra.origen` viajan al registro.
- `lib/facturar-remito.js` (nuevo): `POST /facturar-remito` (devuelve un `jobId` al instante y emite en segundo plano), `GET /estado-facturacion/:jobId` (paso en curso: preparando → padron → cae → pdf → guardado → email → listo; estado persistido en Storage `jobs/facturar_*.json` al terminar; tras un reinicio dice «interrumpido»), `GET /factura-remito/:remito` y `GET /facturas-remitos?remitos=a,b,c`.
- **Anti-duplicado por remito:** `facturas.remito_ref`. Se consulta al crear el trabajo y otra vez **dentro de facturarCore antes de pedir el CAE**; si ya hay factura se devuelve esa (`yaFacturado`). Un solo trabajo por remito a la vez (dos toques = mismo `jobId`). Si la consulta falla, se frena (nunca se emite «por las dudas»). Además, con `remitoRef` se registra la intención en `afip_vouchers_pendientes` (iniciado → afip_ok → completo) y, si hay un voucher `afip_ok` del mismo cliente e importe sin guardar, se responde 409 y se pide revisar el historial antes de reemitir.
- Ítems con `codigo` (EAN): llega al PDF (columna «Código», **solo cuando algún ítem lo trae**: los PDF del extracto y de FacturacionML no cambian) y al campo `items` de `facturas`. `/debug/preview` también lo acepta.
- `facturas`: columnas nuevas `remito_ref` y `origen` (`'caja'`), índice parcial por `remito_ref`. **Ya creadas en producción** (aditivo; `sql/2026-11-19-facturas-remito.sql`).
- `APP_VERSION = "2026-11-FACTURAR-REMITO"`.

### Pruebas (sin ARCA, sin red)
`node scripts/probar-facturar-remito.js` → **22/22**: columna del PDF con y sin código (A y B); validaciones; trabajo y estados; segundo toque = mismo trabajo; `yaFacturado` sin emitir; consulta en lote; error de ARCA → estado error y reintento posible; sin email la factura sale igual; recuperación del estado desde Storage tras reinicio; 404 con indicación; al núcleo llegan «Cuenta Corriente», CUIT normalizado y el código. La Caja se probó aparte con un doble de este servidor (`Queruclor/prototipo/caja-facturar-navegador.js`, 29/29).

### Para publicar (requiere tu aprobación: push a `main` = deploy en Render)
1. `git merge facturar-remito` en `main` y push; esperar `/health` con `2026-11-FACTURAR-REMITO`.
2. Recién después publicar la Caja (si la Caja sale antes, el botón avisa «el servidor no tiene /facturas-remitos» y no emite nada).
3. Primera factura real: un remito que Pablo elija, con su OK; verificar historial, PDF (columna Código) y email.
Reversión: `git revert` del merge y push (las columnas nuevas en `facturas` pueden quedar: nadie las usa).

### Límites
- No se probó contra ARCA ni Render: la emisión real recién se verifica con la primera factura.
- `afip_vouchers_pendientes` no tiene columna de remito: el cruce de «autorizó pero no guardó» es por CUIT + importe (±$2) en el mes, igual que el extracto.
- Fecha del comprobante: hoy (los remitos pueden tener más de 5 días).

## 14. PDF más compacto: ~20 renglones por hoja — 20/11/2026

**Pedido de Pablo:** la primera factura real desde la Caja (FA-A-00005-00000141, 21 renglones) salió en 4 hojas: 3 renglones en la primera y 7 en las siguientes. Quería unos 20 por hoja.

**Causas:** (1) la columna «Producto» era angosta (≈44 mm con la columna de código) y cada nombre ocupaba 3 o 4 líneas, con renglones de 10 pt y 2,3 mm de relleno; (2) **el paginador medía con la fuente de reemplazo**: las fuentes propias (Source Sans / Barlow en base64) se cargan recién cuando algo las usa y los renglones viven en `<template>`, así que `document.fonts.ready` se resolvía antes de cargarlas; al imprimir, el texto era más angosto y cada hoja quedaba con un cuarto libre abajo (pasaba desde siempre).

**Cambios en `lib/pdf-comprobante.js` (solo presentación):** se piden las cuatro fuentes con `document.fonts.load()` antes de paginar (con tope de 4 s); columnas A con código: 22 / producto / 11 / 22 / 24 / 11 / 25 mm (producto ≈ 73 mm), B: 22 / producto / 12 / 27 / 30; renglones 8,6 pt, relleno 1,15 × 1,8 mm, descripción siempre alineada a la izquierda (antes, con la columna de código, quedaba a la derecha); encabezado de la primera hoja, bloque de cliente, encabezado de continuación y bloque «continúa» más compactos. Nada fiscal cambia.

**Medido con los 21 renglones reales de la 141:** 4 hojas (3/7/7/4) → 2 hojas (12/9). 40 renglones con nombres largos: 8 hojas → 3 (11/21/8). B sin código, 25 renglones: 3 → 2 (21/4). `scripts/probar-pdf.js` + `scripts/verificar-pdf.py`: TODO OK en los 20 casos (igual que antes del cambio). `scripts/probar-facturar-remito.js` 22/22.

## 15. Remitos ya facturados: bloqueo por remito que resiste dos ventanas y reinicios — 24/11/2026 (PUBLICADO el 24/11/2026)

**Pedido de Pablo:** al volver a entrar a un cliente, la Caja seguía ofreciendo facturar un remito que ya tenía factura oficial. La protección tenía que funcionar también en el servidor, con dos ventanas o pedidos simultáneos, sin identificar el remito solo por CUIT e importe.

**Causas comprobadas en este servidor (reproducidas contra el código publicado `b802608`, sin red ni ARCA):**
1. **Dos pedidos simultáneos del mismo remito emitían dos facturas.** En `POST /facturar-remito` el bloqueo en memoria (`porRemito`) se tomaba recién *después* de consultar `facturas`, que es asíncrono. Con la latencia real de Supabase (40 ms simulados), dos ventanas pasaban las dos: dos trabajos distintos y dos pedidos de CAE (`repro_carrera.js`: «veces que se llegó a pedir CAE: 2 · facturas del remito: 2»).
2. **La emisión interrumpida se resolvía por «mismo cliente e importe ±$2 en el mes»** (`afip_vouchers_pendientes`), que además podía frenar un remito NUEVO idéntico a otro.

La parte de la Caja está en la bitácora del ecosistema (`Queruclor/docs/BITACORA-ECOSISTEMA.md`, 24/11/2026).

**Cambio (`lib/facturar-remito.js` + 3 enganches en `index.js`):**
- El bloqueo en memoria se toma **antes de cualquier espera**: un segundo pedido recibe el mismo `jobId` (`repetida: true`).
- **Marca por remito en Storage** (`remitos/lock_<REMITO>.json`, bucket de los PDF), creada con `upsert:false`. Si ya existe, otro pedido la tiene: es atómico también entre dos instancias, por ejemplo durante un deploy.
  - Guarda el comprobante que se va a pedir a ARCA (`nro`, `pv`, `tipo`) **antes** de pedirlo, y el CAE apenas llega.
  - Se borra cuando la factura quedó en `facturas` (que pasa a ser la verdad) o cuando falló antes del CAE.
  - Si falló **después** del CAE, queda «autorizado sin guardar» y frena todo reintento.
  - Si no se puede escribir la marca antes de pedir el CAE, no se pide: sin esa constancia, un corte dejaría sin saber si ARCA autorizó.
- **Marca huérfana** (el servidor se reinició a mitad), según el caso:
  - Sin comprobante anotado: se cortó antes del CAE. Se suelta.
  - Con comprobante anotado: se pregunta a ARCA por **ese** comprobante (`getVoucherInfo`, una sola consulta y solo en este caso raro).
    - Si existe con el CUIT del cliente: 409 «revisar», nunca se emite otra.
    - Si no existe: se suelta y se emite.
    - Si ARCA no responde: 503 y no se emite.
  - Una marca reciente de **otra** instancia se informa como «en curso», hasta 5 minutos.
- `facturarCore` ya no frena un remito por «mismo cliente e importe» (`facturaRemitoExistente` sin CUIT ni total). Se sigue registrando la intención en `afip_vouchers_pendientes`, igual que antes.
- `GET /facturas-remitos` agrega `bloqueos: { remito: { estado: en_curso | sin_confirmar | revisar, mensaje } }`, con una sola lectura de la carpeta de marcas, que queda casi vacía. `GET /factura-remito/:remito` agrega `bloqueo`.
- Nada fiscal cambia: misma emisión, mismo PDF, mismo email.

**Pruebas (`scripts/probar-facturar-remito.js`, sin red ni ARCA): 41/41** (24 de antes + 17 nuevas). El Supabase falso ahora se comporta como el real: crea sin pisar, borra, lista y tiene latencia. Casos nuevos:
- dos ventanas a la vez: un solo trabajo, un CAE y una factura;
- marca creada mientras emite y borrada al guardar;
- remito nuevo con mismo CUIT e importe: se factura;
- corte antes del CAE: se suelta y se emite;
- corte después del CAE, ARCA lo tiene: 409 «revisar», no emite, y la consulta en lote lo informa;
- ARCA dice que no existe: emite una vez;
- ARCA no responde: 503;
- marca reciente de otra instancia: «en curso»;
- falla después del CAE: queda «revisar»;
- falla antes del CAE: se suelta y el reintento emite;
- Storage caído: 503, no emite.

**Límites:**
- Una factura partida (más de 25 renglones) que falle en la 2ª parte queda con la 1ª guardada: la consulta por remito la muestra como facturada. Es el comportamiento previo y la Caja no tiene remitos de ese tamaño.
- Resolver un «revisar» es manual: importar el comprobante con `/importar-comprobante-afip` o revisar el historial, y borrar la marca.

**Publicación (necesita OK de Pablo):**
1. Merge `remito-estado` → `main` = deploy en Render. La versión no se cambió.
2. Después, la Caja (v71).

El servidor nuevo es compatible con la Caja publicada (solo agrega campos), y la Caja nueva funciona con el servidor publicado: sin `bloqueos`, cada remito se ve como pendiente o facturado, como hoy. **Reversión:** revertir el merge. Las marcas que queden en `remitos/` no molestan al código viejo, que no las lee.

**Publicado el 24/11/2026 con OK de Pablo:**
- `main` = `8525555`; `/health` = `2026-11-REMITO-ESTADO` en unos 80 s.
- Verificado en vivo, solo lectura: `/facturas-remitos?remitos=QR-2026-000024` → FA-A-00005-00000141 y `bloqueos: {}` (la lectura de marcas en Storage funciona); `/factura-remito/QR-2026-000024` y `/historial` OK.
- Caja v71 publicada después (ver la bitácora del ecosistema).
- **Reversión:** `git revert` del rango `b802608..8525555` y push.

## 16. Retenciones, percepciones e impuestos bancarios en el reporte al contador — 24/11/2026 (PUBLICADO el 24/11/2026)

**Pedido de Pablo:** en cada corrida del extracto, además de lo facturado, mandarle al contador todo lo que el banco retuvo o percibió (ARBA, IVA y demás) para deducir en las declaraciones de ARBA y ARCA.
- Una hoja nueva dentro del Excel que ya llega, con nombre descriptivo, colorida, por períodos y con totales.
- Sin duplicados entre corridas (por ejemplo, la del 15 y la del 30).
- **Decisiones (24/11):** directo al contador con copia a Pablo; incluir en el detalle los pagos a ARBA y a AFIP; arrancar desde este mes (01/11/2026).

**Estudio de los extractos** (7 Excel «Últimos movimientos» de Santander, abril a noviembre 2026, 1.873 movimientos):

| Concepto | Período en los extractos | Detalle |
|---|---|---|
| «Retencion arba alicuota s Resp:… / 1,80% sobre $X» | desde octubre | Recaudación bancaria ARBA |
| «Regimen de recaudacion sircreb i/b … 0,70% / 0,05%» | abril y mayo | SIRCREB |
| «Impuesto ley 25.413 debito 0,6%» | todos los meses | Sin base; no aparece el de créditos |
| «Pago de servicios Arba autom.: <objeto>» | — | Pagos a ARBA |
| «Pago de servicios Imp.afip: <CUIT de la obligación 11 díg.>…» y «Debito automatico Afip -<CUIT>» | — | Pagos a AFIP; varios son de **otros CUIT** (27-94996520-7, 20-41895386-2, 27-29823746-1) |

- **No hay percepciones de IVA en la cuenta:** vienen en las facturas de proveedores, que son otra fuente.
- **Base × alícuota coincide** con lo retenido (diferencias de 1 a 4 centavos, por redondeo del banco).
- **Los archivos se superponen** (octubre en dos archivos, 29 de 35 repetidos). La referencia de cada movimiento impositivo es única, y con eso se arma la huella.

**Cómo funciona (`lib/impuestos-bancarios.js` + enganches en `index.js` + FacturacionML):**
1. **Lectura:** `procesarExtractoArchivo` lee, del mismo Excel, además de las transferencias, los movimientos del catálogo (`leerImpuestosExtracto`). No usa IA.
   - Regímenes: ARBA_REC, SIRCREB, PERC_IVA, LEY25413_DB/CR, PAGO_AFIP (con CUIT de la obligación y «propio» u «otro CUIT»), PAGO_ARBA (con objeto).
   - Lo que tiene forma de impuesto pero no está en el catálogo va «a revisar».
   - Lo anterior a `IMPUESTOS_DESDE` (por defecto `2026-11-01`) se cuenta pero no se informa.
   - `/estado-procesar` devuelve `impuestos`.
2. **App:** muestra un aviso en el paso 2 del extracto («Retenciones e impuestos del banco: N movimientos desde el 01/11 · retenido $X · pagos ARBA/AFIP $Y…») y devuelve `impuestos` en `/facturar-extracto`.
   - Así sobreviven aunque Render se duerma entre el análisis y la facturación.
   - El servidor los vuelve a validar y recalcula la huella (`normalizarMovimientos`).
3. **Reporte (`generarReporteExtracto`):** agrega la hoja **«Retenciones e Impuestos Banco»** con encabezado, indicadores y 5 secciones:
   1. Resumen por período y régimen (totales con fórmulas).
   2. Dónde se computa cada concepto.
   3. Detalle de lo nuevo, con control base × alícuota y CUIT de los pagos AFIP.
   4. Ya informados, en gris y plegable.
   5. Controles: leídos, ya informados, nuevos, anteriores al inicio, diferencias, pagos de otros CUIT y «a revisar».
   - Una falla de la hoja **nunca** frena el reporte: se omite y no se registra nada.
4. **Sin duplicados:** huella = `fecha|referencia|importe|régimen`. Lo enviado se registra en un bucket **privado** de Supabase (`registros-internos/impuestos-bancarios/<YYYY-MM>.json`, que el servidor crea solo si falta).
   - Se registra **recién cuando Resend confirmó el envío**: si el email falla, entra en la próxima corrida.
   - Si el registro no se puede leer, la hoja sale igual con un aviso de que puede repetir.
5. **Email:** `to` = `REPORTE_CONTADOR_EMAIL` (por defecto `Sticcoj@estudiosticco.com.ar`), `cc` = Pablo, `reply_to` = Pablo. El cuerpo suma la línea «Retenciones e Impuestos Banco — N nuevos · retenido $X · pagos ARBA/AFIP $Y».

**Pruebas (sin red, sin Resend real, sin Supabase real):**
- `scripts/probar-impuestos-bancarios.js` **22/22**, con los extractos reales y la función REAL `generarReporteExtracto` extraída de `index.js`:
  - lectura de noviembre: 18 ARBA, 4 Ley 25.413 y 1 pago AFIP de otro CUIT, $44.784,77;
  - octubre y agosto fuera por la fecha de arranque;
  - concepto desconocido «a revisar»;
  - validación de lo que manda la app;
  - el email va al contador con copia a Pablo;
  - registro privado;
  - las 4 hojas;
  - corrida del 15/11 → todo nuevo;
  - corrida del 19/11 con el extracto 1–19 → solo lo del 16 al 19 es nuevo;
  - mismo archivo otra vez → 0 nuevos;
  - email fallido → no registra y entra en la siguiente;
  - registro caído → aviso;
  - PDF → la hoja lo explica;
  - datos raros → el reporte sale.
- App (modo prueba, navegador): aviso con los números reales, pedido con `impuestos` y 9 tamaños sin solapamientos: 5/5.
- Regresión: `probar-facturar-remito.js` 41/41.
- Ejemplo y maqueta en `C:\Users\Pablo Daniel\Proyectos\Afip-Worker\Maqueta-Retenciones-Bancarias\`.

**Límites:**
- `/facturar-extracto` sigue exigiendo al menos una transferencia: en una corrida sin nada para facturar, las retenciones esperan a la siguiente (no se pierden).
- Solo se lee el Excel del banco (en PDF o imagen la hoja lo avisa).
- No incluye percepciones de proveedores.
- Lo que informa la hoja sale del extracto; las constancias oficiales siguen en ARBA, SIFERE y ARCA.

**Publicación (necesita OK de Pablo):**
1. Merge `impuestos-bancarios` → `main` de afip-worker (Render).
2. FacturacionML → `main` (sw v51). El servidor nuevo funciona con la app vieja (sin `impuestos`, la hoja avisa) y la app nueva con el servidor viejo (el campo se ignora).
3. La primera corrida real ya manda el email al contador.

**Reversión:** revertir los merges. El registro privado no molesta.

**Publicado el 24/11/2026 con OK de Pablo:**
- afip-worker `main` = `efa0016` (`/health` = `2026-11-RETENCIONES` en ~80 s; historial y consulta por remito OK).
- FacturacionML `main` = `33fea0b` (sw v51, servido por Pages en ~45 s).
- La primera corrida real del extracto ya manda el reporte al contador con copia a Pablo.

## 17. No facturar lo que ya facturó Ornella (cuenta Santander compartida) — 24/11/2026 (PUBLICADO el 24/11/2026)

**Pedido de Pablo:** al subir un extracto (completo o parcial) y facturar todo, que el sistema omita los ingresos que ya facturó Ornella.
- Ornella es cotitular de la cuenta única Santander y factura sus alquileres desde Tiempo Libre: monotributo CUIT 27-33589911-9, PV 3, Factura C, Supabase `yckoaokosdoculwxuysd`.
- Objetivo: «todo queda 100 % facturado sin duplicados en ningún sistema».

**Estudio (solo lectura, datos reales):**
- Ornella factura **una Factura C por pago** (`facturas.pago_id`).
- El pago tiene fecha, importe, medio y documento del pagador, pero **no la referencia bancaria**.
- Los importes se repiten entre huéspedes ($308.000, $336.000, incluso el mismo día). Por eso el importe solo no alcanza.
- El DNI del pagador que carga Ornella está **dentro del CUIT** de quien transfiere.
- Con importe + DNI + fecha (de 7 días antes a 3 después del pago), octubre y noviembre dan **17 de 17** emparejados sin ambigüedad (5 en octubre, 12 en noviembre) y ninguno de las otras 250 transferencias.

**HALLAZGO — duplicados ya existentes (octubre 2026):** Mercado Limpio facturó desde el extracto 4 transferencias que eran alquileres de Ornella, ya facturados por ella:

| Factura Mercado Limpio | CUIT | Importe | Factura de Ornella |
|---|---|---|---|
| A-00005-00000030 | 27-26152420-7 | $308.000 | C-11 |
| B-00005-00000024 | 27-42879880-0 | $308.000 | C-12 |
| A-00005-00000068 | 20-26748610-8 | $336.000 | C-13 |
| B-00005-00000038 | 27-27546127-5 | $112.000 | C-14 |

Total **$1.064.000**. No se tocaron: anularlas (NC) es una decisión de Pablo con el contador.

**Cómo funciona:**
- **Base de Ornella:** función de solo lectura `ml_pagos_para_conciliar(desde, hasta, clave)` (`sql/2026-11-24-ornella-conciliacion.sql`).
  - Devuelve solo fecha, importe, medio, documento y comprobantes C/estado de los pagos no-efectivo, en un rango de hasta 120 días.
  - Clave verificada por huella SHA-256: la clave no está en la base ni en el repo.
  - La clave pública ejecuta la función, pero no lee las tablas.
  - Probada en PGlite: 9/9.
- **Servidor (`lib/conciliar-ornella.js`):**
  - `verificar` consulta el rango que cubre el extracto y `emparejar` marca cada transferencia como `ornella` (documento coincide) o `posible` (pago sin documento y candidato único). Un pago, una sola transferencia.
  - **Análisis** (`procesarExtractoArchivo`): marca `t.ornella` y devuelve `ornella: {ok, deOrnella, posibles}`.
  - **Facturación** (`procesarExtractoEnBackground`): vuelve a consultar **antes de emitir**.
    - Lo de Ornella se omite («Ingreso de Ornella: lo factura ella»).
    - Lo «posible» se omite salvo que Pablo lo haya tildado a mano (`forzarOrnella`).
    - **Si no se puede consultar, no se emite nada** (falla cerrada, nunca duplicar).
  - `/estado-extracto` agrega `omitidasOrnella`.
- **App (FacturacionML, sw v52):**
  - Aviso arriba de la lista («N transferencias son alquileres de Ornella…», o en rojo si no se pudo verificar).
  - Etiqueta «De Ornella», con su comprobante en el detalle, sin poder tildarla.
  - «¿De Ornella?» destildada; si se tilda a mano, avisa y va con `forzarOrnella`.
  - «Facturar todo» las excluye.
  - El resultado cuenta «(N por Ornella)».

**Configuración (una vez, antes de publicar; instrucciones con la clave en `Afip-Worker/CONFIGURAR-CONEXION-ORNELLA.txt`, fuera del repo):**
1. Correr el SQL en el SQL Editor del proyecto de Ornella.
2. En Render (api-mercadolimpio), variable `ORNELLA_CLAVE`.

`ORNELLA_SUPABASE_URL` y `ORNELLA_SUPABASE_KEY` tienen valores por defecto: la clave publishable es la misma que lleva la app de Ornella.

**Pruebas:**
- `scripts/probar-conciliar-ornella.js` **23/23**, con datos inventados (en el repo no hay DNI reales):
  - documento dentro del CUIT (DNI de 7 y 8 dígitos);
  - mismo día y mismo importe con distintos huéspedes;
  - ventana de fechas;
  - un pago, una transferencia;
  - sin documento → posible, y con dos candidatos → no se adivina;
  - pago sin factura;
  - qué se hace al facturar;
  - consulta con clave, sin clave y clave rechazada.
- Validación con datos reales, fuera del repo: 17/17, incluidos los 4 duplicados de octubre.
- App en navegador: **10/10** (9 tamaños; se corrigió una etiqueta larga que desbordaba en 320 y 1024 px).
- Regresión: retenciones 22/22, remitos 41/41.

**Límites:**
- Si Ornella no carga el pago o lo carga con otro importe o documento, la transferencia no se reconoce como suya.
- Pagos sin documento → «posible», nunca automático.
- Pagos de Ornella en efectivo no pasan por el banco: no aplica.

**Publicado el 24/11/2026 con OK de Pablo:**
- Pablo corrió el SQL en el proyecto de Ornella y cargó `ORNELLA_CLAVE` en Render.
- Verificado sin la clave: la función existe y rechaza otra clave (401 «no autorizado»); la tabla `pagos` sigue cerrada para la clave pública.
- afip-worker `main` = `e1ac28a` (`/health` = `2026-11-ORNELLA` en ~60 s).
- Verificado en producción con un ANÁLISIS de solo lectura del extracto 1–19/11 (`/procesar-extracto`, no emite): `ornella.ok = true`, 14 pagos consultados (29/10–26/11), **12 transferencias marcadas** con sus C-16…C-27, 0 posibles, 121 transferencias; retenciones 23.
- FacturacionML `main` = `d775f5d` (sw v52, Pages en ~75 s).
- **Pendiente de decisión de Pablo con el contador:** los 4 duplicados de octubre (A-30, B-24, A-68, B-38).
- **Reversión:** revertir `21ba34e..e1ac28a` en afip-worker y `d775f5d` en FacturacionML (subiendo sw a v53). La función en la base de Ornella se puede dejar o borrar con la línea de reversión del SQL.

**24/11/2026 — Duplicados de octubre corregidos (con OK de Pablo):** 4 notas de crédito reales emitidas por el mismo camino que la app (`/anular-comprobante`, una por vez, sin reintentos; antes se verificó que ninguna estuviera anulada ni tuviera NC). Motivo: «Facturada por error: ingreso de Ornella (Tiempo Libre, cuenta compartida), ya facturado por ella con Factura C …».

| Original | NC | CAE | Importe |
|---|---|---|---|
| A-00005-00000030 | NC-A-00005-00000001 | 86474249966247 | 08.000 |
| B-00005-00000024 | NC-B-00005-00000001 | 86474250078512 | 08.000 |
| A-00005-00000068 | NC-A-00005-00000002 | 86474250428798 | 36.000 |
| B-00005-00000038 | NC-B-00005-00000002 | 86474250699317 | 12.000 |

- Las 4 originales figuran anuladas.
- Las NC son del 24/11/2026 (período noviembre) y sus PDF abren y nombran la factura original y el motivo.
- Los emails fueron a la casilla de Mercado Limpio (no a los huéspedes).
- Antes se revisó, solo lectura, julio–noviembre completo (22 facturas de Ornella contra 525 de Mercado Limpio): **no hay otros duplicados**.

## 18. No volver a facturar lo ya facturado desde la Caja (o a mano) — 24/11/2026 (PUBLICADO el 24/11/2026)

**Pedido de Pablo:** que el extracto no duplique las facturas emitidas en ARCA desde la Caja de Queruclor (y las manuales), que ya figuran en Facturación ML. Fuente de verdad: **solo facturas emitidas** (tabla `facturas`), nunca cobros ni recibos de la Caja (aclaración de Pablo).

**El problema:** esas facturas no tienen referencia bancaria. La deduplicación de siempre solo reconoce la transferencia si viene del mismo CUIT y por el importe exacto (±$2) en el mes. Con los datos reales de noviembre:
- FA-A-00005-00000141 (Caja, FRAGANCIAS PERFUMERÍAS S.A., $1.546.213,32, email `carlosgimenez358@…`) y una transferencia del 09/11 de «carlos daniel gimenez» desde **su propio CUIT** por $737.390,15: «Facturar todo» la habría facturado otra vez.

**Cómo funciona (`lib/facturas-otro-canal.js`):**
- Carga las facturas vigentes del rango que **no** vinieron del extracto (sin referencia bancaria, condición sin «EXTRACTO», no anuladas): origen `caja` o manual/remito PDF.
- Ventana: la transferencia puede ser hasta **45 días antes** de la factura (el cliente paga y la Caja factura después; el caso real fue 11 días) o hasta **60 días después** (cuenta corriente).
- Marcas:
  - **segura** (`caja` / `manual`), no se factura: mismo CUIT e importe exacto; o varias transferencias del mismo CUIT que **suman** el total de la factura (pago en partes, hasta 12 transferencias).
  - **posible**, no se factura sola (Pablo puede tildarla → `forzarCaja`): mismo CUIT pero el importe no cierra; o **otro CUIT cuyo nombre coincide con el email de la factura** (dos palabras del nombre dentro del email).
- Una factura se usa una sola vez. Lo que ya cubrió una factura no marca transferencias de más (un pago posterior del mismo cliente es una venta nueva).
- Si la tabla no se puede consultar, **no se emite** (falla cerrada).
- Enganches en `index.js`: análisis (`todas[i].otroCanal`, `otroCanal: {ok, seguras, posibles}` en `/estado-procesar`), facturación (se verifica **antes de emitir**, después de la Caja va el control de Ornella), `/estado-extracto` agrega `omitidasCaja`.
- **App (sw v53):** aviso «N transferencias pagan facturas ya emitidas… / N podrían corresponder…» (rojo si no se pudo revisar: el servidor no emite); etiquetas «Ya facturada · Caja/manual» (no se puede tildar; el detalle dice qué factura paga) y «¿Ya facturada?» (destildada; al tildarla avisa y manda `forzarCaja`); «Facturar todo» las excluye; el resultado cuenta «(N ya facturadas desde la Caja o a mano)».

**Pruebas (sin red, datos inventados):** `scripts/probar-otro-canal.js` **22/22** (importe exacto, pago en partes, el caso Giménez por email, email sin relación, ventana, dos facturas iguales al mismo CUIT, manual, decisiones, lectura de la tabla con descarte de extracto/anuladas, tabla caída). App en navegador **11/11** (aviso, etiquetas, no se tilda, Facturar todo, forzar, 9 tamaños, pedido sin la de la Caja y con `forzarCaja`, aviso rojo). Regresión: Ornella 23/23, retenciones 22/22, remitos 41/41. **Validación con datos reales (solo lectura):** extracto 1–19/11 contra las 6 facturas de Caja/manuales de oct–nov → marca únicamente a Giménez como «posible» hacia la FA-A-00005-00000141; ninguna otra de las 121 transferencias.

**Error encontrado por la prueba de la app:** el freno «Ya facturada» estaba después de la línea que invierte el tilde: la fila se veía destildada pero por dentro quedaba incluida y viajaba en el pedido (el servidor igual no la emitía). Corregido: el freno va antes.

**Límites:**
- Si el cliente paga desde otro CUIT **y** el email de la factura no tiene su nombre, no hay forma de relacionarlos con solo las facturas: se factura. Es el caso de un tercero que paga por otro.
- «Posible» siempre requiere decisión de Pablo.
- Las tres FA-M manuales de octubre (sin referencia) entran en el cruce como «manual»: si esos clientes transfieren un importe distinto en la ventana, van a aparecer como «¿Ya facturada?» para revisar.

**Publicación (necesita OK de Pablo):** merge de `facturas-otro-canal` en `main` de afip-worker (Render) y de FacturacionML (sw v53). Compatibles en cualquier orden.

**Publicado el 24/11/2026 con OK de Pablo:**
- afip-worker `main` = `1d74b3f` (`/health` = `2026-11-CAJA-SIN-DUPLICAR` en ~20 s).
- Verificado con un análisis de solo lectura del extracto 1–19/11: `otroCanal` ok, 8 facturas de Caja/manuales en el rango, **Giménez «posible» → FA-A-00005-00000141**, ninguna otra marcada; Ornella sigue en 12; retenciones 23. «Facturar todo» pasa de 60 a 59 transferencias.
- FacturacionML `main` = `0d9bb87` (sw v53, Pages en ~60 s).
- **Reversión:** revertir `db718d8..1d74b3f` en afip-worker y `0d9bb87` en FacturacionML (subiendo sw a v54).

## 19. Lista de «nunca facturar» y actualización automática de la app — 24/11/2026

**Pedido de Pablo:**
- Que las transferencias de empleados (Nico, Martín), familia o gastos personales (Lucía Casal: una cena) no aparezcan para facturar, sin tener que acordarse en cada corrida.
- Que la app avise cuando hay una versión nueva y se actualice sola: «si no, no sé qué versión hay en cada cambio que publicamos».

**Nunca facturar (`lib/nunca-facturar.js`):**
- Lista por CUIT en el almacenamiento PRIVADO (`registros-internos/nunca-facturar.json`), la misma para el celular y la PC. Cada alta y baja queda en el historial del archivo.
- Rutas: `GET /nunca-facturar`, `POST /nunca-facturar {cuit, nombre, motivo}`, `POST /nunca-facturar/quitar {cuit}`.
- Motivos: Empleado, Familia o amigos, Personal (no es venta), Otro.
- **Análisis:** marca `todas[i].excluido` y devuelve `nuncaFacturar: {ok, marcadas, enLista}`.
- **Facturación:** lee la lista una vez y saltea esas transferencias antes de los demás controles («En la lista de nunca facturar»). Si la lista no se puede leer, respeta lo elegido en la app; acá no hay riesgo de duplicar.
- `/estado-extracto` agrega `omitidasNunca`.

**App (FacturacionML, sw v54):**
- En cada renglón del extracto, «No facturar nunca» abre una hoja con el nombre, el CUIT y el motivo; «Quitar de «nunca facturar»» la saca.
- Lo de la lista aparece «No facturar», destildado, con el motivo en el detalle; no se puede tildar y queda fuera de «Facturar todo».
- Aviso «N transferencias están en tu lista de nunca facturar».
- Menú → «Nunca facturar (empleados, familia…)» muestra la lista completa con «Quitar».
- **En el sitio de PRUEBA la lista se simula en el equipo** (`js/config.js`): antes, cualquier POST que la simulación no conocía salía al servidor real.

**Actualización automática (`js/actualizador.js`, reemplaza el registro del Service Worker que estaba en `index.html`):**
- Busca versión nueva al abrir, al volver a la app (pestaña visible o foco) y cada 10 minutos.
- Cuando la versión nueva toma el control:
  - si no estás trabajando, recarga sola («Actualizando a la versión nueva…»);
  - si estás revisando un extracto, emitiendo, con una hoja o modal abierto o con datos cargados en un formulario, muestra «Hay una versión nueva… Actualizar ahora» y se actualiza sola apenas quedás libre.
- La primera instalación no recarga.
- El Service Worker responde su versión (`message: "version"`) y el menú la muestra: «Versión de la app: v54 · al día» o «hay una nueva».
- **Error encontrado y corregido por la prueba:** la detección de «estás trabajando» contaba indicadores de carga que viven escondidos en la página (banner de servidor despertando, velo de NC), así que la app se creía siempre ocupada y nunca se actualizaba sola. Ahora solo cuenta lo que realmente se ve.

**Pruebas:**
- Servidor `scripts/probar-nunca-facturar.js` **13/13**.
- App en navegador **19/19**:
  - versión en el menú;
  - Lucía ya en la lista y Nico agregado desde el renglón;
  - en prueba no se escribe la lista real;
  - no se tilda y «Facturar todo» la excluye;
  - 9 tamaños (la etiqueta larga desbordaba a 1024 px: se acortó a «No facturar» con el motivo en el detalle);
  - quitar, lista del menú y pedido sin Nico;
  - **actualizador real:** con la app abierta se publicó localmente v55 y v56; revisando un extracto avisó sin recargar, al salir del extracto se actualizó sola a v55 y estando libre recargó sola a v56.
- Regresión: Caja 22/22, Ornella 23/23, retenciones 22/22, remitos 41/41.

**A tener en cuenta:** la primera vez (de v53 a v54) la actualización sigue siendo la de antes, al reabrir la app. Desde la v54 en adelante, cada publicación llega sola. **Regla de siempre:** cada cambio de la app sube `CACHE_NAME` en `sw.js` (próximo: v55).

**24/11/2026 — Corrección publicada (versión `2026-11-ANALISIS-COMPLETO`):** el análisis del extracto marcaba el trabajo «terminado» ANTES de los controles que esperan a la base (facturas de la Caja y nunca facturar). Si la app preguntaba en ese intervalo, recibía la lista sin esas marcas: al facturar el servidor igual las frenaba, pero la pantalla las mostraba tildadas. Lo encontró la verificación en producción (`nuncaFacturar: null`). Ahora «terminado» va al final.

**24/11/2026 — Sección 19 PUBLICADA y verificada:**
- afip-worker `main` = `87e5972` (`2026-11-ANALISIS-COMPLETO`).
- FacturacionML `main` = `80f1bfe` (sw v54).
- Lista cargada en producción a pedido de Pablo: **angel nicolas calderon (Nico) 20418953862 · Empleado** y **lucia casal 27352293321 · Personal**. Martín no se cargó porque no se sabe su CUIT.
- Análisis de solo lectura del extracto 1–24/11 consultando cada 1 s: Ornella 13, Caja posible 1 (Giménez), nunca facturar 2. «Facturar todo» ofrece 71 transferencias (.264.375,82).
- Sitio real: menú «Versión de la app: v54 · al día», producción, actualizador activo, lista visible, sin errores.

## 20. Revisión de la corrida del 24/11 y correcciones del reporte al contador — 24/11/2026 (PUBLICADO el 24/11/2026)

**Revisión de producción (solo lectura) de la corrida «Facturar todo» del extracto 1–24/11:**
- 49 facturas emitidas, $9.231.463,82 (A-144 a A-173 y B-52 a B-70, sin saltos). Coinciden una por una (CUIT + importe) con las 49 transferencias «a facturar» del análisis.
- 0 a Ornella (13 · $4.633.400), 0 a la Caja (Giménez, posible), 0 a «nunca facturar» (24 CUIT: Nico, Lucía y 22 del jardín, gasto compartido de $1.496 c/u).
- Sin duplicados oct–nov: Valenzuela, Zaracho y Mendoza repiten importe, pero son transferencias distintas (fecha y referencia propias).
- Mail a Sticco con copia a Pablo: 4 hojas; retenciones 28 nuevas ($551.569,35 retenido, $292.158,37 pagos AFIP).

**Correcciones (2f77a81 + versión e074a95, `2026-11-REPORTE-CONTADOR`):**
- El pie del mail decía «Generado el 2026-11-15» (fecha del período): ahora es el día de la corrida.
- Las fórmulas de la hoja de retenciones no traían el resultado guardado, así que la vista previa de Gmail o del celular mostraba los totales vacíos. Ahora lo traen.
- El adjunto salía `Conciliacion_Noviembre_de_2026_2026.xlsx`: ahora no repite el año.
- Pruebas `probar-impuestos-bancarios.js` 26/26: las 3 nuevas fallan con el código anterior. Ornella 23/23, Caja 22/22, nunca 13/13, remitos 41/41.
- Verificado: `/health` con la versión nueva; `/nunca-facturar`, `/historial` y `/facturas-remitos` responden bien.

**Pendientes:**
- Hoja «Ingresos no facturados y por qué» (propuesta, sin decidir).
- Aviso de Supabase del 22/11: tabla sin RLS en gjeyvbidomxzofcdycya. Para identificarla hace falta un token de administración nuevo (el guardado venció).
- CUIT de Martín.

## 21. Hoja «Ingresos no facturados y por qué» en el reporte al contador — 24/11/2026 (PUBLICADO el 24/11/2026)

**Pedido de Pablo:** que Sticco tenga, en cada corrida, el motivo de cada ingreso del banco que no lleva factura de Mercado Limpio. Sirve si ARCA cruza depósitos contra facturación.

**Qué hace (`lib/ingresos-extracto.js`):**
- Nueva hoja «Ingresos no facturados», entre «Extracto Bancario» y «Retenciones». Lista cada transferencia recibida con su situación y su respaldo.
- Grupos:
  - Facturada en esta corrida.
  - Ya facturada antes.
  - Facturada desde la Caja.
  - Ingreso de Ornella, con su factura C.
  - No es venta (lista de «nunca facturar»).
  - A revisar (posible Ornella o posible pago de una factura de la Caja).
  - Error al emitir.
  - Sin facturar.
- La suma de los grupos es el total recibido. No usa fórmulas, así que se ve completa en cualquier vista previa.
- **El servidor recalcula cada motivo y no depende de la app.** Usa lo que pasó en la corrida, las facturas vigentes (por referencia, o CUIT + importe en el mes o el siguiente; las anuladas no cuentan), `Ornella.verificar`, `OtroCanal.verificar` y `Nunca.leer`.
- Si una fuente no se puede consultar, la hoja lo avisa y esas transferencias quedan «Sin facturar» con la nota. Si la hoja entera falla, el reporte sale igual, sin ella.
- Primero se reservan las facturas de esta corrida. Sin eso, una factura recién emitida podía justificar otra transferencia del mismo cliente por el mismo monto.
- El mail suma una línea: «N sin factura de Mercado Limpio (…) · $X».

**Otros cambios (`index.js`):**
- Cada resultado del trabajo del extracto (emitido, omitido o con error) queda anotado con SU transferencia: `referencia`, `fechaTransf`, `montoTransf`. Lo hace un `try/finally` por transferencia, que corre también en cada `continue`.
- «Extracto Bancario» corregida: con dos transferencias del mismo cliente, mostraba la fecha y el monto de la primera en ambas filas.

**Pruebas:**
- `scripts/probar-ingresos-extracto.js` 28/28, con datos ficticios.
- `probar-impuestos-bancarios.js` 29/29 (reporte real: orden de hojas, línea del mail, fecha correcta en «Extracto Bancario»).
- Ornella 23/23, Caja 22/22, nunca 13/13, remitos 41/41.
- Ciclo del extracto corrido con dobles, sin ARCA: los resultados quedan anotados con su transferencia y la corrida termina.
- **Ensayo local con los datos reales del 24/11** (solo lectura). Las 136 transferencias, $27.947.706,97, se reparten así:
  - 49 facturadas hoy;
  - 49 facturadas antes;
  - 13 de Ornella ($4.633.400);
  - 24 que no son venta ($130.912);
  - 1 a revisar: Giménez $737.390,15, posible pago de FA-A-00005-00000141.
- Revisada exportada a PDF desde Excel.

**Publicado:** `main` = `3c1b5c9`, `/health` = `2026-11-INGRESOS-NO-FACTURADOS`; `/nunca-facturar` (25), `/historial` y `/facturas-remitos` responden bien. Se va a ver en la próxima corrida del extracto.

**Lista de «nunca facturar»:** se sumó Martín (20296794768, empleado; no es Jonatan Ponce, el cliente, 20365563897). Total: 25.

## 22. Extracto de la cuenta corriente Santander (segunda cuenta) — 01/12/2026

**Pedido de Pablo:** que el sistema haga con la cuenta corriente comercial lo mismo que con la cuenta única: leer el extracto, facturar los ingresos y mandarle al contador todas las percepciones. Las facturas de esa cuenta salen **con artículos de Queruclor** (los de las facturas de compra A 00005-00051905 y 00051906 del 12/11). Hoy 1/12 sube el extracto de noviembre y tiene que facturarse con fecha de noviembre.

**El archivo (`descargaUltimosMovimientos.xls`):** no es Excel: texto separado por tabulaciones, latin1, con dos bloques («Movimientos del Día» sin saldo y «Últimos Movimientos» con saldo). Negativos entre paréntesis. Por el lector de Excel se leía MAL (0 transferencias, 0 impuestos; y si pasara, 128.272,00 → 128,27 y referencias sin ceros).

**Lector propio (`lib/extracto-cuenta-corriente.js`):**
- Se reconoce por el contenido, no por el nombre.
- Une los dos bloques sin repetir y controla que el saldo encadene fila por fila; si no encadena, el análisis falla con mensaje y no se factura nada.
- Separa: transferencias recibidas (a facturar), transferencias desde el CUIT del titular (`propia`: entre cuentas propias, nunca se facturan), otros créditos, e impuestos/gastos con `ImpBanco.clasificarMovimiento()`.
- Devuelve `cuenta = { tipo: "corriente", numero, nombre, corta: "CC 533-027576/1", catalogo: "queruclor" }`; el análisis lo pone en `job.cuenta`, la app lo guarda y lo devuelve al facturar (`req.body.cuenta`, saneado: solo valores conocidos).

**Facturación:**
- `buildItemsParaMonto(monto, catalogo)`: con `"queruclor"` usa `data/catalogo-queruclor.json` (31 artículos, precio de venta del catálogo publicado de la app, lista del 1/11, margen 23,5 %; los costos de las facturas de compra coinciden al centavo con ese catálogo). Se factura **por caja completa**: precio = unitario × unidades por caja, cantidades en cajas.
- `lib/items-extracto.js`: ningún renglón deja un resto menor que la caja más barata (−12 %), y el armado se reintenta hasta 30 veces hasta que todos los renglones queden dentro del ±12 % de lista. Probado con 331 montos (los 31 reales y 300 al azar).
- `condicion_venta` = «Transferencia Bancaria · EXTRACTO CC» (sigue conteniendo «EXTRACTO» para los controles de siempre).
- Transferencias desde el CUIT propio: marcadas `excluido = {motivo: "propia"}` en el análisis (la app muestra «Cuenta propia», sin botón de nunca facturar) y salteadas en el trabajo.
- Deduplicación por referencia: ahora exige también el mismo CUIT (con dos bancos una referencia podría repetirse).
- Fechas: igual que siempre (ARCA deja 5 días para atrás y no retrocede en la secuencia). Hoy 1/12 con la última factura A-201 del 30/11 → todas salen 30/11/2026 (período noviembre). **Si alguien emite una factura con fecha de diciembre antes de la corrida, estas pasarían a diciembre.**

**Caja (`lib/facturas-otro-canal.js`, regla 5):** una transferencia por el importe exacto (±$2) de una factura de la Caja/manual del período, desde OTRO CUIT, queda «posible» (no se factura sola). Caso real: Débora García $1.156.935 el 20/11 = factura FA-A-00005-00000142 a Sosa Mauro Javier del mismo día.

**Contador (`lib/impuestos-bancarios.js`):**
- Regímenes nuevos: percepción IIBB BA (sobre comisiones), IVA facturado por el banco (crédito fiscal), impuesto de sellos, intereses por descubierto (con período devengado), comisiones, seguro de vida saldo deudor, cuotas de préstamo. Tipos: `retencion` (deducible), `gasto` (Ganancias), `pago` (informativo).
- Cada movimiento de la cuenta corriente lleva `cuenta` y su huella la incluye; la cuenta única conserva las huellas ya registradas.
- Hoja: 6 indicadores, resumen **por período y por cuenta** (filas «Noviembre 2026 · Cta. única» y «… · CC 533-027576/1»), columna «Cuenta» en el detalle, «Dónde se computa» con los regímenes nuevos. Fórmulas con resultado guardado.
- Email: «deducible … · gastos bancarios … · pagos ARBA/AFIP/préstamos …». Hoja «Ingresos no facturados»: grupo nuevo «Entre cuentas propias»; rótulo de cuenta en «Extracto Bancario» e «Ingresos».

**App (FacturacionML, sw v55):** `extCuenta` del análisis se manda en los dos pedidos de facturar; aviso «Cuenta corriente … Las facturas salen con artículos de Queruclor»; etiqueta «Cuenta propia»; resumen de impuestos con gastos bancarios.

**Pruebas (todas sin red, datos ficticios; el archivo real queda fuera del repo):**
- `scripts/probar-cuenta-corriente.js` **45/45**: reconocimiento, números, referencias con ceros, saldo encadenado (y roto), transferencias/propias/otros créditos, 12 regímenes, huellas, 331 armados de artículos, archivo real (89 movimientos, 33 transferencias $5.617.705, 2 propias $1.300.000, impuestos 15/14/13/2/2/2/2/2/2/1), hoja con las dos cuentas.
- `probar-impuestos-bancarios` 29/29 · `probar-ingresos-extracto` 30/30 · `probar-otro-canal` 26/26 · Ornella 23/23 · nunca 13/13 · remitos 41/41.
- **Ensayo local del flujo real** (análisis + trabajo de facturación de `index.js` vía vm, con ARCA, base, PDF y email simulados, sobre el archivo real): 33 transferencias → 30 emitidas por $3.160.770, todas con `CbteFch` 20261130 y «EXTRACTO CC», artículos de Queruclor y cada factura cerrando al centavo; omitidas 2 propias + Débora (posible Caja); 0 errores; hoja de ingresos: 30 facturadas · 2 entre cuentas propias · 1 a revisar = 33 / $5.617.705.
- Hoja del contador exportada a PDF desde Excel y revisada.

**Pendiente de publicar** (servidor `cuenta-corriente` = `7edaf2b`, app rama `cuenta-corriente`). Después de publicar: probar el análisis del archivo real en el sitio de PRUEBA (lee del servidor real, facturación simulada) antes de que Pablo facture.

**Actualizador con modal (pedido de Pablo del 01/12/2026, `js/actualizador.js`, FacturacionML `d36953c`):** ya no se recarga sola. Cuando una versión nueva toma el control, muestra **una sola vez por versión** un modal «Hay una versión nueva de la app (vNN)» con «Actualizar ahora» (recarga) y «Más tarde» (sigue con la actual; la nueva queda lista para la próxima vez que se abra). Si estás en medio de algo, el modal espera a que quedes libre. La versión ofrecida se guarda en `localStorage` (`ml_actualizacion_ofrecida`). El menú dice «hay una nueva (vNN): se aplica al volver a abrir la app». Probado con el navegador real y la app servida en local (`probar-modal-actualizar.js`, 14/14): detección con extracto en revisión (espera), aparición al quedar libre, «Más tarde» sin insistir, aplicación al reabrir, «Actualizar ahora» recarga, modal entero sin desborde en 320/393/768/1280 px, sin errores de JavaScript.

**PUBLICADO 01/12/2026:**
- Servidor `main` = `432411e`, `/health` = `2026-12-CUENTA-CORRIENTE`. Gotcha del despliegue: el primer push terminaba en un commit de bitácora con «[skip render]» y Render NO desplegó (decide por el último commit); se destrabó con un commit vacío sin la marca (`527a2c6`).
- **Error encontrado por la prueba de punta a punta y corregido antes de facturar (`432411e`):** las transferencias entre cuentas propias no se marcaban porque `CUIT_DISTRIBUIDORA` es `Number(...)` y se comparaba con `===` contra el CUIT de la transferencia, que es texto. Además del análisis, el control al facturar tampoco las habría frenado (se habrían facturado al propio CUIT). Ahora se compara con `CUIT_PROPIO_TXT`. El ensayo local había simulado el CUIT como texto: ahora lo simula como número, igual que producción.
- App `main` = `d36953c` (sw v55, cuenta corriente + modal de actualización).
- Verificado:
  - Prueba de punta a punta con el archivo real contra el servidor publicado, app en modo prueba con la facturación simulada: 13/13. Cuenta corriente reconocida, 2 propias, Débora «posible», «Facturar todo (30)», revisión $3.160.770, pedido con `cuenta` queruclor y 55 impuestos, sin desbordes en 7 tamaños, sin errores.
  - App real: v55, «al día», producción, sin modal al arrancar, sin errores.
  - Sin facturas con fecha de diciembre (todo saldrá 30/11).

---

## 23. Link propio de la factura para WhatsApp — `facturas.mercadolimpio.ar` (14/12/2026, SIN PUBLICAR)

**Problema:** cuando Laura comparte una factura por WhatsApp desde la Caja, el link es el del PDF en Supabase Storage y la vista previa muestra «gjeyvbidomxzofcdycya.supabase.co» sin logo ni datos. WhatsApp arma la vista previa con el dominio y las etiquetas Open Graph del link; un PDF no tiene etiquetas y el dominio no se puede cambiar sin servir el link desde uno propio.

**Solución (carpeta `facturas-link/`, ver su `LEEME.md`):** Worker de Cloudflare en `facturas.mercadolimpio.ar` (la zona ya estaba en la cuenta de Cloudflare de Pablo, es el dominio que usa Resend). `/f/<nombre-del-pdf>` devuelve una página con logo, «Factura A 00005-00000143», chip «Autorizada por ARCA», cliente, fecha, CAE, total y un botón «Abrir la factura (PDF)» que va al PDF de siempre en Supabase. Las etiquetas OG dan la vista previa: imagen 1200×630 con el logo, título «Factura A … · Mercado Limpio», descripción «cliente · fecha · Total $…». Los datos salen de una función nueva `factura_publica(p_pdf)` (`security definer`, devuelve 7 campos, nada más; el sufijo aleatorio del nombre del PDF hace de clave, 932/935 nombres distintos). Si no existe: página «No encontramos esta factura» con el contacto. Caja: parche `caja-link-factura-parche.js` (SW v82) que convierte el `pdfUrl` en el link propio solo dentro del mensaje de WhatsApp.

**Probado:** `node prueba.js` 34/34 (rutas, OG, escape de HTML, redirecciones a PDF, 404, imágenes) + capturas a 390/360/1366 claro y oscuro sin desbordes y botón ≥ 56 px; capturas revisadas a ojo. Parche de Caja aplicado sobre `origin/main` (f9595db) en un worktree y verificado (helper `qrFxLinkPublico`, botón «Ver PDF» intacto).

**Gotchas:** el token OAuth de wrangler no tiene permiso de DNS (el dominio personalizado quizá haya que agregarlo desde el panel). La copia local de CajaMercadoLimpio está atrasada respecto de `origin/main`: publicar siempre desde el worktree o tras `git pull`. Playwright: lanzar con `channel: "chrome"` (no hay Chromium descargado).

**Estado:** nada publicado. Orden de publicación y verificaciones en `facturas-link/LEEME.md`.


## 25. Link corto, «Pagá por transferencia», recibos/NC con link y mail desde facturas@ — 16/12/2026 (PUBLICADO el mismo día, `9828576`)

**Pedido de Pablo (16/12):** (1) datos de pago en la página de la factura con botón copiar y QR; (2) recibos y
notas de crédito con el mismo link lindo; (3) mandar la factura por mail desde `facturas@mercadolimpio.ar`
con Resend; (4) links cortos por número de factura. «Al terminar publicamos todo junto».

**facturas-link (Worker `facturas-ml`):**
- Sección «Pagá por transferencia» debajo del PDF: alias, CBU (de a 4), CUIT, titular, banco, botones
  **Copiar** y «Copiar todos los datos» (con importe), QR del link `#pagar` (oculto ≤ 430 px). Datos en vars
  `PAGO_*` del `wrangler.toml`. Las NC de ARCA no la muestran. No es un QR interoperable (requiere aceptador).
- Link corto `/<pv>-<nro>-<clave>` (RPC nueva `factura_publica_corta`, `facturas-link/factura_publica_corta.sql`).
  La clave es el primer sufijo aleatorio del PDF: verificado por consulta liviana que las 1011 claves son
  únicas y `^[a-z0-9]{6,12}$`. `/f/<nombre>` sigue andando con `og:url` al corto.
- Páginas `/r/<pdf>` (recibo) y `/nc/<pdf>` (NC interna) sobre `qr_documento_publico`.
- `prueba.js` 83/83; capturas 320–1366 px, claro y oscuro; QR decodificado con OpenCV → URL exacta.

**Queruclor (migración 073 + queruclor-api + Caja v84):** tabla `qr_documentos`, `qr_documento_registrar`
(solo service_role) y `qr_documento_publico` (anon), bucket público `qr-documentos`; ruta
`/local/documento/<recibo|nc>/<ref>` GET/PUT en el Worker; parche `caja-documentos-link-parche.js`: compartir
/ WhatsApp / mail del recibo o la NC publican el PDF una vez y agregan «Verlo en línea: <link>», botón
«Copiar el link» en el panel, y el link de la factura pasa al corto. Pruebas: 073 12/12, 072 42/42,
navegador 17/17, estado de cuenta 23/23.

**Afip-Worker (este repo):**
- `mail-pago.js` (nuevo): `linkPublicoFactura` corto (`/f/` si el nombre no tiene la forma; otra URL tal cual) y
  `bloqueLinkYPagoMail(links, totalTxt, {sinPago})`: botón «Ver la factura en línea» por cada parte y cuadro
  «Pagá por transferencia» con los mismos datos de la página; para NC solo el botón «Ver la nota».
- `index.js`: los 4 mails al cliente (factura, regenerar-pdf, reenviar-email, NC al anular) salen de
  `"Mercado Limpio Distribuidora" <facturas@mercadolimpio.ar>` con `reply_to: ventas@mercadolimpio.ar`
  (Email Routing → Gmail, probado 14/12); los informes internos siguen igual. Los HTML de factura y
  reenvío llevan el bloque. El WhatsApp de `/facturar` usa el link corto. `APP_VERSION` →
  `2026-12-LINKS-CORTOS-MAIL`. Prueba del módulo 6/6; `index.js` parsea.
- FacturacionML: `linkPublicoFactura` corto en `app.js`, SW `v58`.

**Publicado 16/12 con OK de Pablo (todo junto, verificado paso a paso):** ver `Queruclor/docs/parches/2026-12-16-documentos-link/LEEME-PUBLICACION.md`.

## 23. Corridas de a una y un solo mail al contador con las dos cuentas — 16/12/2026

**Disparador:** Pablo corrió las dos cuentas juntas y a Sticco le llegaron dos mails (12:14 con 67 facturas y 12:16 con 79). Preguntó si podía salir uno solo.

**Revisión de la corrida del 16/12 (solo lectura):** 79 facturas, $14.675.136,94 (64 cuenta única + 15 cuenta corriente). Sin huecos, sin duplicados, todas con PDF. El primer mail llevaba un total parcial porque la otra corrida seguía emitiendo.

**Problema de fondo:** las dos corridas emitieron A LA VEZ sobre el PV 5 (números intercalados desde A-254). Cada una pide el último número y emite: si se cruzan, ARCA rechaza (10016) y el reintento pasaba a la fecha de hoy. El 16/12 fue inofensivo (11/12 → 16/12, mismo mes); a fin de mes manda facturas al mes siguiente. Simulado con 16 facturas de noviembre: 7 con fecha de diciembre y 1 error.

**Qué se hizo:**
- `lib/corridas-extracto.js`: cola (una corrida por vez) y reporte pendiente. Con las dos cuentas sale en el momento; con una sola espera 10 min desde que terminó (subir otro archivo renueva la espera). Se guarda en `registros-internos/reporte-pendiente.json`, se retoma al reiniciar y se borra cuando el mail salió; 3 intentos. Meses distintos → un mail por mes.
- `generarReporteExtracto({ corridas })`: un Excel con «Extracto Cta. única», «Extracto Cta. cte.», «No facturado …» de cada una e impuestos juntos. Con una cuenta, el Excel de siempre. El asunto dice qué cuenta/s.
- 10016 por NÚMERO (la Caja emitió en el medio): se reintenta con la misma fecha; recién si vuelve a fallar, con la de hoy.
- `facturas-otro-canal.js` regla 4a: nombre en el email de la factura + importe (±$2) = pago seguro («Ya facturada · Caja»). Caso Giménez 14/12 $1.546.213,00 = FA-A-141 $1.546.213,32.
- App sw v57: «En cola…» y aviso de cuándo sale el mail.

**Pruebas:** `probar-corridas.js` 31/31 (incluye dos corridas reales simultáneas contra una ARCA que valida número y fecha), otro-canal 28/28 y el resto igual (240 en total). App revisada en 7 tamaños.

## 24. Leyendas para consumidor final: transparencia fiscal y Línea 148 — 16/12/2026

**Duda de Pablo:** la leyenda «Régimen de Transparencia Fiscal» aparecía en facturas con artículos de Queruclor y no en las de Make. Revisados 30 PDF reales de diciembre: **depende de la letra, no del producto.** Todas las B la llevan (Make 8/8, Queruclor 6/6); ninguna A (0/16). Es correcto: RG 5614/2024 (Ley 27.743) la pide para consumidor final y exentos; en las A el IVA va discriminado por alícuota.

**Nuevo:** Ley 13.987 PBA, art. 2, con el número de la Res. 386/2026 del Ministerio de Producción (B.O. 22/10/2026): «Orientación al Consumidor Provincia de Buenos Aires · Línea 148» (reemplaza al 0800-222-9042). Obligatoria desde el 21/11/2026, «legible y destacada», en comprobantes a consumidor final. Va en todas las clase B (facturas y NC): extracto, Caja, directas y PDF regenerados (un solo generador). Está al pie del cuadro del QR para no agregar altura: siguen entrando 12 artículos en una hoja (debajo de los totales entraban 9).

**Pruebas:** `probar-pdf.js` + `verificar-pdf.py`: 29 PDF sin observaciones; control nuevo: las dos leyendas en toda B, una vez y en la última hoja, y en ninguna A/M.

**§23 y §24 PUBLICADAS el 16/12/2026:** servidor `main` = `0612d84` (`2026-12-UN-SOLO-MAIL`), app `main` = `42189fa` (sw v57). Verificado en producción: vista previa B con las dos leyendas y A sin ninguna; extracto real de noviembre (30 ya facturadas, 0 ofrecidas); facturación simulada; app real v57 sin errores. Falta ver el primer mail combinado real. Otra sesión tiene sin guardar el link corto (app v58 y `facturas-link/`): no se tocó.

## 25. Factura manual «confeccionada»: los renglones se arman solos con artículos reales — 17/12/2026

**Pedido de Pablo:** que la factura manual salga completa con solo poner el CUIT, con una mezcla de artículos de limpieza (Make, Queruclor, Todoesponja y lo que haya cargado), en vez de un solo renglón «Artículos Varios».

**Servidor (`2026-12-FACTURA-MANUAL-MEZCLA`):**
- `POST /items-sugeridos {monto, modo}` arma los renglones con los mismos catálogos que el extracto. No emite nada. Modos:
  - `mezcla` (por defecto): Make, Queruclor por caja y Romyl/Samantha/Todoesponja;
  - `make`: Make y los otros, sin Queruclor;
  - `queruclor`.
- `lib/items-extracto.js` suma la opción `mezcla`. Reparto de renglones: el 1º de Queruclor, el 2º de los otros y el resto al azar (30 % / 20 % / 50 %). El cierre exacto puede caer en Make o en Queruclor. Sin `mezcla` no cambia nada.

**App (sw v59):**
- «Artículos de la factura» con cuatro opciones: Mezcla de todo · Make y otros · Queruclor · Una línea (texto libre, como antes). La elección queda recordada.
- Con CUIT y monto se arman los renglones y se muestran, con «Otra combinación». La vista previa y la emisión usan exactamente esos renglones.
- Si el servidor no responde, sale en una línea con aviso y «Reintentar».
- Con un remito (PDF o foto) se respetan sus artículos. Si se cambia el monto, se arma de nuevo.

**Error de la versión publicada, corregido:** después de emitir una factura manual, la app conservaba su renglón; la siguiente (sin recargar) salía con el monto de la anterior. Reproducido: escrita por $2.000, emitida por $1.000. Revisión de sep–dic: 5 manuales y ninguna afectada. Ahora, al emitir, se olvidan los renglones y el botón vuelve a «Emitir factura» al cambiar los datos.

**Pruebas:**
- `scripts/probar-items-mezcla.js` 11/11: 1.800 montos en los 3 modos, siempre al centavo, con artículos del catálogo y precio dentro del ±12 %; validación de la ruta.
- Navegador 22/22 (app en prueba, emisión simulada): armado, otra combinación, cambio de monto, 4 modos, lo emitido = lo mostrado, la 2ª factura no repite la 1ª, remito, servidor caído, 9 tamaños sin desbordes.
- Regresión: 240/240.

**PUBLICADO el 17/12/2026:** servidor `main` = `c22f8f6` (`2026-12-FACTURA-MANUAL-MEZCLA`), app `main` = `7c07e50` (sw v59). Verificado en producción sin emitir: `/items-sugeridos` responde. En la app real, CUIT + $150.000 arma 4 renglones (Make, Romyl, Queruclor) que suman exacto, vista previa 4 ítems y $150.000, botón «Emitir factura», sin errores ni pedidos de emisión.

## 26. Email único del cliente: el extracto y la factura manual se lo mandan solos — 18/12/2026 (PUBLICADO el mismo día)

**Qué cambia:** el email del cliente vive en un solo lugar, la ficha `qr_clientes_fiscal` de Queruclor (migración 080). Lo cargan el Gestor de clientes, el alta de la App de Pedidos y la Caja, y lo usan el aviso de reparto, la Caja y este Worker.
- **Extracto:** después de guardar cada factura, si el CUIT tiene email en la ficha (`qr_emails_por_cuit`, hasta 3 distintos si el CUIT es de varios locales), se le manda al cliente con el PDF. Nunca frena el extracto: la factura ya tiene CAE. El resultado de la corrida trae `emailCliente` y `emailClienteEstado`.
- **Factura manual y de la Caja (`facturarCore`):** sin email escrito, se busca por CUIT antes de mandarla a la casilla propia. Con email escrito, se usa ese y, si el CUIT es de un solo cliente sin email, queda guardado en la ficha (`qr_email_completar_por_cuit`; nunca pisa uno existente ni guarda casillas propias).
- **Llaves en Render:** `EXTRACTO_MAIL_CLIENTES=0` apaga el envío desde el extracto. `EXTRACTO_COPIA_HASTA=AAAA-MM-DD` define hasta cuándo va copia oculta a la casilla propia (por defecto 2026-12-26; «0» la apaga).
- Código: `lib/email-cliente.js`. Prueba: `scripts/probar-email-cliente.js` 23/23, contra PGlite con todas las migraciones de Queruclor. Regresión de los otros 9 juegos: todo bien.

**Publicado:** `main` = `9fe0348` (`2026-12-EMAIL-UNICO-CLIENTE`) en api-mercadolimpio y afip-worker.
- **Problema de Render, no del código:** el primer deploy quedó 11 minutos esperando instancia y terminó «update_failed» por tiempo. Mientras tanto, ninguno de los dos servicios respondía (entre las 13:53 y las 14:22 hora argentina, unos 30 minutos).
- Se resolvió disparando el deploy de nuevo a mano. A las 14:22 respondían los dos con la versión nueva, y el padrón también.
- Con el mismo cambio se publicó en Queruclor: 080 en Supabase, Gestor `cool-hat-bdcf` (versión f3407db1) + pantalla (SW v13) y App de Pedidos v96.
- **Falta:** ver el primer mail real del extracto, que llega con copia oculta a la casilla propia.

## 27. Remito PDF: renglón de 2 cifras × unitario de 5 cifras se perdía — 22/12/2026 (PUBLICADO el mismo día)

**Caso:** remito 0001-77992139 de Supermercado Alem ($775.887,53). La app decía «No coincide subtotal de ítems vs subtotal del remito. Ítems=$641.212,18». La diferencia era exactamente el renglón «12 Make contenedor vidrio rect.1520ml 11.222,95 → 134.675,35».

**Causa:** pdf-parse entrega el renglón con cantidad, unitario e importe pegados: `1211.222,95134.675,35`. El buscador de importes (`MONEY_RX`) arranca en «211.222,95» y deja el «1» del 12 afuera; ningún reparto cantidad × unitario cerraba y `extractItemsSmartRegex` descartaba el renglón. Solo pasa con cantidad de 2+ cifras y unitario ≥ $10.000 (antes no se daba: eran pocos los artículos de más de $10.000).

**Arreglo (`index.js`, `extractItemsSmartRegex`):** si ningún reparto cierra, se vuelven a pegar las cifras sueltas que quedaron antes del primer importe (`1` + `211.222,95`) y se reparte de nuevo con `splitQtyUnitFromMoneyToken` → 12 × 11.222,95. Con el remito real: 15 renglones, suma $775.887,53 exacta. Pruebas `probar-facturar-remito.js` 46/46 y `probar-items-mezcla.js` 11/11. Versión `2026-12-REMITO-CIFRAS-PEGADAS`.

**Segundo hallazgo del mismo remito (22/12):** el CUIT venía vacío. pdf-parse entrega «30-57872298-6Consumidor final» (pegado a la palabra siguiente) y el patrón de `extractAllCuitts` exigía un corte de palabra (`\b`) después del último dígito, que entre dígito y letra no existe. Ahora se usa `(?<!\d)…(?!\d)`. Prueba 46/46. Versión `2026-12-REMITO-CIFRAS-PEGADAS-2`. Comprobado en producción con el remito real por `/leer-remito` (solo lectura): 15 renglones, $775.887,53, CUIT 30578722986.

## 28. Ornella: un cobro cargado como dos pagos no se reconocía — 31/12/2026 (PUBLICADO el mismo día)

**Caso:** extracto de diciembre. La transferencia de Ortega del 24/12 por $560.000 quedaba ofrecida para facturar, pero Orne la había facturado: la cargó como dos señas de $280.000 (dos reservas iguales, C 00003-00000055 y 56). Lo mismo con González 21/12: $300.000 en el banco, $200.000 + $100.000 en Tiempo Libre (C 49 y C 50). El cruce exige importe exacto por pago, así que ninguna coincidía. Cruce completo del archivo del banco (198 transferencias recibidas, dos cuentas) contra los pagos no-efectivo de Orne del 24/11 al 3/1 (42): 32 exactas (igual que el servidor) + estas 2 partidas; ninguna otra.

**Arreglo (`lib/conciliar-ornella.js`, paso 1b de `emparejar`):** pagos libres del mismo documento, dentro de la ventana de fechas, que sumen exacto una transferencia de ese documento (subconjuntos de 2 a 4) → «de Ornella» con todos los comprobantes (`pagos: n`). Prueba `probar-conciliar-ornella.js` 29/29 (6 casos nuevos: suma igual, suma distinta de un documento, documentos distintos, fuera de ventana, el exacto manda). Versión `2026-12-ORNELLA-PAGOS-PARTIDOS`. Pablo volvió a subir el extracto después del deploy.

Pendiente ajeno a esto: Orne tiene la reserva de Ortega cargada dos veces (mismas fechas 31/12–7/1, $700.000 cada una) y un pago de $392 de Sadovsky (seguramente $392.000 mal tipeado, además del pago correcto).

## 29. La cuenta corriente ahora viene como Excel de verdad — 31/12/2026 (PUBLICADO el mismo día)

**Caso:** al subir «movimientos (CTA CTE DIC26).xlsx» la app decía que no había CUIT para facturar. Hasta noviembre Santander exportaba la cuenta corriente como texto tabulado con extensión .xls (lector propio, §22). Desde diciembre la exporta como Excel real, con la misma planilla que la cuenta única pero con los importes en la columna «Cuenta Corriente» (la cuenta única los trae en «Importe»). `esCuentaCorriente` no la reconocía (no hay tabulaciones) y el lector genérico de Excel leía la columna 5: $0 en todo, cero transferencias.

**Arreglo:** nuevo `lib/extracto-xlsx.js`, usado por el camino Excel de `procesarExtractoArchivo`: decide la cuenta por la fila «Cuenta» (corriente → catálogo Queruclor, `corta` «CC 533-027576/1», igual que el lector tabulado), toma el importe de la primera columna con valor (5 o 6), lee como recibida toda transferencia con importe positivo («Transferencia recibida», «Transf recibida cvu dif titular» de Mercado Pago, «… - credin» con el CUIT como «cuit 23…», y «Transferencia ctas mobile banking» de clientes del mismo banco, caso Giménez 14/12), marca `propia` solo si el CUIT es el propio. `ImpBanco.leerImpuestosExtracto(rows, cuentaCorta)` ahora acepta la cuenta para que las huellas de la cuenta corriente sigan llevándola (no chocan con la cuenta única ni cambian las ya registradas). El lector tabulado queda por si el banco vuelve al formato viejo.

**Prueba:** `scripts/probar-extracto-xlsx.js` 11/11 (filas inventadas con las dos planillas); suites de extracto sin cambios (29, 45, 30, 28, 29). Con los archivos reales de diciembre: cuenta corriente 40 transferencias positivas = 40 leídas (39 de terceros, todas con CUIT, $7.396.279,82 + 1 propia de $1.750.000), 67 impuestos con cuenta; cuenta única igual que antes (198). Versión `2026-12-CTA-CTE-EXCEL`.
