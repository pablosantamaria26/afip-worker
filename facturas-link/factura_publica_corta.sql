-- facturas.mercadolimpio.ar — 16/12/2026 · link corto por número de factura
-- El link corto es facturas.mercadolimpio.ar/<pv>-<nro>-<clave>, p. ej. /5-143-mwuncsj2: punto de venta y número sin ceros,
-- y la «clave» es el primer sufijo aleatorio del nombre del PDF (FAA_00005-00000143_mwuncsj2_657c5ce2). Sin la clave el
-- número no alcanza: no se puede recorrer la numeración. Devuelve lo mismo que factura_publica().
create or replace function public.factura_publica_corta(p_pv integer, p_nro integer, p_clave text)
returns jsonb
language sql
stable
security definer
set search_path = public
as $$
  select jsonb_build_object(
    'comprobante',    f.comprobante,
    'cbte_tipo',      f.cbte_tipo,
    'nombre_cliente', f.nombre_cliente,
    'total',          f.total,
    'fecha',          f.fecha,
    'cae',            f.cae,
    'pdf_url',        f.pdf_url
  )
  from public.facturas f
  where p_clave ~ '^[A-Za-z0-9]{6,12}$'
    and f.punto_venta = p_pv and f.nro_factura = p_nro
    and f.pdf_url like 'https://gjeyvbidomxzofcdycya.supabase.co/storage/v1/object/public/facturas-pdf/pdf/%'
    and split_part(split_part(f.pdf_url, '/pdf/', 2), '_', 3) = p_clave
  order by f.id desc
  limit 1;
$$;
revoke all on function public.factura_publica_corta(integer, integer, text) from public;
grant execute on function public.factura_publica_corta(integer, integer, text) to anon, authenticated, service_role;
