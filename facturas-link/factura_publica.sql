-- facturas.mercadolimpio.ar — 14/12/2026
-- Lectura pública MÍNIMA de una factura, solo si se conoce el nombre exacto del PDF
-- (que lleva un sufijo aleatorio: no se puede adivinar). La tabla `facturas` sigue
-- cerrada: anon tiene el GRANT viejo pero RLS sin políticas, y esta función es lo
-- único que puede devolver algo, y devuelve solo lo que ya dice el PDF.
create or replace function public.factura_publica(p_pdf text)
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
  where p_pdf ~ '^[A-Za-z0-9_-]{12,120}$'
    and f.pdf_url like 'https://gjeyvbidomxzofcdycya.supabase.co/storage/v1/object/public/facturas-pdf/pdf/%'
    and split_part(f.pdf_url, '/pdf/', 2) = p_pdf || '.pdf'
  order by f.id desc
  limit 1;
$$;
revoke all on function public.factura_publica(text) from public;
grant execute on function public.factura_publica(text) to anon, authenticated, service_role;
