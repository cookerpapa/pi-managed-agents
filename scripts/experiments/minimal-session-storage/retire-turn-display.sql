-- The installer drains writers first. Retain each known v9 display high on the
-- existing effective seal; an administrative edit must not invent a source.
do $$ begin
  if exists(select from turns t where (t.output_display_seq>0 or t.output_display_native_seq>0)
    and not exists(select from messages b where b.run_id=t.id and b.tenant_id=t.tenant_id
      and b.sealed_writer_id is not null and b.source_offset=t.output_seal_offset)) then
    raise exception 'Cannot retire a Turn display position without its effective writer seal';
  end if;
end $$;
update messages b set display_through=t.output_display_seq,
  content=jsonb_set(b.content::jsonb,'{displayNativeThrough}',to_jsonb(coalesce(t.output_display_native_seq,0)))::text from turns t
 where b.tenant_id=t.tenant_id and b.run_id=t.id and b.sealed_writer_id is not null
   and b.source_offset=t.output_seal_offset and (t.output_display_seq>0 or t.output_display_native_seq>0);
alter table turns drop column output_display_seq, drop column output_display_native_seq;
