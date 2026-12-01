create index if not exists guard_finding_key_idx on public.guard_finding using gin (key jsonb_path_ops);
create index if not exists guard_finding_check_state_idx on public.guard_finding (check_name, state);
create index if not exists guard_delivery_event_created_idx on public.guard_delivery (event, created_at desc);
