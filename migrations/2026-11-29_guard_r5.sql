create table if not exists public.guard_exception (
  id          bigint generated always as identity primary key,
  target      text not null,
  check_name  text not null,
  match       jsonb not null default '{}'::jsonb check (jsonb_typeof(match) = 'object'),
  reason      text not null,
  actor       text not null,
  expires     date not null,
  created_at  timestamptz not null default now()
);
create index if not exists guard_exception_tc_idx on public.guard_exception (target, check_name);

insert into public.guard_exception (target, check_name, match, reason, actor, expires)
select 'financials_annual', 'negative_debt', '{"symbol": "CRAB.JK"}',
       'Negative total debt confirmed against the filing', 'data-pipeline', date '2027-11-30'
where not exists (select 1 from public.guard_exception);

create table if not exists public.guard_event (
  id            bigint generated always as identity primary key,
  at            timestamptz not null default now(),
  actor         text not null,
  action        text not null,
  target        text,
  check_name    text,
  fingerprints  text[] not null default '{}',
  summary       text not null default '',
  detail        jsonb not null default '{}'::jsonb
);
alter table public.guard_event drop constraint if exists guard_event_action_check;
alter table public.guard_event add constraint guard_event_action_check
  check (action in ('ack','snooze','resolve','reopen','undo','label','setting','run','exception_add',
                    'exception_delete','comment','report'));
create index if not exists guard_event_via_idx on public.guard_event ((detail->>'via'));
create index if not exists guard_event_at_idx on public.guard_event (at desc);
create index if not exists guard_event_fp_idx on public.guard_event using gin (fingerprints);

insert into public.guard_event (at, actor, action, target, check_name, summary, detail)
select a.at, a.actor, 'setting', a.target, a.check_name,
       a.name || ': ' || coalesce(a.old_value::text, 'default') || ' → ' || a.new_value::text,
       jsonb_build_object('name', a.name, 'old', a.old_value, 'new', a.new_value)
from public.guard_setting_audit a
where not exists (select 1 from public.guard_event where action = 'setting');

do $$
declare t text;
begin
  foreach t in array array['guard_exception','guard_event'] loop
    execute format('revoke all on public.%I from anon, authenticated', t);
    execute format('alter table public.%I enable row level security', t);
    execute format('drop policy if exists guard_ro_read on public.%I', t);
    execute format('create policy guard_ro_read on public.%I for select to guard_ro using (true)', t);
    execute format('grant select on public.%I to guard_ro', t);
  end loop;
end $$;
