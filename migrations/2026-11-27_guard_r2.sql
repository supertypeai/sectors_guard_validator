alter table public.guard_run add column if not exists settings jsonb not null default '{}'::jsonb;

alter table public.guard_finding drop constraint if exists guard_finding_state_check;
alter table public.guard_finding add constraint guard_finding_state_check
  check (state in ('open','acknowledged','resolved','regressed'));
alter table public.guard_finding
  add column if not exists clean_runs    smallint not null default 0,
  add column if not exists resolved_at   timestamptz,
  add column if not exists ack_by        text,
  add column if not exists ack_at        timestamptz,
  add column if not exists ack_note      text,
  add column if not exists snooze_reason text;
create index if not exists guard_finding_target_run_idx on public.guard_finding (target, last_run_id);
create index if not exists guard_finding_state_seen_idx on public.guard_finding (state, last_seen desc);

create table if not exists public.guard_check_result (
  run_id       bigint references public.guard_run(id) on delete cascade,
  check_name   text    not null,
  status       text    not null check (status in ('PASS','FAIL','WARN','ERROR','SKIPPED')),
  rows_scanned integer not null default 0,
  duration_ms  integer not null default 0,
  error        text,
  primary key (run_id, check_name)
);

create table if not exists public.guard_setting (
  target     text not null,
  check_name text not null,
  name       text not null,
  value      jsonb not null,
  updated_by text not null,
  updated_at timestamptz not null default now(),
  primary key (target, check_name, name)
);

create table if not exists public.guard_setting_audit (
  id         bigserial primary key,
  target     text not null,
  check_name text not null,
  name       text not null,
  old_value  jsonb,
  new_value  jsonb not null,
  actor      text not null,
  at         timestamptz not null default now()
);
create index if not exists guard_setting_audit_at_idx on public.guard_setting_audit (at desc);

create table if not exists public.guard_alert (
  id           bigserial primary key,
  sent_at      timestamptz not null default now(),
  target       text not null,
  fingerprints text[] not null,
  delivered    boolean not null
);
create index if not exists guard_alert_sent_idx on public.guard_alert (sent_at desc);

do $$
declare t text;
begin
  foreach t in array array['guard_check_result','guard_setting','guard_setting_audit','guard_alert'] loop
    execute format('revoke all on public.%I from anon, authenticated', t);
    execute format('alter table public.%I enable row level security', t);
    execute format('drop policy if exists guard_ro_read on public.%I', t);
    execute format('create policy guard_ro_read on public.%I for select to guard_ro using (true)', t);
    execute format('grant select on public.%I to guard_ro', t);
  end loop;
end $$;

create or replace function public.guard_cron_status()
returns table (jobid bigint, jobname text, schedule text, active boolean,
               last_start timestamptz, last_status text, last_message text, tz text)
language sql stable security definer set search_path = cron, pg_catalog, pg_temp as $$
  with last as (
    select distinct on (d.jobid) d.jobid, d.start_time, d.status, left(d.return_message, 500) as msg
    from cron.job_run_details d
    where d.start_time > now() - interval '30 days'
    order by d.jobid, d.start_time desc
  )
  select j.jobid, j.jobname::text, j.schedule::text, j.active, l.start_time, l.status::text, l.msg,
         coalesce(current_setting('cron.timezone', true), 'GMT')
  from cron.job j left join last l using (jobid)
$$;
revoke all on function public.guard_cron_status() from public, anon, authenticated;
grant execute on function public.guard_cron_status() to service_role;
