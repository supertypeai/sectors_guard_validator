create table if not exists public.guard_run (
  id            bigserial primary key,
  target        text        not null,
  started_at    timestamptz not null default now(),
  finished_at   timestamptz,
  status        text        not null check (status in ('PASS','FAIL','WARN','ERROR')),
  rows_scanned  integer     not null default 0,
  findings      integer     not null default 0,
  error         text,
  git_sha       text
);
create index if not exists guard_run_target_started_idx on public.guard_run (target, started_at desc);
create index if not exists guard_run_finished_idx on public.guard_run (finished_at desc) where finished_at is not null;

create table if not exists public.guard_finding (
  fingerprint  text primary key,
  target       text        not null,
  check_name   text        not null,
  key          jsonb       not null default '{}'::jsonb,
  period       text,
  severity     text        not null check (severity in ('FAIL','WARN','INFO')),
  message      text        not null,
  first_seen   timestamptz not null default now(),
  last_seen    timestamptz not null default now(),
  last_run_id  bigint references public.guard_run(id) on delete set null,
  state        text        not null default 'open' check (state in ('open','acknowledged','resolved')),
  muted_until  timestamptz
);
create index if not exists guard_finding_target_idx on public.guard_finding (target, severity, state);

create table if not exists public.guard_finding_seen (
  run_id      bigint references public.guard_run(id) on delete cascade,
  fingerprint text   references public.guard_finding(fingerprint) on delete cascade,
  primary key (run_id, fingerprint)
);

revoke all on public.guard_run, public.guard_finding, public.guard_finding_seen from anon, authenticated;
alter table public.guard_run          enable row level security;
alter table public.guard_finding      enable row level security;
alter table public.guard_finding_seen enable row level security;

-- The DB owner sets the password out of band: alter role guard_ro password '<generated>';
do $$ begin
  if not exists (select 1 from pg_roles where rolname = 'guard_ro') then
    create role guard_ro login;
  end if;
end $$;
alter role guard_ro set statement_timeout = '60s';
alter role guard_ro set default_transaction_read_only = on;
grant usage on schema public to guard_ro;

drop policy if exists guard_ro_read on public.guard_run;
create policy guard_ro_read on public.guard_run for select to guard_ro using (true);
drop policy if exists guard_ro_read on public.guard_finding;
create policy guard_ro_read on public.guard_finding for select to guard_ro using (true);
drop policy if exists guard_ro_read on public.guard_finding_seen;
create policy guard_ro_read on public.guard_finding_seen for select to guard_ro using (true);

do $$
declare t text;
begin
  foreach t in array array[
    'public.idx_daily_data', 'public.index_daily_data', 'public.idx_broker_summary_daily',
    'public.idx_combine_financials_annual', 'public.idx_combine_financials_quarterly',
    'public.idx_calc_metrics_daily', 'public.idx_calc_metrics_quarterly', 'public.idx_company_report',
    'public.peers_data', 'public.idx_dividend', 'public.idx_company_profile',
    'public.idx_filings', 'public.idx_institution_transactions', 'public.idx_sector_report',
    'public.sgx_daily_data', 'public.sgx_company_report', 'public.sgx_companies',
    'public.guard_run', 'public.guard_finding', 'public.guard_finding_seen'
  ] loop
    if to_regclass(t) is not null then
      execute format('grant select on %s to guard_ro', t);
    else
      raise notice 'guard_ro: skipped missing relation %', t;
    end if;
  end loop;
end $$;

grant usage on schema cron to guard_ro;
grant select (jobid, jobname, schedule, active) on cron.job to guard_ro;
grant select (jobid, runid, status, return_message, start_time, end_time) on cron.job_run_details to guard_ro;
