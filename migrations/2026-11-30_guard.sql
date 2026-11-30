create table if not exists public.guard_run (
  id            bigint generated always as identity primary key,
  target        text        not null,
  started_at    timestamptz not null default now(),
  finished_at   timestamptz,
  status        text        not null check (status in ('PASS','FAIL','WARN','ERROR')),
  rows_scanned  integer     not null default 0,
  findings      integer     not null default 0,
  error         text,
  settings      jsonb       not null default '{}'::jsonb,
  checks        jsonb       not null default '[]'::jsonb check (jsonb_typeof(checks) = 'array')
);
create index if not exists guard_run_target_started_idx on public.guard_run (target, started_at desc);
create index if not exists guard_run_started_idx on public.guard_run (started_at);

create table if not exists public.guard_finding (
  fingerprint    text primary key,
  target         text        not null,
  check_name     text        not null,
  key            jsonb       not null default '{}'::jsonb,
  period         text,
  severity       text        not null check (severity in ('FAIL','WARN','INFO')),
  message        text        not null,
  first_seen     timestamptz not null default now(),
  last_seen      timestamptz not null default now(),
  seen_count     integer     not null default 1,
  last_run_id    bigint references public.guard_run(id) on delete set null,
  state          text        not null default 'open' check (state in ('open','acknowledged','resolved','regressed')),
  clean_runs     smallint    not null default 0,
  resolved_at    timestamptz,
  muted_until    timestamptz,
  snooze_reason  text,
  ack_by         text,
  ack_at         timestamptz,
  ack_note       text,
  review         jsonb check (review is null or jsonb_typeof(review) = 'object')
);
create index if not exists guard_finding_target_idx on public.guard_finding (target, severity, state);
create index if not exists guard_finding_target_run_idx on public.guard_finding (target, last_run_id);
create index if not exists guard_finding_run_idx on public.guard_finding (last_run_id);
create index if not exists guard_finding_state_seen_idx on public.guard_finding (state, last_seen desc);
create index if not exists guard_finding_resolved_idx on public.guard_finding (resolved_at) where state = 'resolved';

create or replace function public.guard_finding_seen() returns trigger
language plpgsql set search_path = pg_catalog, pg_temp as $$
begin
  new.seen_count := old.seen_count
    + case when new.last_run_id is not null and new.last_run_id is distinct from old.last_run_id then 1 else 0 end;
  return new;
end $$;
drop trigger if exists guard_finding_seen on public.guard_finding;
create trigger guard_finding_seen before update on public.guard_finding
  for each row execute function public.guard_finding_seen();

create table if not exists public.guard_event (
  id            bigint generated always as identity primary key,
  at            timestamptz not null default now(),
  actor         text not null,
  action        text not null check (action in ('ack','snooze','resolve','reopen','undo','label','review','setting',
                                                'run','exception_add','exception_delete','comment','report',
                                                'integration')),
  target        text,
  check_name    text,
  fingerprints  text[] not null default '{}',
  summary       text not null default '',
  detail        jsonb not null default '{}'::jsonb
);
create index if not exists guard_event_at_idx on public.guard_event (at desc);
create index if not exists guard_event_fp_idx on public.guard_event using gin (fingerprints);
create index if not exists guard_event_via_idx on public.guard_event ((detail->>'via'));

create table if not exists public.guard_setting (
  kind        text not null check (kind in ('check','destination','exception')),
  target      text not null default '',
  check_name  text not null default '',
  name        text not null,
  value       jsonb not null,
  updated_by  text not null,
  updated_at  timestamptz not null default now(),
  primary key (kind, target, check_name, name)
);

insert into public.guard_setting (kind, target, check_name, name, value, updated_by)
values ('exception', 'financials_annual', 'negative_debt', '4fe97db0f354',
        '{"match": {"symbol": "CRAB.JK"}, "reason": "Negative total debt confirmed against the filing",
          "expires": "2027-11-30", "created_at": "2026-11-30T00:00:00+00:00"}', 'data-pipeline')
on conflict do nothing;

create table if not exists public.guard_delivery (
  id               bigint generated always as identity primary key,
  created_at       timestamptz not null default now(),
  destination      text not null,
  event            text not null,
  dedupe_key       text not null,
  severity         text,
  title            text not null,
  message          jsonb not null,
  fingerprints     text[] not null default '{}',
  status           text not null default 'pending'
                   check (status in ('pending', 'sending', 'sent', 'failed', 'held')),
  attempts         int not null default 0,
  next_attempt_at  timestamptz not null default now(),
  sent_at          timestamptz,
  error            text,
  ref              text,
  test             boolean not null default false,
  actor            text
);
create unique index if not exists guard_delivery_dedupe_idx on public.guard_delivery (destination, event, dedupe_key);
create index if not exists guard_delivery_due_idx on public.guard_delivery (status, next_attempt_at);
create index if not exists guard_delivery_created_idx on public.guard_delivery (created_at desc);
create index if not exists guard_delivery_fp_idx on public.guard_delivery using gin (fingerprints);

do $$
declare t text;
begin
  foreach t in array array['guard_run','guard_finding','guard_event','guard_setting','guard_delivery'] loop
    execute format('revoke all on public.%I from anon, authenticated', t);
    execute format('alter table public.%I enable row level security', t);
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

create or replace function public.guard_prune(batch int default 1000, rounds int default 10)
returns jsonb
language plpgsql security definer set search_path = public, pg_catalog, pg_temp as $$
declare
  runs int := 0;
  deliveries int := 0;
  findings int := 0;
  n int;
begin
  for i in 1..rounds loop
    delete from guard_run where id in (
      select r.id from guard_run r
      where r.started_at < now() - interval '90 days'
        and (r.finished_at is null or exists (
          select 1 from guard_run l
          where l.target = r.target and l.started_at > r.started_at and l.finished_at is not null))
      order by r.id limit batch);
    get diagnostics n = row_count;
    runs := runs + n;
    exit when n < batch;
  end loop;

  for i in 1..rounds loop
    delete from guard_delivery where id in (
      select id from guard_delivery
      where created_at < now() - interval '30 days' and status in ('sent', 'failed')
      order by id limit batch);
    get diagnostics n = row_count;
    deliveries := deliveries + n;
    exit when n < batch;
  end loop;

  for i in 1..rounds loop
    delete from guard_finding where fingerprint in (
      select f.fingerprint from guard_finding f
      where f.state = 'resolved' and f.resolved_at < now() - interval '90 days'
        and f.check_name <> 'reported'
        and f.review->>'reviewed_label' is null
        and not exists (select 1 from guard_event e
                        where e.fingerprints @> array[f.fingerprint] and e.action <> 'review')
      limit batch);
    get diagnostics n = row_count;
    findings := findings + n;
    exit when n < batch;
  end loop;

  return jsonb_build_object('runs', runs, 'deliveries', deliveries, 'findings', findings);
end $$;
revoke all on function public.guard_prune(int, int) from public, anon, authenticated;
grant execute on function public.guard_prune(int, int) to service_role;
