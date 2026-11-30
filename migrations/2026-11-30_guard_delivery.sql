create table if not exists public.guard_destination (
  name          text primary key check (name in ('email', 'viably', 'webhook')),
  enabled       boolean not null default true,
  events        text[] not null default '{alert,digest,system}',
  min_severity  text not null default 'FAIL' check (min_severity in ('FAIL', 'WARN')),
  mode          text not null default 'immediate' check (mode in ('immediate', 'digest')),
  digest_hour   smallint not null default 9 check (digest_hour between 0 and 23),
  target        jsonb not null default '{}'::jsonb check (jsonb_typeof(target) = 'object'),
  updated_by    text,
  updated_at    timestamptz not null default now()
);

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

alter table public.guard_event drop constraint if exists guard_event_action_check;
alter table public.guard_event add constraint guard_event_action_check
  check (action in ('ack','snooze','resolve','reopen','undo','label','setting','run','exception_add',
                    'exception_delete','comment','report','integration'));

do $$
declare t text;
begin
  foreach t in array array['guard_destination','guard_delivery'] loop
    execute format('revoke all on public.%I from anon, authenticated', t);
    execute format('alter table public.%I enable row level security', t);
    execute format('drop policy if exists guard_ro_read on public.%I', t);
    execute format('create policy guard_ro_read on public.%I for select to guard_ro using (true)', t);
    execute format('grant select on public.%I to guard_ro', t);
  end loop;
end $$;
