create table if not exists public.guard_correction (
  id             bigint generated always as identity primary key,
  created_at     timestamptz not null default now(),
  created_by     text not null,
  event_id       bigint references public.guard_event(id) on delete set null,
  fingerprints   text[] not null default '{}',
  target         text not null,
  check_name     text not null,
  market         text not null check (market in ('IDX','US','SGX')),
  item           text not null,
  particulars    text not null,
  pre_value      text not null,
  post_value     text not null,
  source         text check (source is null or source ~* '^https?://'),
  treatment_date date not null,
  public         boolean not null default true,
  withdrawn_at   timestamptz,
  exported_at    timestamptz,
  exported_ref   text
);
create index if not exists guard_correction_fp_idx on public.guard_correction using gin (fingerprints);
create index if not exists guard_correction_event_idx on public.guard_correction (event_id);
create index if not exists guard_correction_export_idx on public.guard_correction (market, treatment_date)
  where public and withdrawn_at is null;
revoke all on public.guard_correction from anon, authenticated;
alter table public.guard_correction enable row level security;

alter table public.guard_event drop constraint if exists guard_event_action_check;
alter table public.guard_event add constraint guard_event_action_check check (action in
  ('ack','snooze','resolve','reopen','undo','label','review','setting','run','exception_add','exception_delete',
   'comment','report','integration','correction'));
