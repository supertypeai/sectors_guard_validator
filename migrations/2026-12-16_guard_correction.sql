create table if not exists public.guard_correction (
  id             bigint generated always as identity primary key,
  created_at     timestamptz not null default now(),
  created_by     text not null,
  event_id       bigint references public.guard_event(id) on delete set null,
  fingerprints   text[] not null default '{}',
  market         text not null check (market in ('IDX','US','SGX')),
  item           text not null,
  particulars    text not null,
  pre_value      text not null,
  post_value     text not null,
  source         text check (source is null or source ~* '^https?://'),
  treatment_date date not null,
  public         boolean not null default true
);
create index if not exists guard_correction_fp_idx on public.guard_correction using gin (fingerprints);
create index if not exists guard_correction_event_idx on public.guard_correction (event_id);
create index if not exists guard_correction_public_idx on public.guard_correction (market, treatment_date) where public;
revoke all on public.guard_correction from anon, authenticated;
alter table public.guard_correction enable row level security;
