alter table public.guard_check_result drop constraint if exists guard_check_result_status_check;
alter table public.guard_check_result add constraint guard_check_result_status_check
  check (status in ('PASS','FAIL','WARN','INFO','ERROR','NO_DATA','SKIPPED'));
alter table public.guard_check_result add column if not exists suppressed integer not null default 0;

create table if not exists public.guard_note (
  id              bigint generated always as identity primary key,
  fingerprint     text not null references public.guard_finding(fingerprint) on delete cascade,
  label           text not null check (label in ('real_error','expected','needs_person')),
  explanation     text not null default '',
  evidence        text not null default '',
  prompt_version  text not null,
  model           text not null,
  input_hash      text not null,
  created_at      timestamptz not null default now(),
  reviewed_label  text check (reviewed_label in ('real_error','expected','needs_person')),
  reviewed_by     text,
  reviewed_at     timestamptz
);
create index if not exists guard_note_fp_idx on public.guard_note (fingerprint, id desc);
create index if not exists guard_note_created_idx on public.guard_note (created_at);
alter table public.guard_note enable row level security;
revoke all on public.guard_note from anon, authenticated;
drop policy if exists guard_ro_read on public.guard_note;
create policy guard_ro_read on public.guard_note for select to guard_ro using (true);
grant select on public.guard_note to guard_ro;

do $$
declare t text;
begin
  foreach t in array array[
    'public.idx_financials_annual', 'public.idx_financial_sheets_annual', 'public.idx_manual_input',
    'public.idx_suspension', 'public.idx_one_percent_ownership', 'public.idx_shareholders_composition',
    'public.sgx_stock_split'
  ] loop
    if to_regclass(t) is not null then
      execute format('grant select on %s to guard_ro', t);
    end if;
  end loop;
end $$;
