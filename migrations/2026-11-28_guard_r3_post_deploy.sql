-- Run once, after deploying the release that moves these legacy checks to rules.
update public.guard_finding
set state = 'resolved', resolved_at = now(), clean_runs = 0, ack_note = 'ported to rules (R3)'
where state in ('open', 'acknowledged', 'regressed')
  and (target in ('idx_combine_financials_annual', 'idx_combine_financials_quarterly', 'idx_dividend')
       or (target = 'idx_filings' and check_name = 'filing_price_discrepancy'));
