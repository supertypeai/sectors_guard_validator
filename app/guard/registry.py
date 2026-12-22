from __future__ import annotations

from . import lineage
from .checks import CronHealth, Freshness, FreshVsSource
from .core import Setting, Target
from .github_actions import GitHubActions
from .rules import completeness, filings, financials, market, sgx, stock_page, text, text_quality, us
from .yahoo_splits import MissingSplit

OWNER = "data-pipeline"

TARGETS = {t.name: t for t in (
    Target("tier1_prices", 1, OWNER, (21, 23, 4), (
        Freshness("idx_daily_data"),
        Freshness("index_daily_data"),
    ), "Today's prices are in by 21:00 WIB on trading days"),
    Target("sgx_prices", 1, OWNER, (22,), (Freshness("sgx_daily_data", market="SGX", lag_days=2), *market.SGX_RULES,
                                           *sgx.PRICE_RULES),
           "SGX prices are fresh, positive, plausible and without gaps"),
    Target("sgx_stock_page", 2, OWNER, (11,), sgx.REPORT_RULES,
           "SGX stock-page close, market cap and beta match their sources"),
    Target("sgx_dividends", 2, OWNER, (11,), sgx.DIVIDEND_RULES, "SGX dividends are complete, current and plausible"),
    Target("sgx_loads", 3, OWNER, (11,), sgx.LOAD_RULES, "SGX feeds keep landing on their cadence"),
    Target("idx_trading", 1, OWNER, (22,), (*market.IDX_RULES, MissingSplit()),
           "No IDX price gaps or unadjusted jumps; every split Yahoo knows is recorded; untraded stocks are suspended"),
    Target("filings", 2, OWNER, (7,), filings.RULES, "Filing prices sit within the day's trading range"),
    Target("dividends", 2, OWNER, (6,), completeness.DIVIDEND_RULES, "Dividends land and yields are sane",
           weekdays=(1,)),
    Target("monthly_loads", 3, OWNER, (10,), completeness.LOAD_RULES,
           "Monthly loads arrive by the 10th and don't shrink"),
    Target("reporting_cadence", 3, OWNER, (6,), completeness.CADENCE_RULES, "Every company files its next quarter",
           weekdays=(0,)),
    Target("company_text", 2, OWNER, (6,), text.RULES, "Profile text uses the standard vocabulary", weekdays=(0,)),
    Target("text_quality", 3, OWNER, (6,), text_quality.RULES,
           "Labels carry no stray whitespace and keep one spelling across years", weekdays=(0,)),
    Target("derived_freshness", 2, OWNER, (5,), (
        FreshVsSource("idx_calc_metrics_daily", "latest_close_date", "idx_daily_data"),
        FreshVsSource("idx_company_report", "latest_close_date", "idx_daily_data"),
    ), "Derived tables are at least as fresh as their sources", upstream=("tier1_prices",)),
    Target("stock_page", 2, OWNER, (5,), stock_page.RULES, "Stock-page numbers are fresh, complete and consistent",
           upstream=("derived_freshness",)),
    Target("pipeline_health", 1, OWNER, (8,), (CronHealth(),),
           "Every active pg_cron job ran on schedule and did not fail"),
    Target(GitHubActions.name, 2, OWNER, tuple(range(24)), (GitHubActions(),),
           "Every GitHub Actions workflow in the org runs on schedule and its latest run passed"),
    Target("financials_annual", 3, OWNER, (6,), financials.ANNUAL_RULES,
           "Annual financials obey identities, signs and scale"),
    Target("financials_quarterly", 3, OWNER, (6,), financials.QUARTERLY_RULES,
           "Quarterly financials obey identities, signs and scale"),
    Target("financial_sources", 3, OWNER, (6,), financials.SOURCE_RULES,
           "Each raw source is consistent and the sources agree", weekdays=(0,)),
    Target("website_financials", 3, OWNER, (6,), financials.WEBSITE_RULES,
           "The stock page's historical_financials obey the FCF identity"),
    # US targets run on the WIB clock: the US trading day lands overnight, Tuesday to Saturday.
    # daily-prices lands 05:30 to 06:45 WIB, so prices are checked an hour after that
    Target("us_prices", 1, OWNER, (8,), us.PRICE_RULES,
           "US prices land for every company each trading day, without gaps, jumps or share-count flips",
           weekdays=(1, 2, 3, 4, 5)),
    Target("us_companies", 2, OWNER, (8,), us.COMPANY_RULES,
           "The US company list is complete and every company has financials", weekdays=(0,)),
    # The views refresh at 07:30 WIB, Tuesday to Saturday. The filings run
    # changes the financials from 09:00 WIB on Tuesday and Friday, and the
    # views follow at 13:00, so both are read before it starts
    Target(
        "us_metrics",
        2,
        OWNER,
        (8,),
        us.METRIC_RULES,
        "US metrics are refreshed, complete and match the financials they are worked out from",
        weekdays=(1, 2, 3, 4, 5),
    ),
    # After Dagu's macro run at 06:00 WIB, Tuesday to Saturday
    Target("us_macro", 2, OWNER, (7,), us.MACRO_RULES,
           "Every FRED series lands on its cadence, with sound change math and a whole yield curve",
           weekdays=(1, 2, 3, 4, 5)),
    # After Dagu's filings run at 09:00 WIB on Tuesday and Friday
    Target(
        "us_financials",
        3,
        OWNER,
        (7,),
        (
            *us.FINANCIAL_RULES,
            *us.FINANCIAL_HISTORY_RULES,
            *us.FINANCIAL_AGREEMENT_RULES,
        ),
        "US financials add up, fit each company's own history and keep getting new periods",
        weekdays=(2, 5),
    ),
    Target("us_segments", 3, OWNER, (7,), us.SEGMENT_RULES,
           "US segment breakdowns sit on financials periods and add up to their totals",
           weekdays=(2, 5)),
    Target("us_debt_maturities", 3, OWNER, (7,), us.DEBT_RULES,
           "US debt schedules fit the debt they spread out, and their notes add up",
           weekdays=(2, 5)),
    Target("us_buybacks", 3, OWNER, (7,), us.BUYBACK_RULES,
           "US buybacks agree with the cash paid and the prices traded, and approvals never age",
           weekdays=(2, 5)),
    # Dagu's ownership run starts 07:15 WIB, Tuesday to Saturday, and
    # rewrites each company with a new filing, so it gets well over an hour
    Target("us_ownership", 2, OWNER, (9,), us.OWNERSHIP_RULES,
           "Every 13D and 13G keeps its shape, and each holder has exactly one latest filing",
           weekdays=(1, 2, 3, 4, 5)),
    # After Dagu's House run at 06:30 WIB, Tuesday to Saturday
    Target("us_trades", 2, OWNER, (8,), us.TRADE_RULES,
           "House and executive trades keep their labels, point at our companies and keep coming",
           weekdays=(1, 2, 3, 4, 5)),
    # After Dagu's holdings run at 10:00 WIB on Wednesday
    Target("us_holdings", 3, OWNER, (11,), us.HOLDING_CHECKS,
           "Each 13F quarter lands whole and keeps staging's row rules", weekdays=(2,)),
)}

LEGACY_SETTINGS = {
    ("idx_daily_data", "price_move"): {"max_abs_pct": Setting(35.0, 5, 500)},
    ("sgx_company_report", "staleness"): {"lag_days": Setting(2, 0, 10)},
}


def _tables(check) -> tuple:
    """The tables a check's findings are about: declared ones, else its own table, else its first load's."""
    if declared := getattr(check, "tables", ()):
        return declared
    own =getattr(check, "table", None) or next((spec.table for spec in check.loads.values()), None)
    return (own,) if own else ()


CHECK_TABLES = {(t.name, c.name): _tables(c) for t in TARGETS.values() for c in t.checks}


def tables_for(target: str, check: str | None = None) -> tuple:
    if (target, check) in CHECK_TABLES:
        return CHECK_TABLES[(target, check)]
    if target not in TARGETS:
        return (target,)
    return tuple(dict.fromkeys(x for (t, _), tables in CHECK_TABLES.items() if t == target for x in tables))


def specs() -> dict:
    out = {(t.name, c.name): c.settings for t in TARGETS.values() for c in t.checks}
    out.update(LEGACY_SETTINGS)
    return out


def due(hour_wib: int, weekday: int | None = None) -> list:
    return [t for t in TARGETS.values() if hour_wib in t.hours_wib
            and (weekday is None or not t.weekdays or weekday in t.weekdays)]


def writers_for(target: str, check: str | None = None, key: dict | None = None) -> list[lineage.Writer]:
    if target == GitHubActions.name:
        parts = str((key or {}).get("id") or "").split("/")
        return [lineage.gh(parts[1], parts[2])] if len(parts) == 3 else []
    if table := (key or {}).get("table"):
        return lineage.writers((table,))
    return lineage.writers(tables_for(target, check) or (check or target,))


def source(target: str, check: str | None = None, key: dict | None = None) -> dict:
    found = writers_for(target, check, key)
    return {"writers": [w.to_json() for w in found], "fix_in": lineage.fix_in(found)}
