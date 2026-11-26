from __future__ import annotations

import numpy as np
import pandas as pd

FCF_COLS = ["symbol", "date", "free_cash_flow", "net_operating_cash_flow", "capital_expenditure"]


def fcf_identity_violations(df: pd.DataFrame, banks: set[str]) -> list[dict]:
    """FCF must equal CFO - |capex| within max(5%, Rp0.5B); banks are excluded."""
    x = df[FCF_COLS].dropna(subset=FCF_COLS[1:])
    x = x[~x["symbol"].isin(banks)]
    expected = x["net_operating_cash_flow"] - x["capital_expenditure"].abs()
    tol = np.maximum(expected.abs() * 0.05, 5e8)
    bad = x[(x["free_cash_flow"] - expected).abs() > tol]
    return [
        {
            "type": "identity_violation",
            "metric": "free_cash_flow=CFO-|capex|",
            "message": "Free cash flow does not equal CFO minus |capex|",
            "symbol": r.symbol,
            "date": pd.Timestamp(r.date).strftime("%Y-%m-%d"),
            "severity": "info",
        }
        for r in bad.itertuples(index=False)
    ]
