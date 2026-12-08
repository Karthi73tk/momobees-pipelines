"""
TradingView <-> canonical NSE symbol mapping.

NSE constituent CSVs (and Supabase universe.n750) store Indian REITs using their
bare NSE symbols (BIRET, EMBASSY, BAGMANE), while TradingView Screener and
tvDatafeed list NSE-traded REITs with a `.RR` suffix (BIRET.RR, EMBASSY.RR,
BAGMANE.RR). Keeping canonical NSE symbols in universe.n750 and translating at
the TradingView boundary preserves NSE/broker compatibility while letting all
sync and momentum jobs fetch REIT data cleanly.
"""
from __future__ import annotations

from typing import Iterable

REIT_SUFFIX = ".RR"

# Known NSE-traded REITs that TradingView suffixes with `.RR`.
REIT_TICKERS = frozenset({
    "BAGMANE",
    "BIRET",
    "EMBASSY",
    "KRT",
    "MINDSPACE",
    "NXST",
})


def strip_tv_reit_suffix(tv_name: str) -> str:
    """Strip TradingView's `.RR` REIT suffix when present."""
    if tv_name is None:
        return tv_name
    s = str(tv_name).strip()
    if s.upper().endswith(REIT_SUFFIX):
        return s[: -len(REIT_SUFFIX)]
    return s


def to_tv_symbol(symbol: str, exchange: str = "NSE") -> str:
    """Translate a canonical NSE symbol to its TradingView symbol."""
    if symbol is None:
        return symbol
    s = str(symbol).strip()
    if str(exchange).upper() == "NSE" and s.upper() in REIT_TICKERS:
        return f"{s}{REIT_SUFFIX}"
    return s


def expand_tv_candidates(tickers: Iterable[str], exchange: str = "NSE") -> list[str]:
    """Return unique query symbols including `.RR` variants for known REITs."""
    seen: set[str] = set()
    out: list[str] = []
    for t in tickers:
        if not t:
            continue
        for candidate in (t, to_tv_symbol(t, exchange)):
            if candidate not in seen:
                seen.add(candidate)
                out.append(candidate)
    return out
