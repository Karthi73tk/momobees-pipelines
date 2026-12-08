"""
Offline regression tests for TradingView <-> NSE REIT (.RR) symbol translation.
No network, no DB.

    python tests/test_tv_symbols.py
"""
import os
import sys
import types
import pathlib

import pandas as pd

HERE = pathlib.Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent / "scripts"))

# Stub external modules not needed for unit-testing symbol translation.
for mod in ("supabase", "dotenv", "tqdm", "tradingview_screener"):
    if mod not in sys.modules:
        m = types.ModuleType(mod)
        m.create_client = lambda *a, **k: None
        m.Client = object
        m.load_dotenv = lambda *a, **k: None
        m.tqdm = lambda x, **k: x
        m.Query = object
        m.Column = object
        m.col = object
        sys.modules[mod] = m

if "tvDatafeed" not in sys.modules:
    tv_mod = types.ModuleType("tvDatafeed")
    tv_mod.TvDatafeed = object
    tv_mod.Interval = types.SimpleNamespace(in_daily="1D", in_weekly="1W", in_monthly="1M")
    sys.modules["tvDatafeed"] = tv_mod

import tv_symbols as S
import data_sync_engine_n750_d as N750
import sync_universe as SU
import momentum_scanner as MS
import momentum_weekly_scanner as MW
import pivot_analysis_d as PA

failures = 0


def check(label, cond, detail=""):
    global failures
    failures += not cond
    print(f"{'✅' if cond else '❌'} {label}{'' if cond else ' — ' + str(detail)}")


print("Running tv_symbols REIT translation tests...\n")

# 1. Core helpers
check("to_tv_symbol translates NSE REIT BIRET -> BIRET.RR",
      S.to_tv_symbol("BIRET", "NSE") == "BIRET.RR")
check("to_tv_symbol translates EMBASSY & BAGMANE",
      (S.to_tv_symbol("EMBASSY"), S.to_tv_symbol("BAGMANE")) == ("EMBASSY.RR", "BAGMANE.RR"))
check("to_tv_symbol leaves non-REIT NSE tickers untouched",
      (S.to_tv_symbol("RELIANCE"), S.to_tv_symbol("M_M")) == ("RELIANCE", "M_M"))
check("to_tv_symbol ignores non-NSE exchange",
      S.to_tv_symbol("BIRET", "BSE") == "BIRET")

check("strip_tv_reit_suffix strips .RR only",
      (S.strip_tv_reit_suffix("BIRET.RR"), S.strip_tv_reit_suffix("M&M"), S.strip_tv_reit_suffix("RELIANCE"))
      == ("BIRET", "M&M", "RELIANCE"))

expanded = S.expand_tv_candidates(["RELIANCE", "BIRET", "EMBASSY", "BAGMANE"])
check("expand_tv_candidates keeps canonical + adds .RR for REITs only",
      expanded == ["RELIANCE", "BIRET", "BIRET.RR", "EMBASSY", "EMBASSY.RR", "BAGMANE", "BAGMANE.RR"],
      expanded)

# 2. sync_universe sector fallback preserves canonical REIT symbols and strips .RR
check("sync_universe maps BIRET.RR -> BIRET cleanly",
      SU.clean_symbol(S.strip_tv_reit_suffix("BIRET.RR")) == "BIRET")
check("sync_universe preserves M&M -> M_M and BAJAJ-AUTO -> BAJAJ_AUTO",
      (SU.clean_symbol(S.strip_tv_reit_suffix("M&M")),
       SU.clean_symbol(S.strip_tv_reit_suffix("BAJAJ-AUTO"))) == ("M_M", "BAJAJ_AUTO"))

# 3. data_sync_engine_n750_d Phase 2 sends BIRET.RR to tv.get_hist
seen_symbols = []

class FakeTV:
    def get_hist(self, symbol, exchange, interval, n_bars):
        seen_symbols.append((symbol, exchange))
        idx = pd.date_range("2026-12-01", periods=5, freq="B")
        return pd.DataFrame({"open": 100.0, "high": 105.0, "low": 99.0, "close": 102.0, "volume": 1000}, index=idx)

N750._thread_local.tv = FakeTV()
N750._sleep = lambda *a, **k: None
df_biret, err_biret = N750.fetch_ohlcv_with_retry("BIRET", "NSE")
check("n750_d Phase 2 queries NSE:BIRET.RR on TV",
      err_biret is None and df_biret is not None and seen_symbols[-1] == ("BIRET.RR", "NSE"),
      (seen_symbols, err_biret))

# 4. momentum_scanner & momentum_weekly_scanner query EMBASSY.RR / BIRET.RR
MS._thread_local.tv = FakeTV()
MS._courtesy_sleep = lambda: None
df_ms = MS.fetch_history("BIRET", "NSE", n_bars=5)
check("momentum_scanner queries NSE:BIRET.RR on TV",
      not df_ms.empty and seen_symbols[-1] == ("BIRET.RR", "NSE"),
      seen_symbols)

MW._thread_local.tv = FakeTV()
MW._courtesy_sleep = lambda: None
df_emb = MW.fetch_history("EMBASSY", "NSE", n_bars=5)
check("momentum_weekly_scanner queries NSE:EMBASSY.RR on TV",
      not df_emb.empty and seen_symbols[-1] == ("EMBASSY.RR", "NSE"),
      seen_symbols)

# 5. pivot_analysis_d queries BAGMANE.RR
PA._thread_local.tv = FakeTV()
PA.SLEEP_BETWEEN = 0
df_bag = PA.fetch_bars_with_retry("BAGMANE", PA.Interval.in_daily, 5)
check("pivot_analysis_d queries NSE:BAGMANE.RR on TV",
      df_bag is not None and seen_symbols[-1] == ("BAGMANE.RR", "NSE"),
      seen_symbols)

print(f"\n{'All tests passed.' if failures == 0 else f'{failures} test(s) failed.'}")
sys.exit(1 if failures else 0)
