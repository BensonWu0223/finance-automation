#!/usr/bin/env python3
"""10-Year Historical Backtest & Regime Calibration (2016-12 to 2026-12).

Evaluates the real-world historical performance of:
1. Drawdown frequency & opportunity cost for -15%/-20%/-25%/-30%/-32%/-35%/-40% targets
2. Forward returns conditioned on VIX regime (GREEN/YELLOW/RED), VIX/VIX3M backwardation,
   and FRED HY OAS credit stress
3. Head-to-head strategy backtests (strictly t+1 execution, zero look-ahead bias,
   0.15% one-way transaction cost, 0% cash yield conservative baseline):
   - Buy & Hold (100%)
   - Strategy A: Current Spec Deep-Dip Wait (-32% / -35% / -40% tranches, VIX < 28 gate)
   - Strategy B: Calibrated Dip-Buy (-15% / -22% / -30% tranches, VIX/VIX3M < 1.0 filter,
                 defensive reset only when Close < MA200 AND VIX >= 28)
   - Strategy C: 200-Day Trend Filter (MA200 with 3-day confirmation + VIX < 28 gate)
   - Strategy D: Volatility-Targeted Trend (MA200 + 20D Realized Vol targeting 18%)
   - Strategy E: Hybrid Core-Satellite (60% Vol-Targeted Trend + 40% Calibrated Dip Reserve)
"""

from __future__ import annotations

import csv
import io
import json
import math
from datetime import date, timedelta
from pathlib import Path
from typing import Any

import numpy as np
import pandas as pd
import requests
import yfinance as yf

PROJECT_ROOT = Path(__file__).resolve().parent.parent
OUTPUT_JSON = PROJECT_ROOT / "output" / "backtest_10y_results.json"

START_DATE = "2016-01-01"  # Extra 1-year warm-up for MA200 & 52W rolling high before 2016-12-10
EVAL_START = "2016-12-10"
TX_COST_ONE_WAY = 0.0015  # 0.15% per trade (conservative brokerage + slippage)

ASSETS = {
    "^TWII": "台灣加權指數 (TAIEX)",
    "2330.TW": "台積電 (2330.TW)",
    "0050.TW": "元大台灣50 (0050.TW)",
    "^GSPC": "美國 S&P 500",
    "^SOX": "費城半導體 (SOX)",
    "TSM": "台積電 ADR (TSM)",
}

DRAWDOWN_LEVELS = [-0.15, -0.20, -0.25, -0.30, -0.32, -0.35, -0.40]


def fetch_close_series(symbol: str, start: str = START_DATE) -> pd.Series:
    hist = yf.Ticker(symbol).history(start=start, interval="1d", auto_adjust=True)
    if hist is None or hist.empty or "Close" not in hist.columns:
        raise RuntimeError(f"Failed to download {symbol}")
    s = hist["Close"].dropna().astype(float)
    s.index = pd.to_datetime([ts.strftime("%Y-%m-%d") for ts in s.index])
    s = s[~s.index.duplicated(keep="last")].sort_index()
    return s


def fetch_fred_series(series_id: str, start: str = START_DATE) -> pd.Series:
    resp = requests.get(
        "https://fred.stlouisfed.org/graph/fredgraph.csv",
        params={"id": series_id, "cosd": start},
        timeout=20,
    )
    resp.raise_for_status()
    dates: list[pd.Timestamp] = []
    vals: list[float] = []
    reader = csv.reader(io.StringIO(resp.text))
    next(reader, None)
    for row in reader:
        if len(row) < 2:
            continue
        raw = row[1].strip()
        if not raw or raw == ".":
            continue
        try:
            v = float(raw)
        except ValueError:
            continue
        if math.isfinite(v):
            dates.append(pd.Timestamp(row[0].strip()))
            vals.append(v)
    return pd.Series(vals, index=pd.DatetimeIndex(dates)).sort_index()


def compute_perf_metrics(equity: pd.Series, weights: pd.Series) -> dict[str, Any]:
    """Compute CAGR, Total Return, Max Drawdown, Sharpe, Calmar, Time-in-Market, and Turnover."""
    eq = equity.dropna()
    if len(eq) < 2:
        return {}
    total_return = (eq.iloc[-1] / eq.iloc[0]) - 1.0
    years = (eq.index[-1] - eq.index[0]).days / 365.25
    cagr = (eq.iloc[-1] / eq.iloc[0]) ** (1.0 / years) - 1.0 if years > 0 else 0.0

    daily_ret = eq.pct_change().dropna()
    ann_vol = float(daily_ret.std(ddof=1) * math.sqrt(252.0)) if len(daily_ret) > 1 else 0.0
    sharpe = (float(daily_ret.mean()) * 252.0) / ann_vol if ann_vol > 0 else 0.0

    rolling_max = eq.cummax()
    dd = (eq / rolling_max) - 1.0
    max_dd = float(dd.min())
    calmar = cagr / abs(max_dd) if max_dd < 0 else 0.0

    w = weights.reindex(eq.index).fillna(0.0)
    avg_exposure = float(w.mean())
    pct_days_invested = float((w > 0.01).mean())
    turnover_annual = float(w.diff().abs().sum() / years) if years > 0 else 0.0

    return {
        "total_return_pct": round(total_return * 100.0, 2),
        "cagr_pct": round(cagr * 100.0, 2),
        "max_drawdown_pct": round(max_dd * 100.0, 2),
        "ann_vol_pct": round(ann_vol * 100.0, 2),
        "sharpe": round(sharpe, 2),
        "calmar": round(calmar, 2),
        "avg_exposure_pct": round(avg_exposure * 100.0, 1),
        "pct_days_invested": round(pct_days_invested * 100.0, 1),
        "annual_turnover": round(turnover_annual, 2),
    }


def simulate_from_target_weights(
    prices: pd.Series,
    target_weights: pd.Series,
    eval_start: str = EVAL_START,
    tx_cost: float = TX_COST_ONE_WAY,
) -> tuple[pd.Series, pd.Series]:
    """Strictly t+1 execution: weight decided at close t earns return from t to t+1."""
    df = pd.DataFrame({"price": prices, "target_w": target_weights}).dropna()
    df["ret"] = df["price"].pct_change().fillna(0.0)
    # Shift target weight by 1 day to guarantee zero look-ahead bias
    df["exec_w"] = df["target_w"].shift(1).fillna(0.0)
    df = df.loc[df.index >= pd.Timestamp(eval_start)].copy()

    # Reset first day's prior weight to 0.0 (starting from 100% cash)
    prev_w = df["exec_w"].shift(1).fillna(0.0)
    trade_delta = (df["exec_w"] - prev_w).abs()
    port_ret = df["exec_w"] * df["ret"] - trade_delta * tx_cost

    equity = (1.0 + port_ret).cumprod()
    return equity, df["exec_w"]


def analyze_drawdown_frequency(prices: pd.Series, eval_start: str = EVAL_START) -> dict[str, Any]:
    """Measure how often an asset reaches each drawdown tier from its all-time (expanding) peak."""
    expanding_peak = prices.cummax()
    dd_full = (prices / expanding_peak) - 1.0
    dd = dd_full.loc[dd_full.index >= pd.Timestamp(eval_start)]

    tiers: dict[str, Any] = {}
    for lvl in DRAWDOWN_LEVELS:
        mask = dd <= lvl
        # Count distinct episodes separated by recovery above lvl * 0.5
        episodes = 0
        in_ep = False
        first_hit_date: str | None = None
        for dt, val in dd.items():
            if not in_ep and val <= lvl:
                episodes += 1
                in_ep = True
                if first_hit_date is None:
                    first_hit_date = dt.strftime("%Y-%m-%d")
            elif in_ep and val > lvl * 0.5:
                in_ep = False

        tiers[f"{int(lvl * 100)}%"] = {
            "days_reached": int(mask.sum()),
            "pct_of_days": round(float(mask.mean()) * 100.0, 2),
            "distinct_episodes": episodes,
            "first_hit_date": first_hit_date,
        }

    worst_dd_idx = dd.idxmin()
    return {
        "eval_days": int(len(dd)),
        "max_drawdown_pct": round(float(dd.min()) * 100.0, 2),
        "max_drawdown_date": worst_dd_idx.strftime("%Y-%m-%d"),
        "tiers": tiers,
    }


def analyze_regime_forward_returns(
    prices: pd.Series,
    vix: pd.Series,
    vix3m: pd.Series,
    hy_oas: pd.Series,
    eval_start: str = EVAL_START,
) -> dict[str, Any]:
    """Compute average forward 20D / 60D / 120D returns and win rates across regime buckets."""
    df = pd.DataFrame({"price": prices})
    # Forward-fill US macro indicators onto TW trading calendar using prior/same-day observations
    df["vix"] = vix.reindex(df.index, method="ffill")
    df["vix3m"] = vix3m.reindex(df.index, method="ffill")
    df["hy_oas"] = hy_oas.reindex(df.index, method="ffill")
    df["vix_ratio"] = df["vix"] / df["vix3m"]

    for h in (20, 60, 120):
        df[f"fwd_{h}d"] = df["price"].shift(-h) / df["price"] - 1.0

    df = df.loc[df.index >= pd.Timestamp(eval_start)]

    buckets = {
        "GREEN (VIX < 20)": df["vix"] < 20.0,
        "YELLOW (20 <= VIX < 28)": (df["vix"] >= 20.0) & (df["vix"] < 28.0),
        "RED (VIX >= 28)": df["vix"] >= 28.0,
        "PANIC_BACKWARDATION (VIX/VIX3M > 1.0)": df["vix_ratio"] > 1.0,
        "CREDIT_STRESS (HY_OAS >= 4.5%)": df["hy_oas"] >= 4.5,
    }

    out: dict[str, Any] = {}
    for name, mask in buckets.items():
        sub = df.loc[mask]
        entry: dict[str, Any] = {"days": int(len(sub))}
        for h in (20, 60, 120):
            valid = sub[f"fwd_{h}d"].dropna()
            if len(valid) > 0:
                entry[f"fwd_{h}d_avg_pct"] = round(float(valid.mean()) * 100.0, 2)
                entry[f"fwd_{h}d_win_rate_pct"] = round(float((valid > 0).mean()) * 100.0, 1)
            else:
                entry[f"fwd_{h}d_avg_pct"] = None
                entry[f"fwd_{h}d_win_rate_pct"] = None
        out[name] = entry
    return out


def build_strategies_for_asset(
    prices: pd.Series,
    vix: pd.Series,
    vix3m: pd.Series,
) -> dict[str, dict[str, Any]]:
    """Build and simulate 6 strategies cleanly on one asset (2016-12 to 2026-12)."""
    df = pd.DataFrame({"price": prices})
    df["vix"] = vix.reindex(df.index, method="ffill")
    df["vix3m"] = vix3m.reindex(df.index, method="ffill")
    df["vix_ratio"] = df["vix"] / df["vix3m"]
    df["ma200"] = df["price"].rolling(200).mean()
    df["ret"] = df["price"].pct_change()
    df["vol20"] = df["ret"].rolling(20).std(ddof=1) * math.sqrt(252.0)
    df["peak"] = df["price"].cummax()
    df["dd"] = df["price"] / df["peak"] - 1.0

    # --- 0. Benchmark: Buy & Hold 100% ---
    w_bh = pd.Series(1.0, index=df.index)

    # --- A. Current Spec Deep-Dip Wait (-32% / -35% / -40%, 50%/30%/20% tranches, VIX < 28 gate) ---
    # Once bought, hold until new all-time high is reclaimed? Better: hold (buy-the-deep-dip accumulator)
    # AND only buy tranches when VIX < 28 (circuit breaker not RED).
    w_a = np.zeros(len(df))
    cur_w = 0.0
    for i, (_, row) in enumerate(df.iterrows()):
        dd = row["dd"]
        vix_val = row["vix"]
        if pd.notna(vix_val) and vix_val < 28.0:
            if dd <= -0.40:
                cur_w = max(cur_w, 1.00)
            elif dd <= -0.35:
                cur_w = max(cur_w, 0.80)
            elif dd <= -0.32:
                cur_w = max(cur_w, 0.50)
        w_a[i] = cur_w
    w_a_s = pd.Series(w_a, index=df.index)

    # --- B. Calibrated Dip-Buy (-15% / -22% / -30%, VIX/VIX3M < 1.0 right-side filter) ---
    # Defensive reset to cash ONLY on systemic breakdown (Close < MA200 AND VIX >= 28)
    w_b = np.zeros(len(df))
    cur_w = 0.0
    for i, (_, row) in enumerate(df.iterrows()):
        dd = row["dd"]
        vix_val = row["vix"]
        vr = row["vix_ratio"]
        ma200 = row["ma200"]
        price = row["price"]
        if pd.notna(ma200) and pd.notna(vix_val) and price < ma200 and vix_val >= 28.0:
            cur_w = 0.0
        elif pd.notna(vix_val) and pd.notna(vr) and vix_val < 28.0 and vr < 1.0:
            if dd <= -0.30:
                cur_w = max(cur_w, 1.00)
            elif dd <= -0.22:
                cur_w = max(cur_w, 0.80)
            elif dd <= -0.15:
                cur_w = max(cur_w, 0.50)
        w_b[i] = cur_w
    w_b_s = pd.Series(w_b, index=df.index)

    # --- C. Classic 200-Day Trend Filter (MA200 3-day confirm + VIX < 28 gate) ---
    above_ma200_3d = (df["price"] > df["ma200"]).rolling(3).min() == 1.0
    below_ma200_3d = (df["price"] < df["ma200"]).rolling(3).min() == 1.0
    w_c = np.zeros(len(df))
    cur_w = 0.0
    for i in range(len(df)):
        vix_val = df["vix"].iloc[i]
        if pd.notna(vix_val) and vix_val >= 28.0:
            cur_w = 0.0
        elif above_ma200_3d.iloc[i]:
            cur_w = 1.0
        elif below_ma200_3d.iloc[i]:
            cur_w = 0.0
        w_c[i] = cur_w
    w_c_s = pd.Series(w_c, index=df.index)

    # --- D. Volatility-Targeted Trend (MA200 3-day confirm + 18% Vol Target, capped 100%) ---
    w_d = np.zeros(len(df))
    trend_on = False
    for i in range(len(df)):
        vix_val = df["vix"].iloc[i]
        vol = df["vol20"].iloc[i]
        if above_ma200_3d.iloc[i]:
            trend_on = True
        elif below_ma200_3d.iloc[i]:
            trend_on = False

        if not trend_on or (pd.notna(vix_val) and vix_val >= 28.0):
            w_d[i] = 0.0
        elif pd.notna(vol) and vol > 0:
            w_d[i] = min(1.0, 0.18 / vol)
        else:
            w_d[i] = 0.5
    w_d_s = pd.Series(w_d, index=df.index)

    # --- E. Hybrid Core-Satellite (60% Vol-Targeted Trend + 40% Calibrated Dip Reserve) ---
    w_e_s = (0.60 * w_d_s + 0.40 * w_b_s).clip(0.0, 1.0)

    strategies = {
        "Benchmark_BuyHold_100": w_bh,
        "A_Spec_DeepDip_32_35_40": w_a_s,
        "B_Calibrated_Dip_15_22_30": w_b_s,
        "C_MA200_Trend_VIX28": w_c_s,
        "D_MA200_VolTarget_18": w_d_s,
        "E_Hybrid_60Core_40Dip": w_e_s,
    }

    results: dict[str, dict[str, Any]] = {}
    for name, w_series in strategies.items():
        eq, exec_w = simulate_from_target_weights(prices, w_series)
        results[name] = compute_perf_metrics(eq, exec_w)

    return results


def analyze_crisis_episodes(
    prices: pd.Series,
    vix: pd.Series,
    vix3m: pd.Series,
) -> dict[str, Any]:
    """Inspect exact drawdown & Strategy D/C protection during major historical crashes."""
    crises = {
        "2018_TradeWar": ("2018-09-01", "2019-01-15"),
        "2020_COVID": ("2020-02-01", "2020-04-30"),
        "2022_RateHike": ("2022-01-01", "2022-11-30"),
        "2024_YenCarry": ("2024-07-01", "2024-09-15"),
        "2026_Recent": ("2026-01-01", "2026-12-10"),
    }
    df = pd.DataFrame({"price": prices})
    df["vix"] = vix.reindex(df.index, method="ffill")
    df["ma200"] = df["price"].rolling(200).mean()
    df["vol20"] = df["price"].pct_change().rolling(20).std(ddof=1) * math.sqrt(252.0)

    above_3d = (df["price"] > df["ma200"]).rolling(3).min() == 1.0
    below_3d = (df["price"] < df["ma200"]).rolling(3).min() == 1.0
    w_d = np.zeros(len(df))
    trend_on = False
    for i in range(len(df)):
        if above_3d.iloc[i]:
            trend_on = True
        elif below_3d.iloc[i]:
            trend_on = False
        if not trend_on or (pd.notna(df["vix"].iloc[i]) and df["vix"].iloc[i] >= 28.0):
            w_d[i] = 0.0
        elif pd.notna(df["vol20"].iloc[i]) and df["vol20"].iloc[i] > 0:
            w_d[i] = min(1.0, 0.18 / df["vol20"].iloc[i])
        else:
            w_d[i] = 0.5
    eq_bh, _ = simulate_from_target_weights(prices, pd.Series(1.0, index=df.index))
    eq_d, _ = simulate_from_target_weights(prices, pd.Series(w_d, index=df.index))

    out: dict[str, Any] = {}
    for cname, (s, e) in crises.items():
        sub_bh = eq_bh.loc[(eq_bh.index >= s) & (eq_bh.index <= e)]
        sub_d = eq_d.loc[(eq_d.index >= s) & (eq_d.index <= e)]
        if len(sub_bh) < 5:
            continue
        dd_bh = float((sub_bh / sub_bh.cummax() - 1.0).min())
        dd_d = float((sub_d / sub_d.cummax() - 1.0).min())
        ret_bh = float(sub_bh.iloc[-1] / sub_bh.iloc[0] - 1.0)
        ret_d = float(sub_d.iloc[-1] / sub_d.iloc[0] - 1.0)
        out[cname] = {
            "bh_max_dd_pct": round(dd_bh * 100.0, 2),
            "vol_trend_max_dd_pct": round(dd_d * 100.0, 2),
            "bh_period_ret_pct": round(ret_bh * 100.0, 2),
            "vol_trend_period_ret_pct": round(ret_d * 100.0, 2),
        }
    return out


def main() -> None:
    print("Downloading 10+ years of historical market data (2016-2026)...")
    vix = fetch_close_series("^VIX")
    vix3m = fetch_close_series("^VIX3M")
    hy_oas = fetch_fred_series("BAMLH0A0HYM2")

    results: dict[str, Any] = {
        "eval_period": f"{EVAL_START} to {date.today().isoformat()}",
        "assumptions": {
            "execution": "Strict t+1 close (zero look-ahead bias)",
            "tx_cost_one_way_pct": TX_COST_ONE_WAY * 100.0,
            "cash_yield_pct": 0.0,
            "price_type": "Adjusted Close (includes dividends/splits)",
        },
        "assets": {},
    }

    for sym, label in ASSETS.items():
        print(f"Backtesting {sym} ({label})...")
        prices = fetch_close_series(sym)
        dd_freq = analyze_drawdown_frequency(prices)
        regime_fwd = analyze_regime_forward_returns(prices, vix, vix3m, hy_oas)
        strats = build_strategies_for_asset(prices, vix, vix3m)
        crises = analyze_crisis_episodes(prices, vix, vix3m)

        results["assets"][sym] = {
            "name": label,
            "data_range": f"{prices.index[0].strftime('%Y-%m-%d')} to {prices.index[-1].strftime('%Y-%m-%d')}",
            "drawdown_frequency": dd_freq,
            "regime_forward_returns": regime_fwd,
            "strategies": strats,
            "crisis_episodes": crises,
        }

    OUTPUT_JSON.parent.mkdir(parents=True, exist_ok=True)
    with OUTPUT_JSON.open("w", encoding="utf-8") as f:
        json.dump(results, f, ensure_ascii=False, indent=2)
        f.write("\n")

    print(f"\nBacktest complete! Saved full results to {OUTPUT_JSON}")


if __name__ == "__main__":
    main()
