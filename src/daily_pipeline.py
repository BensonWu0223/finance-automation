#!/usr/bin/env python3
"""Daily Quant Snapshot Pipeline (V3 - Global Macro & Flows Ready).

Strictly follows docs/PORTFOLIO_SPEC.md (V3):
- Module 1: TW/US watchlist quotes, technical regime indicators (MA50/MA200,
            RSI-14, 52W drawdown, 20D realized vol), 2330 vs TSM ADR arbitrage
            with date alignment guard, TAIEX pullback & TSMC target zones.
- Module 2: Deterministic Market Regime Circuit Breaker (^VIX, ^VIX3M term
            structure, ^MOVE, TWSE margin maintenance ratio -> RED/YELLOW/GREEN).
- Module 3: Global Macro & Credit (US indices ^GSPC/^NDX/^SOX, ^TNX, DXY,
            USD/JPY, Gold, WTI Oil, BTC, plus FRED HY OAS & Yield Curves).
- Module 4: Taiwan Institutional Flows (TWSE BFI82U latest + 5-day cumulative).
- Module 5: Market Breadth & Sector Rotation (RSP/SPY, SMH/SPY, XLU/SPY, XLP/SPY).
- Module 6: Data Quality Gate (no silent zero-degradation, staleness guard,
            portfolio allocation 100.0% +- 0.01% validation).
- Reporting: Automatic Markdown dashboard output to $GITHUB_STEP_SUMMARY.
"""

from __future__ import annotations

import csv
import io
import json
import math
import os
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from typing import Any

import pandas as pd
import requests
import yfinance as yf

SCHEMA_VERSION = "3.0"

PROJECT_ROOT = Path(__file__).resolve().parent.parent
PORTFOLIO_STATE_PATH = PROJECT_ROOT / "data" / "portfolio_state.json"
OUTPUT_DIR = PROJECT_ROOT / "output"
OUTPUT_SNAPSHOT_PATH = OUTPUT_DIR / "daily_quant_snapshot.json"

TAIPEI_TZ = timezone(timedelta(hours=8))

DEFAULT_TW_WATCHLIST = ["2330.TW", "0050.TW", "00631L.TW"]
DEFAULT_US_WATCHLIST = ["TSM", "NVDA", "AVGO", "GOOG", "TSLA", "INTC", "BWXT"]
TAIEX_SYMBOL = "^TWII"
FX_SYMBOL = "TWD=X"
VIX_SYMBOL = "^VIX"
VIX3M_SYMBOL = "^VIX3M"
MOVE_SYMBOL = "^MOVE"

MACRO_EQUITY_SYMBOLS = {
    "^GSPC": "S&P 500",
    "^NDX": "Nasdaq 100",
    "^SOX": "PHLX Semiconductor (SOX)",
}
MACRO_RATES_FX_SYMBOLS = {
    "^TNX": ("US 10Y Treasury Yield (%)", 3),
    "DX-Y.NYB": ("US Dollar Index (DXY)", 2),
    "JPY=X": ("USD/JPY", 3),
}
MACRO_COMMODITY_CRYPTO_SYMBOLS = {
    "GC=F": ("Gold Futures (USD/oz)", 2),
    "CL=F": ("WTI Crude Oil (USD/bbl)", 2),
    "BTC-USD": ("Bitcoin (USD)", 2),
}

ROTATION_ETFS = ["SPY", "RSP", "SMH", "XLU", "XLP"]
ROTATION_PAIRS = [
    ("rsp_vs_spy", "RSP", "SPY", "Equal-Weight Market Breadth"),
    ("smh_vs_spy", "SMH", "SPY", "Semiconductor Relative Strength"),
    ("xlu_vs_spy", "XLU", "SPY", "Utilities Defensive Rotation"),
    ("xlp_vs_spy", "XLP", "SPY", "Consumer Staples Defensive Rotation"),
]

FRED_SERIES = [
    ("BAMLH0A0HYM2", "ICE BofA US High Yield OAS (%)"),
    ("T10Y2Y", "US 10Y-2Y Treasury Spread (%)"),
    ("T10Y3M", "US 10Y-3M Treasury Spread (%)"),
]

MAX_RETRIES = 3
RETRY_BASE_DELAY_SEC = 2.0
MAX_STALE_BUSINESS_DAYS = 5
YFINANCE_MAX_WORKERS = 6

TWSE_HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) "
        "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36"
    ),
    "Accept": "application/json, text/plain, */*",
    "Referer": "https://www.twse.com.tw/",
}


def safe_float(value: Any) -> float | None:
    """Convert value to a finite float, or return None. Never silently default to 0."""
    if value is None or isinstance(value, bool):
        return None
    if isinstance(value, (int, float)):
        fval = float(value)
        return fval if math.isfinite(fval) else None
    if isinstance(value, str):
        cleaned = value.strip().replace(",", "")
        if not cleaned or cleaned in {"--", "-", ".", "N/A", "nan", "NaN", "None", "null"}:
            return None
        try:
            fval = float(cleaned)
            return fval if math.isfinite(fval) else None
        except ValueError:
            return None
    try:
        fval = float(value)
        return fval if math.isfinite(fval) else None
    except (TypeError, ValueError):
        return None


def make_alert(
    module: str,
    item: str,
    reason: str,
    severity: str = "ERROR",
) -> dict[str, Any]:
    return {
        "module": module,
        "item": item,
        "severity": severity,
        "reason": reason,
    }


def add_alert(
    alerts: list[dict[str, Any]],
    module: str,
    item: str,
    reason: str,
    severity: str = "ERROR",
) -> None:
    alerts.append(make_alert(module, item, reason, severity=severity))


def business_days_since(date_str: str | None, reference_date: date) -> int | None:
    """Count weekdays strictly after `date_str` up to and including `reference_date`."""
    if not date_str:
        return None
    try:
        target = date.fromisoformat(date_str)
    except ValueError:
        return None

    if target >= reference_date:
        return 0

    days = 0
    cursor = target + timedelta(days=1)
    while cursor <= reference_date:
        if cursor.weekday() < 5:
            days += 1
        cursor += timedelta(days=1)
    return days


def check_staleness(
    item: str,
    trading_date: str | None,
    reference_date: date,
    alerts: list[dict[str, Any]],
    max_business_days: int = MAX_STALE_BUSINESS_DAYS,
) -> None:
    """Emit a WARNING alert if an available trading_date is older than max_business_days."""
    age = business_days_since(trading_date, reference_date)
    if age is not None and age > max_business_days:
        add_alert(
            alerts,
            "module_6_staleness",
            item,
            (
                f"Data may be stale: latest date is {trading_date} "
                f"({age} business days old vs {reference_date.isoformat()}, "
                f"threshold={max_business_days})"
            ),
            severity="WARNING",
        )


def load_portfolio_state(path: Path) -> dict[str, Any]:
    with path.open("r", encoding="utf-8") as f:
        return json.load(f)


def compute_wilder_rsi(closes: pd.Series, period: int = 14) -> float | None:
    """Compute Wilder's RSI(14) from a clean Series of closing prices."""
    if len(closes) < period + 1:
        return None
    delta = closes.diff().dropna()
    gains = delta.clip(lower=0.0)
    losses = (-delta).clip(lower=0.0)
    avg_gain = gains.ewm(alpha=1.0 / period, min_periods=period, adjust=False).mean().iloc[-1]
    avg_loss = losses.ewm(alpha=1.0 / period, min_periods=period, adjust=False).mean().iloc[-1]
    avg_gain_f = safe_float(avg_gain)
    avg_loss_f = safe_float(avg_loss)
    if avg_gain_f is None or avg_loss_f is None:
        return None
    if avg_loss_f == 0.0:
        return 100.0 if avg_gain_f > 0.0 else 50.0
    rs = avg_gain_f / avg_loss_f
    rsi = 100.0 - (100.0 / (1.0 + rs))
    return round(rsi, 2) if math.isfinite(rsi) else None


def compute_technicals(closes: pd.Series, round_digits: int = 2) -> dict[str, Any]:
    """Compute MA50/MA200 distances, RSI(14), 52W drawdown, and 20D realized volatility."""
    n = len(closes)
    latest = safe_float(closes.iloc[-1]) if n >= 1 else None

    ma50: float | None = None
    dist_ma50_pct: float | None = None
    if n >= 50 and latest is not None:
        ma50_raw = safe_float(closes.tail(50).mean())
        if ma50_raw is not None and ma50_raw > 0:
            ma50 = round(ma50_raw, round_digits)
            dist_ma50_pct = round(((latest - ma50_raw) / ma50_raw) * 100.0, 2)

    ma200: float | None = None
    dist_ma200_pct: float | None = None
    above_ma200: bool | None = None
    if n >= 200 and latest is not None:
        ma200_raw = safe_float(closes.tail(200).mean())
        if ma200_raw is not None and ma200_raw > 0:
            ma200 = round(ma200_raw, round_digits)
            dist_ma200_pct = round(((latest - ma200_raw) / ma200_raw) * 100.0, 2)
            above_ma200 = latest >= ma200_raw

    rsi_14 = compute_wilder_rsi(closes, period=14)

    high_52w: float | None = None
    drawdown_52w_pct: float | None = None
    if n >= 1 and latest is not None:
        high_raw = safe_float(closes.tail(252).max())
        if high_raw is not None and high_raw > 0:
            high_52w = round(high_raw, round_digits)
            drawdown_52w_pct = round(((latest - high_raw) / high_raw) * 100.0, 2)

    realized_vol_20d_pct: float | None = None
    if n >= 21:
        returns = closes.pct_change().dropna().tail(20)
        if len(returns) >= 20:
            std_val = safe_float(returns.std(ddof=1))
            if std_val is not None:
                realized_vol_20d_pct = round(std_val * math.sqrt(252.0) * 100.0, 2)

    return {
        "ma50": ma50,
        "dist_ma50_pct": dist_ma50_pct,
        "ma200": ma200,
        "dist_ma200_pct": dist_ma200_pct,
        "above_ma200": above_ma200,
        "rsi_14": rsi_14,
        "high_52w": high_52w,
        "drawdown_from_52w_high_pct": drawdown_52w_pct,
        "realized_vol_20d_pct": realized_vol_20d_pct,
    }


def fetch_yfinance_series(
    symbol: str,
    module: str,
    period: str = "1y",
    round_digits: int = 2,
    include_technicals: bool = False,
    label: str | None = None,
    severity_on_fail: str = "ERROR",
    max_retries: int = MAX_RETRIES,
    base_delay_sec: float = RETRY_BASE_DELAY_SEC,
) -> tuple[dict[str, Any], pd.Series | None, list[dict[str, Any]]]:
    """Fetch daily Close history via yfinance with retry/backoff, returning quote + Close Series."""
    local_alerts: list[dict[str, Any]] = []
    last_reason = "Unknown error"

    for attempt in range(1, max_retries + 1):
        try:
            ticker = yf.Ticker(symbol)
            hist = ticker.history(period=period, interval="1d", auto_adjust=False)
        except Exception as exc:  # noqa: BLE001
            last_reason = f"yfinance exception: {exc}"
            hist = None
        else:
            if hist is None or hist.empty or "Close" not in hist.columns:
                last_reason = "yfinance returned empty history"
                hist = None
            else:
                valid_hist = hist.dropna(subset=["Close"])
                if valid_hist.empty:
                    last_reason = "All Close values are NaN"
                    hist = None
                else:
                    closes = valid_hist["Close"].astype(float)
                    close_val = safe_float(closes.iloc[-1])
                    if close_val is None:
                        last_reason = "Latest Close value is non-finite"
                        hist = None
                    else:
                        last_ts = valid_hist.index[-1]
                        trading_date = last_ts.strftime("%Y-%m-%d")

                        prev_close_val: float | None = None
                        daily_change_pct: float | None = None
                        if len(closes) >= 2:
                            prev_close_val = safe_float(closes.iloc[-2])
                            if prev_close_val is not None and prev_close_val != 0.0:
                                daily_change_pct = round(
                                    ((close_val - prev_close_val) / prev_close_val) * 100.0,
                                    2,
                                )

                        quote: dict[str, Any] = {
                            "symbol": symbol,
                            "close": round(close_val, round_digits),
                            "prev_close": (
                                round(prev_close_val, round_digits)
                                if prev_close_val is not None
                                else None
                            ),
                            "daily_change_pct": daily_change_pct,
                            "trading_date": trading_date,
                            "status": "OK",
                        }
                        if label is not None:
                            quote["name"] = label
                        if include_technicals:
                            quote["technicals"] = compute_technicals(
                                closes, round_digits=round_digits
                            )

                        # Normalize index to YYYY-MM-DD strings for clean cross-ticker alignment
                        normalized_closes = closes.copy()
                        normalized_closes.index = pd.Index(
                            [ts.strftime("%Y-%m-%d") for ts in valid_hist.index]
                        )
                        normalized_closes = normalized_closes[
                            ~normalized_closes.index.duplicated(keep="last")
                        ]
                        return quote, normalized_closes, local_alerts

        if attempt < max_retries:
            time.sleep(base_delay_sec * (2 ** (attempt - 1)))

    add_alert(
        local_alerts,
        module,
        symbol,
        f"{last_reason} (after {max_retries} attempts)",
        severity=severity_on_fail,
    )
    empty_quote: dict[str, Any] = {
        "symbol": symbol,
        "close": None,
        "prev_close": None,
        "daily_change_pct": None,
        "trading_date": None,
        "status": "DATA_UNAVAILABLE",
    }
    if label is not None:
        empty_quote["name"] = label
    if include_technicals:
        empty_quote["technicals"] = None
    return empty_quote, None, local_alerts


def fetch_yfinance_batch(
    specs: list[dict[str, Any]],
    alerts: list[dict[str, Any]],
) -> tuple[dict[str, dict[str, Any]], dict[str, pd.Series | None]]:
    """Fetch multiple yfinance tickers concurrently while preserving deterministic alert order."""
    quotes: dict[str, dict[str, Any]] = {}
    series_map: dict[str, pd.Series | None] = {}
    alerts_by_symbol: dict[str, list[dict[str, Any]]] = {}

    def _worker(spec: dict[str, Any]) -> tuple[str, dict[str, Any], pd.Series | None, list[dict[str, Any]]]:
        q, s, a = fetch_yfinance_series(
            symbol=spec["symbol"],
            module=spec["module"],
            period=spec.get("period", "1y"),
            round_digits=spec.get("round_digits", 2),
            include_technicals=spec.get("include_technicals", False),
            label=spec.get("label"),
            severity_on_fail=spec.get("severity_on_fail", "ERROR"),
        )
        return spec["symbol"], q, s, a

    with ThreadPoolExecutor(max_workers=YFINANCE_MAX_WORKERS) as executor:
        futures = [executor.submit(_worker, spec) for spec in specs]
        for fut in futures:
            sym, q, s, a = fut.result()
            quotes[sym] = q
            series_map[sym] = s
            alerts_by_symbol[sym] = a

    for spec in specs:
        alerts.extend(alerts_by_symbol.get(spec["symbol"], []))

    return quotes, series_map


def compute_taiex_pullback_analysis(
    taiex_quote: dict[str, Any],
    peak_reference: float | None,
    pullback_scenarios: list[float],
    alerts: list[dict[str, Any]],
) -> dict[str, Any]:
    current_taiex = safe_float(taiex_quote.get("close"))
    peak_ref = safe_float(peak_reference)

    if peak_ref is None or peak_ref <= 0:
        add_alert(
            alerts,
            "module_1_quotes",
            "taiex_peak_reference",
            "Invalid or missing taiex_peak_reference in portfolio_state.json",
        )
        return {
            "peak_reference": None,
            "current_taiex": current_taiex,
            "trading_date": taiex_quote.get("trading_date"),
            "current_drawdown_from_peak_pct": None,
            "scenarios": [],
        }

    current_drawdown_pct: float | None = None
    if current_taiex is not None:
        current_drawdown_pct = round(((current_taiex - peak_ref) / peak_ref) * 100.0, 2)
    else:
        add_alert(
            alerts,
            "module_1_quotes",
            TAIEX_SYMBOL,
            "Cannot compute TAIEX distance to pullback targets because ^TWII close is unavailable",
        )

    scenarios_out: list[dict[str, Any]] = []
    for drawdown in pullback_scenarios:
        dd_val = safe_float(drawdown)
        if dd_val is None:
            continue
        target_level = round(peak_ref * (1.0 + dd_val), 2)
        gap_to_target_pct: float | None = None
        target_reached: bool | None = None
        if current_taiex is not None and current_taiex > 0:
            gap_to_target_pct = round(((target_level - current_taiex) / current_taiex) * 100.0, 2)
            target_reached = current_taiex <= target_level

        scenarios_out.append(
            {
                "drawdown_pct": round(dd_val * 100.0, 2),
                "target_index_level": target_level,
                "gap_to_target_pct": gap_to_target_pct,
                "target_reached": target_reached,
            }
        )

    return {
        "peak_reference": round(peak_ref, 2),
        "current_taiex": current_taiex,
        "trading_date": taiex_quote.get("trading_date"),
        "current_drawdown_from_peak_pct": current_drawdown_pct,
        "scenarios": scenarios_out,
    }


def compute_tsmc_target_zone_analysis(
    quote_2330: dict[str, Any],
    target_zones: dict[str, Any] | None,
) -> dict[str, Any]:
    """Compute distance from current 2330.TW close to configured conservative/aggressive zones."""
    current_2330 = safe_float(quote_2330.get("close"))
    zones_input = target_zones if isinstance(target_zones, dict) else {}

    zones_out: dict[str, Any] = {}
    for tier in ("conservative", "aggressive"):
        target_price = safe_float(zones_input.get(tier))
        if target_price is not None and target_price <= 0:
            target_price = None

        gap_to_target_pct: float | None = None
        target_reached: bool | None = None
        if target_price is not None and current_2330 is not None and current_2330 > 0:
            gap_to_target_pct = round(((target_price - current_2330) / current_2330) * 100.0, 2)
            target_reached = current_2330 <= target_price

        zones_out[tier] = {
            "target_price_twd": round(target_price, 2) if target_price is not None else None,
            "gap_to_target_pct": gap_to_target_pct,
            "target_reached": target_reached,
        }

    return {
        "symbol": "2330.TW",
        "current_close_twd": current_2330,
        "trading_date": quote_2330.get("trading_date"),
        "zones": zones_out,
    }


def compute_arbitrage_2330_tsm(
    quote_2330: dict[str, Any],
    quote_tsm: dict[str, Any],
    quote_fx: dict[str, Any],
    alerts: list[dict[str, Any]],
) -> dict[str, Any]:
    tw_close = safe_float(quote_2330.get("close"))
    tsm_close = safe_float(quote_tsm.get("close"))
    fx_rate = safe_float(quote_fx.get("close"))

    tw_date = quote_2330.get("trading_date")
    us_date = quote_tsm.get("trading_date")
    fx_date = quote_fx.get("trading_date")

    if tw_date is not None and us_date is not None:
        is_same_trading_date: bool | None = tw_date == us_date
        date_alignment_status = (
            "SAME_TRADING_DATE" if is_same_trading_date else "DIFFERENT_TRADING_DATE"
        )
    else:
        is_same_trading_date = None
        date_alignment_status = "DATE_UNAVAILABLE"

    tsm_implied_twd: float | None = None
    premium_discount_pct: float | None = None

    if tw_close is not None and tw_close > 0 and tsm_close is not None and fx_rate is not None:
        tsm_implied_twd_raw = (tsm_close / 5.0) * fx_rate
        premium_discount_pct_raw = ((tsm_implied_twd_raw - tw_close) / tw_close) * 100.0
        tsm_implied_twd = round(tsm_implied_twd_raw, 2)
        premium_discount_pct = round(premium_discount_pct_raw, 2)
    else:
        missing = []
        if tw_close is None or tw_close <= 0:
            missing.append("2330.TW")
        if tsm_close is None:
            missing.append("TSM")
        if fx_rate is None:
            missing.append("TWD=X")
        add_alert(
            alerts,
            "module_1_arbitrage",
            "2330_vs_TSM",
            f"Cannot compute 2330/TSM arbitrage; missing or invalid inputs: {', '.join(missing)}",
        )

    return {
        "tw_2330_close_twd": tw_close,
        "tsm_adr_close_usd": tsm_close,
        "usd_twd_rate": fx_rate,
        "adr_conversion_ratio": 5.0,
        "tsm_implied_twd": tsm_implied_twd,
        "premium_discount_pct": premium_discount_pct,
        "tw_trading_date": tw_date,
        "us_trading_date": us_date,
        "fx_trading_date": fx_date,
        "is_same_trading_date": is_same_trading_date,
        "date_alignment_status": date_alignment_status,
    }


def _get_json_with_retry(
    session: requests.Session,
    url: str,
    params: dict[str, Any],
    timeout: int = 15,
    max_retries: int = MAX_RETRIES,
    base_delay_sec: float = RETRY_BASE_DELAY_SEC,
) -> dict[str, Any]:
    """Perform HTTP GET returning JSON, retrying transient network/HTTP/JSON errors."""
    last_exc: Exception | None = None
    for attempt in range(1, max_retries + 1):
        try:
            resp = session.get(url, params=params, timeout=timeout)
            resp.raise_for_status()
            return resp.json()
        except (requests.RequestException, ValueError) as exc:
            last_exc = exc
            if attempt < max_retries:
                time.sleep(base_delay_sec * (2 ** (attempt - 1)))
    assert last_exc is not None
    raise last_exc


def _get_text_with_retry(
    session: requests.Session,
    url: str,
    params: dict[str, Any] | None = None,
    timeout: int = 15,
    max_retries: int = MAX_RETRIES,
    base_delay_sec: float = RETRY_BASE_DELAY_SEC,
) -> str:
    """Perform HTTP GET returning text, retrying transient network/HTTP errors."""
    last_exc: Exception | None = None
    for attempt in range(1, max_retries + 1):
        try:
            resp = session.get(url, params=params, timeout=timeout)
            resp.raise_for_status()
            return resp.text
        except requests.RequestException as exc:
            last_exc = exc
            if attempt < max_retries:
                time.sleep(base_delay_sec * (2 ** (attempt - 1)))
    assert last_exc is not None
    raise last_exc


def _extract_twse_margin_totals_and_stocks(
    mi_margn_json: dict[str, Any],
) -> tuple[float | None, dict[str, float]]:
    """Parse TWSE MI_MARGN JSON for total margin loan amount (TWD) and per-stock margin sheets."""
    tables = mi_margn_json.get("tables", [])
    total_margin_loan_twd: float | None = None
    stock_margin_sheets: dict[str, float] = {}

    for table in tables:
        fields = [str(f).strip() for f in table.get("fields", [])]
        rows = table.get("data", [])
        if not fields or not rows:
            continue

        if "項目" in fields and "今日餘額" in fields and total_margin_loan_twd is None:
            balance_idx = fields.index("今日餘額")
            for row in rows:
                if len(row) <= balance_idx:
                    continue
                label = str(row[0]).strip()
                if "融資金額" in label:
                    amount_thousands = safe_float(row[balance_idx])
                    if amount_thousands is not None and amount_thousands > 0:
                        total_margin_loan_twd = amount_thousands * 1000.0
                    break

        if ("代號" in fields or "股票代號" in fields) and "今日餘額" in fields:
            code_idx = fields.index("代號") if "代號" in fields else fields.index("股票代號")
            margin_balance_idx = fields.index("今日餘額")
            for row in rows:
                if len(row) <= max(code_idx, margin_balance_idx):
                    continue
                code = str(row[code_idx]).strip()
                sheets = safe_float(row[margin_balance_idx])
                if code and sheets is not None and sheets > 0:
                    stock_margin_sheets[code] = sheets

    return total_margin_loan_twd, stock_margin_sheets


def _extract_twse_close_prices(mi_index_json: dict[str, Any]) -> tuple[dict[str, float], float | None]:
    """Parse TWSE MI_INDEX JSON to map security code -> closing price (TWD) and TAIEX close."""
    close_prices: dict[str, float] = {}
    taiex_close: float | None = None
    for table in mi_index_json.get("tables", []):
        fields = [str(f).strip() for f in table.get("fields", [])]
        rows = table.get("data", [])
        if "證券代號" in fields and "收盤價" in fields:
            code_idx = fields.index("證券代號")
            close_idx = fields.index("收盤價")
            for row in rows:
                if len(row) <= max(code_idx, close_idx):
                    continue
                code = str(row[code_idx]).strip()
                close_price = safe_float(row[close_idx])
                if code and close_price is not None and close_price > 0:
                    close_prices[code] = close_price
        elif "指數" in fields and "收盤指數" in fields and taiex_close is None:
            idx_col = fields.index("指數")
            close_col = fields.index("收盤指數")
            for row in rows:
                if len(row) <= max(idx_col, close_col):
                    continue
                if str(row[idx_col]).strip() == "發行量加權股價指數":
                    val = safe_float(row[close_col])
                    if val is not None and val > 0:
                        taiex_close = val
                    break
    return close_prices, taiex_close


def reconcile_tw_quote_with_twse(
    symbol: str,
    quote: dict[str, Any],
    series: pd.Series | None,
    twse_date: str | None,
    twse_close_prices: dict[str, float],
    twse_taiex_close: float | None,
    round_digits: int = 2,
) -> tuple[dict[str, Any], pd.Series | None]:
    """Patch a TW quote/series with official TWSE MI_INDEX close if Yahoo lagged or returned NaN."""
    if not twse_date:
        return quote, series

    official_close: float | None = None
    if symbol == TAIEX_SYMBOL:
        official_close = twse_taiex_close
    elif symbol.endswith(".TW"):
        official_close = twse_close_prices.get(symbol[:-3])

    if official_close is None or official_close <= 0:
        return quote, series

    current_date = quote.get("trading_date")
    if current_date is not None and current_date >= twse_date and quote.get("status") == "OK":
        return quote, series

    if series is None or series.empty:
        patched_series = pd.Series([official_close], index=pd.Index([twse_date]))
    else:
        patched_series = series.copy()
        patched_series.loc[twse_date] = official_close
        patched_series = patched_series.sort_index()

    prev_close_val: float | None = None
    daily_change_pct: float | None = None
    if len(patched_series) >= 2:
        prev_close_val = safe_float(patched_series.iloc[-2])
        if prev_close_val is not None and prev_close_val != 0.0:
            daily_change_pct = round(((official_close - prev_close_val) / prev_close_val) * 100.0, 2)

    patched_quote = dict(quote)
    patched_quote.update(
        {
            "close": round(official_close, round_digits),
            "prev_close": round(prev_close_val, round_digits) if prev_close_val is not None else None,
            "daily_change_pct": daily_change_pct,
            "trading_date": twse_date,
            "status": "OK",
            "source_reconciled": "TWSE_MI_INDEX",
        }
    )
    if "technicals" in patched_quote:
        patched_quote["technicals"] = compute_technicals(patched_series, round_digits=round_digits)

    return patched_quote, patched_series


def fetch_tw_margin_maintenance_ratio(
    alerts: list[dict[str, Any]],
    max_lookback_days: int = 10,
) -> tuple[dict[str, Any], str | None, dict[str, float], float | None]:
    """Fetch TWSE MI_MARGN + MI_INDEX for the latest available trading day and compute margin ratio.

    Also returns (twse_date, close_prices_map, taiex_close) from the same MI_INDEX call
    so TW quotes can be reconciled without extra HTTP requests if Yahoo Finance lags.
    """
    now_tpe = datetime.now(TAIPEI_TZ).date()
    session = requests.Session()
    session.headers.update(TWSE_HEADERS)

    last_error: str | None = None

    for offset in range(max_lookback_days + 1):
        candidate_date = now_tpe - timedelta(days=offset)
        if candidate_date.weekday() >= 5:
            continue

        date_param = candidate_date.strftime("%Y%m%d")
        date_iso = candidate_date.strftime("%Y-%m-%d")

        try:
            margin_json = _get_json_with_retry(
                session,
                "https://www.twse.com.tw/rwd/zh/marginTrading/MI_MARGN",
                params={"date": date_param, "selectType": "ALL", "response": "json"},
            )
        except Exception as exc:  # noqa: BLE001
            last_error = f"TWSE MI_MARGN request failed on {date_iso}: {exc}"
            continue

        if margin_json.get("stat") != "OK":
            last_error = f"TWSE MI_MARGN stat={margin_json.get('stat')} on {date_iso}"
            continue

        total_margin_loan_twd, stock_margin_sheets = _extract_twse_margin_totals_and_stocks(
            margin_json
        )
        if total_margin_loan_twd is None or not stock_margin_sheets:
            last_error = f"TWSE MI_MARGN missing margin loan or per-stock balances on {date_iso}"
            continue

        try:
            index_json = _get_json_with_retry(
                session,
                "https://www.twse.com.tw/rwd/zh/afterTrading/MI_INDEX",
                params={"date": date_param, "type": "ALLBUT0999", "response": "json"},
            )
        except Exception as exc:  # noqa: BLE001
            last_error = f"TWSE MI_INDEX request failed on {date_iso}: {exc}"
            continue

        if index_json.get("stat") != "OK":
            last_error = f"TWSE MI_INDEX stat={index_json.get('stat')} on {date_iso}"
            continue

        close_prices, taiex_close = _extract_twse_close_prices(index_json)
        if not close_prices:
            last_error = f"TWSE MI_INDEX returned no closing prices on {date_iso}"
            continue

        total_margin_market_value_twd = 0.0
        matched_symbols = 0
        unmatched_symbols = 0
        for code, sheets in stock_margin_sheets.items():
            price = close_prices.get(code)
            if price is not None:
                total_margin_market_value_twd += sheets * 1000.0 * price
                matched_symbols += 1
            else:
                unmatched_symbols += 1

        if matched_symbols == 0 or total_margin_market_value_twd <= 0:
            last_error = f"Failed to match TWSE margin balances with closing prices on {date_iso}"
            continue

        ratio = (total_margin_market_value_twd / total_margin_loan_twd) * 100.0
        if not math.isfinite(ratio) or ratio <= 0:
            last_error = f"Computed non-finite TWSE margin ratio on {date_iso}"
            continue

        return (
            {
                "value_pct": round(ratio, 2),
                "as_of_date": date_iso,
                "is_fallback_previous_day": candidate_date < now_tpe,
                "status": "OK",
                "source": "TWSE Official API (MI_MARGN + MI_INDEX)",
                "diagnostics": {
                    "total_margin_loan_billion_twd": round(total_margin_loan_twd / 1e9, 2),
                    "total_margin_market_value_billion_twd": round(
                        total_margin_market_value_twd / 1e9, 2
                    ),
                    "matched_symbols": matched_symbols,
                    "unmatched_symbols": unmatched_symbols,
                },
            },
            date_iso,
            close_prices,
            taiex_close,
        )

    add_alert(
        alerts,
        "module_2_regime",
        "tw_margin_ratio",
        f"TWSE margin maintenance ratio unavailable after {max_lookback_days}d lookback. Last error: {last_error}",
    )
    return (
        {
            "value_pct": None,
            "as_of_date": None,
            "is_fallback_previous_day": None,
            "status": "DATA_UNAVAILABLE",
            "source": "TWSE Official API (MI_MARGN + MI_INDEX)",
            "diagnostics": None,
        },
        None,
        {},
        None,
    )


def parse_twse_bfi82u_day(bfi_json: dict[str, Any], date_iso: str) -> dict[str, Any] | None:
    """Parse one trading day of TWSE BFI82U into net institutional flows (unit: 100M TWD / 億台幣)."""
    fields = [str(f).strip() for f in bfi_json.get("fields", [])]
    rows = bfi_json.get("data", [])
    if not fields or not rows or "買賣差額" not in fields:
        return None
    diff_idx = fields.index("買賣差額")

    foreign_twd = 0.0
    trust_twd = 0.0
    dealer_twd = 0.0
    total_twd: float | None = None
    found_any = False

    for row in rows:
        if len(row) <= diff_idx:
            continue
        name = str(row[0]).strip()
        val = safe_float(row[diff_idx])
        if val is None:
            continue
        found_any = True
        if name.startswith("外資"):
            foreign_twd += val
        elif name == "投信":
            trust_twd += val
        elif name.startswith("自營商"):
            dealer_twd += val
        elif name == "合計":
            total_twd = val

    if not found_any:
        return None
    if total_twd is None:
        total_twd = foreign_twd + trust_twd + dealer_twd

    return {
        "date": date_iso,
        "foreign_net_100m_twd": round(foreign_twd / 1e8, 2),
        "trust_net_100m_twd": round(trust_twd / 1e8, 2),
        "dealer_net_100m_twd": round(dealer_twd / 1e8, 2),
        "total_net_100m_twd": round(total_twd / 1e8, 2),
    }


def fetch_tw_institutional_flows(
    alerts: list[dict[str, Any]],
    target_trading_days: int = 5,
    max_lookback_days: int = 18,
) -> dict[str, Any]:
    """Fetch latest 5 trading days of TWSE BFI82U institutional buy/sell net flows (億台幣)."""
    now_tpe = datetime.now(TAIPEI_TZ).date()
    session = requests.Session()
    session.headers.update(TWSE_HEADERS)

    history: list[dict[str, Any]] = []
    last_error: str | None = None

    for offset in range(max_lookback_days + 1):
        if len(history) >= target_trading_days:
            break
        candidate_date = now_tpe - timedelta(days=offset)
        if candidate_date.weekday() >= 5:
            continue

        date_param = candidate_date.strftime("%Y%m%d")
        date_iso = candidate_date.strftime("%Y-%m-%d")

        try:
            bfi_json = _get_json_with_retry(
                session,
                "https://www.twse.com.tw/rwd/zh/fund/BFI82U",
                params={"dayDate": date_param, "type": "day", "response": "json"},
            )
        except Exception as exc:  # noqa: BLE001
            last_error = f"TWSE BFI82U request failed on {date_iso}: {exc}"
            continue

        if bfi_json.get("stat") != "OK":
            last_error = f"TWSE BFI82U stat={bfi_json.get('stat')} on {date_iso}"
            continue

        parsed = parse_twse_bfi82u_day(bfi_json, date_iso)
        if parsed is not None:
            history.append(parsed)

    if not history:
        add_alert(
            alerts,
            "module_4_tw_flows",
            "tw_institutional_flows",
            f"TWSE BFI82U unavailable after {max_lookback_days}d lookback. Last error: {last_error}",
            severity="WARNING",
        )
        return {
            "unit": "100M_TWD (億台幣)",
            "status": "DATA_UNAVAILABLE",
            "as_of_date": None,
            "latest": None,
            "cumulative_5d_100m_twd": None,
            "foreign_consecutive_days": None,
            "history_5d": [],
            "source": "TWSE Official API (BFI82U)",
        }

    # Consecutive foreign net-buy (+) or net-sell (-) streak starting from most recent day
    streak = 0
    first_sign = 0
    for day_rec in history:
        f_val = day_rec["foreign_net_100m_twd"]
        if f_val == 0:
            break
        sign = 1 if f_val > 0 else -1
        if first_sign == 0:
            first_sign = sign
            streak = sign
        elif sign == first_sign:
            streak += sign
        else:
            break

    cum = {
        "trading_days_count": len(history),
        "foreign_net_100m_twd": round(sum(d["foreign_net_100m_twd"] for d in history), 2),
        "trust_net_100m_twd": round(sum(d["trust_net_100m_twd"] for d in history), 2),
        "dealer_net_100m_twd": round(sum(d["dealer_net_100m_twd"] for d in history), 2),
        "total_net_100m_twd": round(sum(d["total_net_100m_twd"] for d in history), 2),
    }

    return {
        "unit": "100M_TWD (億台幣)",
        "status": "OK",
        "as_of_date": history[0]["date"],
        "latest": history[0],
        "cumulative_5d_100m_twd": cum,
        "foreign_consecutive_days": streak,
        "history_5d": history,
        "source": "TWSE Official API (BFI82U)",
    }


def parse_fred_csv(csv_text: str) -> list[tuple[str, float]]:
    """Parse FRED CSV (`observation_date,<SERIES>`) dropping missing '.' observations."""
    rows: list[tuple[str, float]] = []
    reader = csv.reader(io.StringIO(csv_text))
    header = next(reader, None)
    if not header or len(header) < 2:
        return rows
    for row in reader:
        if len(row) < 2:
            continue
        obs_date = row[0].strip()
        val = safe_float(row[1])
        if obs_date and val is not None:
            rows.append((obs_date, val))
    return rows


def fetch_fred_credit_and_curves(alerts: list[dict[str, Any]]) -> dict[str, Any]:
    """Fetch keyless FRED CSV series for HY OAS credit spread and Treasury yield curves."""
    start_date = (datetime.now(timezone.utc).date() - timedelta(days=120)).isoformat()
    session = requests.Session()
    results: dict[str, Any] = {}

    for series_id, label in FRED_SERIES:
        url = "https://fred.stlouisfed.org/graph/fredgraph.csv"
        try:
            csv_text = _get_text_with_retry(
                session,
                url,
                params={"id": series_id, "cosd": start_date},
                timeout=15,
            )
            obs = parse_fred_csv(csv_text)
        except Exception as exc:  # noqa: BLE001
            add_alert(
                alerts,
                "module_3_global_macro",
                f"FRED:{series_id}",
                f"FRED CSV request failed: {exc}",
                severity="WARNING",
            )
            results[series_id] = {
                "series_id": series_id,
                "name": label,
                "value_pct": None,
                "as_of_date": None,
                "change_5obs_bps": None,
                "change_20obs_bps": None,
                "status": "DATA_UNAVAILABLE",
            }
            continue

        if not obs:
            add_alert(
                alerts,
                "module_3_global_macro",
                f"FRED:{series_id}",
                "FRED CSV returned no valid observations",
                severity="WARNING",
            )
            results[series_id] = {
                "series_id": series_id,
                "name": label,
                "value_pct": None,
                "as_of_date": None,
                "change_5obs_bps": None,
                "change_20obs_bps": None,
                "status": "DATA_UNAVAILABLE",
            }
            continue

        latest_date, latest_val = obs[-1]
        change_5_bps = (
            round((latest_val - obs[-6][1]) * 100.0, 1) if len(obs) >= 6 else None
        )
        change_20_bps = (
            round((latest_val - obs[-21][1]) * 100.0, 1) if len(obs) >= 21 else None
        )

        entry: dict[str, Any] = {
            "series_id": series_id,
            "name": label,
            "value_pct": round(latest_val, 3),
            "as_of_date": latest_date,
            "change_5obs_bps": change_5_bps,
            "change_20obs_bps": change_20_bps,
            "status": "OK",
        }
        if series_id == "BAMLH0A0HYM2":
            if latest_val >= 4.5:
                entry["stress_level"] = "STRESS"
            elif latest_val >= 3.5:
                entry["stress_level"] = "ELEVATED"
            else:
                entry["stress_level"] = "NORMAL"
        elif series_id in {"T10Y2Y", "T10Y3M"}:
            entry["is_inverted"] = latest_val < 0.0

        results[series_id] = entry

    return results


def compute_market_breadth_rotation(
    series_map: dict[str, pd.Series | None],
    alerts: list[dict[str, Any]],
) -> dict[str, Any]:
    """Compute relative strength ratios (RSP/SPY, SMH/SPY, XLU/SPY, XLP/SPY) and 5D/20D changes."""
    out: dict[str, Any] = {}

    for key, num_sym, den_sym, description in ROTATION_PAIRS:
        num_s = series_map.get(num_sym)
        den_s = series_map.get(den_sym)

        if num_s is None or den_s is None:
            add_alert(
                alerts,
                "module_5_breadth_rotation",
                key,
                f"Missing ETF price series for {num_sym}/{den_sym}",
                severity="WARNING",
            )
            out[key] = {
                "pair": f"{num_sym}/{den_sym}",
                "name": description,
                "as_of_date": None,
                "ratio": None,
                "change_5d_pct": None,
                "change_20d_pct": None,
                "dist_ma50_pct": None,
                "trend_20d": "DATA_UNAVAILABLE",
                "status": "DATA_UNAVAILABLE",
            }
            continue

        joined = pd.concat([num_s.rename("num"), den_s.rename("den")], axis=1).dropna()
        joined = joined[(joined["num"] > 0) & (joined["den"] > 0)]
        if joined.empty:
            out[key] = {
                "pair": f"{num_sym}/{den_sym}",
                "name": description,
                "as_of_date": None,
                "ratio": None,
                "change_5d_pct": None,
                "change_20d_pct": None,
                "dist_ma50_pct": None,
                "trend_20d": "DATA_UNAVAILABLE",
                "status": "DATA_UNAVAILABLE",
            }
            continue

        ratio_s = joined["num"] / joined["den"]
        latest_ratio = safe_float(ratio_s.iloc[-1])
        as_of_date = str(ratio_s.index[-1])

        change_5d_pct: float | None = None
        if len(ratio_s) >= 6 and latest_ratio is not None:
            ref5 = safe_float(ratio_s.iloc[-6])
            if ref5 is not None and ref5 > 0:
                change_5d_pct = round(((latest_ratio - ref5) / ref5) * 100.0, 2)

        change_20d_pct: float | None = None
        if len(ratio_s) >= 21 and latest_ratio is not None:
            ref20 = safe_float(ratio_s.iloc[-21])
            if ref20 is not None and ref20 > 0:
                change_20d_pct = round(((latest_ratio - ref20) / ref20) * 100.0, 2)

        dist_ma50_pct: float | None = None
        if len(ratio_s) >= 50 and latest_ratio is not None:
            ma50 = safe_float(ratio_s.tail(50).mean())
            if ma50 is not None and ma50 > 0:
                dist_ma50_pct = round(((latest_ratio - ma50) / ma50) * 100.0, 2)

        if change_20d_pct is None:
            trend_20d = "INSUFFICIENT_HISTORY"
        elif change_20d_pct > 0.5:
            trend_20d = "OUTPERFORMING"
        elif change_20d_pct < -0.5:
            trend_20d = "UNDERPERFORMING"
        else:
            trend_20d = "NEUTRAL"

        out[key] = {
            "pair": f"{num_sym}/{den_sym}",
            "name": description,
            "as_of_date": as_of_date,
            "ratio": round(latest_ratio, 4) if latest_ratio is not None else None,
            "change_5d_pct": change_5d_pct,
            "change_20d_pct": change_20d_pct,
            "dist_ma50_pct": dist_ma50_pct,
            "trend_20d": trend_20d,
            "status": "OK",
        }

    return out


def evaluate_market_regime(
    vix_quote: dict[str, Any],
    vix3m_quote: dict[str, Any],
    move_quote: dict[str, Any],
    tw_margin: dict[str, Any],
    alerts: list[dict[str, Any]],
) -> dict[str, Any]:
    """Evaluate deterministic circuit breaker rules + VIX/VIX3M term structure."""
    vix_val = safe_float(vix_quote.get("close"))
    vix3m_val = safe_float(vix3m_quote.get("close"))
    move_val = safe_float(move_quote.get("close"))
    margin_val = safe_float(tw_margin.get("value_pct"))

    vix_ratio: float | None = None
    vix_curve_state = "DATA_UNAVAILABLE"
    if vix_val is not None and vix3m_val is not None and vix3m_val > 0:
        vix_ratio = round(vix_val / vix3m_val, 4)
        if vix_ratio > 1.0:
            vix_curve_state = "BACKWARDATION"
        elif vix_ratio >= 0.95:
            vix_curve_state = "FLAT"
        else:
            vix_curve_state = "CONTANGO"

    red_triggers: list[str] = []
    yellow_triggers: list[str] = []
    missing_core: list[str] = []

    if vix_val is None:
        missing_core.append("^VIX")
    else:
        if vix_val >= 28.0:
            red_triggers.append(f"VIX ({vix_val}) >= 28.0")
        elif 20.0 <= vix_val < 28.0:
            yellow_triggers.append(f"20.0 <= VIX ({vix_val}) < 28.0")

    if margin_val is None:
        missing_core.append("tw_margin_ratio")
    else:
        if margin_val < 145.0:
            red_triggers.append(f"tw_margin_ratio ({margin_val}%) < 145.0%")
        elif 145.0 <= margin_val <= 160.0:
            yellow_triggers.append(f"145.0% <= tw_margin_ratio ({margin_val}%) <= 160.0%")

    if red_triggers:
        signal = "RED"
        action_label = "熔斷凍結 (CIRCUIT_BREAKER_FREEZE)"
        triggered_rules = red_triggers + yellow_triggers
    elif yellow_triggers:
        signal = "YELLOW"
        action_label = "警戒降速 (CAUTION_SLOWDOWN)"
        triggered_rules = yellow_triggers
    elif not missing_core and vix_val is not None and margin_val is not None:
        signal = "GREEN"
        action_label = "常態允許分批掛單 (NORMAL_TRANCHE_ALLOWED)"
        triggered_rules = [
            f"VIX ({vix_val}) < 20.0 AND tw_margin_ratio ({margin_val}%) > 160.0%"
        ]
    else:
        signal = "YELLOW"
        action_label = "警戒降速 - 核心指標缺失 (INCOMPLETE_REGIME_DATA)"
        triggered_rules = [f"MISSING_CORE_INDICATOR: {', '.join(missing_core)}"]
        add_alert(
            alerts,
            "module_2_regime",
            "market_regime_signal",
            f"Cannot verify GREEN regime due to missing core indicator(s): {', '.join(missing_core)}; defaulted safely to YELLOW",
            severity="WARNING",
        )

    return {
        "signal": signal,
        "action_label": action_label,
        "triggered_rules": triggered_rules,
        "indicators": {
            "vix": {
                "value": vix_val,
                "trading_date": vix_quote.get("trading_date"),
                "status": vix_quote.get("status"),
            },
            "vix3m": {
                "value": vix3m_val,
                "trading_date": vix3m_quote.get("trading_date"),
                "status": vix3m_quote.get("status"),
            },
            "vix_term_structure": {
                "ratio_vix_to_vix3m": vix_ratio,
                "state": vix_curve_state,
            },
            "move": {
                "value": move_val,
                "trading_date": move_quote.get("trading_date"),
                "status": move_quote.get("status"),
                "note": (
                    None
                    if move_quote.get("status") == "OK"
                    else "DATA_UNAVAILABLE (does not block regime calculation)"
                ),
            },
            "tw_margin_ratio": tw_margin,
        },
        "thresholds": {
            "red": "VIX >= 28.0 OR tw_margin_ratio < 145.0",
            "yellow": "(20.0 <= VIX < 28.0) OR (145.0 <= tw_margin_ratio <= 160.0)",
            "green": "VIX < 20.0 AND tw_margin_ratio > 160.0",
        },
    }


def validate_pool_allocation(
    pool_name: str,
    pool_data: dict[str, Any],
    alerts: list[dict[str, Any]],
    tolerance: float = 0.01,
) -> dict[str, Any]:
    cash_pct = safe_float(pool_data.get("cash_pct"))
    positions = pool_data.get("positions", [])

    if cash_pct is None:
        add_alert(
            alerts,
            "module_6_data_quality",
            f"{pool_name}.cash_pct",
            f"{pool_name}.cash_pct is missing or non-numeric",
            severity="CRITICAL",
        )

    if not isinstance(positions, list):
        add_alert(
            alerts,
            "module_6_data_quality",
            f"{pool_name}.positions",
            f"{pool_name}.positions must be a list",
            severity="CRITICAL",
        )
        positions = []

    positions_sum = 0.0
    invalid_position_found = False
    for idx, pos in enumerate(positions):
        if not isinstance(pos, dict):
            invalid_position_found = True
            add_alert(
                alerts,
                "module_6_data_quality",
                f"{pool_name}.positions[{idx}]",
                "Position entry is not a JSON object",
                severity="CRITICAL",
            )
            continue
        w = safe_float(pos.get("weight_pct"))
        if w is None:
            invalid_position_found = True
            add_alert(
                alerts,
                "module_6_data_quality",
                f"{pool_name}.positions[{idx}].weight_pct",
                "Position weight_pct is missing or non-numeric",
                severity="CRITICAL",
            )
            continue
        positions_sum += w

    total_pct: float | None = None
    is_valid = False
    if cash_pct is not None and not invalid_position_found:
        total_pct = round(cash_pct + positions_sum, 4)
        is_valid = abs(total_pct - 100.0) <= tolerance
        if not is_valid:
            add_alert(
                alerts,
                "module_6_data_quality",
                f"{pool_name}.allocation_sum",
                f"{pool_name} cash_pct ({cash_pct}) + positions ({positions_sum}) = {total_pct}%, outside 100.0% +- {tolerance}%",
                severity="CRITICAL",
            )

    return {
        "currency": pool_data.get("currency"),
        "cash_pct": cash_pct,
        "positions_count": len(positions),
        "positions_weight_sum_pct": round(positions_sum, 4) if not invalid_position_found else None,
        "total_allocation_pct": total_pct,
        "allocation_valid": is_valid,
        "positions": positions,
        "watchlist": pool_data.get("watchlist", []),
    }


def _fmt_val(val: Any, suffix: str = "") -> str:
    if val is None:
        return "N/A"
    return f"{val}{suffix}"


def _fmt_signed_pct(val: float | None) -> str:
    if val is None:
        return "N/A"
    sign = "+" if val > 0 else ""
    return f"{sign}{val:.2f}%"


def _fmt_signed_num(val: float | None, suffix: str = "") -> str:
    if val is None:
        return "N/A"
    sign = "+" if val > 0 else ""
    return f"{sign}{val:.2f}{suffix}"


def format_markdown_summary(snapshot: dict[str, Any]) -> str:
    """Render a comprehensive V3 Markdown dashboard suitable for $GITHUB_STEP_SUMMARY."""
    regime = snapshot["market_regime"]
    signal = regime["signal"]
    icon = {"RED": "🔴", "YELLOW": "🟡", "GREEN": "🟢"}.get(signal, "⚪")
    ind = regime["indicators"]
    vts = ind["vix_term_structure"]
    macro = snapshot["global_macro"]
    rot = snapshot["market_breadth_rotation"]
    arb = snapshot["arbitrage_2330_tsm"]
    pullback = snapshot["tw_market"]["taiex_pullback_analysis"]
    flows = snapshot["tw_market"]["institutional_flows"]
    portfolio = snapshot["portfolio_status"]
    alerts = snapshot["data_quality_alerts"]

    lines: list[str] = [
        f"## {icon} Daily Quant Snapshot (V3) — `{signal}`",
        f"- **Generated (UTC):** `{snapshot['generated_at_utc']}` | **Mode:** `{portfolio['strategy_mode']}`",
        f"- **Action:** {regime['action_label']}",
        f"- **Triggered Rules:** {', '.join(regime['triggered_rules']) or 'None'}",
        "",
        "### 1. Market Regime & Volatility Term Structure",
        "| Indicator | Value | Date | Status / Note |",
        "| --- | ---: | --- | --- |",
        f"| `^VIX` | {_fmt_val(ind['vix']['value'])} | {_fmt_val(ind['vix']['trading_date'])} | `{ind['vix']['status']}` |",
        f"| `^VIX3M` / Term Ratio | {_fmt_val(ind['vix3m']['value'])} ({_fmt_val(vts['ratio_vix_to_vix3m'])}) | {_fmt_val(ind['vix3m']['trading_date'])} | `{vts['state']}` |",
        f"| `^MOVE` | {_fmt_val(ind['move']['value'])} | {_fmt_val(ind['move']['trading_date'])} | `{ind['move']['status']}` |",
        f"| TWSE Margin Ratio | {_fmt_val(ind['tw_margin_ratio']['value_pct'], '%')} | {_fmt_val(ind['tw_margin_ratio']['as_of_date'])} | `{ind['tw_margin_ratio']['status']}` |",
        "",
        "### 2. Global Macro, Credit Spreads & Yield Curves",
        "| Asset / Benchmark | Close | 1D % | Dist MA200 | RSI(14) | Date |",
        "| --- | ---: | ---: | ---: | ---: | --- |",
    ]

    for sym, q in macro["equities"].items():
        tech = q.get("technicals") or {}
        lines.append(
            f"| `{sym}` ({q.get('name', sym)}) | {_fmt_val(q['close'])} | {_fmt_signed_pct(q['daily_change_pct'])} | "
            f"{_fmt_signed_pct(tech.get('dist_ma200_pct'))} | {_fmt_val(tech.get('rsi_14'))} | {_fmt_val(q['trading_date'])} |"
        )
    for group_key in ("rates_fx", "commodities_crypto"):
        for sym, q in macro[group_key].items():
            lines.append(
                f"| `{sym}` ({q.get('name', sym)}) | {_fmt_val(q['close'])} | {_fmt_signed_pct(q['daily_change_pct'])} | "
                f"— | — | {_fmt_val(q['trading_date'])} |"
            )

    lines.extend(
        [
            "",
            "| FRED Series | Latest (%) | 5-Obs (bps) | 20-Obs (bps) | Date | Signal |",
            "| --- | ---: | ---: | ---: | --- | --- |",
        ]
    )
    for sid, entry in macro["fred_credit_and_curves"].items():
        sig = entry.get("stress_level") or (
            "INVERTED" if entry.get("is_inverted") is True else ("NORMAL" if entry.get("is_inverted") is False else "N/A")
        )
        lines.append(
            f"| `{sid}` ({entry['name']}) | {_fmt_val(entry['value_pct'], '%')} | "
            f"{_fmt_signed_num(entry['change_5obs_bps'])} | {_fmt_signed_num(entry['change_20obs_bps'])} | "
            f"{_fmt_val(entry['as_of_date'])} | `{sig}` |"
        )

    lines.extend(
        [
            "",
            "### 3. Market Breadth & Sector Rotation",
            "| Pair | Ratio | 5D % | 20D % | Dist MA50 | 20D Trend |",
            "| --- | ---: | ---: | ---: | ---: | --- |",
        ]
    )
    for item in rot.values():
        lines.append(
            f"| `{item['pair']}` ({item['name']}) | {_fmt_val(item['ratio'])} | "
            f"{_fmt_signed_pct(item['change_5d_pct'])} | {_fmt_signed_pct(item['change_20d_pct'])} | "
            f"{_fmt_signed_pct(item['dist_ma50_pct'])} | `{item['trend_20d']}` |"
        )

    lines.extend(
        [
            "",
            "### 4. TW Market: Pullback, Institutional Flows & 2330/TSM Arbitrage",
            f"- **`^TWII`:** {_fmt_val(pullback['current_taiex'])} (`{_fmt_val(pullback['trading_date'])}`) | "
            f"Drawdown vs `49,822`: **{_fmt_signed_pct(pullback['current_drawdown_from_peak_pct'])}**",
            f"- **2330 vs TSM Premium/Discount:** **{_fmt_signed_pct(arb['premium_discount_pct'])}** "
            f"(2330: `{arb['tw_2330_close_twd']}` on `{arb['tw_trading_date']}` vs TSM Implied: `{arb['tsm_implied_twd']}` on `{arb['us_trading_date']}` | "
            f"`{arb['date_alignment_status']}` {'✅' if arb['is_same_trading_date'] else '⚠️'})",
        ]
    )

    if flows.get("status") == "OK" and flows.get("latest") and flows.get("cumulative_5d_100m_twd"):
        lat = flows["latest"]
        c5 = flows["cumulative_5d_100m_twd"]
        lines.extend(
            [
                f"- **TWSE Institutional Flows (`{flows['as_of_date']}`, 億台幣):** "
                f"外資 `{_fmt_signed_num(lat['foreign_net_100m_twd'])}` (5日累計 `{_fmt_signed_num(c5['foreign_net_100m_twd'])}`, 連續 `{flows['foreign_consecutive_days']:+d}` 日) | "
                f"投信 `{_fmt_signed_num(lat['trust_net_100m_twd'])}` | 自營 `{_fmt_signed_num(lat['dealer_net_100m_twd'])}` | "
                f"合計 `{_fmt_signed_num(lat['total_net_100m_twd'])}`",
            ]
        )

    lines.extend(
        [
            "",
            "### 5. Watchlist Technicals (MA50 / MA200 / RSI-14 / 52W DD)",
            "| Symbol | Close | 1D % | Dist MA50 | Dist MA200 | RSI(14) | 52W DD |",
            "| --- | ---: | ---: | ---: | ---: | ---: | ---: |",
        ]
    )
    for q in list(snapshot["tw_market"]["quotes"].values()) + list(snapshot["us_market"]["quotes"].values()):
        tech = q.get("technicals") or {}
        lines.append(
            f"| `{q['symbol']}` | {_fmt_val(q['close'])} | {_fmt_signed_pct(q['daily_change_pct'])} | "
            f"{_fmt_signed_pct(tech.get('dist_ma50_pct'))} | {_fmt_signed_pct(tech.get('dist_ma200_pct'))} | "
            f"{_fmt_val(tech.get('rsi_14'))} | {_fmt_signed_pct(tech.get('drawdown_from_52w_high_pct'))} |"
        )

    lines.extend(
        [
            "",
            "### 6. Portfolio & Data Quality Gate",
            f"- **TW Pool:** `{portfolio['tw_pool']['total_allocation_pct']}%` ({'✅ Valid' if portfolio['tw_pool']['allocation_valid'] else '❌ Invalid'}) | "
            f"**US Pool:** `{portfolio['us_pool']['total_allocation_pct']}%` ({'✅ Valid' if portfolio['us_pool']['allocation_valid'] else '❌ Invalid'}) | "
            f"**Alerts:** `{len(alerts)}`",
        ]
    )

    if alerts:
        lines.extend(["", "| Severity | Module | Item | Reason |", "| --- | --- | --- | --- |"])
        for alert in alerts:
            lines.append(
                f"| `{alert['severity']}` | `{alert['module']}` | `{alert['item']}` | {alert['reason']} |"
            )

    return "\n".join(lines) + "\n"


def write_github_step_summary(snapshot: dict[str, Any]) -> None:
    summary_path = os.environ.get("GITHUB_STEP_SUMMARY")
    if not summary_path:
        return
    with Path(summary_path).open("a", encoding="utf-8") as f:
        f.write(format_markdown_summary(snapshot))


def run_pipeline() -> dict[str, Any]:
    alerts: list[dict[str, Any]] = []
    generated_at_utc = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    today_tpe = datetime.now(TAIPEI_TZ).date()

    portfolio_state = load_portfolio_state(PORTFOLIO_STATE_PATH)
    tw_pool = portfolio_state.get("tw_pool", {})
    us_pool = portfolio_state.get("us_pool", {})

    tw_watchlist = list(dict.fromkeys(list(tw_pool.get("watchlist", [])) + DEFAULT_TW_WATCHLIST))
    us_watchlist = list(dict.fromkeys(list(us_pool.get("watchlist", [])) + DEFAULT_US_WATCHLIST))

    # Build unified yfinance fetch specifications (deduplicated)
    yf_specs: list[dict[str, Any]] = []
    seen_symbols: set[str] = set()

    def _register_spec(spec: dict[str, Any]) -> None:
        sym = spec["symbol"]
        if sym not in seen_symbols:
            seen_symbols.add(sym)
            yf_specs.append(spec)

    for sym in tw_watchlist:
        _register_spec({"symbol": sym, "module": "module_1_quotes", "period": "1y", "round_digits": 2, "include_technicals": True})
    _register_spec({"symbol": TAIEX_SYMBOL, "module": "module_1_quotes", "period": "1y", "round_digits": 2, "include_technicals": True})
    for sym in us_watchlist:
        _register_spec({"symbol": sym, "module": "module_1_quotes", "period": "1y", "round_digits": 2, "include_technicals": True})
    _register_spec({"symbol": FX_SYMBOL, "module": "module_1_quotes", "period": "1mo", "round_digits": 4})

    # Regime volatility tickers
    _register_spec({"symbol": VIX_SYMBOL, "module": "module_2_regime", "period": "1mo", "round_digits": 2})
    _register_spec({"symbol": VIX3M_SYMBOL, "module": "module_2_regime", "period": "1mo", "round_digits": 2, "severity_on_fail": "WARNING"})
    _register_spec({"symbol": MOVE_SYMBOL, "module": "module_2_regime", "period": "1mo", "round_digits": 2, "severity_on_fail": "WARNING"})

    # Global macro tickers
    for sym, label in MACRO_EQUITY_SYMBOLS.items():
        _register_spec({"symbol": sym, "module": "module_3_global_macro", "period": "1y", "round_digits": 2, "include_technicals": True, "label": label, "severity_on_fail": "WARNING"})
    for sym, (label, digits) in MACRO_RATES_FX_SYMBOLS.items():
        _register_spec({"symbol": sym, "module": "module_3_global_macro", "period": "3mo", "round_digits": digits, "label": label, "severity_on_fail": "WARNING"})
    for sym, (label, digits) in MACRO_COMMODITY_CRYPTO_SYMBOLS.items():
        _register_spec({"symbol": sym, "module": "module_3_global_macro", "period": "3mo", "round_digits": digits, "label": label, "severity_on_fail": "WARNING"})

    # Breadth & sector rotation ETFs
    for sym in ROTATION_ETFS:
        _register_spec({"symbol": sym, "module": "module_5_breadth_rotation", "period": "1y", "round_digits": 2, "severity_on_fail": "WARNING"})

    # Concurrent yfinance fetch
    yf_quotes, yf_series = fetch_yfinance_batch(yf_specs, alerts)

    # Fetch TWSE margin ratio + official TWSE closing prices (reconciles Yahoo .TW/^TWII EOD NaN lag)
    tw_margin, twse_date, twse_close_prices, twse_taiex_close = fetch_tw_margin_maintenance_ratio(
        alerts
    )
    for sym in list(tw_watchlist) + [TAIEX_SYMBOL]:
        yf_quotes[sym], yf_series[sym] = reconcile_tw_quote_with_twse(
            symbol=sym,
            quote=yf_quotes[sym],
            series=yf_series[sym],
            twse_date=twse_date,
            twse_close_prices=twse_close_prices,
            twse_taiex_close=twse_taiex_close,
            round_digits=2,
        )

    # --- Module 1: TW/US Quotes, Pullback, TSMC Target Zones & Arbitrage ---
    tw_quotes = {sym: yf_quotes[sym] for sym in tw_watchlist}
    taiex_quote = yf_quotes[TAIEX_SYMBOL]
    us_quotes = {sym: yf_quotes[sym] for sym in us_watchlist}
    fx_quote = yf_quotes[FX_SYMBOL]

    taiex_pullback_analysis = compute_taiex_pullback_analysis(
        taiex_quote=taiex_quote,
        peak_reference=tw_pool.get("taiex_peak_reference", 49822.0),
        pullback_scenarios=tw_pool.get("pullback_scenarios", [-0.32, -0.35, -0.40]),
        alerts=alerts,
    )
    tsmc_target_zone_analysis = compute_tsmc_target_zone_analysis(
        quote_2330=tw_quotes.get("2330.TW", {}),
        target_zones=tw_pool.get("tsmc_target_zones_twd"),
    )
    arbitrage_2330_tsm = compute_arbitrage_2330_tsm(
        quote_2330=tw_quotes.get("2330.TW", {}),
        quote_tsm=us_quotes.get("TSM", {}),
        quote_fx=fx_quote,
        alerts=alerts,
    )

    # --- Module 2: Deterministic Market Regime Circuit Breaker ---
    vix_quote = yf_quotes[VIX_SYMBOL]
    vix3m_quote = yf_quotes[VIX3M_SYMBOL]
    move_quote = yf_quotes[MOVE_SYMBOL]
    market_regime = evaluate_market_regime(vix_quote, vix3m_quote, move_quote, tw_margin, alerts)

    # --- Module 3: Global Macro & FRED Credit/Yield Curves ---
    fred_data = fetch_fred_credit_and_curves(alerts)
    global_macro = {
        "equities": {sym: yf_quotes[sym] for sym in MACRO_EQUITY_SYMBOLS},
        "rates_fx": {sym: yf_quotes[sym] for sym in MACRO_RATES_FX_SYMBOLS},
        "commodities_crypto": {sym: yf_quotes[sym] for sym in MACRO_COMMODITY_CRYPTO_SYMBOLS},
        "fred_credit_and_curves": fred_data,
    }

    # --- Module 4: TW Institutional Flows (TWSE BFI82U) ---
    tw_institutional_flows = fetch_tw_institutional_flows(alerts)

    # --- Module 5: Market Breadth & Sector Rotation ---
    market_breadth_rotation = compute_market_breadth_rotation(yf_series, alerts)

    # --- Module 6: Data Quality Gate (Staleness Guard & Portfolio Allocation) ---
    for sym, q in yf_quotes.items():
        check_staleness(sym, q.get("trading_date"), today_tpe, alerts)
    check_staleness("tw_margin_ratio", tw_margin.get("as_of_date"), today_tpe, alerts)
    check_staleness("tw_institutional_flows", tw_institutional_flows.get("as_of_date"), today_tpe, alerts)
    for sid, entry in fred_data.items():
        check_staleness(f"FRED:{sid}", entry.get("as_of_date"), today_tpe, alerts)

    tw_pool_status = validate_pool_allocation("tw_pool", tw_pool, alerts)
    tw_pool_status["tsmc_target_zones_twd"] = tw_pool.get("tsmc_target_zones_twd")

    us_pool_status = validate_pool_allocation("us_pool", us_pool, alerts)
    us_pool_status["tranche_plan"] = us_pool.get("tranche_plan")

    portfolio_status = {
        "strategy_mode": portfolio_state.get("strategy_mode"),
        "tw_pool": tw_pool_status,
        "us_pool": us_pool_status,
        "all_pools_allocation_valid": (
            tw_pool_status["allocation_valid"] and us_pool_status["allocation_valid"]
        ),
    }

    snapshot = {
        "schema_version": SCHEMA_VERSION,
        "generated_at_utc": generated_at_utc,
        "market_regime": market_regime,
        "global_macro": global_macro,
        "market_breadth_rotation": market_breadth_rotation,
        "tw_market": {
            "index": taiex_quote,
            "quotes": tw_quotes,
            "taiex_pullback_analysis": taiex_pullback_analysis,
            "tsmc_target_zone_analysis": tsmc_target_zone_analysis,
            "institutional_flows": tw_institutional_flows,
        },
        "us_market": {
            "quotes": us_quotes,
            "fx_usd_twd": fx_quote,
        },
        "arbitrage_2330_tsm": arbitrage_2330_tsm,
        "portfolio_status": portfolio_status,
        "data_quality_alerts": alerts,
    }

    OUTPUT_DIR.mkdir(parents=True, exist_ok=True)
    with OUTPUT_SNAPSHOT_PATH.open("w", encoding="utf-8") as f:
        json.dump(snapshot, f, ensure_ascii=False, indent=2)
        f.write("\n")

    write_github_step_summary(snapshot)

    return snapshot


def main() -> None:
    snapshot = run_pipeline()
    regime = snapshot["market_regime"]["signal"]
    alert_count = len(snapshot["data_quality_alerts"])
    print(
        f"Snapshot V{SCHEMA_VERSION} generated at {OUTPUT_SNAPSHOT_PATH} | "
        f"Regime: {regime} | Alerts: {alert_count}"
    )


if __name__ == "__main__":
    main()
