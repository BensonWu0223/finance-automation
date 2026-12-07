#!/usr/bin/env python3
"""Daily Quant Snapshot Pipeline for TW/US Dual-Pool Portfolio.

Strictly follows docs/PORTFOLIO_SPEC.md (V2 - Execution Ready):
- Module 1: Market quotes (TW, US, FX), 2330 vs TSM ADR premium/discount,
            trading date alignment guard, TAIEX pullback scenarios, and
            TSMC target zone distance analysis.
- Module 2: Deterministic Market Regime Circuit Breaker (^VIX, ^MOVE,
            TWSE margin maintenance ratio -> RED / YELLOW / GREEN).
- Module 3: Data Quality Gate (no silent zero-degradation, staleness guard,
            portfolio pool allocation 100.0% +- 0.01% validation).
- Reporting: Automatic Markdown dashboard output to $GITHUB_STEP_SUMMARY
             when running inside GitHub Actions.
"""

from __future__ import annotations

import json
import math
import os
import time
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from typing import Any

import requests
import yfinance as yf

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
MOVE_SYMBOL = "^MOVE"

MAX_RETRIES = 3
RETRY_BASE_DELAY_SEC = 2.0
MAX_STALE_BUSINESS_DAYS = 5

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
    if value is None:
        return None
    if isinstance(value, bool):
        return None
    if isinstance(value, (int, float)):
        fval = float(value)
        return fval if math.isfinite(fval) else None
    if isinstance(value, str):
        cleaned = value.strip().replace(",", "")
        if not cleaned or cleaned in {"--", "-", "N/A", "nan", "NaN", "None", "null"}:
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


def add_alert(
    alerts: list[dict[str, Any]],
    module: str,
    item: str,
    reason: str,
    severity: str = "ERROR",
) -> None:
    alerts.append(
        {
            "module": module,
            "item": item,
            "severity": severity,
            "reason": reason,
        }
    )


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
            "module_3_staleness",
            item,
            (
                f"Data may be stale: latest trading_date is {trading_date} "
                f"({age} business days old vs {reference_date.isoformat()}, "
                f"threshold={max_business_days})"
            ),
            severity="WARNING",
        )


def load_portfolio_state(path: Path) -> dict[str, Any]:
    with path.open("r", encoding="utf-8") as f:
        return json.load(f)


def fetch_yfinance_quote(
    symbol: str,
    alerts: list[dict[str, Any]],
    module: str,
    round_digits: int = 2,
    severity_on_fail: str = "ERROR",
    max_retries: int = MAX_RETRIES,
    base_delay_sec: float = RETRY_BASE_DELAY_SEC,
) -> dict[str, Any]:
    """Fetch latest daily close, prev close, change %, and trading date with retry/backoff."""
    last_reason = "Unknown error"

    for attempt in range(1, max_retries + 1):
        try:
            ticker = yf.Ticker(symbol)
            hist = ticker.history(period="10d", interval="1d", auto_adjust=False)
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
                    last_row = valid_hist.iloc[-1]
                    close_val = safe_float(last_row["Close"])
                    if close_val is None:
                        last_reason = "Latest Close value is non-finite"
                        hist = None
                    else:
                        last_ts = valid_hist.index[-1]
                        trading_date = last_ts.strftime("%Y-%m-%d")

                        prev_close_val: float | None = None
                        daily_change_pct: float | None = None
                        if len(valid_hist) >= 2:
                            prev_close_val = safe_float(valid_hist.iloc[-2]["Close"])
                            if prev_close_val is not None and prev_close_val != 0.0:
                                daily_change_pct = round(
                                    ((close_val - prev_close_val) / prev_close_val) * 100.0,
                                    2,
                                )

                        return {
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

        if attempt < max_retries:
            time.sleep(base_delay_sec * (2 ** (attempt - 1)))

    add_alert(
        alerts,
        module,
        symbol,
        f"{last_reason} (after {max_retries} attempts)",
        severity=severity_on_fail,
    )
    return {
        "symbol": symbol,
        "close": None,
        "prev_close": None,
        "daily_change_pct": None,
        "trading_date": None,
        "status": "DATA_UNAVAILABLE",
    }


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
            # Negative means TAIEX needs to drop further to reach target;
            # 0 or positive means TAIEX is at or below target level.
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
            # Negative means 2330.TW needs to drop further to reach target price;
            # 0 or positive means 2330.TW is already at or below target price.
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

        # Table 0: 信用交易統計 (contains 融資金額(仟元) and 今日餘額)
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

        # Table 1: 融資融券彙總 (per-stock margin sheets; first 今日餘額 belongs to 融資)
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


def _extract_twse_close_prices(mi_index_json: dict[str, Any]) -> dict[str, float]:
    """Parse TWSE MI_INDEX JSON to map security code -> closing price (TWD)."""
    close_prices: dict[str, float] = {}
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
    return close_prices


def fetch_tw_margin_maintenance_ratio(
    alerts: list[dict[str, Any]],
    max_lookback_days: int = 10,
) -> dict[str, Any]:
    """Fetch TWSE MI_MARGN + MI_INDEX for the latest available trading day and compute market margin ratio.

    Formula:
        tw_margin_ratio = (sum(stock_margin_sheets * 1000 * close_price) / total_margin_loan_twd) * 100

    Falls back day-by-day up to `max_lookback_days` if today's data is not published yet.
    Never raises an unhandled exception; returns DATA_UNAVAILABLE on failure.
    """
    now_tpe = datetime.now(TAIPEI_TZ).date()
    session = requests.Session()
    session.headers.update(TWSE_HEADERS)

    last_error: str | None = None

    for offset in range(max_lookback_days + 1):
        candidate_date = now_tpe - timedelta(days=offset)
        # Skip Saturday (5) and Sunday (6)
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

        close_prices = _extract_twse_close_prices(index_json)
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

        return {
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
        }

    add_alert(
        alerts,
        "module_2_regime",
        "tw_margin_ratio",
        f"TWSE margin maintenance ratio unavailable after {max_lookback_days}d lookback. Last error: {last_error}",
    )
    return {
        "value_pct": None,
        "as_of_date": None,
        "is_fallback_previous_day": None,
        "status": "DATA_UNAVAILABLE",
        "source": "TWSE Official API (MI_MARGN + MI_INDEX)",
        "diagnostics": None,
    }


def evaluate_market_regime(
    vix_quote: dict[str, Any],
    move_quote: dict[str, Any],
    tw_margin: dict[str, Any],
    alerts: list[dict[str, Any]],
) -> dict[str, Any]:
    """Evaluate deterministic circuit breaker rules from Section 2 of PORTFOLIO_SPEC.md.

    - RED:    VIX >= 28.0 OR tw_margin_ratio < 145.0
    - YELLOW: (20.0 <= VIX < 28.0) OR (145.0 <= tw_margin_ratio <= 160.0)
    - GREEN:  VIX < 20.0 AND tw_margin_ratio > 160.0
    """
    vix_val = safe_float(vix_quote.get("close"))
    move_val = safe_float(move_quote.get("close"))
    margin_val = safe_float(tw_margin.get("value_pct"))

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
        # Cannot confirm GREEN because required indicator(s) are unavailable.
        # Degrade safely to YELLOW (never falsely report GREEN).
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
            "module_3_data_quality",
            f"{pool_name}.cash_pct",
            f"{pool_name}.cash_pct is missing or non-numeric",
            severity="CRITICAL",
        )

    if not isinstance(positions, list):
        add_alert(
            alerts,
            "module_3_data_quality",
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
                "module_3_data_quality",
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
                "module_3_data_quality",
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
                "module_3_data_quality",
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


def format_markdown_summary(snapshot: dict[str, Any]) -> str:
    """Render a compact Markdown dashboard suitable for $GITHUB_STEP_SUMMARY."""
    regime = snapshot["market_regime"]
    signal = regime["signal"]
    icon = {"RED": "🔴", "YELLOW": "🟡", "GREEN": "🟢"}.get(signal, "⚪")
    ind = regime["indicators"]
    arb = snapshot["arbitrage_2330_tsm"]
    pullback = snapshot["tw_market"]["taiex_pullback_analysis"]
    tsmc_zones = snapshot["tw_market"]["tsmc_target_zone_analysis"]
    portfolio = snapshot["portfolio_status"]
    alerts = snapshot["data_quality_alerts"]

    lines: list[str] = [
        f"## {icon} Daily Quant Snapshot — `{signal}`",
        f"- **Generated (UTC):** `{snapshot['generated_at_utc']}`",
        f"- **Strategy Mode:** `{portfolio['strategy_mode']}`",
        f"- **Action:** {regime['action_label']}",
        f"- **Triggered Rules:** {', '.join(regime['triggered_rules']) or 'None'}",
        "",
        "### 1. Market Regime Indicators",
        "| Indicator | Value | Date | Status |",
        "| --- | ---: | --- | --- |",
        f"| `^VIX` | {_fmt_val(ind['vix']['value'])} | {_fmt_val(ind['vix']['trading_date'])} | `{ind['vix']['status']}` |",
        f"| `^MOVE` | {_fmt_val(ind['move']['value'])} | {_fmt_val(ind['move']['trading_date'])} | `{ind['move']['status']}` |",
        f"| TWSE Margin Ratio | {_fmt_val(ind['tw_margin_ratio']['value_pct'], '%')} | {_fmt_val(ind['tw_margin_ratio']['as_of_date'])} | `{ind['tw_margin_ratio']['status']}` |",
        "",
        "### 2. 2330.TW vs TSM ADR Arbitrage",
        "| Metric | Value |",
        "| --- | --- |",
        f"| `2330.TW` Close | {_fmt_val(arb['tw_2330_close_twd'], ' TWD')} (`{_fmt_val(arb['tw_trading_date'])}`) |",
        f"| `TSM` ADR Close | {_fmt_val(arb['tsm_adr_close_usd'], ' USD')} (`{_fmt_val(arb['us_trading_date'])}`) |",
        f"| `USD/TWD` (`TWD=X`) | {_fmt_val(arb['usd_twd_rate'])} (`{_fmt_val(arb['fx_trading_date'])}`) |",
        f"| TSM Implied TWD | {_fmt_val(arb['tsm_implied_twd'], ' TWD')} |",
        f"| Premium / Discount | **{_fmt_signed_pct(arb['premium_discount_pct'])}** |",
        f"| Date Alignment | `{arb['date_alignment_status']}` {'✅' if arb['is_same_trading_date'] else '⚠️'} |",
        "",
        "### 3. TAIEX Pullback Tracker (`^TWII`)",
        f"- **Current `^TWII`:** {_fmt_val(pullback['current_taiex'])} (`{_fmt_val(pullback['trading_date'])}`) | "
        f"**Peak Ref:** {_fmt_val(pullback['peak_reference'])} | "
        f"**Current Drawdown:** {_fmt_signed_pct(pullback['current_drawdown_from_peak_pct'])}",
        "",
        "| Scenario | Target Index | Gap from Current | Reached |",
        "| ---: | ---: | ---: | --- |",
    ]

    for sc in pullback.get("scenarios", []):
        reached_str = "✅ Yes" if sc["target_reached"] else ("No" if sc["target_reached"] is False else "N/A")
        lines.append(
            f"| {sc['drawdown_pct']:.0f}% | {sc['target_index_level']:,.2f} | "
            f"{_fmt_signed_pct(sc['gap_to_target_pct'])} | {reached_str} |"
        )

    lines.extend(
        [
            "",
            "### 4. TSMC Target Zones (`2330.TW`)",
            "| Tier | Target (TWD) | Gap from Current | Reached |",
            "| --- | ---: | ---: | --- |",
        ]
    )
    for tier in ("conservative", "aggressive"):
        z = tsmc_zones["zones"][tier]
        reached_str = "✅ Yes" if z["target_reached"] else ("No" if z["target_reached"] is False else "Not set")
        lines.append(
            f"| `{tier}` | {_fmt_val(z['target_price_twd'])} | "
            f"{_fmt_signed_pct(z['gap_to_target_pct'])} | {reached_str} |"
        )

    lines.extend(
        [
            "",
            "### 5. Portfolio & Data Quality Gate",
            f"- **TW Pool Allocation:** `{portfolio['tw_pool']['total_allocation_pct']}%` "
            f"({'✅ Valid' if portfolio['tw_pool']['allocation_valid'] else '❌ Invalid'})",
            f"- **US Pool Allocation:** `{portfolio['us_pool']['total_allocation_pct']}%` "
            f"({'✅ Valid' if portfolio['us_pool']['allocation_valid'] else '❌ Invalid'})",
            f"- **Data Quality Alerts:** `{len(alerts)}`",
        ]
    )

    if alerts:
        lines.extend(
            [
                "",
                "| Severity | Module | Item | Reason |",
                "| --- | --- | --- | --- |",
            ]
        )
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

    # Ensure required watchlist symbols are included in stable order without duplicates
    tw_watchlist = list(dict.fromkeys(list(tw_pool.get("watchlist", [])) + DEFAULT_TW_WATCHLIST))
    us_watchlist = list(dict.fromkeys(list(us_pool.get("watchlist", [])) + DEFAULT_US_WATCHLIST))

    # --- Module 1: Quotes, Pullback, TSMC Target Zones & Arbitrage ---
    tw_quotes = {
        sym: fetch_yfinance_quote(sym, alerts, "module_1_quotes", round_digits=2)
        for sym in tw_watchlist
    }
    taiex_quote = fetch_yfinance_quote(TAIEX_SYMBOL, alerts, "module_1_quotes", round_digits=2)

    us_quotes = {
        sym: fetch_yfinance_quote(sym, alerts, "module_1_quotes", round_digits=2)
        for sym in us_watchlist
    }
    fx_quote = fetch_yfinance_quote(FX_SYMBOL, alerts, "module_1_quotes", round_digits=4)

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
    vix_quote = fetch_yfinance_quote(VIX_SYMBOL, alerts, "module_2_regime", round_digits=2)
    move_quote = fetch_yfinance_quote(
        MOVE_SYMBOL,
        alerts,
        "module_2_regime",
        round_digits=2,
        severity_on_fail="WARNING",
    )
    tw_margin = fetch_tw_margin_maintenance_ratio(alerts)
    market_regime = evaluate_market_regime(vix_quote, move_quote, tw_margin, alerts)

    # --- Module 3: Data Quality Gate (Staleness Guard & Portfolio Allocation Validation) ---
    for sym, q in tw_quotes.items():
        check_staleness(sym, q.get("trading_date"), today_tpe, alerts)
    check_staleness(TAIEX_SYMBOL, taiex_quote.get("trading_date"), today_tpe, alerts)
    for sym, q in us_quotes.items():
        check_staleness(sym, q.get("trading_date"), today_tpe, alerts)
    check_staleness(FX_SYMBOL, fx_quote.get("trading_date"), today_tpe, alerts)
    check_staleness(VIX_SYMBOL, vix_quote.get("trading_date"), today_tpe, alerts)
    check_staleness(MOVE_SYMBOL, move_quote.get("trading_date"), today_tpe, alerts)
    check_staleness("tw_margin_ratio", tw_margin.get("as_of_date"), today_tpe, alerts)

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
        "generated_at_utc": generated_at_utc,
        "market_regime": market_regime,
        "tw_market": {
            "index": taiex_quote,
            "quotes": tw_quotes,
            "taiex_pullback_analysis": taiex_pullback_analysis,
            "tsmc_target_zone_analysis": tsmc_target_zone_analysis,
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
        f"Snapshot generated at {OUTPUT_SNAPSHOT_PATH} | "
        f"Regime: {regime} | Alerts: {alert_count}"
    )


if __name__ == "__main__":
    main()
