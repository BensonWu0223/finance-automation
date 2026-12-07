# 台美雙資金池量化自動化工程規格書 (V2 - Execution Ready)

- **專案名稱：** `finance-automation`
- **最後更新：** 2026-12-07
- **架構定位：** 本規格書專供 Python 數據預處理管線（GitHub Actions 每日自動執行）使用；新聞語意分析、SEC 申報解讀與 Gmail 排版寄信由 Gemini 雲端排程任務負責，不包含於本腳本內。

---

## 一、 核心資料結構 (`data/portfolio_state.json`)

系統管理兩個獨立 100% 資金池（互不混合加權），初始狀態為「現金觀望／橫盤追蹤模式」：

- **strategy_mode:** `"CASH_CONSOLIDATION_TRACKING"`
- **tw_pool (TWD):**
  - `cash_pct`: `100.0`
  - `positions`: `[]`
  - `watchlist`: `["2330.TW", "0050.TW", "00631L.TW"]`
  - `taiex_peak_reference`: `49822.0`
  - `pullback_scenarios`: `[-0.32, -0.35, -0.40]`
  - `tsmc_target_zones_twd`: `{"conservative": null, "aggressive": null}`
- **us_pool (USD):**
  - `cash_pct`: `100.0`
  - `positions`: `[]`
  - `watchlist`: `["TSM", "NVDA", "AVGO", "GOOG", "TSLA", "INTC", "BWXT"]`
  - `tranche_plan`: `[0.50, 0.30, 0.20]`

---

## 二、 Python 預處理管線 (`src/daily_pipeline.py`) 執行規格

腳本僅使用免費、免反爬蟲繞過的穩定公開資料源（`yfinance`、TWSE OpenAPI），嚴禁使用易遭封鎖的網頁爬蟲。

### 模組 1：市場報價與 2330 / TSM 跨市場折溢價計算
1. **抓取標的：**
   - 台股：`2330.TW`、`0050.TW`、`00631L.TW`、`^TWII`（加權指數）
   - 美股：`TSM`、`NVDA`、`AVGO`、`GOOG`、`TSLA`、`INTC`、`BWXT`
   - 匯率：`TWD=X`（USD/TWD 即期匯率）
2. **折溢價計算公式：**
   - `tsm_implied_twd = (TSM_close / 5.0) * USD_TWD_rate`
   - `premium_discount_pct = ((tsm_implied_twd - TW2330_close) / TW2330_close) * 100`
3. **時間戳記對齊防呆：** 必須同時輸出 `tw_trading_date` 與 `us_trading_date`，明確標示兩地收盤日是否為同一交易日（處理休市與時差）。
4. **大盤回檔區間計算：** 依據 `taiex_peak_reference`（`49,822`）計算 `-32%`、`-35%`、`-40%` 對應指數點位，以及當前 `^TWII` 距離各情境的百分比差距。

### 模組 2：確定性市場熔斷器 (Deterministic Market Regime Circuit Breaker)
抓取穩定公開指標並依下列硬性規則判定燈號（任一條件觸發即取最嚴重燈號）：
1. **指標來源：**
   - `^VIX`（Yahoo Finance）
   - `^MOVE`（Yahoo Finance 美債波動率，若缺失則標記 `DATA_UNAVAILABLE` 而不影響其他指標）
   - 台股大盤融資維持率（TWSE OpenAPI，若當日尚未公布則沿用前一交易日數值並標註日期）
2. **燈號判定邏輯：**
   - **RED (熔斷凍結)：** `VIX >= 28.0` OR `tw_margin_ratio < 145.0`
   - **YELLOW (警戒降速)：** `(20.0 <= VIX < 28.0)` OR `(145.0 <= tw_margin_ratio <= 160.0)`
   - **GREEN (常態允許分批掛單)：** `VIX < 20.0` AND `tw_margin_ratio > 160.0`

### 模組 3：數據品質預檢門檻 (Data Quality Gate)
1. **零靜默降級（No Silent Zero-Degradation）：** 任何 API 抓取失敗或回傳 `NaN` 時，禁止自動填入 `0` 或 `0.0`，必須填入 `null` 並在 `errors` 陣列記錄原因。
2. **資金池加總校驗：** 驗證 `tw_pool` 與 `us_pool` 的 `cash_pct + sum(positions.weight_pct) == 100.0`（允許 `±0.01` 浮點誤差）。

---

## 三、 輸出規範與雲端自動回寫 (`output/daily_quant_snapshot.json`)

1. **輸出檔案：** 每次執行覆寫產出 `output/daily_quant_snapshot.json`，結構需包含 `generated_at_utc`、`market_regime`、`tw_market`、`us_market`、`arbitrage_2330_tsm`、`portfolio_status` 與 `data_quality_alerts`。
2. **GitHub Actions 自動化 (`.github/workflows/daily_quant.yml`)：**
   - 排程時間：每週一至週五台灣時間 `07:00`（UTC `23:00` 前一日）。
   - 執行完 `python src/daily_pipeline.py` 後，自動執行 `git add output/daily_quant_snapshot.json && git commit -m "chore(data): update daily quant snapshot" && git push` 將最新數據寫回倉庫。
