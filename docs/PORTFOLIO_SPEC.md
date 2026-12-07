# 台美雙資金池量化自動化工程規格書 (V3 - Global Macro & Flows Ready)

- **專案名稱：** `finance-automation`
- **最後更新：** 2026-12-08
- **版本演進：** V2（雙池報價＋2330/TSM 折溢價＋市場熔斷器）→ **V3（新增國際總經／信用利差／台股三大法人籌碼／技術位階與超賣指標／市場廣度與資金輪動）**
- **架構定位：** 本規格書專供 Python 數據預處理管線（GitHub Actions 每日自動執行）使用；新聞語意分析、SEC 申報解讀、多空正反辯論與早報投遞由 Antigravity「國際金融每日早報」自動化任務負責。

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

腳本僅使用免費、免 API Key、免反爬蟲繞過的穩定公開資料源（`yfinance`、TWSE 官方 JSON API、FRED 公開 CSV），嚴禁使用易遭封鎖的網頁爬蟲，並內建輕量重試與指數退避（Retry + Backoff）。

### 模組 1：台美市場報價、2330 / TSM 折溢價與目標位階追蹤
1. **抓取標的（`period="1y"`，同時支援技術位階計算）：**
   - 台股：`2330.TW`、`0050.TW`、`00631L.TW`、`^TWII`（加權指數）
   - 美股：`TSM`、`NVDA`、`AVGO`、`GOOG`、`TSLA`、`INTC`、`BWXT`
   - 匯率：`TWD=X`（USD/TWD 即期匯率）
2. **折溢價計算公式：**
   - `tsm_implied_twd = (TSM_close / 5.0) * USD_TWD_rate`
   - `premium_discount_pct = ((tsm_implied_twd - TW2330_close) / TW2330_close) * 100`
3. **時間戳記對齊防呆：** 同時輸出 `tw_trading_date` 與 `us_trading_date`，明確標示 `is_same_trading_date`（處理休市與時差）。
4. **大盤回檔與台積電目標區間計算：**
   - 依據 `taiex_peak_reference`（`49,822`）計算 `-32%`、`-35%`、`-40%` 目標指數點位與距離現價差距。
   - 依據 `tsmc_target_zones_twd`（`conservative` / `aggressive`）計算 `2330.TW` 距離買進區間百分比與達標狀態（未設定則填 `null`）。
5. **技術位階與超賣指標（V3 新增）：**
   - 對 `^TWII`、台股觀察清單、美股觀察清單與美股基準指數計算：`MA50` 與乖離率（`dist_ma50_pct`）、`MA200` 與乖離率（`dist_ma200_pct`）、`RSI(14)`（Wilder 平滑）、距 52 週高點回撤（`drawdown_from_52w_high_pct`）與 20 日年化實現波動率（`realized_vol_20d_pct`）。

### 模組 2：確定性市場熔斷器 (Deterministic Market Regime Circuit Breaker)
抓取穩定公開指標並依下列硬性規則判定燈號（任一條件觸發即取最嚴重燈號）：
1. **核心指標來源：**
   - `^VIX`（Yahoo Finance）
   - `^MOVE`（Yahoo Finance 美債波動率，若缺失則標記 `DATA_UNAVAILABLE` 而不影響其他指標）
   - 台股大盤融資維持率（TWSE 官方 `MI_MARGN` + `MI_INDEX`，若當日尚未公布則回溯前一交易日並標註日期）
2. **恐慌期限結構輔助（V3 新增）：**
   - `^VIX3M`（3 個月隱含波動率），計算 `vix_term_structure_ratio = ^VIX / ^VIX3M`；標註 `CONTANGO`（`< 0.95`）、`FLAT`（`0.95–1.00`）或 `BACKWARDATION`（`> 1.00`，代表短期真恐慌／踩踏）。
3. **燈號判定邏輯：**
   - **RED (熔斷凍結)：** `VIX >= 28.0` OR `tw_margin_ratio < 145.0`
   - **YELLOW (警戒降速)：** `(20.0 <= VIX < 28.0)` OR `(145.0 <= tw_margin_ratio <= 160.0)`
   - **GREEN (常態允許分批掛單)：** `VIX < 20.0` AND `tw_margin_ratio > 160.0`

### 模組 3：國際總經、信用利差與殖利率曲線 (V3 新增 — `global_macro`)
1. **跨市場基準與宏觀資產（`yfinance`）：**
   - 美股基準：`^GSPC`（S&P 500）、`^NDX`（Nasdaq 100）、`^SOX`（費城半導體指數）
   - 利率與匯率：`^TNX`（美債 10 年殖利率）、`DX-Y.NYB`（美元指數 DXY）、`JPY=X`（美元兌日圓）
   - 避險與流動性商品：`GC=F`（黃金）、`CL=F`（WTI 原油）、`BTC-USD`（比特幣邊際流動性風向）
2. **機構級信用利差與殖利率曲線（FRED 免金鑰公開 CSV）：**
   - `BAMLH0A0HYM2`：ICE BofA 美國高收益債利差（HY OAS，單位 `%`，並計算 5 日與 20 日變動 bps 與壓力狀態標記：`< 3.5%` 正常、`3.5%–4.5%` 留意、`>= 4.5%` 信用壓力）
   - `T10Y2Y`：美國 10 年減 2 年公債殖利率利差（倒掛判斷 `< 0`）
   - `T10Y3M`：美國 10 年減 3 個月公債殖利率利差（倒掛判斷 `< 0`）

### 模組 4：台股三大法人籌碼流向 (V3 新增 — `tw_market.institutional_flows`)
- 來源：TWSE 官方 `https://www.twse.com.tw/rwd/zh/fund/BFI82U`
- 抓取最近 **5 個交易日**的外資及陸資、投信、自營商（自行＋避險合計）與三大法人合計買賣超金額（單位：億元台幣），輸出：
  - 最新交易日明細（`latest_date`、`foreign_billion_twd`、`trust_billion_twd`、`dealer_billion_twd`、`total_billion_twd`）
  - 近 5 日累積買賣超（`cumulative_5d_billion_twd`）與外資連續買／賣超天數（`foreign_consecutive_days`）。

### 模組 5：市場廣度與板塊資金輪動 (V3 新增 — `market_breadth_rotation`)
- 透過 `yfinance` 抓取 `SPY`、`RSP`、`SMH`、`XLU`、`XLP`，計算三組機構級相對強弱比值與其 **5 日／20 日變化率**：
  - `rsp_vs_spy`（等權重 vs. 市值加權：衡量大盤廣度健康度）
  - `smh_vs_spy`（半導體 vs. 大盤：衡量 AI／半導體主軸強弱）
  - `xlu_vs_spy` 與 `xlp_vs_spy`（公用事業／必需消費 vs. 大盤：偵測資金是否轉入防禦避險）

### 模組 6：數據品質預檢門檻 (Data Quality Gate)
1. **零靜默降級（No Silent Zero-Degradation）：** 任何 API 抓取失敗或回傳 `NaN` 時，禁止自動填入 `0` 或 `0.0`，必須填入 `null` 並在 `data_quality_alerts` 記錄原因。
2. **資料新鮮度防呆（Staleness Guard）：** 任何主要市場報價或總經指標之交易日距今超過 5 個工作天時，寫入 `WARNING` 警示。
3. **資金池加總校驗：** 驗證 `tw_pool` 與 `us_pool` 的 `cash_pct + sum(positions.weight_pct) == 100.0`（允許 `±0.01` 浮點誤差）。

---

## 三、 輸出規範與自動化接力

1. **輸出檔案：** 每次執行覆寫產出 `output/daily_quant_snapshot.json`，結構包含 `schema_version` (`"3.0"`)、`generated_at_utc`、`market_regime`、`global_macro`、`market_breadth_rotation`、`tw_market`、`us_market`、`arbitrage_2330_tsm`、`portfolio_status` 與 `data_quality_alerts`。
2. **GitHub Actions 自動化 (`.github/workflows/daily_quant.yml`)：**
   - 排程時間：每週一至週五台灣時間 `07:00`（UTC `23:00` 前一日）。
   - 執行 `python src/daily_pipeline.py` 後，自動渲染 `$GITHUB_STEP_SUMMARY` Markdown 儀表板，並於檔案有變更時回寫 `output/daily_quant_snapshot.json` 至 `main`。
3. **下游早報投遞 (`src/deliver_to_gmail_folder.py`)：**
   - 搭配 Antigravity「國際金融每日早報」自動化排程，每日 07:20 同步快照、彙整 24h 國際財經新聞／SEC 申報與多空正反辯論，以 IMAP APPEND 直接投遞至 Gmail「每日早報」資料夾（正式未讀信件、不進草稿）。
