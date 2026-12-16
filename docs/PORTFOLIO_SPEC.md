# 台美雙資金池量化自動化工程規格書 (V4 - Backtest-Calibrated Execution Ready)

- **專案名稱：** `finance-automation`
- **最後更新：** 2026-12-16
- **版本演進：** V3（國際總經＋FRED 信用＋TWSE 法人＋廣度輪動＋技術位階）→ V4（10 年歷史回測校準版）→ **V4.2（台美雙池獨立 4 格出手清單：台股外資籌碼與美股 HY OAS 信用利差完全解耦，各自獨立計分與亮燈）**
- **架構定位：** 本規格書專供 Python 數據預處理管線（GitHub Actions 每日自動執行）使用；新聞語意分析、SEC 申報解讀、X 社群情緒對照、多空正反辯論與金字塔三層白話早報投遞由 Antigravity「國際金融每日早報」自動化任務負責。

---

## 一、 核心資料結構 (`data/portfolio_state.json`)

系統管理兩個獨立 100% 資金池（互不混合加權），依 10 年真實歷史回測（2016–2026）校準回檔區間與波動率目標：

- **strategy_mode:** `"CASH_CONSOLIDATION_TRACKING"`
- **tw_pool (TWD):**
  - `cash_pct`: `100.0`
  - `positions`: `[]`
  - `watchlist`: `["2330.TW", "0050.TW"]`
  - `leveraged_symbols`: `[]`（若加入槓桿標的，`YELLOW` / `RED` 期間強制鎖定建議倉位為 `0%`）
  - `taiex_peak_reference`: `49822.0`
  - `pullback_scenarios`: `[-0.15, -0.22, -0.30]`（回測校準：過去 10 年 `^TWII` 最深 `-31.63%`，原 `-32%/-35%/-40%` 為 0 次觸發）
  - `tranche_plan`: `[0.50, 0.30, 0.20]`
  - `vol_target_annual_pct`: `18.0`（回測驗證於 `0050.TW`/`2330.TW` 將最大回撤砍半、夏普提升至 `1.30`）
  - `tsmc_target_zones_twd`: `{"conservative": null, "aggressive": null}`
- **us_pool (USD):**
  - `cash_pct`: `100.0`
  - `positions`: `[]`
  - `watchlist`: `["TSM", "NVDA", "AVGO", "GOOG", "TSLA", "INTC", "BWXT"]`
  - `pullback_scenarios`: `[-0.20, -0.30, -0.40]`（回測校準：高波動半導體／科技股甜蜜擊球區）
  - `tranche_plan`: `[0.50, 0.30, 0.20]`
  - `vol_target_annual_pct`: `20.0`

---

## 二、 Python 預處理管線 (`src/daily_pipeline.py`) 執行規格

腳本僅使用免費、免 API Key、免反爬蟲繞過的穩定公開資料源（`yfinance`、TWSE 官方 JSON API、TAIFEX OpenAPI、FRED 公開 CSV），並內建並發抓取與重試退避。

### 模組 1：台美市場報價、技術位階、估值錨點與財報日曆 (V4 強化)
1. **抓取標的（`period="1y"`）：** 台股（`2330.TW`, `0050.TW`, `^TWII`，自動以 TWSE `MI_INDEX` 官方收盤價校準 Yahoo 凌晨 `NaN` 落差）、美股（`TSM`, `NVDA`, `AVGO`, `GOOG`, `TSLA`, `INTC`, `BWXT`）、匯率（`TWD=X`）。
2. **折溢價與日期對齊：** 計算 `2330` vs `TSM` 折溢價並嚴格標示 `is_same_trading_date`。
3. **技術位階：** `MA50` / `MA200` 乖離率、`RSI(14)`、距 52 週高點回撤、20 日年化實現波動率（`realized_vol_20d_pct`）。
4. **估值錨點與財報日曆（V4 新增）：** 對觀察清單個股抓取 `forward_pe`、`trailing_pe`、`revenue_growth_pct`、`next_earnings_date`、`days_to_earnings`、`earnings_within_14d`，並產出統一 `upcoming_earnings_14d` 提醒清單（缺失填 `null`，不得中斷腳本）。

### 模組 2：確定性市場熔斷器與波動率歷史百分位 (V4 校準)
1. **核心指標：** `^VIX`、`^VIX3M`（計算 `VIX/VIX3M` 期限結構 `CONTANGO`/`FLAT`/`BACKWARDATION`）、`^MOVE`、TWSE 大盤融資維持率。
2. **1 年歷史百分位與 5 日急變警示（V4 新增）：** 對 `^VIX`、`^MOVE`、`^TNX`、`DX-Y.NYB`、`JPY=X` 與 FRED `BAMLH0A0HYM2` 計算 **1 年百分位（`percentile_1y_pct`, 0–100）** 與 **5 日變化率／基點變化**；當 `^VIX` 5 日飆升 `>= +25%` 或 `HY OAS` 5 日擴大 `>= +40 bps` 時觸發 `rapid_spike_alert: true`。
3. **回測校準後燈號實戰定義：**
   - **RED (`VIX >= 28.0` OR `tw_margin_ratio < 145.0`)：** **禁開槓桿＋黃金分批準備窗**（歷史回測顯示恐慌倒掛期間清倉最容易砍在低點，反之半年勝率約 90%；嚴禁碰槓桿 ETF、禁止一次重倉，靜待 `VIX/VIX3M < 1.0` 退出倒掛啟動分批買進）。
   - **YELLOW (`20.0 <= VIX < 28.0` OR `145.0 <= tw_margin_ratio <= 160.0`)：** **警戒降速＋波動控倉**（禁買槓桿 ETF，若大盤或個股達校準回檔區間且 `VIX/VIX3M < 1.0`，僅允許依波動率上限小批進場）。
   - **GREEN (`VIX < 20.0` AND `tw_margin_ratio > 160.0`)：** **常態趨勢持有＋正常分批**（按波動率目標與分批計畫執行）。

### 模組 3：國際總經、FRED 信用利差與殖利率曲線
- 跨市場基準（`^GSPC`, `^NDX`, `^SOX`, `^TNX`, `DX-Y.NYB`, `JPY=X`, `GC=F`, `CL=F`, `BTC-USD`）＋ FRED 公開 CSV（`BAMLH0A0HYM2`, `T10Y2Y`, `T10Y3M`，含 1 年歷史百分位與 5/20 日 bps 變化）。

### 模組 4：台股現貨三大法人 + TAIFEX 期貨與選擇權籌碼 (V4 強化)
1. **TWSE 三大法人現貨 (`BFI82U`)：** 外資、投信、自營商最新單日＋近 5 日累計（億台幣）＋外資連續買賣超天數。
2. **TAIFEX 期交所衍生品籌碼（V4 新增，免費官方 OpenAPI）：**
   - `MarketDataOfMajorInstitutionalTradersDetailsOfFuturesContractsBytheDate`：抓取「臺股期貨（TX）」**外資及陸資未平倉淨口數**（`foreign_tx_net_oi`）、單日淨變動（`foreign_tx_net_vol`），以及投信／自營商未平倉淨口數對照。
   - `PutCallRatio`：抓取臺指選擇權 **Put/Call 未平倉比 (`put_call_oi_ratio_pct`)**、成交量比及近 5 日變化。

### 模組 5：市場廣度與板塊資金輪動
- `RSP/SPY`、`SMH/SPY`、`XLU/SPY`、`XLP/SPY` 相對強弱比值與 5D/20D 動能。

### 模組 6：確定性資金進場、台美雙池獨立 4 格出手清單與波動率控倉引擎 (`entry_action_engine` + `entry_checklist`，V4.2 強化)
- **台股池進場訊號 (`entry_checklist.tw`)：** 獨立評估 4 項條件：① 台股大盤達 `-15% / -22% / -30%` 校準回檔區間、② 恐慌曲線未倒掛（`VIX/VIX3M < 1.0`）、③ 台股外資現貨停止連續重賣（非連賣 `>= 3` 天）、④ 台股觀察股無 3 天內即刻財報。紅燈警戒條件為 `VIX >= 28` OR `tw_margin_ratio < 145%` OR `VIX/VIX3M >= 1.0`。同步輸出各標的 `18%` 波動率校準上限（`vol_targeted_max_weight_pct`）。
- **美股池進場訊號 (`entry_checklist.us`)：** 完全不受台股外資與台股融資維持率干擾，獨立評估 4 項條件：① 美股觀察股達 `-20% / -30% / -40%` 校準甜區、② 恐慌曲線未倒掛（`VIX/VIX3M < 1.0`）、③ 美股高收益債信用利差未急飆（`HY OAS < 4.5%` 且 5 日擴大 `< +40 bps`）、④ 美股觀察股無 3 天內即刻財報。美股警戒條件為 `VIX >= 28` OR `VIX/VIX3M >= 1.0` OR `HY OAS` 進入 `STRESS`／急飆。同步輸出各標的 `20%` 波動率校準上限與 14 天財報提醒。

### 模組 7：數據品質預檢門檻 (Data Quality Gate)
- 零靜默補零（缺值一律 `null` 並記錄於 `data_quality_alerts`）、5 個工作天新鮮度防呆、雙資金池 `100.0% ± 0.01%` 校驗。
