
# 🔍 AUDIT BÁO CÁO RỦI RO DANH MỤC TRƯỚC KHI NÂNG CẤP (BEFORE AUDIT)
**Dự án:** Quant Multi-Strategy Trading Engine (Binance & Bybit)  
**Thời điểm thực hiện:** 2026-10-09  
**Vai trò:** Senior Quant Engineer & Portfolio Risk Manager  

---

## 1. Tổng quan Kiến trúc Hệ thống Hiện tại (Current Architecture)

### 1.1 Main Entry Point & Main Trading Loop
* **Main Entry Point:** [`main.py`](file:///c:/Code/main.py)
* **Vòng lặp chính (`main()`):**
  1. `monitor_paper_trades()`: Quét giá thị trường realtime cho các vị thế đang mở trên Binance & Bybit để kiểm tra TP1, TP2, Trailing EMA20, SL.
  2. `run_bot_cycle()`: Chạy định kỳ mỗi 15 phút (`SLEEP_INTERVAL_SECONDS = 900`).
  3. `release_system_memory()`: Thu hồi bộ nhớ C runtime & Python GC sau mỗi vòng quét.
* **Telegram Listener:** [`telegram_commander.py`](file:///c:/Code/telegram_commander.py) chạy trên background thread riêng, nhận lệnh `/balance`, `/orders`, `/risk`, `/report`, `/scan`, `/reset_paper`.

### 1.2 Strategy Modules (Tạo tín hiệu)
* [`signal_engine.py`](file:///c:/Code/signal_engine.py): Hàm `analyze_technical_signal(symbol, exchange_name)` phân tích nến 4H và 1H độc lập trên từng sàn:
  - **Nhánh 1:** `SNIPER_TREND` (Uptrend 1D + 4H Pullback EMA20 + RSI 40-65 + ADX >= 20).
  - **Nhánh 2:** `FUTURES_SHORT` (Downtrend 4H + BTC Macro Bearish / Bearish Engulfing / RSI Rollover).
  - **Nhánh 3:** `SIDEWAY_RANGE` (Chạm biên dưới Bollinger Bands + RSI Oversold, có lọc chặn 4H Downtrend & ADX >= 28).
* [`market_gatekeeper.py`](file:///c:/Code/market_gatekeeper.py): Kiểm tra bối cảnh BTC 4H/1H và Crypto Fear & Greed Index, phân loại `BULLISH_SAFE`, `CHOPPY_CAUTION`, `BEARISH_DANGER`.
* [`gemini_auditor.py`](file:///c:/Code/gemini_auditor.py): Thẩm định nến Fakeout trước khi mở lệnh (`audit_signal_with_gemini`) và thẩm định chốt lời sớm khi gồng Runner (`audit_runner_position_with_gemini`).

### 1.3 Quản trị Rủi ro Hiện tại & Position Sizing
* **Vị trí tính Position Size:** Hàm `calculate_position_size(account_balance, sl_pct)` tại [`config.py`](file:///c:/Code/config.py#L180-L220).
* **Công thức hiện tại:**
  $$\text{Raw Position} = \frac{\text{Account Balance} \times \text{Risk \%}}{\text{SL \%}}$$
  * `RISK_PER_TRADE_PCT = 0.015` (1.5% tài khoản mỗi lệnh).
  * `MAX_POSITION_CAP_PCT = 0.25` (Khống chế trần tối đa không quá 25% tài khoản/lệnh).
  * `MIN_POSITION_AMOUNT_USDT = 10.0` (Mức tối thiểu của sàn).
  * Chế độ dự phòng `FIXED` (mặc định $50 USDT nếu không tính theo ATR).

### 1.4 Nơi tạo Order & Trạng thái Vị thế (Order Execution & State Persistence)
* **Paper Trading State:** Lưu tại file JSON [`paper_trades.json`](file:///c:/Code/paper_trades.json).
* **Hàm mở vị thế:** `open_paper_trade(...)` trong [`paper_trader.py`](file:///c:/Code/paper_trader.py#L167-L293).
* **Trạng thái lưu trữ:** Dict với các trường `id`, `exchange`, `symbol`, `side` (`LONG` / `SHORT`), `strategy_type`, `position_size_usdt`, `risk_usd`, `risk_pct`, `account_balance_at_entry`, `entry_price`, `initial_sl`, `stop_loss`, `take_profit_1`, `take_profit_2`, `status` (`OPEN`, `CLOSED_TP`, `CLOSED_TP2`, `CLOSED_SL`, `CLOSED_BE`, `CLOSED_TRAILING_EMA`).
* **Testnet/Live Adapter:** [`multi_exchange_trader.py`](file:///c:/Code/multi_exchange_trader.py) gửi lệnh Market Buy/Sell qua thư viện `ccxt`.

### 1.5 Account Balance & Equity Calculation
* Hàm `get_current_paper_balance(exchange_name)` trong [`paper_trader.py`](file:///c:/Code/paper_trader.py#L70-L105):
  $$\text{Current Balance} = \text{Initial Balance (\$500/sàn)} + \sum \text{Realized PnL USD (CLOSED trades)}$$
* Hiện tại **chưa tính Unrealized PnL** của các vị thế đang chạy vào Equity thời gian thực khi đánh giá rủi ro danh mục.

---

## 2. Các Lỗ Hổng & Khoảng Trống Rủi Ro Hiện Tại (Risk Gaps)

| STT | Khoảng Trống Rủi Ro (Risk Gap) | Hiện Trạng Trong Code | Rủi Ro Thực Tế Tiềm Ẩn |
| :---: | :--- | :--- | :--- |
| **1** | **Chỉ có Risk Per Trade, Thiếu Portfolio Risk Cap** | Mỗi lệnh được giới hạn 1.5% rủi ro, nhưng không có giới hạn tổng rủi ro toàn danh mục (`MAX_TOTAL_OPEN_RISK`). | Nếu 5 coin cùng xuất hiện tín hiệu (BTC, ETH, SOL, BNB, XRP), hệ thống mở cả 5 lệnh, đẩy tổng rủi ro lên $5 \times 1.5\% = 7.5\%$. Khi thị trường có tin tức giật sập chớp nhoáng (flash crash), tài khoản mất $7.5\%$ chỉ trong 1 cây nến. |
| **2** | **Không giới hạn Số Vị Thế Tối Đa (Max Positions)** | Không có trần `MAX_OPEN_POSITIONS`. Hiện chỉ chặn trùng 1 coin trên 1 sàn (`if t['symbol'] == symbol ... return None`). | Có thể mở tối đa 5 vị thế trên Binance + 5 vị thế trên Bybit = 10 vị thế song song, làm phân tán dòng tiền và cạn kiệt margin. |
| **3** | **Không kiểm soát Thiên Lệch Chiều (Directional Exposure)** | Không tách bạch `MAX_LONG_RISK` và `MAX_SHORT_RISK`. | Có thể mở cùng lúc 4-5 lệnh LONG khi thị trường tưởng chừng như uptrend, nhưng thực chất là bull trap. Toàn bộ danh mục bị "One-Way Bet". |
| **4** | **Thiếu Ngắt Mạch Ngày & Tuần (Daily / Weekly Loss Circuit Breakers)** | Mới chỉ có giáp 3: Cooldown trên từng coin đơn lẻ (1 SL khóa 4h, 2 SL khóa 72h). Không có mạch ngắt cấp độ toàn tài khoản. | Nếu 5 coin khác nhau lần lượt dính SL trong cùng một ngày, tài khoản có thể mất 7.5% - 15% trong ngày mà bot vẫn tiếp tục quét và mở lệnh cho đến khi cạn tiền. |
| **5** | **Bỏ qua Tương Quan Thị Trường (Correlation & BTC Beta)** | 5 đồng coin crypto (BTC, ETH, SOL, BNB, XRP) có hệ số tương quan rất cao ($\rho > 0.75 - 0.90$). | Giả định ngây thơ xem 5 vị thế là độc lập, trong khi thực tế rủi ro hệ thống (Systematic Risk) bị nhân lên nhiều lần. |
| **6** | **Chưa phản ánh Giảm Rủi Ro khi Dời Stop Loss (Breakeven/Trailing)** | Khi một vị thế đã chạm TP1 và dời SL về Entry hòa vốn, `risk_usd` thực tế đã về xấp xỉ 0. Nhưng hệ thống không giải phóng "Risk Budget" này cho các lệnh tiềm năng tiếp theo. | Bị kẹt hạn mức vốn ảo hoặc ngược lại không phân biệt được vị thế có rủi ro và vị thế đã an toàn (Risk-Free). |
| **7** | **Thứ tự tích hợp chưa tối ưu (Gọi Gemini trước khi kiểm tra rủi ro)** | Trong [`main.py`](file:///c:/Code/main.py#L128), tín hiệu kỹ thuật được gửi ngay cho Gemini AI thẩm định (tốn quota API và thời gian) rồi mới gọi `open_paper_trade`. | Lãng phí tài nguyên AI cho những lệnh mà danh mục đã đầy hoặc đã vượt trần rủi ro. |

---

## 3. Đề Xuất Điểm Tích Hợp Tối Ưu (Integration Points)

Module độc lập mới: [`portfolio_risk_engine.py`](file:///c:/Code/portfolio_risk_engine.py)

Luồng kiểm soát chuẩn Quant:
```text
1. Strategy Signal (signal_engine.py)
        ↓
2. Trade Risk Calculation (abs(entry - stop) * qty / equity)
        ↓
3. Portfolio Risk Engine (portfolio_risk_engine.py: can_open_trade)
   ├─ Single trade risk <= MAX_RISK_PER_TRADE (1.5%)
   ├─ Total portfolio risk + new <= MAX_TOTAL_OPEN_RISK (4.0%)
   ├─ Open positions < MAX_OPEN_POSITIONS (3)
   ├─ Directional risk <= MAX_LONG_RISK / MAX_SHORT_RISK (3.0%)
   ├─ Correlation-adjusted heat limit
   └─ Daily loss <= MAX_DAILY_LOSS (3.0%) & Weekly loss <= MAX_WEEKLY_LOSS (6.0%)
        ↓
   [REJECT] ──> Log cấu trúc giải thích lý do, gửi alert nếu cần, BỎ QUA không gọi AI
        ↓
   [ALLOW]
        ↓
4. Gemini AI Audit (gemini_auditor.py - Tiết kiệm quota API)
        ↓
5. Execution (paper_trader.py / multi_exchange_trader.py)
```

Kiến trúc này đảm bảo:
* Hoàn toàn không sửa đổi logic phát hiện tín hiệu hay chỉ báo của Strategy.
* Tách bạch trách nhiệm (Separation of Concerns).
* Fail-safe: Nếu thiếu dữ liệu vốn hoặc lỗi tính toán $\rightarrow$ Từ chối giao dịch (`UNKNOWN RISK = DO NOT TRADE`).
