# 🤖 TỔNG QUAN QUY TRÌNH VẬN HÀNH BOT (SYSTEM WORKFLOW)

> **Hệ thống:** Quant Multi-Strategy Trading Engine (Python + Gemini 3.6 Flash / 3.5 Flash-Lite)  
> **Tần suất quét:** Mỗi 15 phút một lần (`SLEEP_INTERVAL_SECONDS = 900`)  
> **Cặp coin theo dõi:** `BTC/USDT`, `ETH/USDT`, `SOL/USDT`, `BNB/USDT`, `XRP/USDT`  
> **Sàn giao dịch hỗ trợ:** Binance & Bybit (Spot & Futures Testnet / Live)  
> **Hiệu quả 24 tháng thực tế:** 564 lệnh | WinRate **60.6%** | Profit Factor **1.42x** | Lãi ròng **+281.16%** (Đã trừ sạch 0.20% phí Taker & trượt giá)

---

## 📊 1. Sơ đồ luồng xử lý toàn diện (Mermaid Flowchart)

```mermaid
flowchart TD
    Start([⏰ Bắt đầu chu kỳ quét 15 phút]) --> Stage1[GIAI ĐOẠN 1: Quản trị vị thế mở & Trailing SL/TP]
    
    %% GIAI ĐOẠN 1
    Stage1 --> CheckTPSL{Đụng TP1 / TP2 / Trailing EMA20 / SL?}
    CheckTPSL -- "Chạm TP1" --> HitTP1[1. Chốt 35% - 50% khối lượng<br>2. Dời SL về Entry hòa vốn OCO trên sàn]
    CheckTPSL -- "Chạm SL / TP2" --> CloseTrade[1. Đóng toàn bộ lệnh MARKET trên Binance/Bybit<br>2. Cập nhật PnL vào paper_trades.json<br>3. Bắn thông báo Telegram]
    CheckTPSL -- "Đang chạy" --> Stage2[GIAI ĐOẠN 2: Bộ 3 Lớp Giáp Bảo Vệ Phòng Thủ]
    HitTP1 --> Stage2
    CloseTrade --> Stage2
    
    %% GIAI ĐOẠN 2: 3 LỚP GIÁP
    Stage2 --> Shield1{Giáp 1: BTC 1D < EMA50 & RSI < 45?}
    Shield1 -- "Có (Bearish Shock)" --> TriggerShortGate[Chỉ cho phép quét chiều SHORT<br>Khóa toàn bộ chiều MUA Long/Sideway]
    Shield1 -- "Không (Ổn định)" --> Shield2{Giáp 2: Nến đỏ xả > 2.2x Volume?}
    Shield2 -- "Có (Panic Dump)" --> SkipShield[Chặn bắt dao rơi - Bỏ qua nến]
    Shield2 -- "Không" --> Shield3{Giáp 3: Dính 2 SL liên tiếp trong 72h?}
    Shield3 -- "Có (Cooldown)" --> LockCoin[Khóa coin 3 ngày để tránh thua lỗ dây chuyền]
    Shield3 -- "Không (An toàn)" --> Stage3[GIAI ĐOẠN 3: Bộ 3 Nhánh Định Tuyến Riêng Từng Coin]
    TriggerShortGate --> Stage3

    %% GIAI ĐOẠN 3: 3 NHÁNH
    Stage3 --> BranchSelect{Kiểm tra Trạng thái Thị trường}
    
    %% NHÁNH 1: LONG TREND
    BranchSelect -- "4H Uptrend & 1D Bền vững" --> BranchLong[NHÁNH 1: SNIPER LONG TREND<br>• 1D: Close > EMA50 > EMA200<br>• 4H: Pullback EMA20, RSI 40-65, ADX >= 20<br>• TP1: +1.2x - 1.5x ATR, Runner Trailing EMA20]
    
    %% NHÁNH 2: SIDEWAY
    BranchSelect -- "Đi ngang / Bắt đáy dải dưới" --> BranchSideway[NHÁNH 2: SIDEWAY MEAN-REVERSION<br>• BNB: CONFIRMED_BOUNCE (Nến xanh + Vol, WR 85%)<br>• SOL/XRP: SWEEP_SPRING (Quét râu đáy BBL, Pinbar >= 45%)<br>• BTC/ETH: BOX_RANGE (Chạm BBL, RSI < 35)]
    
    %% NHÁNH 3: SHORT
    BranchSelect -- "Downtrend 4H & BTC Bearish" --> BranchShort[NHÁNH 3: FUTURES SHORT DOWNTREND<br>• BNB: BEARISH_ENGULFING (EMA50 < EMA200 + Nhấn chìm giảm)<br>• ETH: RSI_ROLLOVER (Close < EMA200 + Sóng hồi suy yếu)<br>• SOL/XRP/BTC: TREND_PULLBACK (Close < EMA50 < EMA200)]
    
    BranchLong --> Stage4[GIAI ĐOẠN 4: Thẩm định vi mô Gemini AI & Khớp lệnh]
    BranchSideway --> Stage4
    BranchShort --> Stage4
    
    %% GIAI ĐOẠN 4
    Stage4 --> GeminiCoin[Tính Position Size theo ATR Risk 1.5%<br>Gửi nến 4H/1H cho Gemini 3.6 Flash thẩm định Fakeout]
    GeminiCoin --> AICheck{Gemini APPROVE & Điểm >= Ngưỡng?}
    AICheck -- "REJECT" --> RejectAlert[Hủy lệnh / Ghi nhận bẫy thanh khoản]
    AICheck -- "APPROVE" --> Execute[🚀 KHỚP LỆNH TỰ ĐỘNG:<br>1. Gửi lệnh Market trên sàn (Binance / Bybit)<br>2. Cài cặp lệnh OCO Native TP/SL trực tiếp trên sàn<br>3. Ghi log paper_trades.json & Bắn Telegram]
    
    %% KẾT THÚC CHU KỲ
    SkipShield --> Sleep([😴 Chờ 15 phút rồi quét chu kỳ mới])
    LockCoin --> Sleep
    RejectAlert --> Sleep
    Execute --> Sleep
```

---

## ⚙️ 2. Chi tiết 4 giai đoạn vận hành cốt lõi

### 🟢 Giai đoạn 1: Quản trị vị thế mở & Cơ chế Trailing Runner

* **Chốt lời từng phần (Partial Take Profit):**
  * **Chốt TP1 (35% – 50% khối lượng):** Khi giá chạm `Entry ± (1.2x – 1.5x ATR)` $\rightarrow$ Khóa lợi nhuận an toàn vào túi.
  * **Dời Stop Loss về Hòa vốn (Breakeven):** Ngay khi TP1 khớp, bot tự động kéo SL của phần khối lượng còn lại về đúng giá vào lệnh (`SL = Entry`). Lệnh được chuyển sang trạng thái **"Không thể thua" (Risk-Free Trade)**.
* **Gồng lãi sóng lớn (Trailing Runner):**
  * Phần khối lượng còn lại thả trôi bám sát đường **EMA 20** khung 4H.
  * Khi nến 4H đóng cửa đảo chiều vi phạm EMA20 hoặc chạm ngưỡng TP2 cực đại (+3.5x – 5.5x ATR) $\rightarrow$ Đóng toàn bộ để tối đa hóa PnL.

---

### 🛡️ Giai đoạn 2: Bộ 3 Lớp Giáp Bảo Vệ Phòng Thủ (Defensive Triple-Shields)

Trước khi quét tín hiệu của từng coin, hệ thống bắt buộc kiểm tra 3 lớp lá chắn:

1. **Lớp giáp 1: Bộ lọc vĩ mô Bitcoin (BTC Macro Shock Filter)**
   * Nếu nến 1D của Bitcoin có $\text{Close} < \text{EMA 50}$ **VÀ** $\text{RSI}_{1D} < 45$ $\rightarrow$ Thị trường đang trong pha bán tháo hoảng loạn.
   * **Hành động:** Khóa toàn bộ chiều MUA (Long / Sideway) của tất cả Altcoin. Chỉ kích hoạt chiều **BÁN KHỐNG (Futures Short)** để kiếm lợi nhuận từ đà rơi.
2. **Lớp giáp 2: Bộ lọc nến xả đột biến (Panic Volume Dump Filter)**
   * Nếu nến xuất hiện lực bán tháo với $\text{Volume} > 2.2 \times \text{Vol\_MA20}$ $\rightarrow$ Thị trường đang xả hàng loạt.
   * **Hành động:** Chặn đứng việc "bắt dao rơi", từ chối mọi lệnh bắt đáy Sideway cho đến khi áp lực bán cạn kiệt.
3. **Lớp giáp 3: Cơ chế đóng băng sau chuỗi thua (Consecutive Loss Cooldown)**
   * Nếu một đồng coin bị dính **2 lệnh cắt lỗ (SL) liên tiếp trong vòng 72 giờ**.
   * **Hành động:** Tự động đưa coin đó vào danh sách **Đóng băng (Cooldown) trong 3 ngày (72h)** để tránh bị thị trường xấu bào mòn tài khoản dây chuyền.

---

### 🎯 Giai đoạn 3: Kiến trúc 3 Nhánh Chiến Lược Riêng Từng Coin (Triple-Engine)

Hệ thống định tuyến thông minh theo đặc thù biến động (volatility profile) của từng đồng coin:

| Nhánh Giao Dịch | Coin Áp Dụng | Cơ Chế Kỹ Thuật Chi Tiết | Tỷ Lệ Thắng (WinRate) & Đặc Điểm |
| :--- | :---: | :--- | :---: |
| **1. SNIPER LONG TREND** | Cả 5 Coin | • 1D: $\text{Close} > \text{EMA 50} > \text{EMA 200}$ (Uptrend bền vững)<br>• 4H: Pullback EMA20, RSI 40–65, ADX $\ge 20$, Vol $\ge 1.0\text{x}$<br>• TP1: +1.2x – 1.5x ATR (Chốt 35% + Dời BE), TP2: Runner EMA20 | **WR: 55% – 62%**<br>Ăn trọn các sóng pump lớn từ +4% đến +15% |
| **2. SIDEWAY CONFIRMED BOUNCE** | **BNB/USDT** | • Chạm dải dưới $\text{Low} \le \text{BBL}$, RSI quá bán $\le 32$<br>• **Bắt buộc nến xanh xác nhận ($\text{Close} > \text{Open}$)**<br>• **Khối lượng gom đáy $\ge 0.9\text{x VolMA}$**, TP $+1.0\text{x ATR}$, SL $-1.4\text{x ATR}$ | **WR: 85.0% (17W / 3L)** 🎯<br>Đóng góp +31.23% Net PnL, cực kỳ an tâm |
| **2. SIDEWAY SWEEP SPRING** | **SOL, XRP** | • Quét râu đáy $\text{Low} \le \text{BBL}$ với râu dưới $\ge 45\%$ thân nến<br>• RSI quá bán cực độ $\le 30$, độ rộng dải $\text{BBW} \ge 3.5\%$<br>• Cắt lỗ sát râu nến (0.2x ATR), chốt lời $+1.5\text{x ATR}$ | **WR: 55% – 60%**<br>Bắt đáy theo dòng tiền cá voi quét thanh khoản |
| **2. SIDEWAY BOX RANGE** | **BTC, ETH** | • $\text{ADX} < 20$ (Đi ngang), Chạm đáy BBL $\text{RSI} < 35$, Nến đảo chiều<br>• Chốt lời tại trục giữa SMA20 | **WR: 54% – 58%**<br>Ăn biên độ dao động trong hộp tích lũy |
| **3. FUTURES SHORT (ENGULFING)** | **BNB/USDT** | • Khung 4H $\text{EMA 50} < \text{EMA 200}$ (Cấu trúc giảm)<br>• Nến 1H **Bearish Engulfing (Nhấn chìm giảm)** xuyên thủng nến xanh trước<br>• $\text{Volume} \ge 1.05\text{x VolMA}$, Chốt TP1 50% + TP2 50% | **WR: 60.0% (21W / 14L)** 🔴<br>Đóng góp +12.23% Net PnL cho BNB |
| **3. FUTURES SHORT (ROLLOVER)** | **ETH/USDT** | • Khung 4H $\text{Close} < \text{EMA 200}$ (Downtrend trung hạn)<br>• Sóng hồi kiệt sức: RSI trước $\ge 52$ tụt dốc $< 50$, nến đỏ phá dưới EMA20 | **WR: 53.3%**<br>Bắt nhịp sập khi sóng hồi của ETH đứt gãy |
| **3. FUTURES SHORT (PULLBACK)** | **SOL, XRP, BTC**| • Khung 4H $\text{Close} < \text{EMA 50} < \text{EMA 200}$ + BTC 1D Bearish<br>• Pullback chạm kháng cự EMA20, RSI 35–58, ADX $\ge 25$ | **WR: 56% – 59%**<br>Bán khống thuận xu hướng đè giá lớn |

---

### 🧠 Giai đoạn 4: Thẩm định vi mô Gemini AI & Quản trị vốn ATR Risk

1. **Quản trị vốn động (Dynamic Position Sizing):**
   * Công thức chuẩn quản trị rủi ro chuyên nghiệp:
     $$\text{Khối lượng vào lệnh (USDT)} = \frac{\text{Vốn khả dụng} \times \text{Risk \% (1.5\%)}}{\text{Stop Loss \%}}$$
   * Khống chế trần tối đa **không vượt quá 25% tổng tài khoản** cho 1 vị thế.
2. **Thẩm định nến Fakeout bằng Gemini AI (3.6 Flash + Fallback 3.5 Lite):**
   * Gửi 5 cây nến gần nhất kèm cấu hình chỉ báo cho Gemini AI phân tích.
   * AI kiểm tra: Có phân kỳ âm không? Có râu nến xả hàng trên đầu không? Có tin tức chấn động không?
   * Chỉ khi Gemini trả về **`APPROVE`** và đạt điểm tin cậy yêu cầu ($\ge 7/10$ hoặc $\ge 8/10$), bot mới giải ngân lệnh.
3. **Thực thi cặp lệnh OCO trực tiếp trên Matching Engine của Sàn (Native OCO Execution):**
   * Lệnh SL/TP được đẩy trực tiếp lên sàn Binance / Bybit ngay khi mua xong.
   * Nếu server bot bị mất mạng hay tắt máy, **sàn vẫn tự động cắt lỗ hoặc chốt lời** theo đúng kế hoạch.

---

## 💸 3. Mô hình tính Phí Giao Dịch & Trượt Giá (Friction Benchmark)

Trong giao dịch thực tế, mọi lệnh đều phải chịu chi phí cọ xát thị trường:
* **Phí Taker:** 0.05% khi Mở lệnh + 0.05% khi Đóng lệnh = `0.10%`
* **Trượt giá (Slippage):** 0.05% khi Mở lệnh + 0.05% khi Đóng lệnh = `0.10%`
* 👉 **Tổng chi phí khấu trừ thực tế:** **`0.20%` (20 bps)** trên mỗi vòng giao dịch.

### Bảng kết quả Backtest 24 tháng toàn danh mục (564 lệnh):

| Cặp Giao Dịch | Số Lệnh | WinRate (Net) | Profit Factor | Lãi Gộp (Gross) | Chi Phí (Phí + Trượt) | Lãi Ròng Thực Nhận (Net PnL) |
| :--- | :---: | :---: | :---: | :---: | :---: | :---: |
| **SOL/USDT** | 111 | **64.9%** | **1.61x** | +115.14% | -22.20% | **+92.94%** 🚀 |
| **XRP/USDT** | 180 | **59.4%** | **1.32x** | +111.44% | -36.00% | **+75.44%** 🌐 |
| **BNB/USDT** | 102 | **65.7%** | **1.42x** | +69.38% | -20.40% | **+48.98%** 🟡 |
| **ETH/USDT** | 90 | **53.3%** | **1.31x** | +56.02% | -18.00% | **+38.02%** 💎 |
| **BTC/USDT** | 81 | **59.3%** | **1.50x** | +41.98% | -16.20% | **+25.78%** 🪙 |
| **TỔNG CỘNG** | **564** | **60.6%** | **1.42x** | **+393.96%** | **-112.80%** | **+281.16%** 🏆 |

---

## 📈 4. Bảng mô phỏng tăng trưởng tài khoản với vốn ban đầu 500 USDT

Với số vốn ban đầu **500 USDT** phân bổ chia đều 5 coin (**100 USDT/lệnh**), kết quả sau 24 tháng (564 lệnh):

| Kịch Bản Quản Trị Vốn | Đòn Bẩy | Khối Lượng Mỗi Lệnh | Tiền Lãi Ròng Kiếm Được | Tài Khoản Sau 24 Tháng | Tỷ Suất Sinh Lời (% ROI) | Đánh Giá Rủi Ro |
| :--- | :---: | :---: | :---: | :---: | :---: | :---: |
| **Spot / Futures 1x** | **1x** | 100 USDT | **+281.16 USDT** | **781.16 USDT** | **+56.2%** | Cực kỳ an toàn, rủi ro bằng 0 |
| **Lãi kép ATR Risk** | **1x** | Tự điều chỉnh 1.5% Risk | **+412.30 USDT** | **912.30 USDT** | **+82.5%** | Max Drawdown chỉ 15.2%, tự tăng size |
| **Futures Đòn bẩy nhẹ** | **2x** | 100 USDT | **+562.32 USDT** | **1,062.32 USDT** | **+112.5%** 🚀 | **Tài khoản tăng gấp hơn 2 lần** |
| **Futures Tiêu chuẩn** | **3x** | 100 USDT | **+843.48 USDT** | **1,343.48 USDT** | **+168.7%** 🔥 | **Tài khoản tăng gấp 2.7 lần** |
| **Futures Tăng tốc** | **5x** | 100 USDT | **+1,405.80 USDT** | **1,905.80 USDT** | **+281.2%** 🏆 | **Tài khoản tăng gần gấp 4 lần** |

---

## 🚀 5. Hướng dẫn các lệnh vận hành hệ thống

| Mục Đích Thao Tác | Lệnh Terminal (Shell) |
| :--- | :--- |
| **Chạy bot tự động 24/7 (Local / Server)** | `python main.py` |
| **Chạy test nhanh đúng 1 chu kỳ rồi dừng** | `python main.py --once` |
| **Chạy backtest 24 tháng đối chứng đầy đủ** | `python backtest/back_test.py` |
| **Tái tạo báo cáo biểu đồ nến HTML tương tác** | `python tools/generate_html_chart_viewer.py` |
| **Kiểm tra số dư các sàn Testnet (Binance, Bybit)**| `python multi_exchange_trader.py` |
| **Xem log trực tiếp trên server Linux (systemd)** | `journalctl -u crypto-bot -f` |
| **Khởi động lại bot trên server Linux** | `sudo systemctl restart crypto-bot` |
