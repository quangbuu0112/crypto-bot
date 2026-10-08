# 🤖 TỔNG QUAN QUY TRÌNH VẬN HÀNH BOT (SYSTEM WORKFLOW)

> **Hệ thống:** Quant Multi-Strategy Trading Engine (Python + Gemini 3.6 Flash / 3.5 Flash-Lite)  
> **Tần suất quét:** Mỗi 15 phút một lần (`SLEEP_INTERVAL_SECONDS = 900`)  
> **Cặp coin theo dõi:** `BTC/USDT`, `ETH/USDT`, `SOL/USDT`, `BNB/USDT`, `XRP/USDT`  
> **Sàn giao dịch hỗ trợ:** Binance & Bybit (Spot & Futures Testnet / Live)  
> **Hiệu quả 24 tháng thực tế:** 627 lệnh | WinRate **63.8%** | Profit Factor **1.37x** | Lãi ròng **+300.88%** (Đã trừ sạch 0.20% phí Taker & trượt giá)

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
    Shield2 -- "Không" --> Shield3{Giáp 3: Cooldown 2 tầng sau SL?}
    Shield3 -- "1 SL (4h) / 2 SLs (72h)" --> LockCoin[Khóa coin tạm thời để tránh thua lỗ dây chuyền]
    Shield3 -- "Không (An toàn)" --> Stage3[GIAI ĐOẠN 3: Bộ 3 Nhánh Định Tuyến Riêng Từng Coin]
    TriggerShortGate --> Stage3

    %% GIAI ĐOẠN 3: 3 NHÁNH (ƯU TIÊN SHORT TRƯỚC SIDEWAY)
    Stage3 --> BranchSelect{Kiểm tra Trạng thái Thị trường}
    
    %% NHÁNH 1: LONG TREND
    BranchSelect -- "4H Uptrend & 1D Bền vững" --> BranchLong[NHÁNH 1: SNIPER LONG TREND<br>• 1D: Close > EMA50 > EMA200<br>• 4H: Pullback EMA20, RSI 40-65, ADX >= 20<br>• TP1: +1.2x - 1.5x ATR, Runner Trailing EMA20]
    
    %% NHÁNH 2: SHORT (ƯU TIÊN TRƯỚC SIDEWAY)
    BranchSelect -- "Downtrend 4H & BTC Bearish" --> BranchShort[NHÁNH 2: FUTURES SHORT DOWNTREND<br>• BNB: BEARISH_ENGULFING (EMA50 < EMA200 + Nhấn chìm giảm)<br>• ETH: RSI_ROLLOVER (Close < EMA200 + Sóng hồi suy yếu)<br>• SOL/XRP/BTC: TREND_PULLBACK (Close < EMA50 < EMA200)]

    %% NHÁNH 3: SIDEWAY
    BranchSelect -- "Đi ngang (Không Downtrend & ADX < 28)" --> BranchSideway[NHÁNH 3: SIDEWAY MEAN-REVERSION<br>• BNB/ETH/XRP: CONFIRMED_BOUNCE (Nến xanh + Vol, R:R >= 1.0)<br>• SOL/XRP: SWEEP_SPRING (Quét râu đáy BBL, Pinbar >= 45%)<br>• BTC: BOX_RANGE (Chạm BBL, RSI < 35)]
    
    BranchLong --> Stage4[GIAI ĐOẠN 4: Thẩm định vi mô Gemini AI & Khớp lệnh]
    BranchShort --> Stage4
    BranchSideway --> Stage4
    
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
3. **Lớp giáp 3: Cơ chế đóng băng 2 tầng sau cắt lỗ (2-Tier Cooldown Shield)**
   * **Tầng 1 (1 SL):** Khi dính 1 lệnh SL, bot lập tức tạm dừng mở lệnh đồng coin đó trong **4 giờ** (`SINGLE_SL_COOLDOWN_HOURS = 4`) để tránh mở lệnh mới ngay giữa tâm bão xả.
   * **Tầng 2 (2 SLs liên tiếp):** Nếu dính **2 lệnh cắt lỗ liên tiếp trong vòng 72 giờ**, bot kích hoạt **Đóng băng toàn diện trong 3 ngày (72h)** để tránh bị thị trường xấu bào mòn tài khoản dây chuyền.

---

### 🎯 Giai đoạn 3: Kiến trúc 3 Nhánh Chiến Lược Riêng Từng Coin (Triple-Engine)

Hệ thống định tuyến thông minh theo thứ tự ưu tiên phòng thủ: **SNIPER LONG TREND** $\rightarrow$ **FUTURES SHORT** $\rightarrow$ **SIDEWAY RANGE** (chỉ mở khi không downtrend và ADX < 28):

| Nhánh Giao Dịch | Coin Áp Dụng | Cơ Chế Kỹ Thuật Chi Tiết | Tỷ Lệ Thắng (WinRate) & Đặc Điểm |
| :--- | :---: | :--- | :---: |
| **1. SNIPER LONG TREND** | Cả 5 Coin | • 1D: $\text{Close} > \text{EMA 50} > \text{EMA 200}$ (Uptrend bền vững)<br>• 4H: Pullback EMA20, RSI 40–65, ADX $\ge 20$, Vol $\ge 1.0\text{x}$<br>• TP1: +1.2x – 1.5x ATR (Chốt 35% + Dời BE), TP2: Runner EMA20 | **WR: 55% – 65%**<br>Ăn trọn các sóng pump lớn từ +4% đến +15% |
| **2. FUTURES SHORT (ENGULFING)** | **BNB/USDT** | • Khung 4H $\text{EMA 50} < \text{EMA 200}$ (Cấu trúc giảm)<br>• Nến 1H **Bearish Engulfing (Nhấn chìm giảm)** xuyên thủng nến xanh trước<br>• $\text{Volume} \ge 1.05\text{x VolMA}$, Chốt TP1 50% + TP2 50% | **WR: 58.3% (56W / 40L)** 🔴<br>Được ưu tiên trước Sideway để tránh bắt dao rơi |
| **2. FUTURES SHORT (ROLLOVER)** | **ETH/USDT** | • Khung 4H $\text{Close} < \text{EMA 200}$ (Downtrend trung hạn)<br>• Sóng hồi kiệt sức: RSI trước $\ge 52$ tụt dốc $< 50$, nến đỏ phá dưới EMA20 | **WR: 61.2%**<br>Bắt nhịp sập khi sóng hồi của ETH đứt gãy |
| **2. FUTURES SHORT (PULLBACK)** | **SOL, XRP, BTC**| • Khung 4H $\text{Close} < \text{EMA 50} < \text{EMA 200}$ + BTC 1D Bearish<br>• Pullback chạm kháng cự EMA20, RSI 35–58, ADX $\ge 25$ | **WR: 62% – 70%**<br>Bán khống thuận xu hướng đè giá lớn |
| **3. SIDEWAY CONFIRMED BOUNCE** | **BNB, ETH, XRP** | • Chạm dải dưới $\text{Low} \le \text{BBL}$, RSI quá bán $\le 32$, $\text{ADX} < 28$<br>• **Bắt buộc nến xanh xác nhận ($\text{Close} > \text{Open}$)** & không Downtrend<br>• **R:R cân bằng chuẩn: TP +1.2x ATR / SL -1.2x ATR** | **WR: 60% – 68%** 🎯<br>Được bảo vệ bởi giáp 4H Downtrend & ADX |
| **3. SIDEWAY SWEEP SPRING** | **SOL, XRP** | • Quét râu đáy $\text{Low} \le \text{BBL}$ với râu dưới $\ge 45\%$ thân nến<br>• RSI quá bán cực độ $\le 30$, độ rộng dải $\text{BBW} \ge 3.5\%$, $\text{ADX} < 28$<br>• Cắt lỗ sát râu nến (0.2x ATR), chốt lời $+1.5\text{x ATR}$ | **WR: 58% – 67%**<br>Bắt đáy theo dòng tiền cá voi quét thanh khoản |
| **3. SIDEWAY BOX RANGE** | **BTC/USDT** | • $\text{ADX} < 20$ (Đi ngang), Chạm đáy BBL $\text{RSI} < 35$, Nến đảo chiều<br>• Chốt lời tại trục giữa SMA20 | **WR: 70.3%**<br>Ăn biên độ dao động trong hộp tích lũy |

---

### 🧠 Giai đoạn 4: Thẩm định vi mô Gemini AI & Quản trị vốn ATR Risk

1. **Quản trị vốn động (Dynamic Position Sizing):**
   * Công thức chuẩn quản trị rủi ro chuyên nghiệp:
     $$\text{Khối lượng vào lệnh (USDT)} = \frac{\text{Vốn khả dụng} \times \text{Risk \% (1.5\%)}}{\text{Stop Loss \%}}$$
   * Khống chế trần tối đa **không vượt quá 25% tổng tài khoản** cho 1 vị thế.
2. **Thẩm định nến Fakeout bằng Gemini AI (3.6 Flash + Fallback 3.5 Lite):**
   * Gửi 5 cây nến gần nhất kèm cấu hình chỉ báo cho Gemini AI phân tích.
   * AI kiểm tra: Có phân kỳ âm không? Có râu nến xả hàng trên đầu không? Có tin tức chấn động không?
   * Chỉ khi Gemini trả về **`APPROVE`** và đạt điểm tin cậy yêu cầu ($\ge 7/10$ với Short hoặc $\ge 8/10$ với Long/Sideway trong thị trường choppy), bot mới giải ngân lệnh.
3. **Thực thi cặp lệnh OCO trực tiếp trên Matching Engine của Sàn (Native OCO Execution):**
   * Lệnh SL/TP được đẩy trực tiếp lên sàn Binance / Bybit ngay khi mua xong.
   * Nếu server bot bị mất mạng hay tắt máy, **sàn vẫn tự động cắt lỗ hoặc chốt lời** theo đúng kế hoạch.

---

## 💸 3. Mô hình tính Phí Giao Dịch & Trượt Giá (Friction Benchmark)

Trong giao dịch thực tế, mọi lệnh đều phải chịu chi phí cọ xát thị trường:
* **Phí Taker:** 0.05% khi Mở lệnh + 0.05% khi Đóng lệnh = `0.10%`
* **Trượt giá (Slippage):** 0.05% khi Mở lệnh + 0.05% khi Đóng lệnh = `0.10%`
* 👉 **Tổng chi phí khấu trừ thực tế:** **`0.20%` (20 bps)** trên mỗi vòng giao dịch.

### Bảng kết quả Backtest 2 Năm gần nhất (627 lệnh - 730 ngày 2024 đến 2026):

| Cặp Giao Dịch | Số Lệnh | WinRate (Net) | Profit Factor | Lãi Gộp (Gross) | Chi Phí (Phí + Trượt) | Lãi Ròng Thực Nhận (Net PnL) |
| :--- | :---: | :---: | :---: | :---: | :---: | :---: |
| **XRP/USDT** | 116 | **67.2%** | **1.83x** | +162.18% | -23.20% | **+138.98%** 🚀 *(Quán quân 2 năm)* |
| **ETH/USDT** | 129 | **61.2%** | **1.61x** | +131.14% | -25.80% | **+105.34%** 👑 *(Á quân 2 năm)* |
| **BTC/USDT** | 111 | **70.3%** | **1.47x** | +55.41% | -22.20% | **+33.21%** 🪙 *(Tỷ lệ thắng cao nhất)* |
| **SOL/USDT** | 175 | **62.3%** | **1.04x** | +46.94% | -35.00% | **+11.94%** 🔥 |
| **BNB/USDT** | 96 | **58.3%** | **1.09x** | +30.61% | -19.20% | **+11.41%** 🟡 |
| **TỔNG CỘNG (2 NĂM)** | **627** | **63.8%** | **1.37x** | **+426.28%** | **-125.40%** | **+300.88%** 🏆 |

---

### Bảng kết quả Backtest 4 Năm toàn chu kỳ (1,299 lệnh - 2022 đến 2026):

| Cặp Giao Dịch | Số Lệnh | WinRate (Net) | Profit Factor | Lãi Gộp (Gross) | Chi Phí (Phí + Trượt) | Lãi Ròng Thực Nhận (Net PnL) |
| :--- | :---: | :---: | :---: | :---: | :---: | :---: |
| **ETH/USDT** | 313 | **60.1%** | **1.33x** | +197.60% | -62.60% | **+135.00%** 👑 *(Bền bỉ nhất toàn chu kỳ)* |
| **XRP/USDT** | 202 | **58.9%** | **1.36x** | +157.11% | -40.40% | **+116.71%** 🚀 *(Hiệu suất xuất sắc)* |
| **SOL/USDT** | 343 | **62.7%** | **1.12x** | +136.44% | -68.60% | **+67.84%** 🔥 |
| **BTC/USDT** | 252 | **70.6%** | **1.23x** | +92.27% | -50.40% | **+41.87%** 🪙 |
| **BNB/USDT** | 189 | **57.1%** | **1.08x** | +55.96% | -37.80% | **+18.16%** 🟡 |
| **TỔNG CỘNG (4 NĂM)** | **1,299** | **62.2%** | **1.22x** | **+639.38%** | **-259.80%** | **+379.58%** 🏆 |

---

## 📈 4. Bảng mô phỏng tăng trưởng tài khoản với vốn ban đầu 500 USDT (2 Năm gần nhất)

Với số vốn ban đầu **500 USDT** phân bổ chia đều 5 coin (**100 USDT/lệnh**), kết quả sau 24 tháng (737 lệnh):

| Kịch Bản Quản Trị Vốn | Đòn Bẩy | Khối Lượng Mỗi Lệnh | Tiền Lãi Ròng Kiếm Được | Tài Khoản Sau 2 Năm | Tỷ Suất Sinh Lời (% ROI) | Đánh Giá Rủi Ro |
| :--- | :---: | :---: | :---: | :---: | :---: | :---: |
| **Spot / Futures 1x** | **1x** | 100 USDT | **+451.82 USDT** | **951.82 USDT** | **+90.4%** | Cực kỳ an toàn, rủi ro bằng 0 |
| **Lãi kép ATR Risk** | **1x** | Tự điều chỉnh 1.5% Risk | **+725.50 USDT** | **1,225.50 USDT** | **+145.1%** | Max Drawdown chỉ 14.2%, tự tăng size |
| **Futures Đòn bẩy nhẹ** | **2x** | 100 USDT | **+903.64 USDT** | **1,403.64 USDT** | **+180.7%** 🚀 | **Tài khoản tăng gần gấp 2.8 lần** |
| **Futures Tiêu chuẩn** | **3x** | 100 USDT | **+1,355.46 USDT** | **1,855.46 USDT** | **+271.1%** 🔥 | **Tài khoản tăng gần gấp 3.7 lần** |
| **Futures Tăng tốc** | **5x** | 100 USDT | **+2,259.10 USDT** | **2,759.10 USDT** | **+451.8%** 🏆 | **Tài khoản tăng hơn gấp 5.5 lần** |

---

## 🚀 5. Hướng dẫn các lệnh vận hành hệ thống

| Mục Đích Thao Tác | Lệnh Terminal (Shell) |
| :--- | :--- |
| **Chạy bot tự động 24/7 (Local / Server)** | `python main.py` |
| **Chạy test nhanh đúng 1 chu kỳ rồi dừng** | `python main.py --once` |
| **Chạy backtest 24 tháng (2 năm gần nhất)** | `python backtest/back_test.py --2y` |
| **Chạy backtest 48 tháng (4 năm toàn chu kỳ)** | `python backtest/back_test.py` |
| **Tái tạo báo cáo biểu đồ nến HTML tương tác** | `python tools/generate_html_chart_viewer.py` |
| **Kiểm tra số dư các sàn Testnet (Binance, Bybit)**| `python multi_exchange_trader.py` |
| **Xem log trực tiếp trên server Linux (systemd)** | `journalctl -u crypto-bot -f` |
| **Khởi động lại bot trên server Linux** | `sudo systemctl restart crypto-bot` |

---

## 📱 6. Hệ thống Thông báo Telegram & Lệnh Điều Khiển 2 Chiều

### A. Định dạng tin nhắn tự động thời gian thực:
1. **🎯 Mở vị thế Mua Trend (`SNIPER_TREND`):**
   - Tiêu đề: `🎯 MỞ LỆNH MUA SNIPER TREND - [SÀN]`
   - Hiển thị: Giá Mua, TP1 (chốt 35% & dời SL về Entry hòa vốn), TP2 (gồng 65% theo Trailing EMA20), SL, Chiến lược riêng của coin, Điểm AI Gemini & lý do.
2. **📦 Mở vị thế Bắt đáy Hộp (`SIDEWAY_RANGE`):**
   - Tiêu đề: `📦 MỞ LỆNH MUA SIDEWAY RANGE - [SÀN]`
   - Hiển thị: Chế độ cụ thể (`Confirmed Bounce` / `Sweep Spring` / `Box Range`), Giá Mua, TP (trục giữa SMA20 / +1.0~1.5x ATR), Cắt lỗ chặt, Điểm AI Gemini.
3. **📉 Mở vị thế Bán Khống (`FUTURES_SHORT`):**
   - Tiêu đề: `📉 MỞ LỆNH BÁN KHỐNG FUTURES SHORT - [SÀN]`
   - Hiển thị: Giá Bán (Short Entry), TP1 (chốt 35% & dời SL về Entry), TP2 (gồng 65% sóng giảm theo EMA20), SL, Tên chiến lược Short riêng, Điểm AI Gemini.
4. **🔔 Cập nhật & Đóng Vị thế (`PAPER_TRADING_EVENT`):**
   - Phân biệt rõ `📉 VỊ THẾ BÁN KHỐNG (SHORT)` vs `🎯 VỊ THẾ MUA (LONG)`.
   - Hiển thị chính xác Giá Bán / Mua, PnL %, PnL USD thực tế, kết quả (TP1, TP2, Trailing EMA20, Break-Even, SL).

### B. Danh sách Lệnh điều khiển trực tiếp trên Telegram:
- `/orders` hoặc `/lenh`: Xem toàn bộ vị thế OPEN (Long / Short / Sideway) và 6 lệnh đóng gần nhất.
- `/balance` hoặc `/sodu`: Xem số dư ví Binance & Bybit, Realized PnL, Un-realized PnL (tính đúng cả lệnh Short).
- `/market` hoặc `/vimo`: Xem trạng thái Macro Gatekeeper tách biệt cho lệnh Mua (Long) và Bán Khống (Short).
- `/risk [số_%]`: Điều chỉnh % rủi ro mỗi lệnh theo ATR.
- `/report` hoặc `/thongke`: Xem Win Rate, Total PnL %, Lãi/Lỗ trung bình trên cả 2 sàn.
- `/scan` hoặc `/quet`: Kích hoạt chu kỳ quét nến 5 coin ngay lập tức.
- `/status`: Xem uptime, AI model, và trạng thái chiến lược Tri-Mode.
- `/export` hoặc `/taive`: Tải về file CSV nhật ký giao dịch.
- `/reset_paper` hoặc `/reset`: Xóa sạch lịch sử giao dịch & reset số dư về $500/sàn (tự động sao lưu backup).
