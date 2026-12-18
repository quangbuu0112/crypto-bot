# 🛡️ TÀI LIỆU QUẢN TRỊ RỦI RO DANH MỤC (PORTFOLIO RISK ENGINE)

**Hệ thống:** Quant Multi-Strategy Trading Engine (Python, CCXT, Gemini AI)  
**Phiên bản:** Portfolio Risk Engine v1.0.0  
**Tác giả:** Senior Quant Engineer + Portfolio Risk Manager  

---

## 1. Kiến trúc Hệ thống (Architecture)

Hệ thống quản trị rủi ro được nâng cấp từ cấp độ đơn vị **"Risk per trade"** lên hệ thống bảo vệ toàn diện 4 lớp:

```text
                  ┌────────────────────────────────────────┐
                  │ 1. Strategy Signal (signal_engine.py)  │
                  │    - LONG TREND / SHORT / SIDEWAY      │
                  └───────────────────┬────────────────────┘
                                      │
                                      ▼
                  ┌────────────────────────────────────────┐
                  │ 2. Trade Risk Calculation              │
                  │    abs(entry - stop) * quantity        │
                  └───────────────────┬────────────────────┘
                                      │
                                      ▼
             ┌──────────────────────────────────────────────────┐
             │ 3. Portfolio Risk Engine (can_open_trade)        │
             │    ├─ Fail-Safe: Equity & Price integrity        │
             │    ├─ Daily / Weekly Circuit Breakers            │
             │    ├─ Max Positions Limit (<= 3)                 │
             │    ├─ Single Trade Risk (<= 1.5%)                │
             │    ├─ Total Portfolio Heat (<= 4.0%)             │
             │    ├─ Directional Exposure (Long/Short <= 3.0%)  │
             │    └─ Correlation-Adjusted Risk (<= 3.5%)        │
             └─────────────┬──────────────────────┬─────────────┘
                           │                      │
                  [REJECT] │                      │ [ALLOW]
                           ▼                      ▼
              ┌────────────────────────┐   ┌──────────────────────────┐
              │ Ghi Structured Log     │   │ 4. Gemini AI Audit       │
              │ Bỏ qua (Tiết kiệm AI)  │   │    audit_signal_with_gem │
              └────────────────────────┘   └─────────────┬────────────┘
                                                         │
                                                         ▼
                                           ┌──────────────────────────┐
                                           │ 5. Execution             │
                                           │    open_paper_trade      │
                                           └──────────────────────────┘
```

---

## 2. Công thức Định lượng (Mathematical Formulas)

### 2.1 Actual Capital at Risk (Rủi ro vốn thực tế)
Rủi ro thực tế của một vị thế được tính từ khoảng cách dừng lỗ, hoàn toàn độc lập với đòn bẩy:
$$\text{Trade Risk (USD)} = |\text{Entry Price} - \text{Stop Price}| \times \text{Quantity} \times \text{Contract Size}$$
$$\text{Trade Risk (\%)} = \frac{\text{Trade Risk (USD)}}{\text{Account Equity}}$$

> **Lưu ý Quant:** Giá trị danh nghĩa $\text{Notional} = \text{Entry} \times \text{Quantity}$ và đòn bẩy $\text{Leverage}$ chỉ xác định tiền ký quỹ ($\text{Margin} = \frac{\text{Notional}}{\text{Leverage}}$), tuyệt đối **không làm biến dạng số tiền mất khi chạm Stop Loss**.

### 2.2 Portfolio Heat & Breakeven Budgeting
$$\text{Total Open Risk (\%)} = \sum_{i=1}^{N} \frac{\text{Open Risk}_i \text{ (USD)}}{\text{Account Equity}}$$
* **Cơ chế giải phóng rủi ro (Risk-Free Release):** Khi vị thế $i$ đã chạm TP1 hoặc dời Stop Loss về Entry hòa vốn ($\text{SL} \ge \text{Entry}$ với Long, hoặc $\text{SL} \le \text{Entry}$ với Short):
  $$\text{Open Risk}_i \text{ (USD)} = 0.0$$
* Nhờ đó, hạn mức rủi ro danh mục ($\text{Available Risk Budget}$) được tự động giải phóng để mở các vị thế tiềm năng tiếp theo.

### 2.3 Correlation-Adjusted Risk (Rủi ro có điều chỉnh tương quan)
Tập hợp 5 đồng coin crypto ($\text{BTC}, \text{ETH}, \text{SOL}, \text{BNB}, \text{XRP}$) có hệ số tương quan cao ($\rho \approx 0.70 - 0.85$). Rủi ro tương quan được tính bằng phương sai danh mục có hướng (Signed directional weights):
$$w_i = \text{sign}_i \times \frac{\text{Trade Risk}_i \text{ (USD)}}{\text{Account Equity}}, \quad \text{với } \text{sign} = \begin{cases} +1 & (\text{LONG}) \\ -1 & (\text{SHORT}) \end{cases}$$
$$\sigma_{\text{portfolio}}^2 = \sum_{i=1}^{M} \sum_{j=1}^{M} w_i \cdot w_j \cdot \rho_{i,j}$$
$$\text{Correlation Risk (\%)} = \sqrt{\max(0, \sigma_{\text{portfolio}}^2)}$$

* **Hiệu ứng cùng chiều (Concentration):** Nếu cùng mở 3 lệnh Long, rủi ro tương quan sẽ khuếch đại:
  $$\sqrt{3 \times 0.015^2 + 6 \times (0.015 \times 0.015 \times 0.80)} \approx 4.19\% > 3.5\% \rightarrow \text{Bị chặn!}$$
* **Hiệu ứng phòng hộ (Hedging):** Một vị thế Short sẽ có $w < 0$, tích số $w_{\text{Long}} \cdot w_{\text{Short}} \cdot \rho < 0$, làm giảm phương sai danh mục và tăng ngân sách an toàn.

---

## 3. Bảng Cấu hình Ngưỡng Rủi ro (Configuration Limits)

Tất cả các ngưỡng đều được định nghĩa tại [`config.py`](file:///c:/Code/config.py) và hỗ trợ override qua biến môi trường `.env`:

| Biến Cấu Hình | Giá Trị Mặc Định | Ý Nghĩa Vận Hành |
| :--- | :---: | :--- |
| `MAX_RISK_PER_TRADE` | `0.015` (1.5%) | Rủi ro tối đa cho 1 vị thế đơn lẻ theo ATR |
| `MAX_TOTAL_OPEN_RISK`| `0.040` (4.0%) | Tổng rủi ro tối đa mở đồng thời của toàn bộ danh mục |
| `MAX_OPEN_POSITIONS` | `3` | Số lượng vị thế mở tối đa tại một thời điểm |
| `MAX_LONG_RISK`      | `0.030` (3.0%) | Giới hạn rủi ro tối đa cho toàn bộ các vị thế chiều MUA (LONG) |
| `MAX_SHORT_RISK`     | `0.030` (3.0%) | Giới hạn rủi ro tối đa cho toàn bộ các vị thế chiều BÁN KHỐNG (SHORT) |
| `MAX_DAILY_LOSS`     | `0.030` (3.0%) | Mạch ngắt lỗ ngày: Dừng mở lệnh mới nếu Realized Loss 24h $\ge 3\%$ |
| `MAX_WEEKLY_LOSS`    | `0.060` (6.0%) | Mạch ngắt lỗ tuần: Dừng mở lệnh mới nếu Realized Loss 7 ngày $\ge 6\%$ |
| `MAX_CORRELATION_RISK`| `0.035` (3.5%) | Giới hạn rủi ro tương quan đa tài sản toàn danh mục |

---

## 4. Danh sách Mã Lý do Từ chối (Rejection Reason Codes)

Mỗi lần từ chối mở lệnh, hệ thống trả về `RiskDecision` với `reason_code` và giải thích chi tiết:

| Reason Code | Nguyên Nhân Kích Hoạt | Hành Động Hệ Thống |
| :--- | :--- | :--- |
| `INVALID_PORTFOLIO_STATE` | Equity bị thiếu, $\le 0$, NaN hoặc dữ liệu hỏng | Dừng ngay lập tức (`UNKNOWN RISK = DO NOT TRADE`) |
| `RISK_ENGINE_EXCEPTION` | Ngoại lệ/lỗi không mong muốn trong quá trình tính toán | Khóa lệnh mới ngay lập tức, kích hoạt cảnh báo Telegram |
| `INVALID_TRADE_PARAMS` | Entry/Stop $\le 0$, Long có Stop $\ge$ Entry, hoặc Short có Stop $\le$ Entry | Từ chối lệnh vi phạm logic toán học |
| `DAILY_LOSS_LIMIT_EXCEEDED` | Lỗ thực tế trong 24h qua vượt quá `MAX_DAILY_LOSS` (3.0%) | Ngắt mạch giao dịch ngày, khóa mọi vị thế mới |
| `WEEKLY_LOSS_LIMIT_EXCEEDED`| Lỗ thực tế trong 7 ngày qua vượt quá `MAX_WEEKLY_LOSS` (6.0%) | Ngắt mạch giao dịch tuần, khóa mọi vị thế mới |
| `MAX_POSITIONS_REACHED` | Đã có đủ `MAX_OPEN_POSITIONS` (3 vị thế đang mở toàn cầu) | Chặn mở thêm vị thế thứ 4 trên toàn bộ các sàn |
| `MAX_RISK_PER_TRADE_EXCEEDED` | Rủi ro lệnh mới vượt quá `MAX_RISK_PER_TRADE` (1.5%) | Yêu cầu giảm position size hoặc thắt chặt Stop |
| `MAX_TOTAL_OPEN_RISK_EXCEEDED`| Tổng rủi ro toàn cầu (Binance + Bybit) + lệnh mới $> 4.0\%$ | Bảo vệ ngân sách nhiệt lượng danh mục cross-exchange |
| `MAX_LONG_RISK_EXCEEDED` | Rủi ro cộng dồn các lệnh Long cross-exchange $> 3.0\%$ | Ngăn chặn hiện tượng Over-exposure một chiều Bull |
| `MAX_SHORT_RISK_EXCEEDED` | Rủi ro cộng dồn các lệnh Short cross-exchange $> 3.0\%$ | Ngăn chặn hiện tượng Over-exposure một chiều Bear |
| `CORRELATION_LIMIT_EXCEEDED` | Rủi ro tương quan sau khi thêm lệnh $> 3.5\%$ | Ngăn chặn gom quá nhiều coin cùng pha biến động |
| `ALLOWED` | Tất cả các lớp giáp bảo vệ đều thỏa mãn | Cho phép chuyển tiếp sang thẩm định AI & Khớp lệnh |

---

## 5. Global Cross-Exchange Portfolio Risk Model

Từ phiên bản hiện tại, rủi ro danh mục **không bao giờ được đánh giá đơn lẻ theo từng sàn**. Thay vào đó, toàn bộ vị thế trên Binance và Bybit được hợp nhất thành một `GlobalPortfolioState` canonical:
* **Tổng vốn (Total Equity):** Cộng gộp số dư khả dụng và ký quỹ từ Binance + Bybit.
* **Tổng vị thế mở (Open Positions):** Bao gồm toàn bộ vị thế trên cả 2 sàn.
* **Quy tắc ngân sách toàn cầu (Global Limits):**
  * Kịch bản: Binance đang chịu rủi ro 4.0% (BTC 1.5% + ETH 1.5% + SOL 1.0%). Khi Bybit nhận tín hiệu XRP Long 1.0%, lệnh XRP Long **BẮT BUỘC BỊ TỪ CHỐI** với lý do `MAX_TOTAL_OPEN_RISK_EXCEEDED`.

---

## 6. Cơ chế Fail-Closed Tuyệt Đối (Fail-Closed Architecture)

* **Nguyên tắc cốt lõi:** `UNKNOWN RISK = DO NOT TRADE`.
* Mọi ngoại lệ (Exception) phát sinh trong:
  * Tính toán khoảng cách rủi ro
  * Lấy số dư hoặc vốn
  * Tổng hợp ma trận tương quan
  * Truy vấn trạng thái danh mục
  $\rightarrow$ Đều được bọc trong khối `try...except` cấp cao nhất, trả về quyết định `RiskDecision(allowed=False, is_error=True, reason_code="RISK_ENGINE_EXCEPTION")`.
* **Cảnh báo Telegram:** Khi xảy ra lỗi rủi ro không lường trước, một thông báo khẩn cấp được bắn qua Telegram:
  ```text
  🚨 RISK ENGINE FAILURE
  New orders blocked
  Reason: ...
  ```

---

## 7. Lệnh Chạy Kiểm Thử Tự Động (Test Commands)

Chạy bộ test suite của Portfolio Risk Engine (bao gồm kiểm thử Cross-Exchange và Fail-Closed):
```powershell
python -m unittest tests/test_portfolio_risk_engine.py
```

Kiểm tra hồi quy toàn bộ hệ thống:
```powershell
python -m unittest discover -s tests -p "test_*.py"
```
