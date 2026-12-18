# 🛡️ Native Stop-Loss & Take-Profit Integration Architecture

## 1. Overview & Principles

Native SL/TP bảo vệ vốn trực tiếp trên sổ lệnh của sàn giao dịch (Exchange Engine), đảm bảo vị thế được cắt lỗ an toàn ngay cả khi:
- Server của bot mất điện hoặc mất kết nối Internet.
- Chương trình bot gặp sự cố (crash / reboot).
- Độ trễ mạng (latency spike) trong các đợt flash crash.

**Nguyên tắc tối thượng:**
> **Vị thế mở nhưng chưa xác minh được lệnh bảo vệ trên sàn = Trạng thái sự cố khẩn cấp (CRITICAL RECOVERY).**  
> Tuyệt đối không đánh dấu `OPEN_AND_PROTECTED` dựa trên trạng thái local hoặc giả định rằng API call đã thành công mà chưa xác minh lại qua exchange state thật.

---

## 2. Toàn bộ Luồng Thực Thi Lệnh (Execution & Protection Lifecycle)

```text
Trade Signal (Long / Short)
         ↓
Portfolio Risk Engine Validation (Max Risk, Drawdown, Margin)
         ↓
Target Exchange & Market Selection (Binance / Bybit, Spot / Futures)
         ↓
Idempotent Market Order Submission (Unique clientOrderId)
         ↓
[Network Timeout / Ambiguous Response?]
    ├── YES → Query Exchange by clientOrderId (No Blind Retry!)
    └── NO  → Parse Fill Details
         ↓
Resolve Actual Fill (Full Fill vs Partial Fill)
         ↓
Compute Intended Protective Levels (SL & TP based on Actual Quantity)
         ↓
Place Native Stop Loss (place_native_stop_loss)
         ↓
Place Native Take Profit (place_native_take_profit)
         ↓
Fetch Actual Exchange State & Verify Protection (verify_position_protection)
         ↓
[All Protection Checks PASS?]
    ├── YES → Mark Position OPEN & PROTECTED (Save to Atomic Local State)
    └── NO  → Trigger Kill Switch (HALT NEW ORDERS) + Critical Alert + Auto-Recovery
```

---

## 3. Phân biệt Thị trường (Spot vs Futures) & Định tuyến Lệnh

### 3.1. Chống Định tuyến Lệnh Sai Thị trường
- **SHORT trên Spot Market bị REJECT ngay lập tức:**
  Sàn giao dịch Spot không hỗ trợ bán khống tài sản không sở hữu (naked short). Hệ thống ngăn chặn việc vô tình biến lệnh Short thành lệnh Mua Spot hoặc bán tháo coin lưu trữ.
- **Futures Routing:**
  Lệnh bảo vệ vị thế Futures bắt buộc sử dụng cờ `reduceOnly: True` và đúng chiều đóng lệnh:
  - Vị thế **LONG**: Native SL là lệnh `SELL` (kích hoạt khi giá giảm chạm `stop_price`), Native TP là lệnh `SELL` (chạm `take_profit_price`).
  - Vị thế **SHORT**: Native SL là lệnh `BUY` (kích hoạt khi giá tăng chạm `stop_price`), Native TP là lệnh `BUY` (chạm `take_profit_price`).

---

## 4. Bảo vệ Dựa trên Khối lượng Khớp Thực tế (Partial Fill Handling)

Khi đặt lệnh thị trường có khối lượng yêu cầu $Q_{\text{req}} = 1.0$, nếu sàn chỉ khớp một phần:
$$Q_{\text{filled}} = 0.4 \quad (< 0.99 \times Q_{\text{req}})$$

1. Hệ thống ghi nhận vị thế ở trạng thái `PARTIALLY_FILLED`.
2. Khối lượng bảo vệ cho SL và TP được tính toán **chính xác theo $Q_{\text{filled}} = 0.4$**, không đặt cho 1.0.
3. Hàm `verify_position_protection` kiểm tra dung sai bao phủ (coverage tolerance 98%):
   $$\text{Coverage Ratio} = \frac{\sum Q_{\text{protective}}}{Q_{\text{filled}}} \ge 0.98$$
   Nếu phát hiện độ lệch, báo lỗi `QUANTITY_UNDERCOVERED` và phong tỏa lệnh mới.

---

## 5. Xử lý Timeout và Chống Lệnh Trùng Lặp (Idempotency)

- Mỗi lệnh mở vị thế được gắn một `clientOrderId` độc nhất dựa trên timestamp nano-giây và UUID.
- Khi gặp lỗi mạng (Socket Timeout, Read Timeout):
  1. Không bao giờ gửi lệnh retry mù (Blind Retry).
  2. Dừng 1.0 giây để sàn xử lý xong order queue.
  3. Tra cứu sàn bằng `clientOrderId`.
  4. Nếu sàn xác nhận lệnh đã khớp: Thu hồi dữ liệu fill và tiếp tục quy trình đặt SL/TP.
  5. Nếu sàn xác nhận lệnh không hề tồn tại: Đánh dấu thất bại an toàn (`safe_to_retry`).
  6. Nếu sàn không thể kết nối để tra cứu: Kích hoạt Kill Switch mức `CRITICAL` do trạng thái không rõ ràng (`DUPLICATE_ORDER`).

---

## 6. Giữ Nguyên Semantics Chiến lược: TP1 + Runner + Trailing Stop

Chiến lược hiện tại hỗ trợ chốt lời từng phần (Partial TP1) và gồng lãi với runner:

1. **Khởi tạo vị thế:**
   Native SL bao phủ 100% khối lượng thực tế.
2. **Khớp TP1:**
   - Đóng 50% khối lượng vị thế.
   - Hàm `open_trade()` / `monitor_trades()` cập nhật lại khối lượng còn lại trên sàn.
   - Lệnh Native SL được cập nhật lại theo khối lượng runner (50% còn lại).
3. **Dịch Stop Loss về Hòa vốn (Breakeven):**
   - Khi giá chạm ngưỡng Breakeven, gọi `place_native_stop_loss` với mức giá vào lệnh (`entry_price`).
   - Sàn cập nhật lệnh stop loss mới và hủy lệnh cũ.
   - Gọi `verify_position_protection` để xác nhận lệnh SL mới đã tồn tại trên sàn.
4. **Trailing Stop theo EMA20:**
   - Khi EMA20 tịnh tiến có lợi, native SL được cập nhật nâng dần theo trailing price.
   - Tuyệt đối không để xảy ra khoảng trống không được bảo vệ (unprotected gap) giữa lúc hủy lệnh cũ và đặt lệnh mới.

---

## 7. Quy trình Xác minh Bảo vệ Hai Tầng (`verify_position_protection`)

Hệ thống hỗ trợ kiểm tra bảo vệ qua cả hai cơ chế sàn:

1. **Position-Level Protection:**  
   Đối với các sàn hỗ trợ gắn SL/TP trực tiếp vào thuộc tính của vị thế (Bybit USDT Perpetual hoặc Binance Futures Contract config), hệ thống đọc `raw_data["stopLoss"]` và `raw_data["takeProfit"]`. Nếu tồn tại mức giá hợp lệ, đánh giá `pos_level_sl = True`.
2. **Order-Level Protection:**  
   Đối với các sàn quản lý bảo vệ qua sổ lệnh đang mở (Open Orders), hệ thống quét toàn bộ danh sách lệnh và kiểm tra:
   - Thuộc tính loại lệnh: `stop_market`, `stop_limit`, `take_profit_market`, `limit`.
   - Chiều đóng lệnh: `side == close_side` hoặc `is_reduce_only == True`.
   - Độ bao phủ khối lượng: Tổng khối lượng lệnh bảo vệ phải khớp với khối lượng vị thế.
3. **Leverage Verification:**  
   Khi `CHECK_EXCHANGE_LEVERAGE` được bật, kiểm tra đòn bẩy trên sàn phải khớp với cấu hình hệ thống (mặc định 1.0x). Nếu lệch, đánh dấu `UNEXPECTED_LEVERAGE`.
