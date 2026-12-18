# TÀI LIỆU GLOBAL KILL SWITCH & PHÒNG THỦ KHẨN CẤP

## 1. TỔNG QUAN

`GlobalKillSwitch` là chốt chặn an toàn tối thượng của bot giao dịch. Nó ngăn chặn tuyệt đối tình trạng bot tiếp tục mở lệnh khi hệ thống rơi vào trạng thái không đáng tin cậy.

### 3 Trạng thái Vận hành Toàn cục:
* **`RUNNING`:** Hệ thống bình thường, cho phép mở vị thế mới (LONG, SHORT, SIDEWAY).
* **`TRADING_HALTED`:** Khóa mở toàn bộ lệnh mới. **Vẫn cho phép:** đọc trạng thái sàn, đối soát, bảo vệ vị thế hiện có, dời SL hòa vốn, trailing SL và đóng vị thế cắt lỗ/chốt lời.
* **`RECOVERY_REQUIRED`:** Sự cố nghiêm trọng (mismatch vị thế, sai lệch chiều mua bán, hỏng state file). Cần xác minh an toàn trước khi khôi phục.

---

## 2. 14 TRIGGERS KÍCH HOẠT KILL SWITCH

| Mã Trigger | Severity | Nguyên nhân phát hiện | Hành động tự động |
| :--- | :---: | :--- | :--- |
| `DAILY_LOSS_LIMIT` | HIGH | Lỗ ngày chạm ngưỡng (3.0%) | Khóa mở lệnh trong ngày |
| `WEEKLY_LOSS_LIMIT` | HIGH | Lỗ tuần chạm ngưỡng (6.0%) | Khóa mở lệnh trong tuần |
| `EXCHANGE_DISCONNECTED` | CRITICAL | Mất kết nối sàn liên tục | Khóa mở lệnh, gửi cảnh báo |
| `POSITION_MISMATCH` | CRITICAL | Missing Position (Local có sàn không) | Khóa mở lệnh, yêu cầu đối soát |
| `QUANTITY_MISMATCH` | HIGH | Lệch khối lượng > 2% giữa Local & Sàn | Khóa mở lệnh |
| `SIDE_MISMATCH` | CRITICAL | Lệch chiều giao dịch (Local Long, Sàn Short) | Khóa khẩn cấp toàn bộ hệ thống |
| `MISSING_SL` | HIGH | Vị thế mở nhưng thiếu Stop Loss trên sàn | Chặn lệnh mới, gắn SL khẩn cấp |
| `MISSING_TP` | HIGH | Vị thế mở nhưng thiếu Take Profit | Chặn lệnh mới |
| `DUPLICATE_ORDER` | CRITICAL | Mất liên lạc sau timeout không rõ trạng thái order | Chặn retry mù, khóa khẩn cấp |
| `INVALID_BALANCE` | HIGH | Số dư khả dụng hoặc margin không hợp lệ | Khóa mở lệnh |
| `INVALID_EQUITY` | CRITICAL | Equity âm, NaN hoặc không đọc được | Khóa khẩn cấp |
| `UNEXPECTED_LEVERAGE` | WARNING | Đòn bẩy sàn khác cấu hình | Cảnh báo Telegram |
| `CORRUPTED_LOCAL_STATE` | CRITICAL | File `paper_trades.json` bị hỏng, rỗng (0 bytes) | Cấm reset bừa bãi, khóa toàn hệ thống |
| `EXCESSIVE_API_ERRORS` | HIGH | Lỗi API sàn vượt ngưỡng cho phép liên tiếp | Tạm dừng quét thị trường |
| `MANUAL_HALT` | CRITICAL | Người dùng kích hoạt bằng lệnh `/kill` | Dừng ngay lập tức |

---

## 3. MÔ HÌNH PHÂN CẤP MỨC ĐỘ (SEVERITY MODEL)

* **`INFO`:** Thông tin ghi nhật ký (Reconciliation PASS, Order khớp đầy đủ).
* **`WARNING`:** Sai lệch nhỏ (Lệch giá vào lệnh < 1.5%, Orphan order đã hủy). Không ngắt bot, gửi cảnh báo log.
* **`HIGH`:** Rủi ro quản trị vốn (Chạm Daily Loss, lệch khối lượng, thiếu SL). Chuyển sang `TRADING_HALTED`.
* **`CRITICAL`:** Nguy cơ mất tiền nghiêm trọng (Side Mismatch, Missing/Ghost Position, file state hỏng, duplicate order nguy cơ). Chuyển sang `RECOVERY_REQUIRED`.

---

## 4. QUY TRÌNH KHÔI PHỤC AN TOÀN (RECOVERY FLOW)

Hệ thống **KHÔNG BAO GIỜ tự động tiếp tục giao dịch** chỉ vì API có mạng trở lại. Quy trình khôi phục:

```text
       TRADING_HALTED / RECOVERY_REQUIRED
                       │
                       ▼
             Kiểm tra can_resume_trading()
                       │
         ┌─────────────┴─────────────┐
         ▼                           ▼
  [ Có lỗi chưa giải quyết ]     [ Tất cả tiêu chí đạt ]
      Từ chối mở lại                     │
                                         ▼
                                  resume_trading()
                                         │
                                         ▼
                                  Chuyển sang RUNNING
                                  Báo Telegram khôi phục
```

### Lệnh Điều khiển Telegram:
* **Dừng khẩn cấp:** `/kill` hoặc `/halt` (Khóa toàn bộ hoạt động mở vị thế mới ngay lập tức)
* **Khôi phục an toàn:** `/resume` hoặc `/tieptuc`

### Quy trình Khôi phục Bắt buộc khi gõ `/resume`:
Tuyệt đối không có đường tắt (bypass). Lệnh `/resume` bắt buộc chạy toàn bộ quy trình:
```text
/resume
   ↓
Check exchange connectivity (kiểm tra kết nối CCXT Binance + Bybit)
   ↓
Fetch live positions (tải toàn bộ vị thế thực tế)
   ↓
Fetch live open orders (tải toàn bộ lệnh mở)
   ↓
Fresh reconciliation (đối soát tức thời)
   ↓
Verify native SL (xác minh mọi vị thế đều có Stop Loss)
   ↓
Verify native TP (xác minh mọi vị thế đều có Take Profit)
   ↓
Verify account/equity (xác minh vốn hợp lệ)
   ↓
Verify no critical mismatch
   ↓
[ĐẠT 100%] → RUNNING
[CÓ 1 LỖI] → RESUME REJECTED (Giữ nguyên trạng thái khóa)
```
