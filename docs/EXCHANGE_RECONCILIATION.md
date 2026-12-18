# HƯỚNG DẪN ĐỐI SOÁT SÀN (EXCHANGE RECONCILIATION ENGINE)

## 1. TỔNG QUAN & NGUYÊN TẮC CỐT LÕI

Mục tiêu duy nhất: **Đảm bảo Bot luôn nắm chính xác trạng thái thực thi trên sàn, coi Exchange là Source of Truth.**

```text
       LOCAL BOT STATE                              EXCHANGE STATE
   (Ý định + Lịch sử + Metadata)              (Chân lý vị thế & Khớp lệnh)
                 \                                     /
                  \                                   /
                   ▼                                 ▼
             ┌─────────────────────────────────────────────┐
             │      EXCHANGE RECONCILIATION ENGINE         │
             │       (10 Kiểm tra đối soát A - J)          │
             └─────────────────────────────────────────────┘
                                   │
              ┌────────────────────┴────────────────────┐
              ▼                                         ▼
           [ PASS ]                          [ CRITICAL / FAIL ]
      Tiếp tục giao dịch                  Kích hoạt Global Kill Switch
                                          Khóa toàn bộ lệnh mở mới
```

### Nguyên tắc Vàng:
* **Exchange là Execution Source of Truth:** Vị thế mở thực tế, khối lượng thực khớp, giá entry, lệnh điều kiện SL/TP đang treo trên sàn là sự thật tuyệt đối.
* **Local State là Intent & Audit Trail:** Local JSON ghi nhận metadata (AI score, regime, strategy type), không được ghi đè hay làm sai lệch sự thật trên sàn.
* **UNKNOWN = UNSAFE; UNSAFE = NO NEW ORDERS:** Khi trạng thái đối soát không rõ ràng hoặc xuất hiện sai lệch nghiêm trọng, hệ thống ngay lập tức khóa mở lệnh mới.

---

## 2. MA TRẬN 10 KIỂM TRA ĐỐI SOÁT (CHECKS A - J)

| Mã Check | Tên Kiểm Tra | Mô tả Tình Huống | Mức Độ (Severity) | Hành Động Xử Lý |
| :---: | :--- | :--- | :---: | :--- |
| **A** | **Missing Position** | Local ghi nhận OPEN nhưng sàn không có vị thế | **CRITICAL** | `HALT_NEW_ORDERS` |
| **B** | **Ghost Position** | Sàn có vị thế mở nhưng Local không biết | **CRITICAL** | `HALT_NEW_ORDERS` |
| **C** | **Quantity Mismatch** | Khối lượng lệch vượt dung sai (> 2%) | **HIGH** | `HALT_NEW_ORDERS` |
| **D** | **Side Mismatch** | Local LONG nhưng sàn SHORT (hoặc ngược lại) | **CRITICAL** | `HALT_NEW_ORDERS` |
| **E** | **Entry Drift** | Giá vào lệnh lệch vượt dung sai (> 1.5%) | **WARNING** | `ALERT_ONLY` |
| **F** | **Missing SL** | Vị thế mở nhưng thiếu lệnh Stop Loss trên sàn | **HIGH** | `ATTACH_PROTECTION` |
| **G** | **Missing TP** | Vị thế mở nhưng thiếu bảo vệ Take Profit | **HIGH** | `ATTACH_PROTECTION` |
| **H** | **Orphan Order** | Lệnh treo trên sàn không gắn với vị thế nào | **WARNING** | `ALERT_ONLY` |
| **I** | **Unexpected Leverage** | Đòn bẩy trên sàn khác cấu hình dự kiến | **WARNING** | `ALERT_ONLY` |
| **J** | **Unexpected Exchange** | Vị thế nằm sai tài khoản hoặc sai sàn | **CRITICAL** | `HALT_NEW_ORDERS` |

---

## 3. CẤU TRÚC KẾT QUẢ ĐỐI SOÁT (STRUCTURED RESULT)

Hàm `reconcile_symbol()` trả về một đối tượng `ReconciliationResult` có cấu trúc hoàn chỉnh:

```json
{
  "status": "FAIL",
  "exchange": "BINANCE",
  "symbol": "BTC/USDT",
  "checks": {
    "position": "PASS",
    "quantity": "FAIL",
    "side": "PASS",
    "entry_price": "PASS",
    "sl": "PASS",
    "tp": "PASS",
    "orphan_orders": "PASS",
    "leverage": "PASS",
    "exchange": "PASS"
  },
  "severity": "HIGH",
  "action": "HALT_NEW_ORDERS",
  "message": "QUANTITY MISMATCH: Local kỳ vọng 0.0500 nhưng Exchange có 0.0250 (Lệch 50.00%)!",
  "timestamp": "2026-10-09 01:00:00 UTC"
}
```

---

## 4. TẦN SUẤT & THỜI ĐIỂM ĐỐI SOÁT

Hệ thống kích hoạt đối soát tại 5 thời điểm trọng yếu với **Live CCXT Data**:
1. **Startup Recovery Barrier:** Khi bot khởi động lại (trước khi cho phép quét hoặc mở lệnh) $\rightarrow$ gọi `fetch_live_exchange_state()` thực sự, không dùng mock/empty map.
2. **Pre-Trade Gate:** Trước khi gửi bất kỳ lệnh Mua/Bán mới nào.
3. **Post-Execution Check:** Ngay sau khi lệnh Mua/Bán khớp xong để xác nhận vị thế và gắn native SL/TP.
4. **Post-Position Close:** Sau khi một vị thế đóng để đảm bảo không còn lệnh orphan treo trên sàn.
5. **Periodic Reconciliation Loop:** Chạy độc lập mỗi 5 phút (`RECONCILIATION_INTERVAL_SEC = 300`) được tích hợp trực tiếp vào vòng lặp runtime `main.py`.

---

## 5. BẮT BUỘC BẢO VỆ NATIVE SL/TP & KIỂM TRA ĐÒN BẨY

* `REQUIRE_NATIVE_EXCHANGE_SL = True`: Mọi vị thế mở trên sàn BẮT BUỘC phải có lệnh Stop Loss treo trên sàn. Nếu thiếu $\rightarrow$ Khóa mở lệnh mới, kích hoạt cảnh báo, thử đặt bù Stop Loss an toàn.
* `REQUIRE_NATIVE_EXCHANGE_TP = True`: Mọi vị thế mở trên sàn BẮT BUỘC phải có lệnh Take Profit treo trên sàn. Nếu thiếu $\rightarrow$ Báo lỗi `MISSING_TP`, tự động đặt bù hoặc khóa mở lệnh mới.
* `CHECK_EXCHANGE_LEVERAGE = True`: Trên sàn Futures (Bybit), đòn bẩy thực tế trên sàn phải khớp với kỳ vọng. Lệch đòn bẩy $\rightarrow$ Khóa mở lệnh mới ngay lập tức.

---

## 6. LỆNH ĐIỀU KHIỂN TELEGRAM /reconcile

Lệnh `/reconcile` (hoặc `/doisoat`) **bắt buộc truy vấn trạng thái thời gian thực từ sàn giao dịch**:
1. Gọi `fetch_live_exchange_state()` $\rightarrow$ kết nối CCXT query trực tiếp Binance và Bybit.
2. Tuyệt đối không dùng bản đồ rỗng `{"binance": [], "bybit": []}` hay dữ liệu giả định cục bộ.
3. Đối soát toàn diện giữa Local state và Live Exchange.
4. Trả kết quả bảng trạng thái trực quan ngay trong tin nhắn Telegram.
