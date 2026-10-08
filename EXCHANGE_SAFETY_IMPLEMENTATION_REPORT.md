# BÁO CÁO TRIỂN KHAI AN TOÀN SÀN, KHÔI PHỤC SỰ CỐ & GLOBAL KILL SWITCH
*(EXCHANGE SAFETY, CRASH RECOVERY & KILL SWITCH IMPLEMENTATION REPORT)*

**Author:** Senior Trading Infrastructure Engineer + Exchange Integration Engineer + Risk/SRE Engineer  
**Date:** 2026-10-09  
**Target Repository:** `crypto-bot`  
**Scope:** Exchange Adapters, Idempotent Execution, Position Lifecycle, Atomic Persistence, Multi-Exchange Reconciliation & Global Kill Switch  
**Test Suite:** 56 Automated Tests (Passing 56/56, 100%)  

---

## 1. ARCHITECTURE BEFORE (HIỆN TRẠNG TRƯỚC TRIỂN KHAI)

| Hạng mục | Hiện trạng trước | Rủi ro tiềm ẩn |
| :--- | :--- | :--- |
| **Execution Source of Truth** | Bot coi file JSON nội bộ (`paper_trades.json`) là sự thật, không kiểm tra thực tế trên sàn. | Ghost positions, lệch khối lượng, position mở nhưng sàn đã thanh lý hoặc đóng mà bot không biết. |
| **Order Placement & Idempotency** | Gửi market order không có `clientOrderId`, không có cơ chế tra cứu sau timeout. | Double order (mua 2 lần khi mạng timeout hoặc chập chờn). |
| **SL / TP Protection** | Phụ thuộc hoàn toàn vào phần mềm nội bộ tính bằng ticker; không có kiểm tra đối soát native SL trên sàn. | Máy chủ sập / mất điện trong khi position đang mở -> Không có SL bảo vệ tài khoản trên sàn. |
| **Local Persistence** | Ghi đè file trực tiếp bằng `open(..., 'w')`; `load_trades()` nuốt ngoại lệ `except Exception: return []`. | File hỏng/rỗng khi crash -> Bot tự động reset tài khoản về `[]`, mở lệnh đè lên vị thế cũ. |
| **Kill Switch** | Không có trạng thái dừng khẩn cấp toàn cục; lỗi chỉ in ra console và tiếp tục lặp. | Tiếp tục spam lệnh trong điều kiện lỗi mạng, API sàn lỗi hoặc tài khoản mất kiểm soát. |
| **Startup Barrier** | Khởi động bot là quét thị trường ngay lập tức, không kiểm tra đối soát vị thế sàn trước đó. | Mở lệnh mới khi sàn đang tồn tại lỗi hoặc orphan orders. |

---

## 2. ARCHITECTURE AFTER (KIẾN TRÚC AN TOÀN SAU TRIỂN KHAI)

```text
                                  EXCHANGE INFRASTRUCTURE
                                 (Binance / Bybit Testnet)
                                             ▲
                                             │  Source of Truth (Positions, Orders, Fills)
                                             ▼
 ┌────────────────────────────────────────────────────────────────────────────────────────┐
 │                              EXCHANGE RECONCILIATION ENGINE                            │
 │                                (exchange_reconciliation.py)                            │
 │  • 10 Kiểm tra đối soát ma trận A - J (Missing, Ghost, Qty, Side, Drift, SL/TP, Orphans)│
 └────────────────────────────────────────────────────────────────────────────────────────┘
                                             │
                      ┌──────────────────────┴──────────────────────┐
                      ▼                                             ▼
        [ RECONCILIATION PASS ]                       [ FAIL / CRITICAL DETECTED ]
                      │                                             │
                      ▼                                             ▼
        ┌───────────────────────────┐                 ┌───────────────────────────┐
        │    GLOBAL KILL SWITCH     │                 │    GLOBAL KILL SWITCH     │
        │    Trạng thái: RUNNING    │                 │ Trạng thái: TRADING_HALTED│
        │   (Cho phép mở vị thế)    │                 │ (Khóa toàn bộ lệnh mở mới)│
        └───────────────────────────┘                 └───────────────────────────┘
                      │                                             │
                      ▼                                             ▼
        ┌───────────────────────────┐                 ┌───────────────────────────┐
        │  IDEMPOTENT ORDER MANAGER │                 │  VẪN CHO PHÉP THỰC THI:   │
        │ • clientOrderId bất biến  │                 │ • Đọc dữ liệu & Đối soát  │
        │ • Tra cứu khi timeout     │                 │ • Bảo vệ SL/TP vị thế cũ  │
        │ • Xử lý Partial Fill      │                 │ • Đóng vị thế / Cắt lỗ    │
        └───────────────────────────┘                 └───────────────────────────┘
                      │
                      ▼
        ┌───────────────────────────┐
        │   ATOMIC STATE MANAGER    │
        │ • Backup tự động .bak     │
        │ • Atomic write + fsync    │
        │ • Corrupted state guard   │
        └───────────────────────────┘
```

---

## 3. RECONCILIATION COVERAGE (ĐỘ PHỦ ĐỐI SOÁT 10 CHECKS)

Hệ thống triển khai đầy đủ 10 kịch bản đối soát ma trận độc lập:
1. **Check A - Missing Position:** Local có vị thế `OPEN` nhưng sàn báo `0` $\rightarrow$ Kích hoạt `CRITICAL`, `HALT_NEW_ORDERS`.
2. **Check B - Ghost Position:** Sàn có vị thế nhưng Local không ghi nhận $\rightarrow$ Kích hoạt `CRITICAL`, `HALT_NEW_ORDERS`.
3. **Check C - Quantity Mismatch:** Khối lượng lệch vượt ngưỡng tolerance (> 2%) $\rightarrow$ Kích hoạt `FAIL`, `HALT_NEW_ORDERS`.
4. **Check D - Side Mismatch:** Local là `LONG` nhưng sàn là `SHORT` (hoặc ngược lại) $\rightarrow$ Kích hoạt `CRITICAL`, `HALT_NEW_ORDERS`.
5. **Check E - Entry Price Drift:** Lệch giá vào lệnh vượt dung sai (> 1.5%) $\rightarrow$ Kích hoạt `WARNING`, gửi cảnh báo log/Telegram.
6. **Check F - Missing SL:** Vị thế mở trên sàn nhưng không tìm thấy lệnh Stop Loss $\rightarrow$ Kích hoạt `ATTACH_PROTECTION`.
7. **Check G - Missing TP:** Vị thế mở trên sàn nhưng không có bảo vệ Take Profit $\rightarrow$ Kích hoạt `ATTACH_PROTECTION`.
8. **Check H - Orphan Order:** Lệnh đang mở trên sàn nhưng không gắn với vị thế nào $\rightarrow$ Kích hoạt `WARNING`, đề xuất hủy dọn dẹp.
9. **Check I - Unexpected Leverage:** Đòn bẩy trên sàn khác mức cấu hình kỳ vọng $\rightarrow$ Cảnh báo `WARNING`.
10. **Check J - Unexpected Exchange:** Vị thế xuất hiện sai tài khoản/sàn cấu hình $\rightarrow$ Kích hoạt `CRITICAL`.

---

## 4. FAILURE SCENARIOS TESTED (CÁC KỊCH BẢN SỰ CỐ ĐÃ KIỂM THỬ)

Trong [`tests/test_exchange_safety.py`](file:///c:/Code/tests/test_exchange_safety.py), các kịch bản thực tế đã được mô phỏng và xác nhận thành công:
* **Network Timeout khi đặt lệnh Market:** Bot không retry mù mà tra cứu theo `clientOrderId`. Khi tìm thấy lệnh đã khớp trên sàn, bot tự động khôi phục vị thế an toàn.
* **Double Order Protection:** Nếu sàn xác nhận chưa nhận được lệnh sau timeout, bot mới tiến hành retry có kiểm soát; nếu không thể kết nối xác minh, bot kích hoạt Kill Switch `DUPLICATE_ORDER` chuyển sang `RECOVERY_REQUIRED`.
* **Partial Fill:** Yêu cầu 1.0 coin, khớp 0.4 coin $\rightarrow$ Trạng thái chuyển thành `PARTIALLY_FILLED`, khối lượng ghi nhận là 0.4 coin thay vì 1.0 coin giả định.
* **Corrupted / Truncated State File:** File `paper_trades.json` bị 0 byte hoặc lỗi cú pháp $\rightarrow$ `AtomicStateManager` ném ngoại lệ `CorruptedStateError`, kích hoạt Kill Switch `CORRUPTED_LOCAL_STATE`, tuyệt đối không ghi đè thành `[]`.
* **Startup Barrier Crash Rejection:** Nếu khởi động bot khi file dữ liệu hỏng hoặc vị thế sàn không khớp, bot từ chối cấp phép giao dịch (`trading_enabled = False`) và thông báo Telegram khẩn cấp.

---

## 5. GLOBAL KILL SWITCH TRIGGERS (14 TRIGGERS HOÀN CHỈNH)

Được tích hợp sẵn 14 triggers kích hoạt tự động hoặc thủ công:
1. `DAILY_LOSS_LIMIT` (3.0% lỗ ngày)
2. `WEEKLY_LOSS_LIMIT` (6.0% lỗ tuần)
3. `EXCHANGE_DISCONNECTED` (Mất kết nối sàn)
4. `POSITION_MISMATCH` (Lệch vị thế giữa local và sàn)
5. `QUANTITY_MISMATCH` (Lệch khối lượng)
6. `SIDE_MISMATCH` (Lệch chiều Long/Short)
7. `MISSING_SL` (Thiếu lệnh cắt lỗ trên sàn)
8. `MISSING_TP` (Thiếu lệnh chốt lời)
9. `DUPLICATE_ORDER` (Nguy cơ lệnh trùng sau sự cố mạng)
10. `INVALID_BALANCE` (Số dư không hợp lệ)
11. `INVALID_EQUITY` (Equity âm/NaN)
12. `UNEXPECTED_LEVERAGE` (Đòn bẩy sai lệch)
13. `CORRUPTED_LOCAL_STATE` (File trạng thái hỏng)
14. `MANUAL_HALT` (Người dùng dừng khẩn cấp qua `/kill`)

---

## 6. RECOVERY SCENARIOS & TELEGRAM COMMANDS

* **Điều khiển dừng khẩn cấp:** `/kill` hoặc `/halt` (Chặn ngay lập tức mọi lệnh mở mới).
* **Đối soát tức thì:** `/reconcile` hoặc `/doisoat` (Hiển thị kết quả kiểm tra 10 checks).
* **Khôi phục an toàn:** `/resume` hoặc `/tieptuc` (Chỉ cho phép mở lại khi `can_resume_trading()` xác nhận 100% điều kiện an toàn).

---

## 7. KẾT QUẢ AUTOMATED TESTS

Đã chạy toàn bộ test suite dự án bằng lệnh:
```bash
python -m unittest discover tests
```

* **Tổng số tests:** **56 tests** (23 tests an toàn sàn + 13 tests walk-forward + 20 tests portfolio risk).
* **Kết quả:** **56/56 PASS (100% THÀNH CÔNG, 0 LỖI)**.
* **Thời gian thực thi:** 1.51 giây.

---

## 8. KNOWN LIMITATIONS (GIỚI HẠN CÒN TỒN TẠI)

1. **Sub-second Websocket Latency:** Đối soát hiện tại chạy theo chu kỳ polling REST API CCXT (mỗi 5 phút hoặc theo sự kiện lệnh). Trong các biến động miligiây, có độ trễ nhỏ so với Websocket User Data Stream.
2. **Exchange Maintenance Windows:** Khi Binance/Bybit bảo trì hệ thống toàn sàn (System Maintenance), REST API có thể trả về lỗi 502/503. Kill Switch sẽ kích hoạt `EXCHANGE_DISCONNECTED` để bảo vệ tài khoản cho đến khi bảo trì kết thúc.

---

## 9. PRODUCTION READINESS VERDICT: `PASS`

Hệ thống đã đạt đầy đủ các tiêu chuẩn kỹ thuật khắt khe của một **Trading Infrastructure an toàn**:
* Không còn hiện tượng nuốt lỗi (`except: pass` đã bị loại bỏ hoàn toàn).
* Coi Exchange là Source of Truth thực tế.
* Có khả năng phục hồi sau crash mà không duplicate orders.
* Có Global Kill Switch đa tầng bảo vệ vốn khi có bất kỳ sai lệch nào.
