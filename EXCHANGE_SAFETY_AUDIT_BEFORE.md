# EXCHANGE SAFETY & STATE INTEGRITY AUDIT (BEFORE)

**Auditor:** Senior Trading Infrastructure Engineer + Exchange Integration Engineer + Risk/SRE Engineer  
**Date:** 2026-10-09  
**Target Repository:** Crypto Trading Bot (`crypto-bot`)  
**Scope:** Exchange Adapters, Order Execution, Position Tracking, SL/TP Protection, Persistence, Crash Recovery & Kill Switch  

---

## 1. TỔNG QUAN HIỆN TRẠNG KIẾN TRÚC TRƯỚC AUDIT

Codebase hiện tại vận hành mô hình lai:
* **Chiến lược:** Phân tích đa khung thời gian kết hợp Gemini AI và Portfolio Risk Engine.
* **Môi trường:** Chạy chế độ Paper Trading (`paper_trades.json`) kết hợp tùy chọn Testnet CCXT (`multi_exchange_trader.py`, `testnet_trader.py`).
* **Hỗ trợ sàn:** Binance và Bybit.

Tuy nhiên, **hệ thống quản trị trạng thái thực thi (execution state management) và an toàn sàn (exchange safety) còn tồn tại nhiều lỗ hổng nghiêm trọng** có thể dẫn đến mất vốn nếu chạy tài khoản thực hoặc gặp sự cố mạng/crash máy chủ.

---

## 2. PHÂN TÍCH CHI TIẾT THEO TỪNG THÀNH PHẦN

### 2.1. Nơi mở Position & Đặt lệnh (Order Placement)
* **File:** [`multi_exchange_trader.py`](file:///c:/Code/multi_exchange_trader.py#L74-L110) (`place_multi_market_buy`) và [`testnet_trader.py`](file:///c:/Code/testnet_trader.py#L49-L89) (`place_testnet_market_buy`).
* **File Paper:** [`paper_trader.py`](file:///c:/Code/paper_trader.py#L167-L321) (`open_paper_trade`).
* **Thực trạng:**
  * Lệnh gửi lên sàn qua `client.create_market_buy_order(symbol, amount)` **KHÔNG truyền `clientOrderId` (hoặc idempotency key)**.
  * Khi hàm bị Network Timeout hoặc Exchange 5xx, bot rơi vào tình trạng **Unknown State**: không biết lệnh đã được exchange khớp hay chưa.
  * Không có cơ chế truy vấn lại theo `clientOrderId` trước khi thử lại; nếu retry mù sẽ gây **Double Order (Mua x2)**.

### 2.2. Nơi đóng Position (Order Exit / Close)
* **File:** [`multi_exchange_trader.py`](file:///c:/Code/multi_exchange_trader.py#L112-L148) (`place_multi_market_sell`) và [`paper_trader.py`](file:///c:/Code/paper_trader.py#L322-L586) (`check_and_update_paper_trades`).
* **Thực trạng:**
  * Lệnh đóng được thực hiện bằng cách so sánh giá ticker định kỳ (15 phút / theo vòng lặp).
  * Trong `multi_exchange_trader.py`, `place_multi_market_sell` lấy `free_amount` từ balance rồi bán market.
  * Nếu balance trả về 0 (ví dụ mạng chậm hoặc API lỗi), bot chỉ in `error` và bỏ qua, không kích hoạt cơ chế khẩn cấp hay kiểm tra vị thế thật.

### 2.3. Nơi đặt Stop Loss (SL) & Take Profit (TP)
* **Thực trạng:**
  * Mặc dù cấu hình ghi nhận hỗ trợ "Native SL/TP trên exchange", trong mã nguồn [`multi_exchange_trader.py`](file:///c:/Code/multi_exchange_trader.py) và [`testnet_trader.py`](file:///c:/Code/testnet_trader.py) **hoàn toàn chưa có hàm gửi lệnh điều kiện (Stop Market / Limit TP / OCO) lên sàn**.
  * Toàn bộ việc chốt lời / cắt lỗ hiện phụ thuộc vào phần mềm nội bộ tại [`paper_trader.py`](file:///c:/Code/paper_trader.py) thông qua vòng lặp định kỳ `check_and_update_paper_trades()`.
  * **RỦI RO NGUY HIỂM:** Nếu bot bị crash, mất kết nối mạng hoặc server AWS gặp sự cố trong khi position đang mở trên exchange, **không hề có Native SL trên exchange bảo vệ**. Tài khoản có thể bị thanh lý hoặc sụt giảm nghiêm trọng.

### 2.4. Trạng thái vị thế (Position Fetch & Open Orders)
* **Thực trạng:**
  * Không có lời gọi nào tới `fetch_positions()` hoặc `fetch_open_orders()`.
  * Bot chỉ gọi `fetch_balance()` và `fetch_ticker()`.
  * Khi vị thế Futures mở trên sàn, bot không hề biết vị thế thực tế của sàn có quy mô bao nhiêu, đòn bẩy bao nhiêu, liquidation price ở đâu.

### 2.5. Cập nhật Local State & Tính bền vững (Persistence)
* **File:** [`paper_trader.py`](file:///c:/Code/paper_trader.py#L31-L43) (`load_trades`, `save_trades`).
* **Thực trạng:**
  * Hàm `save_trades()` dùng `open(TRADES_FILE, 'w')` trực tiếp mà **không qua file ghi tạm và đổi tên nguyên tử (Atomic Write)**. Nếu server bị ngắt nguồn hoặc kill process đúng lúc đang ghi JSON, file sẽ bị rỗng (`0 bytes`) hoặc bị cụt (corrupted/truncated).
  * Hàm `load_trades()` có đoạn mã nuốt lỗi nguy hiểm:
    ```python
    except Exception:
        return []
    ```
    Nếu file JSON bị lỗi cú pháp, `load_trades()` tự động trả về mảng rỗng `[]`. Khi đó bot tưởng rằng không có lệnh nào đang chạy và **tự động reset danh mục hoặc mở lệnh mới đè lên**, gây thảm họa Ghost Position.

### 2.6. Quy trình khởi động lại (Startup & Restart Flow)
* **File:** [`main.py`](file:///c:/Code/main.py#L303-L334).
* **Thực trạng:**
  * Khi bot start:
    ```text
    START -> In thông báo Telegram -> Bật Telegram listener -> Vào vòng lặp quét ngay
    ```
  * **HOÀN TOÀN THIẾU:**
    * Không tải và đối chiếu vị thế giữa Local State và Exchange.
    * Không kiểm tra xem trên sàn có lệnh SL/TP còn treo hay không.
    * Không kiểm tra orphan orders hay mismatch quantity.
    * Cho phép bot mở lệnh mới ngay lập tức mà không cần chứng minh sàn đang ở trạng thái an toàn.

### 2.7. Xử lý ngoại lệ và Silent Failures
* **File:** [`main.py`](file:///c:/Code/main.py#L325-L327)
  ```python
  except Exception as e:
      print(f"❌ Lỗi hệ thống: {e}")
  ```
  Mọi exception được in ra console rồi bot ngủ và tiếp tục lặp lại. Không có cơ chế phân loại mức độ nghiêm trọng (Severity), không kích hoạt Kill Switch khi lỗi critical lặp lại.

---

## 3. DANH MỤC LỖ HỔNG & THIẾU SÓT CẦN GIẢI QUYẾT

| Mã | Hạng mục | Rủi ro phát hiện | Mức độ | Yêu cầu khắc phục |
| :---: | :--- | :--- | :---: | :--- |
| **SEC-01** | **Source of Truth** | Bot coi file json địa phương là sự thật, không coi Exchange là Execution Source of Truth. | **CRITICAL** | Exchange phải là chân lý thực tế cho vị thế, khối lượng, lệnh bảo vệ. |
| **SEC-02** | **Reconciliation** | Không có module đối soát giữa local state và exchange. | **CRITICAL** | Xây dựng `ExchangeReconciliationEngine` kiểm tra 10 khía cạnh mismatch. |
| **SEC-03** | **Position State** | Trạng thái position chỉ gồm vài chuỗi (`OPEN`, `CLOSED_TP`, `CLOSED_SL`), thiếu vòng đời chuẩn. | **HIGH** | Chuẩn hóa `PositionLifecycleState` FSM. |
| **SEC-04** | **Duplicate Order** | Đặt lệnh không có `clientOrderId`, timeout dễ dẫn đến retry mù. | **CRITICAL** | Tạo `IdempotentOrderManager` với `clientOrderId` và truy vấn trước khi retry. |
| **SEC-05** | **Missing SL/TP Guard** | Vị thế mở nhưng thiếu native SL/TP không bị phát hiện hoặc chặn. | **CRITICAL** | Phát hiện missing SL/TP -> Chặn mở lệnh mới, alert, thử gắn protection an toàn. |
| **SEC-06** | **Global Kill Switch** | Chưa có cờ dừng khẩn cấp toàn cục (`TRADING_HALTED`) có khả năng chặn tất cả các luồng Long/Short/Sideway. | **CRITICAL** | Xây dựng `GlobalKillSwitch` đa tầng kích hoạt theo trigger và severity. |
| **SEC-07** | **Atomic Persistence** | `paper_trades.json` có thể bị hỏng khi crash; `load_trades()` nuốt exception và trả về `[]`. | **HIGH** | Cải tiến Atomic Write, tự động backup, cấm giao dịch khi state file lỗi cú pháp. |
| **SEC-08** | **Startup Barrier** | Khởi động không có chốt chặn đối soát an toàn. | **CRITICAL** | Thực hiện Startup Reconciliation trước khi cấp phép giao dịch (`RUNNING`). |

---

## 4. KẾT LUẬN AUDIT

Hệ thống hiện tại có logic giao dịch và quản trị rủi ro danh mục hoàn chỉnh, nhưng **tầng hạ tầng thực thi (execution safety layer) chưa đạt tiêu chuẩn phòng thủ (fail-safe)**.

Cần xây dựng ngay:
1. `PositionLifecycleState` (State Machine chuẩn hóa).
2. `ExchangeReconciliationEngine` (Engine đối soát 10 điểm mismatch, so khớp Local vs Exchange).
3. `IdempotentOrderManager` (Quản trị đặt lệnh chống trùng lặp, xử lý timeout và partial fill).
4. `GlobalKillSwitch` (Bộ ngắt giao dịch toàn cục với 14 triggers, hỗ trợ Telegram cảnh báo và `can_resume_trading()`).
5. `CrashRecoveryManager` (Khôi phục trạng thái sau sự cố, sửa chữa Atomic File IO).
