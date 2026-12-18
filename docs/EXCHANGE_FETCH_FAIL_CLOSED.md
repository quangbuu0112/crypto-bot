# 🛡️ Exchange Fetch Fail-Closed Architecture & Specification

## 1. Overview & Core Philosophy

Trong giao dịch tiền mã hóa tự động với đòn bẩy, **Source of Truth** duy nhất cho mọi quyết định rủi ro và quản lý lệnh là **trạng thái thực tế trên sàn giao dịch (Live Exchange State)**.

Trước khi sửa đổi:
- `fetch_exchange_positions()` và `fetch_exchange_open_orders()` bắt mọi exception rồi trả về danh sách rỗng `[]`.
- Hệ thống bị đánh lừa: Lỗi API, ngắt kết nối mạng, hết hạn API key hoặc rate limit bị hiểu nhầm thành "Sàn sạch sẽ không có vị thế/lệnh nào".
- Hậu quả: Cho phép mở lệnh trùng lặp (duplicate order), bỏ qua vị thế trần trụi không có Stop Loss, và bypass chốt chặn an toàn khi khởi động hoặc khôi phục.

**Quy tắc bất biến mới (Fail-Closed Principle):**
> **Unknown Exchange State = No New Orders.**  
> Mọi lệnh fetch thất bại hoặc không thể xác minh sẽ lập tức phong tỏa việc mở lệnh mới, kích hoạt Global Kill Switch và gửi cảnh báo mức `CRITICAL`.

---

## 2. Chuẩn hóa Hợp đồng Dữ liệu (Fetch Contract)

### 2.1. `ExchangeFetchResult` Dataclass

Mọi hàm truy vấn sàn giao dịch (`fetch_exchange_positions`, `fetch_exchange_open_orders`) bắt buộc phải trả về đối tượng `ExchangeFetchResult`:

```python
@dataclass
class ExchangeFetchResult:
    success: bool
    data: Optional[Any] = None
    error_code: Optional[str] = None
    error_message: Optional[str] = None
    exchange: str = ""
    fetched_at: Optional[datetime] = None
```

### 2.2. Quy ước Ba Trạng thái Rõ Ràng

| Trạng thái | `success` | `data` | Ý nghĩa nghiệp vụ | Hành động hệ thống |
| :--- | :---: | :---: | :--- | :--- |
| **FETCH_SUCCESS_EMPTY** | `True` | `[]` | Đã kết nối và xác minh thành công: Sàn **thực sự không có** vị thế hoặc open order nào. | Tiếp tục quy trình bình thường. |
| **FETCH_SUCCESS_DATA** | `True` | `[...]` | Đã lấy thành công danh sách vị thế (`ExchangePosition`) hoặc lệnh treo (`ExchangeOrder`). | Tiến hành đối soát (Reconciliation) và kiểm tra bảo vệ. |
| **FETCH_ERROR** | `False` | `None` | Không thể truy vấn sàn do: Timeout, Auth, Network, HTTP Error, Invalid Schema, hoặc Adapter Error. | **Phong tỏa mở lệnh mới ngay lập tức.** |

Tuyệt đối **không** chuyển đổi exception thành `success=True, data=[]`.

---

## 3. Trạng thái Toàn cục `ExchangeLiveState`

Khi đối soát danh mục trên nhiều sàn (`binance`, `bybit`), hàm `fetch_live_exchange_state(active_exchanges)` tổng hợp trạng thái từ tất cả các sàn vào `ExchangeLiveState`:

```python
class ExchangeLiveState:
    pos_map: Dict[str, List[ExchangePosition]]
    ord_map: Dict[str, List[ExchangeOrder]]
    fetch_results: Dict[str, Dict[str, ExchangeFetchResult]]
    is_verified: bool
    unverified_reasons: List[str]
```

### Quy tắc Fail-Closed Đa sàn:
- Nếu sàn **A** thành công nhưng sàn **B** gặp sự cố kết nối:  
  `is_verified = False`  
  `results["BYBIT_GLOBAL"].status = ReconciliationStatus.CRITICAL`  
  `Global Kill Switch -> TRADING_HALTED / RECOVERY_REQUIRED`
- **Không bao giờ** giả định sàn A hoạt động là đủ để kết luận toàn bộ danh mục an toàn.

---

## 4. Các Chốt Chặn Toàn Hệ Thống

### 4.1. Startup Recovery Barrier (`CrashRecoveryManager`)
Quy trình khởi động bot tuân theo chuỗi mắt xích nghiêm ngặt:
1. `AtomicStateManager.safe_load_json`: Nạp local state (phát hiện file hỏng/rỗng).
2. `check_all_testnet_balances`: Xác thực kết nối mạng và API key tới toàn bộ sàn cấu hình.
3. `fetch_live_exchange_state`: Truy vấn vị thế và lệnh treo theo chuẩn Fail-Closed. Nếu `not live_state.is_verified`, từ chối bật trading, chuyển sang `RECOVERY_REQUIRED`.
4. `reconcile_portfolio`: Đối soát 10 tiêu chí an toàn (A-J).
5. `verify_position_protection`: Xác minh native SL/TP cho từng vị thế đang mở.
6. Chỉ khi **tất cả** bước thành công mới chuyển sang `RUNNING`.

### 4.2. Periodic Reconciliation (`main.py`)
Mỗi chu kỳ scan 15 phút:
- Gọi `fetch_live_exchange_state()`.
- Kiểm tra `if isinstance(live_state, ExchangeLiveState) and not live_state.is_verified:`
- Nếu không xác minh được: Kích hoạt Kill Switch `EXCHANGE_DISCONNECTED`, log structured alert và bỏ qua toàn bộ tín hiệu mở lệnh mới trong nến hiện tại.

### 4.3. Telegram Commands (`telegram_commander.py`)
- `/reconcile`: Không dùng mock state. Truy vấn dữ liệu thực từ các sàn hoạt động. Nếu fetch lỗi, hiển thị:
  ```text
  ⚖️ KẾT QUẢ ĐỐI SOÁT EXCHANGE RECONCILIATION ⚖️
  🚨 RECONCILIATION: UNVERIFIED
  • Exchange: BYBIT
  • Check: Fetch positions
  • Result: ERROR (Request timed out)
  🛑 New orders: BLOCKED
  ```
- `/resume`: Bắt buộc thực hiện Fresh Fetch. Nếu sàn giao dịch chưa phản hồi hoặc vị thế chưa có Stop Loss, lập tức **từ chối khôi phục (`RESUME REJECTED`)** và duy trì trạng thái Halt.

---

## 5. Structured Observability (Chuẩn Ghi Log Sự Kiện)

Mọi sự kiện fetch đều được ghi log theo định dạng JSON có cấu trúc, tuyệt đối che giấu API keys/secrets:

```json
{
  "timestamp": "2026-10-15 17:50:08 UTC",
  "exchange": "binance",
  "account": "primary",
  "symbol": "BTC/USDT",
  "market_type": "futures",
  "position_side": "LONG",
  "order_id": null,
  "client_order_id": null,
  "actual_filled_quantity": null,
  "stop_price": null,
  "take_profit_details": null,
  "fetch_status": "ERROR",
  "protection_status": "UNKNOWN",
  "reason_code": "TIMEOUT",
  "error": "Request timed out after 10000ms",
  "recovery_action": "BLOCK_NEW_ENTRIES"
}
```
