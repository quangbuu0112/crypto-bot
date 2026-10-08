# TÀI LIỆU CRASH RECOVERY & ATOMIC STATE PERSISTENCE

## 1. MỤC TIÊU & CÁC KỊCH BẢN SỰ CỐ (FAILURE SCENARIOS)

Khi hệ thống gặp sự cố mất điện, crash tiến trình Python hoặc rớt mạng giữa chừng:
* Bot **phải tự động khôi phục** được vị thế, lệnh mở và trạng thái thực từ sàn.
* Tuyệt đối **không được ghi đè hay làm mất dữ liệu** vị thế đang chạy.
* Tuyệt đối **không được đặt lệnh kép (duplicate orders)** khi bị timeout mạng.

---

## 2. XỬ LÝ 3 KỊCH BẢN CRASH ĐIỂN HÌNH

### Kịch bản 1: Gửi Lệnh Market Order thì Máy Chủ Bị Crash / Mất Mạng
```text
      CLIENT                              EXCHANGE
   Gửi Market Order (clientOrderId) ───►  Tiếp nhận order
              │
         [ CRASH / TIMEOUT ]
              │
          Khởi động lại
              │
   Tra cứu order theo clientOrderId ───►  Trả về: ORDER ĐÃ KHỚP!
              │
   Khôi phục vị thế an toàn từ Fill Data thực tế (Không retry mù!)
```
* **Giải pháp:** Sử dụng `IdempotentOrderManager` với `clientOrderId` bất biến. Khi timeout, bot luôn tra cứu theo ID trước; nếu lệnh đã khớp thì tái lập vị thế, nếu sàn chưa nhận được thì mới hủy hoặc retry có kiểm soát.

### Kịch bản 2: Vị Thế Đã Mở Nhưng Ghi File Local State Bị Lỗi
* **Giải pháp:** Exchange luôn là **Execution Source of Truth**. Khi khởi động lại, Startup Reconciliation phát hiện sàn đang có vị thế mở (`ExchangePosition`), bot tự động đồng bộ và tái tạo lại metadata trong local state thay vì bỏ rơi vị thế.

### Kịch bản 3: Bot Tưởng Vị Thế ĐÃ ĐÓNG nhưng Trên Sàn Vẫn Đang MỞ
* **Giải pháp:** Thuộc loại lỗi `GHOST POSITION` (Kiểm tra B). Reconciliation Engine phát hiện sàn đang giữ vị thế mà local không theo dõi, ngay lập tức kích hoạt `GlobalKillSwitch` chuyển sang `TRADING_HALTED` để ngăn chặn rủi ro tài khoản bị lộ vị thế không kiểm soát.

---

## 3. CƠ CHẾ GHI FILE NGUYÊN TỬ (ATOMIC STATE PERSISTENCE)

Trước đây: `open(file, 'w')` trực tiếp. Nếu tiến trình bị kill đúng lúc đang ghi, file sẽ bị rỗng (`0 byte`) hoặc cụt (`corrupted JSON`).

**Cải tiến bằng `AtomicStateManager`:**
1. **Sao lưu trước khi ghi:** Tự động copy file hiện tại ra `paper_trades.json.bak`.
2. **Ghi ra file tạm:** Ghi dữ liệu vào `paper_trades.json.tmp.{random_nonce}`.
3. **Ép ghi xuống đĩa (fsync):** Gọi `os.fsync(f.fileno())` để đảm bảo dữ liệu nằm trên ổ cứng vật lý chứ không nằm ở bộ đệm RAM OS.
4. **Đổi tên nguyên tử (`os.replace`):** Hoán đổi file tạm thành file chính thức trong một thao tác đơn tử của hệ điều hành. File chính thức luôn luôn ở trạng thái 100% hợp lệ hoặc giữ nguyên bản cũ.
5. **Chống tự reset khi file hỏng:** Nếu nạp file gặp 0 byte hoặc lỗi cú pháp, hàm ném `CorruptedStateError` và kích hoạt Kill Switch `CORRUPTED_LOCAL_STATE`, tuyệt đối không tự ý trả về mảng rỗng `[]` làm reset oan vị thế của người dùng!

---

## 4. QUY TRÌNH KHỞI ĐỘNG (STARTUP BARRIER)

Trước khi bot được phép chạy vòng lặp quét thị trường:

```text
                     START
                       │
                       ▼
               LOAD LOCAL STATE
             (AtomicStateManager)
                       │
                       ▼
               CONNECT EXCHANGE
                       │
                       ▼
             FETCH ACCOUNT & BALANCES
                       │
                       ▼
                FETCH POSITIONS
            (Exchange Source of Truth)
                       │
                       ▼
               FETCH OPEN ORDERS
              (SL / TP / Orphans)
                       │
                       ▼
             PERFORM RECONCILIATION
            (10 Checks Ma trận A-J)
                       │
         ┌─────────────┴─────────────┐
         ▼                           ▼
      [ PASS ]                   [ FAIL / CRITICAL ]
  Kích hoạt RUNNING          Kích hoạt TRADING_HALTED
  Cho phép quét & mở lệnh     Khóa mở lệnh mới
                              Báo Telegram cảnh báo khẩn cấp
```
