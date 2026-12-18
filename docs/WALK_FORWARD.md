# 🔬 TÀI LIỆU KHUNG KIỂM ĐỊNH WALK-FORWARD & OUT-OF-SAMPLE (OOS)

**Hệ thống:** Quant Multi-Strategy Trading Engine (Python, CCXT, Binance Spot 4Y)  
**Phiên bản:** Walk-Forward Statistical Validation Framework v1.0.0  
**Tác giả:** Senior Quant Researcher & Statistical Backtesting Engineer  

---

## 1. Phương pháp luận Walk-Forward (Walk-Forward Methodology)

Trong Quantitative Trading, backtest thông thường trên toàn bộ dữ liệu lịch sử (In-Sample) luôn tiềm ẩn nguy cơ nghiêm trọng:
* **Overfitting (Curve-Fitting):** Tối ưu hóa quá mức tham số để khớp với nhiễu quá khứ.
* **Look-Ahead Bias:** Vô tình rò rỉ dữ liệu tương lai vào thời điểm ra quyết định.
* **Survivorship / Regime Bias:** Chiến lược chỉ hiệu quả trong một chế độ thị trường đặc thù (ví dụ chỉ thắng khi Uptrend).

Để loại bỏ các thiên kiến này, **Walk-Forward Analysis (WFA)** chia dữ liệu thành các cửa sổ trượt liên tiếp không chồng lấn:

```text
Window 1:
├─ [TRAIN: 24 Tháng (2022-10 ➔ 2024-10)]
├─ [VALIDATION: 6 Tháng (2024-10 ➔ 2025-04)]
└─ [OUT-OF-SAMPLE TEST: 6 Tháng (2025-04 ➔ 2025-10)] ➔ Dữ liệu hoàn toàn chưa từng biết

Window 2 (Trượt 6 tháng):
├─ [TRAIN: 24 Tháng (2023-04 ➔ 2025-04)]
├─ [VALIDATION: 6 Tháng (2025-04 ➔ 2025-10)]
└─ [OUT-OF-SAMPLE TEST: 6 Tháng (2025-10 ➔ 2026-04)] ➔ OOS độc lập

Window 3 (Trượt 6 tháng):
├─ [TRAIN: 24 Tháng (2023-10 ➔ 2025-10)]
├─ [VALIDATION: 6 Tháng (2025-10 ➔ 2026-04)]
└─ [OUT-OF-SAMPLE TEST: 6 Tháng (2026-04 ➔ 2026-10)] ➔ OOS độc lập
```

---

## 2. Các Chỉ số Thống kê Đo lường (Statistical Metrics)

1. **Profit Factor (PF):** Tỷ lệ tổng lãi trên tổng lỗ:
   $$\text{PF} = \frac{\sum \text{Gains}}{\sum |\text{Losses}|}$$
2. **Win Rate (WR):** Tỷ lệ % số lệnh có lãi ròng sau phí:
   $$\text{WR} = \frac{\text{Số lệnh thắng}}{\text{Tổng số lệnh}} \times 100\%$$
3. **Expectancy (Kỳ vọng toán học trên mỗi lệnh):**
   $$\text{Expectancy} = (\text{WinRate} \times \text{AvgWin}) - (\text{LossRate} \times \text{AvgLoss})$$
4. **Sharpe Ratio (Đo lường rủi ro biến động):**
   $$\text{Sharpe} = \frac{\mu_{\text{pnl}}}{\sigma_{\text{pnl}}} \times \sqrt{N_{\text{annual}}}$$
5. **Sortino Ratio (Đo lường rủi ro sụt giảm âm):**
   $$\text{Sortino} = \frac{\mu_{\text{pnl}}}{\sigma_{\text{downside}}} \times \sqrt{N_{\text{annual}}}$$
6. **Max Drawdown (Sụt giảm tối đa từ đỉnh tài khoản):**
   $$\text{MDD} = \max_{t} \left( \frac{\text{Peak}_t - \text{Equity}_t}{\text{Peak}_t} \right) \times 100\%$$
7. **Degradation (Mức độ suy giảm giữa In-Sample và Out-of-Sample):**
   $$\text{Degradation} = \frac{\text{PF}_{\text{OOS}} - \text{PF}_{\text{Train}}}{\text{PF}_{\text{Train}}} \times 100\%$$

---

## 3. Phân loại Chế độ Thị trường Xác định (Market Regime Attribution)

Hệ thống phân loại bối cảnh thị trường tại thời điểm nến $t$ một cách tất định (**Deterministic, không dùng dữ liệu tương lai**):

| Regime | Điều Kiện Xác Định (BTC 1D tại thời điểm T) | Đặc Tính Thị Trường |
| :--- | :--- | :--- |
| `BULL_TREND` | $\text{Close}_{1D} > \text{EMA 50} > \text{EMA 200}$ | Xu hướng tăng bền vững |
| `BEAR_TREND` | $\text{Close}_{1D} < \text{EMA 50} < \text{EMA 200}$ và $\text{ADX}_{1D} \ge 25$ | Xu hướng giảm mạnh, thuận lợi cho Futures Short |
| `BEARISH_SHOCK` | $\text{Close}_{1D} < \text{EMA 50}$ và $\text{RSI}_{1D} < 45$ | Bão xả hoảng loạn, cấm bắt đáy Long |
| `SIDEWAY_CHOP` | $\text{ADX}_{1D} < 20$ hoặc EMA50 đan xen EMA200 | Thị trường giằng co đi ngang trong biên độ |

---

## 4. Kiểm định Monte Carlo (Monte Carlo Permutation)

* **Phương pháp:** Xáo trộn ngẫu nhiên thứ tự chuỗi giao dịch lịch sử (Sequence Randomization) qua **1,000 kịch bản mô phỏng**.
* **Mục tiêu:** Kiểm tra xem kết quả lãi của bot có bị phụ thuộc vào "sự may mắn ngẫu nhiên của chuỗi lệnh" hay không.
* **Định nghĩa Xác suất Phá sản (Probability of Ruin):**
  $$\text{Probability of Ruin} = \frac{\text{Số kịch bản có Max Drawdown } \ge 25\%}{1,000} \times 100\%$$

---

## 5. Mô hình Kế toán Vốn Thực tế (Realistic Capital Accounting)

* **Account ROI từ Equity Curve:** Tuyệt đối không cộng dồn thô phần trăm trade return ($\sum \text{pnl\_pct}$). Lợi suất tài khoản được tính trực tiếp từ đường cong vốn tăng trưởng nối tiếp (sequential dynamic compounding equity curve).
* **Mô hình Sizing theo Rủi ro Thực tế:**
  $$\text{Initial Risk (USD)} = \text{Account Equity} \times 1.5\%$$
  $$\text{Position Size (USD)} = \min\left( \frac{\text{Initial Risk (USD)}}{\text{Stop Loss Distance \%}}, \text{Account Equity} \times 25\% \right)$$
* **Real R-Multiple:** Mỗi lệnh ghi nhận $R = \frac{\text{Net PnL (USD)}}{\text{Initial Risk (USD)}}$ thực tế thay vì chia $1.5\%$ giả định.
* **Thời gian thoát lệnh (Exit Time):** Mọi lệnh giao dịch bắt buộc lưu trữ chính xác `entry_time` và `exit_time`.
* **Single Source of Truth:** `reports/walk_forward_report.json`, `reports/WALK_FORWARD_QUANT_REPORT.md`, và `reports/walk_forward_report.html` được xuất tự động từ cùng một đối tượng dữ liệu duy nhất, loại bỏ hoàn toàn số liệu hardcoded.

---

## 6. Hướng dẫn Lệnh Chạy (CLI Commands)

Chạy Walk-Forward tiêu chuẩn (Train 24m, Val 6m, Test 6m, Monte Carlo 1,000 sims):
```powershell
$env:PYTHONIOENCODING="utf-8"; python backtest/walk_forward.py
```

Tùy chỉnh độ dài cửa sổ trượt:
```powershell
python backtest/walk_forward.py --train-months 18 --validation-months 6 --test-months 6 --step-months 6
```

Chạy toàn bộ bộ test suite Walk-Forward:
```powershell
python -m unittest tests/test_walk_forward.py
```
