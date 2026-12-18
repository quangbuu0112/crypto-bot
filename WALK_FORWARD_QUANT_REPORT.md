# WALK-FORWARD & OUT-OF-SAMPLE QUANTITATIVE REPORT

**Generated:** 2026-10-10 10:26:05  
**Quant Validation Status:** `PASS`  
**Dataset Configuration:** Train: 24m | Validation: 6m | Test (OOS): 6m | Step: 6m  
**Universe:** BTC/USDT, ETH/USDT, SOL/USDT, BNB/USDT, XRP/USDT  
**Friction Applied:** 0.20% Round-trip (Taker 0.05% x 2 + Slippage 0.05% x 2)  
**Position Model:** Realistic Risk-based Compounding Sequential Equity Model (Risk 1.5% capital / trade, Max 25% cap)

---

## 1. BACKTEST INTEGRITY & CAPITAL ACCOUNTING

* **Look-Ahead Bias:** KHÔNG CÓ (strictly causal rolling windows, 1D macro indicators shifted by 1).
* **Execution Price Causality:** Signal sinh ra tại close nến $T$, khớp lệnh tại Open nến $T+1$.
* **Authoritative Account Accounting:** Lợi suất tài khoản (Account ROI) được tính trực tiếp từ sequential equity curve, không cộng dồn thô phần trăm trade return.
* **Raw Trade PnL Sum:** `+321.42%` (chỉ để đối chiếu số liệu audit cũ).
* **Actual Account ROI:** `+119.98%` (lợi suất tăng trưởng tài khoản thực tế từ equity curve).
* **Final Equity:** `$2,199.80` (Vốn khởi điểm: `$1,000.00`).

---

## 2. OUT-OF-SAMPLE (OOS) PERFORMANCE RESULTS

### Rolling Window Breakdown

| Window | Giai đoạn OOS | OOS Trades | Win Rate | Profit Factor | Net PnL (ROI) | Max Drawdown | Degradation |
| :--- | :--- | :---: | :---: | :---: | :---: | :---: | :---: |
| **Window 1** | 2025-04 to 2025-10 | 229 | 71.2% | 2.17x | +90.33% | -6.23% | +100.9% |
| **Window 2** | 2025-10 to 2026-04 | 136 | 59.6% | 1.19x | +9.42% | -11.81% | +15.5% |
| **Window 3** | 2026-04 to 2026-10 | 110 | 67.3% | 1.28x | +5.63% | -5.77% | -7.9% |

### Global OOS Aggregate Metrics (475 OOS Trades)

* **Total OOS Trades:** 475 trades (318 Thắng / 157 Thua)
* **OOS Win Rate:** **66.9%**
* **OOS Profit Factor:** **1.64x**
* **Actual Account ROI (Net Return):** **+119.98%** (Final Equity: $2,199.80)
* **OOS Max Drawdown:** **-12.47%** ($294.51)
* **OOS Sharpe Ratio:** **2.66**
* **OOS Sortino Ratio:** **5.31**
* **OOS Expectancy:** **+0.68%** per trade
* **OOS Average R / Median R:** +0.11R / +0.10R
* **Longest Winning Streak:** 17 trades
* **Longest Losing Streak:** 11 trades

---

## 3. REGIME ATTRIBUTION RESULTS

| Market Regime | Trades | Win Rate | Profit Factor | Net PnL (ROI) | Max Drawdown |
| :--- | :---: | :---: | :---: | :---: | :---: |
| **BULL_TREND** | 253 | 66.4% | 1.96x | +80.66% | -11.12% |
| **BEAR_TREND** | 103 | 72.8% | 1.77x | +22.27% | -3.9% |
| **BEARISH_SHOCK** | 53 | 60.4% | 0.67x | -4.76% | -9.96% |
| **SIDEWAY_CHOP** | 66 | 65.2% | 1.17x | +4.56% | -5.25% |

---

## 4. COIN-BY-COIN PERFORMANCE BREAKDOWN

| Cặp Coin | Số Lệnh | Thắng / Thua | Win Rate | Profit Factor | Net PnL (ROI) | Max Drawdown |
| :--- | :---: | :---: | :---: | :---: | :---: | :---: |
| **BTC/USDT** | 93 | 68W / 25L | 73.1% | 1.61x | +7.81% | -3.95% |
| **ETH/USDT** | 91 | 57W / 34L | 62.6% | 1.89x | +28.59% | -6.11% |
| **SOL/USDT** | 116 | 75W / 41L | 64.7% | 1.4x | +14.16% | -5.98% |
| **BNB/USDT** | 83 | 50W / 33L | 60.2% | 1.22x | +6.54% | -8.28% |
| **XRP/USDT** | 92 | 68W / 24L | 73.9% | 2.28x | +30.47% | -4.55% |

---

## 5. STRATEGY & DIRECTION BREAKDOWN

### Chiến lược

| Chiến lược | Lệnh | Win Rate | Profit Factor | Net PnL (ROI) |
| :--- | :---: | :---: | :---: | :---: |
| **SNIPER_LONG** | 257 | 66.1% | 1.77x | +69.99% |
| **FUTURES_SHORT** | 199 | 68.3% | 1.46x | +26.21% |
| **SIDEWAY_RANGE** | 19 | 63.2% | 1.7x | +2.54% |

### Chiều vị thế (Direction)

| Hướng lệnh | Lệnh | Win Rate | Profit Factor | Net PnL (ROI) |
| :--- | :---: | :---: | :---: | :---: |
| **LONG** | 276 | 65.9% | 1.77x | +74.30% |
| **SHORT** | 199 | 68.3% | 1.46x | +26.21% |

---

## 6. MONTE CARLO PERMUTATION ANALYSIS (1,000 SIMULATIONS)

* **Number of Simulations:** 1000
* **Ruin Threshold Definition:** Max Drawdown >= 25.0% từ đỉnh vốn trong quá trình mô phỏng compounding ngẫu nhiên
* **Probability of Ruin:** **0.0%**
* **Median Final Equity:** $2,229.57
* **5th Percentile Final Equity (Worst-case):** $1,649.99
* **Median Max Drawdown:** -7.1%
* **95th Percentile Max Drawdown:** -11.6%

---

## 7. TRADE CONCENTRATION ANALYSIS

* **Top 1% (5 lệnh):** Đóng góp 14.2% tổng lãi. Lãi khi loại bỏ: +275.74%.
* **Top 5% (24 lệnh):** Đóng góp 56.7% tổng lãi. Lãi khi loại bỏ: +139.22%.
* **Top 10% (48 lệnh):** Đóng góp 102.7% tổng lãi.
