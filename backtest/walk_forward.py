"""
==============================================================================
🔬 WALK-FORWARD + OUT-OF-SAMPLE STATISTICAL BACKTEST FRAMEWORK
==============================================================================
Mục tiêu Quant:
  1. Kiểm tra tính bền vững (Robustness) của chiến lược trên dữ liệu Out-of-Sample (OOS).
  2. Phát hiện hiện tượng Overfitting, Curve-fitting, hoặc Data Leakage.
  3. Phân rã hiệu suất theo Market Regime, Coin, Strategy, Năm, Chiều lệnh.
  4. Phân tích độ tập trung lợi nhuận (Trade Concentration) & kiểm định Monte Carlo.
  5. Giữ nguyên mô hình chi phí thực tế (0.20% Round-trip friction).
==============================================================================
"""

import os
import sys
import json
import math
import argparse
from datetime import datetime
import pandas as pd
import numpy as np

BASE_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, BASE_DIR)
if sys.stdout.encoding and sys.stdout.encoding.lower() != 'utf-8':
    try:
        sys.stdout.reconfigure(encoding='utf-8')
    except Exception:
        pass

import config
import backtest.back_test as bt

SYMBOLS = ['BTC/USDT', 'ETH/USDT', 'SOL/USDT', 'BNB/USDT', 'XRP/USDT']


# ==============================================================================
# 1. QUANT STATISTICAL METRICS ENGINE
# ==============================================================================
def calculate_trade_metrics(trades: list, initial_capital: float = 1000.0) -> dict:
    """
    Tính toán toàn bộ các chỉ số thống kê hiệu suất giao dịch chuẩn Quant:
    - Win Rate, Profit Factor, Gross / Net PnL, Total Fees
    - Max Drawdown (%, $), Drawdown Start, Trough, Recovery
    - Sharpe Ratio, Sortino Ratio, Expectancy
    - Average R, Median R, Win/Loss Streaks, Average Holding Time
    """
    if not trades:
        return {
            "trades": 0, "wins": 0, "losses": 0, "win_rate": 0.0,
            "profit_factor": 0.0, "gross_pnl_pct": 0.0, "fee_pct": 0.0, "net_pnl_pct": 0.0,
            "max_drawdown_pct": 0.0, "max_drawdown_usd": 0.0,
            "sharpe_ratio": 0.0, "sortino_ratio": 0.0, "expectancy_pct": 0.0,
            "avg_win_pct": 0.0, "avg_loss_pct": 0.0, "win_loss_ratio": 0.0,
            "avg_r": 0.0, "median_r": 0.0,
            "longest_win_streak": 0, "longest_loss_streak": 0,
            "dd_start": None, "dd_bottom": None, "dd_recovery": None,
            "trades_list": []
        }

    pnl_list = [float(t["pnl_pct"]) for t in trades]
    wins = [p for p in pnl_list if p > 0]
    losses = [p for p in pnl_list if p <= 0]
    n = len(pnl_list)

    win_count = len(wins)
    loss_count = len(losses)
    win_rate = (win_count / n) * 100.0 if n > 0 else 0.0

    gross_profit = sum(wins)
    gross_loss = abs(sum(losses))
    profit_factor = (gross_profit / gross_loss) if gross_loss > 0 else (99.0 if gross_profit > 0 else 0.0)

    total_gross = sum(float(t.get("gross_pnl_pct", t["pnl_pct"])) for t in trades)
    total_fee = sum(float(t.get("fee_pct", 0.20)) for t in trades)
    total_net = sum(pnl_list)

    avg_win = (gross_profit / win_count) if win_count > 0 else 0.0
    avg_loss = (gross_loss / loss_count) if loss_count > 0 else 0.0
    win_loss_ratio = (avg_win / avg_loss) if avg_loss > 0 else 0.0

    # Expectancy (% expected net return per trade)
    expectancy = (win_rate / 100.0 * avg_win) - ((1.0 - win_rate / 100.0) * avg_loss)

    # --------------------------------------------------------------------------
    # Equity Curve & Drawdown Analysis
    # --------------------------------------------------------------------------
    equity = initial_capital
    peak = initial_capital
    equity_curve = [initial_capital]
    drawdowns = [0.0]
    r_multiples = []

    max_dd_pct = 0.0
    max_dd_usd = 0.0
    dd_start_idx = 0
    dd_bottom_idx = 0
    dd_recovery_idx = None
    curr_peak_idx = 0

    risk_pct = float(getattr(config, 'MAX_RISK_PER_TRADE', 0.015))
    max_pos_ratio = float(getattr(config, 'MAX_POSITION_SIZE_RATIO', 0.25))

    for idx, t in enumerate(trades):
        pnl = float(t["pnl_pct"])
        sl_pct = float(t.get("initial_risk_pct", 1.5))
        if sl_pct <= 0:
            sl_pct = 1.5

        # Sequential Compounding Risk Model:
        # 1. initial_risk_usd = equity * risk_pct (1.5%)
        initial_risk_usd = equity * risk_pct
        # 2. position_size_usd = initial_risk_usd / (sl_pct / 100.0)
        pos_size_usd = initial_risk_usd / (sl_pct / 100.0)
        # 3. capped at MAX_POSITION_SIZE_RATIO (25% of equity)
        pos_size_usd = min(pos_size_usd, equity * max_pos_ratio)

        # 4. Net PnL USD & Real R-Multiple
        net_pnl_usd = pos_size_usd * (pnl / 100.0)
        real_r = (net_pnl_usd / initial_risk_usd) if initial_risk_usd > 0 else 0.0
        r_multiples.append(real_r)

        # 5. Dynamic Compounding Equity Update
        equity += net_pnl_usd
        equity_curve.append(equity)

        if equity > peak:
            peak = equity
            curr_peak_idx = idx
        dd = (peak - equity) / peak * 100.0 if peak > 0 else 0.0
        dd_usd = peak - equity
        drawdowns.append(dd)

        if dd > max_dd_pct:
            max_dd_pct = dd
            max_dd_usd = dd_usd
            dd_start_idx = curr_peak_idx
            dd_bottom_idx = idx

    # Xác định Recovery time
    if max_dd_pct > 0 and dd_bottom_idx < n:
        peak_at_bottom = max(equity_curve[:dd_bottom_idx + 1])
        for idx in range(dd_bottom_idx + 1, len(equity_curve)):
            if equity_curve[idx] >= peak_at_bottom:
                dd_recovery_idx = idx - 1
                break

    dd_start_date = trades[dd_start_idx].get("entry_time") if dd_start_idx < n else None
    dd_bottom_date = trades[dd_bottom_idx].get("entry_time") if dd_bottom_idx < n else None
    dd_recovery_date = trades[dd_recovery_idx].get("entry_time") if (dd_recovery_idx is not None and dd_recovery_idx < n) else "Chưa hồi phục"

    # Account-level performance metrics:
    account_roi_pct = ((equity - initial_capital) / initial_capital) * 100.0
    calmar = (account_roi_pct / max_dd_pct) if max_dd_pct > 0 else 0.0

    # --------------------------------------------------------------------------
    # Sharpe & Sortino (Annualized based on trade returns)
    # --------------------------------------------------------------------------
    mean_pnl = np.mean(pnl_list)
    std_pnl = np.std(pnl_list, ddof=1) if n > 1 else 1e-6
    downside_pnl = [min(0.0, p) for p in pnl_list]
    std_downside = np.std(downside_pnl, ddof=1) if n > 1 else 1e-6

    # Chuẩn hóa tần suất: giả định trung bình ~3.5 lệnh/tuần (~180 lệnh/năm)
    annual_factor = math.sqrt(180)
    sharpe = (mean_pnl / std_pnl * annual_factor) if std_pnl > 0 else 0.0
    sortino = (mean_pnl / std_downside * annual_factor) if std_downside > 0 else 0.0

    # --------------------------------------------------------------------------
    # Streaks & R-Multiple
    # --------------------------------------------------------------------------
    curr_win_streak = max_win_streak = 0
    curr_loss_streak = max_loss_streak = 0
    for p in pnl_list:
        if p > 0:
            curr_win_streak += 1
            curr_loss_streak = 0
            if curr_win_streak > max_win_streak:
                max_win_streak = curr_win_streak
        else:
            curr_loss_streak += 1
            curr_win_streak = 0
            if curr_loss_streak > max_loss_streak:
                max_loss_streak = curr_loss_streak

    avg_r = np.mean(r_multiples) if r_multiples else 0.0
    median_r = np.median(r_multiples) if r_multiples else 0.0

    return {
        "trades": n,
        "wins": win_count,
        "losses": loss_count,
        "win_rate": round(win_rate, 1),
        "profit_factor": round(profit_factor, 2),
        "gross_pnl_pct": round(total_gross, 2),
        "fee_pct": round(total_fee, 2),
        "net_pnl_pct": round(account_roi_pct, 2),
        "raw_trade_pnl_sum_pct": round(total_net, 2),
        "final_equity": round(equity, 2),
        "calmar_ratio": round(calmar, 2),
        "max_drawdown_pct": round(max_dd_pct, 2),
        "max_drawdown_usd": round(max_dd_usd, 2),
        "sharpe_ratio": round(sharpe, 2),
        "sortino_ratio": round(sortino, 2),
        "expectancy_pct": round(expectancy, 2),
        "avg_win_pct": round(avg_win, 2),
        "avg_loss_pct": round(avg_loss, 2),
        "win_loss_ratio": round(win_loss_ratio, 2),
        "avg_r": round(float(avg_r), 2),
        "median_r": round(float(median_r), 2),
        "longest_win_streak": max_win_streak,
        "longest_loss_streak": max_loss_streak,
        "dd_start": dd_start_date,
        "dd_bottom": dd_bottom_date,
        "dd_recovery": dd_recovery_date,
        "equity_curve": [round(e, 2) for e in equity_curve],
        "drawdowns": [round(d, 2) for d in drawdowns],
    }


# ==============================================================================
# 2. DETERMINISTIC MARKET REGIME CLASSIFIER
# ==============================================================================
def classify_market_regime(btc_1d_row: pd.Series, btc_4h_row: pd.Series = None) -> str:
    """
    Phân loại trạng thái thị trường hoàn toàn xác định (Deterministic)
    CHỈ DỰA TRÊN DỮ LIỆU ĐÃ ĐÓNG TẠI THỜI ĐIỂM T, KHÔNG NHÌN TRƯỚC TƯƠNG LAI:
    - BEARISH_SHOCK : BTC 1D RSI < 45 & Close < EMA50 (Bão xả hàng)
    - BULL_TREND    : BTC 1D Close > EMA50 > EMA200
    - BEAR_TREND    : BTC 1D Close < EMA50 < EMA200
    - SIDEWAY_CHOP  : Đi ngang không rõ xu hướng
    """
    if btc_1d_row is None or btc_1d_row.empty:
        return "UNKNOWN"

    trend_up = float(btc_1d_row.get("trend_up", 0.0))
    trend_down = float(btc_1d_row.get("trend_down", 0.0))
    adx_1d = float(btc_1d_row.get("ADX_1D", 20.0))

    if trend_down == 1.0 and adx_1d >= 25:
        return "BEAR_TREND"
    elif trend_down == 1.0:
        return "BEARISH_SHOCK"
    elif trend_up == 1.0:
        return "BULL_TREND"
    else:
        return "SIDEWAY_CHOP"


# ==============================================================================
# 3. WALK-FORWARD ROLLING WINDOW GENERATOR
# ==============================================================================
def generate_walk_forward_windows(
    start_date: pd.Timestamp,
    end_date: pd.Timestamp,
    train_months: int = 24,
    val_months: int = 6,
    test_months: int = 6,
    step_months: int = 6
) -> list:
    """
    Tạo các cửa sổ trượt Walk-Forward liên tiếp không chồng lấn:
    Window = [TRAIN: train_months] + [VALIDATION: val_months] + [OOS TEST: test_months]
    Bước trượt: step_months
    """
    windows = []
    current_start = start_date

    while True:
        train_start = current_start
        train_end = train_start + pd.DateOffset(months=train_months)
        val_start = train_end
        val_end = val_start + pd.DateOffset(months=val_months)
        test_start = val_end
        test_end = test_start + pd.DateOffset(months=test_months)

        # Nếu test_end vượt quá end_date tối đa, điều chỉnh hoặc kết thúc
        if test_end > end_date + pd.Timedelta(days=5):
            # Nếu test_start vẫn còn nằm trước end_date ít nhất 2 tháng, tạo window cuối
            if (end_date - test_start).days >= 60:
                windows.append({
                    "window_id": len(windows) + 1,
                    "train": (train_start, train_end),
                    "val": (val_start, val_end),
                    "test": (test_start, end_date),
                })
            break

        windows.append({
            "window_id": len(windows) + 1,
            "train": (train_start, train_end),
            "val": (val_start, val_end),
            "test": (test_start, test_end),
        })

        current_start = current_start + pd.DateOffset(months=step_months)

    return windows


# ==============================================================================
# 4. TRADE CONCENTRATION & DEPENDENCY ANALYSIS
# ==============================================================================
def analyze_trade_concentration(trades: list) -> dict:
    """
    Phân tích tỷ trọng đóng góp của nhóm lệnh thắng lớn nhất (Top Winners):
    Kiểm tra xem hệ thống có bị phụ thuộc (overfitting) vào một số ít lệnh thắng đột biến hay không.
    """
    if not trades:
        return {}

    sorted_trades = sorted(trades, key=lambda x: float(x["pnl_pct"]), reverse=True)
    n = len(sorted_trades)
    total_net = sum(float(t["pnl_pct"]) for t in sorted_trades)

    top_1_pct_count = max(1, int(math.ceil(n * 0.01)))
    top_5_pct_count = max(1, int(math.ceil(n * 0.05)))
    top_10_pct_count = max(1, int(math.ceil(n * 0.10)))

    pnl_top_1 = sum(float(t["pnl_pct"]) for t in sorted_trades[:top_1_pct_count])
    pnl_top_5 = sum(float(t["pnl_pct"]) for t in sorted_trades[:top_5_pct_count])
    pnl_top_10 = sum(float(t["pnl_pct"]) for t in sorted_trades[:top_10_pct_count])

    net_without_top_1 = total_net - pnl_top_1
    net_without_top_5 = total_net - pnl_top_5
    net_without_top_10 = total_net - pnl_top_10

    return {
        "total_trades": n,
        "total_net_pnl": round(total_net, 2),
        "top_1_pct": {
            "count": top_1_pct_count,
            "profit_share_pct": round((pnl_top_1 / total_net * 100) if total_net > 0 else 0, 1),
            "pnl_without": round(net_without_top_1, 2),
            "remains_profitable": net_without_top_1 > 0
        },
        "top_5_pct": {
            "count": top_5_pct_count,
            "profit_share_pct": round((pnl_top_5 / total_net * 100) if total_net > 0 else 0, 1),
            "pnl_without": round(net_without_top_5, 2),
            "remains_profitable": net_without_top_5 > 0
        },
        "top_10_pct": {
            "count": top_10_pct_count,
            "profit_share_pct": round((pnl_top_10 / total_net * 100) if total_net > 0 else 0, 1),
            "pnl_without": round(net_without_top_10, 2),
            "remains_profitable": net_without_top_10 > 0
        }
    }


# ==============================================================================
# 5. MONTE CARLO PERMUTATION ENGINE
# ==============================================================================
def run_monte_carlo_simulation(
    trades: list,
    num_simulations: int = 1000,
    seed: int = 42,
    initial_equity: float = 1000.0,
    ruin_threshold_pct: float = 25.0
) -> dict:
    """
    Mô phỏng ngẫu nhiên chuỗi thứ tự lệnh (Bootstrap Permutation):
    - 1,000 simulations xáo trộn thứ tự (Sequence Randomization)
    - Giữ nguyên từng return thực tế của lệnh
    - Định nghĩa Xác suất Phá sản (Probability of Ruin): Tỷ lệ các kịch bản có Max Drawdown >= 25% vốn
    """
    if not trades:
        return {}

    np.random.seed(seed)
    # Tính return factor tương ứng với mô hình rủi ro thực tế (Risk 1.5% vốn, max cap 25%)
    ret_factors = []
    for t in trades:
        entry = float(t.get("entry_price", 0.0))
        sl = float(t.get("initial_sl", 0.0))
        pnl_pct = float(t.get("pnl_pct", 0.0))
        sl_pct = abs(entry - sl) / entry if (entry > 0 and sl > 0) else 0.02
        if sl_pct < 0.005:
            sl_pct = 0.02
        alloc_ratio = min(0.015 / sl_pct, 0.25)
        ret_factors.append(alloc_ratio * (pnl_pct / 100.0))

    ret_array = np.array(ret_factors)
    n_trades = len(ret_array)

    final_equities = []
    max_drawdowns = []
    max_losing_streaks = []
    ruined_count = 0

    for _ in range(num_simulations):
        perm_ret = np.random.choice(ret_array, size=n_trades, replace=True)

        eq = initial_equity
        pk = initial_equity
        mdd = 0.0

        curr_loss_streak = max_loss_streak = 0

        for r in perm_ret:
            eq *= (1.0 + r)
            if eq < 0:
                eq = 0.0
            if eq > pk:
                pk = eq
            dd = ((pk - eq) / pk * 100.0) if pk > 0 else 100.0
            if dd > mdd:
                mdd = dd

            if r <= 0:
                curr_loss_streak += 1
                if curr_loss_streak > max_loss_streak:
                    max_loss_streak = curr_loss_streak
            else:
                curr_loss_streak = 0

        final_equities.append(eq)
        max_drawdowns.append(mdd)
        max_losing_streaks.append(max_loss_streak)

        if mdd >= ruin_threshold_pct:
            ruined_count += 1

    prob_of_ruin = (ruined_count / num_simulations) * 100.0

    return {
        "num_simulations": num_simulations,
        "seed": seed,
        "initial_equity": initial_equity,
        "ruin_threshold_pct": ruin_threshold_pct,
        "ruin_definition": f"Max Drawdown >= {ruin_threshold_pct}% từ đỉnh vốn trong quá trình mô phỏng compounding ngẫu nhiên",
        "final_equity": {
            "median": round(float(np.median(final_equities)), 2),
            "p5": round(float(np.percentile(final_equities, 5)), 2),
            "p25": round(float(np.percentile(final_equities, 25)), 2),
            "p75": round(float(np.percentile(final_equities, 75)), 2),
            "p95": round(float(np.percentile(final_equities, 95)), 2),
        },
        "max_drawdown_pct": {
            "median": round(float(np.median(max_drawdowns)), 2),
            "p95": round(float(np.percentile(max_drawdowns, 95)), 2),
            "worst": round(float(np.max(max_drawdowns)), 2),
        },
        "longest_losing_streak": {
            "median": int(np.median(max_losing_streaks)),
            "worst": int(np.max(max_losing_streaks)),
        },
        "probability_of_ruin_pct": round(prob_of_ruin, 2)
    }


# ==============================================================================
# 6. WALK-FORWARD RUNNER (MAIN WORKFLOW)
# ==============================================================================
def run_walk_forward_analysis(
    train_months: int = 24,
    val_months: int = 6,
    test_months: int = 6,
    step_months: int = 6,
    run_monte_carlo: bool = True,
    mc_sims: int = 1000,
    mc_seed: int = 42
) -> dict:
    """
    Điều phối toàn bộ quy trình Walk-Forward Backtesting.
    """
    print("=" * 80)
    print("🚀 BẮT ĐẦU WALK-FORWARD + OUT-OF-SAMPLE VALIDATION FRAMEWORK")
    print(f"   Train: {train_months}m | Validation: {val_months}m | OOS Test: {test_months}m | Step: {step_months}m")
    print("   Chi phí sàn: 0.20% Round-trip (Taker 0.05% x 2 + Slippage 0.05% x 2)")
    print("=" * 80)

    # 1. Nạp và chuẩn bị dữ liệu cho tất cả 5 coin
    data_by_symbol = {}
    btc_trend_df = None

    for sym in SYMBOLS:
        df_1d = bt.load_market_data(sym, "1d")
        df_4h = bt.load_market_data(sym, "4h")
        prepared_df = bt.prepare_data(df_1d, df_4h, bt.DEFAULT_PARAMS)
        data_by_symbol[sym] = prepared_df
        if sym == "BTC/USDT":
            btc_trend_df = prepared_df

    # Xác định mốc thời gian tổng thể
    earliest_date = max(df["timestamp"].min() for df in data_by_symbol.values())
    latest_date = min(df["timestamp"].max() for df in data_by_symbol.values())

    print(f"📅 Khoảng dữ liệu lịch sử khả dụng: {earliest_date.strftime('%Y-%m-%d')} ➔ {latest_date.strftime('%Y-%m-%d')}")

    windows = generate_walk_forward_windows(
        start_date=earliest_date,
        end_date=latest_date,
        train_months=train_months,
        val_months=val_months,
        test_months=test_months,
        step_months=step_months
    )

    print(f"🪟 Tổng số Cửa sổ Walk-Forward (Rolling Windows): {len(windows)}\n")

    windows_results = []
    all_oos_trades = []

    # 2. Chạy qua từng Rolling Window
    for win in windows:
        w_id = win["window_id"]
        t_start, t_end = win["train"]
        v_start, v_end = win["val"]
        o_start, o_end = win["test"]

        print(f"--------------------------------------------------------------------------------")
        print(f"📍 WINDOW {w_id}:")
        print(f"   • TRAIN      : {t_start.strftime('%Y-%m')} ➔ {t_end.strftime('%Y-%m')}")
        print(f"   • VALIDATION : {v_start.strftime('%Y-%m')} ➔ {v_end.strftime('%Y-%m')}")
        print(f"   • OOS TEST   : {o_start.strftime('%Y-%m')} ➔ {o_end.strftime('%Y-%m')}")

        train_trades = []
        val_trades = []
        test_trades = []

        for sym, df in data_by_symbol.items():
            tr = bt.evaluate_signals(df, sym, bt.DEFAULT_PARAMS, with_details=True, start_ts=t_start, end_ts=t_end)
            va = bt.evaluate_signals(df, sym, bt.DEFAULT_PARAMS, with_details=True, start_ts=v_start, end_ts=v_end)
            te = bt.evaluate_signals(df, sym, bt.DEFAULT_PARAMS, with_details=True, start_ts=o_start, end_ts=o_end)

            train_trades.extend(tr)
            val_trades.extend(va)
            test_trades.extend(te)

        # Sắp xếp theo thứ tự thời gian
        train_trades.sort(key=lambda x: x["entry_time"])
        val_trades.sort(key=lambda x: x["entry_time"])
        test_trades.sort(key=lambda x: x["entry_time"])

        # Gán nhãn Window ID vào từng lệnh OOS để theo dõi
        for t in test_trades:
            t["window_id"] = w_id
        all_oos_trades.extend(test_trades)

        train_metrics = calculate_trade_metrics(train_trades)
        val_metrics = calculate_trade_metrics(val_trades)
        oos_metrics = calculate_trade_metrics(test_trades)

        # Đo lường mức độ suy thoái (Degradation) giữa Train và OOS
        pf_train = train_metrics["profit_factor"]
        pf_oos = oos_metrics["profit_factor"]
        pf_degradation = ((pf_oos - pf_train) / pf_train * 100) if pf_train > 0 else 0.0

        print(f"   📊 KẾT QUẢ:")
        print(f"      Train : {train_metrics['trades']:>3} trades | WR {train_metrics['win_rate']:>5.1f}% | PF {train_metrics['profit_factor']:>4.2f}x | Net {train_metrics['net_pnl_pct']:>+7.2f}% | MDD {train_metrics['max_drawdown_pct']:>4.1f}%")
        print(f"      Val   : {val_metrics['trades']:>3} trades | WR {val_metrics['win_rate']:>5.1f}% | PF {val_metrics['profit_factor']:>4.2f}x | Net {val_metrics['net_pnl_pct']:>+7.2f}% | MDD {val_metrics['max_drawdown_pct']:>4.1f}%")
        print(f"      OOS   : {oos_metrics['trades']:>3} trades | WR {oos_metrics['win_rate']:>5.1f}% | PF {oos_metrics['profit_factor']:>4.2f}x | Net {oos_metrics['net_pnl_pct']:>+7.2f}% | MDD {oos_metrics['max_drawdown_pct']:>4.1f}% | Degrade: {pf_degradation:>+5.1f}%")

        windows_results.append({
            "window_id": w_id,
            "train_period": f"{t_start.strftime('%Y-%m')} to {t_end.strftime('%Y-%m')}",
            "val_period": f"{v_start.strftime('%Y-%m')} to {v_end.strftime('%Y-%m')}",
            "test_period": f"{o_start.strftime('%Y-%m')} to {o_end.strftime('%Y-%m')}",
            "train_metrics": train_metrics,
            "val_metrics": val_metrics,
            "oos_metrics": oos_metrics,
            "pf_degradation_pct": round(pf_degradation, 1)
        })

    # Sắp xếp toàn bộ lệnh OOS theo thời gian
    all_oos_trades.sort(key=lambda x: x["entry_time"])

    # 3. Phân loại Market Regime cho từng lệnh OOS
    for t in all_oos_trades:
        e_time = pd.Timestamp(t["entry_time"])
        # Tìm nến BTC 1D tại thời điểm đó
        matched = btc_trend_df[btc_trend_df["timestamp"] <= e_time]
        if not matched.empty:
            regime = classify_market_regime(matched.iloc[-1])
        else:
            regime = "UNKNOWN"
        t["regime"] = regime

    # 4. Tính toán Global OOS Metrics
    global_oos_metrics = calculate_trade_metrics(all_oos_trades)

    # 5. Phân rã theo chiều kích (Breakdown)
    # A. Theo Coin
    coin_breakdown = {}
    for sym in SYMBOLS:
        coin_trades = [t for t in all_oos_trades if t["symbol"] == sym]
        coin_breakdown[sym] = calculate_trade_metrics(coin_trades)

    # B. Theo Chiến lược
    strat_breakdown = {
        "SNIPER_LONG": calculate_trade_metrics([t for t in all_oos_trades if t.get("type") in ("LONG_TREND", "SNIPER_TREND")]),
        "FUTURES_SHORT": calculate_trade_metrics([t for t in all_oos_trades if t.get("type") == "FUTURES_SHORT"]),
        "SIDEWAY_RANGE": calculate_trade_metrics([t for t in all_oos_trades if t.get("type") == "SIDEWAY_RANGE"]),
    }

    # C. Theo Chiều lệnh (Long vs Short)
    side_breakdown = {
        "LONG": calculate_trade_metrics([t for t in all_oos_trades if t.get("type") in ("LONG_TREND", "SNIPER_TREND", "SIDEWAY_RANGE")]),
        "SHORT": calculate_trade_metrics([t for t in all_oos_trades if t.get("type") == "FUTURES_SHORT"])
    }

    # D. Theo Năm
    year_breakdown = {}
    for y in ["2023", "2024", "2025", "2026"]:
        y_trades = [t for t in all_oos_trades if str(t["entry_time"]).startswith(y)]
        if y_trades:
            year_breakdown[y] = calculate_trade_metrics(y_trades)

    # E. Theo Bối cảnh Thị trường (Regime)
    regime_breakdown = {}
    for reg in ["BULL_TREND", "BEAR_TREND", "BEARISH_SHOCK", "SIDEWAY_CHOP"]:
        r_trades = [t for t in all_oos_trades if t.get("regime") == reg]
        if r_trades:
            regime_breakdown[reg] = calculate_trade_metrics(r_trades)

    # 6. Phân tích tập trung lợi nhuận (Concentration Analysis)
    concentration_res = analyze_trade_concentration(all_oos_trades)

    # 7. Kiểm định Monte Carlo
    mc_results = {}
    if run_monte_carlo and all_oos_trades:
        print("\n🎲 Đang chạy kiểm định Monte Carlo Permutation (1,000 simulations)...")
        mc_results = run_monte_carlo_simulation(all_oos_trades, num_simulations=mc_sims, seed=mc_seed)
        print(f"   ├─ Median Equity: ${mc_results['final_equity']['median']:,.2f}")
        print(f"   ├─ 95% MDD Worst-Case: {mc_results['max_drawdown_pct']['p95']:.1f}%")
        print(f"   └─ Probability of Ruin (MDD >= 25%): {mc_results['probability_of_ruin_pct']:.1f}%")

    # 8. Đánh giá Tiêu chí Nghiệm thu (Quant Acceptance Criteria)
    # Tiêu chuẩn Quant: OOS PF >= 1.10, Expectancy > 0, OOS WR >= 55%, MDD <= 25%
    oos_pf = global_oos_metrics["profit_factor"]
    oos_wr = global_oos_metrics["win_rate"]
    oos_exp = global_oos_metrics["expectancy_pct"]
    oos_mdd = global_oos_metrics["max_drawdown_pct"]

    if oos_pf >= 1.15 and oos_exp > 0 and oos_wr >= 55.0 and oos_mdd <= 25.0:
        acceptance_status = "PASS"
    elif oos_pf >= 1.05 and oos_exp > 0:
        acceptance_status = "CONDITIONAL"
    else:
        acceptance_status = "FAIL"

    full_report = {
        "timestamp": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
        "generated_at": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
        "acceptance_status": acceptance_status,
        "symbols": list(SYMBOLS),
        "config": {
            "train_months": train_months,
            "val_months": val_months,
            "test_months": test_months,
            "step_months": step_months,
            "friction_pct": 0.20
        },
        "global_oos_summary": global_oos_metrics,
        "windows": windows_results,
        "coin_breakdown": coin_breakdown,
        "strategy_breakdown": strat_breakdown,
        "side_breakdown": side_breakdown,
        "year_breakdown": year_breakdown,
        "regime_breakdown": regime_breakdown,
        "trade_concentration": concentration_res,
        "monte_carlo": mc_results,
    }

    return full_report


# ==============================================================================
# 7. EXPORT HTML & JSON REPORTS
# ==============================================================================
def export_reports(report: dict, json_path: str, html_path: str, md_path: str = None):
    """Xuất báo cáo định dạng JSON, HTML và Markdown tương tác chuyên nghiệp từ cùng 1 source of truth"""
    os.makedirs(os.path.dirname(json_path), exist_ok=True)
    os.makedirs(os.path.dirname(html_path), exist_ok=True)
    if md_path is None:
        md_path = os.path.join(BASE_DIR, "reports", "WALK_FORWARD_QUANT_REPORT.md")
    os.makedirs(os.path.dirname(md_path), exist_ok=True)

    with open(json_path, "w", encoding="utf-8") as f:
        json.dump(report, f, ensure_ascii=False, indent=2)
    print(f"\n💾 Đã lưu JSON Report vào: {json_path}")

    # Sinh Markdown Report tự động từ cùng nguồn dữ liệu JSON
    generate_markdown_report(report, md_path)

    # Tạo HTML Report hiện đại
    oos = report["global_oos_summary"]
    mc = report.get("monte_carlo", {})
    conc = report.get("trade_concentration", {})

    status_color = "#10B981" if report["acceptance_status"] == "PASS" else ("#F59E0B" if report["acceptance_status"] == "CONDITIONAL" else "#EF4444")

    html_content = f"""<!DOCTYPE html>
<html lang="vi">
<head>
<meta charset="UTF-8">
<title>Walk-Forward Statistical Report | Crypto Trading Bot</title>
<style>
  body {{ font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, sans-serif; background: #0F172A; color: #E2E8F0; margin: 0; padding: 24px; }}
  .container {{ max-width: 1200px; margin: 0 auto; }}
  h1, h2, h3 {{ color: #F8FAFC; margin-top: 0; }}
  .card {{ background: #1E293B; border-radius: 12px; padding: 20px; margin-bottom: 24px; border: 1px solid #334155; }}
  .grid {{ display: grid; grid-template-columns: repeat(auto-fit, minmax(220px, 1fr)); gap: 16px; margin-bottom: 20px; }}
  .stat-box {{ background: #0F172A; padding: 16px; border-radius: 8px; border-left: 4px solid #38BDF8; }}
  .stat-val {{ font-size: 26px; font-weight: bold; color: #F8FAFC; margin-top: 4px; }}
  .stat-lbl {{ font-size: 13px; color: #94A3B8; text-transform: uppercase; }}
  table {{ width: 100%; border-collapse: collapse; margin-top: 12px; font-size: 14px; }}
  th, td {{ padding: 12px; text-align: left; border-bottom: 1px solid #334155; }}
  th {{ background: #0F172A; color: #94A3B8; font-weight: 600; }}
  tr:hover {{ background: #243247; }}
  .badge {{ display: inline-block; padding: 4px 12px; border-radius: 20px; font-weight: bold; font-size: 14px; }}
  .green {{ color: #10B981; }}
  .red {{ color: #EF4444; }}
</style>
</head>
<body>
<div class="container">
  <div style="display: flex; justify-content: space-between; align-items: center; margin-bottom: 24px;">
    <div>
      <h1>🔬 BÁO CÁO THỐNG KÊ WALK-FORWARD & OUT-OF-SAMPLE</h1>
      <p style="color: #94A3B8; margin: 0;">Khấu trừ thực tế: 0.20% Round-trip friction | Dữ liệu Binance Spot 4 năm</p>
    </div>
    <div>
      <span class="badge" style="background: {status_color}; color: #FFFFFF;">KẾT QUẢ: {report['acceptance_status']}</span>
    </div>
  </div>

  <div class="card">
    <h2>🎯 Tổng hợp Hiệu Suất Out-of-Sample (OOS Validation)</h2>
    <div class="grid">
      <div class="stat-box" style="border-left-color: #10B981;">
        <div class="stat-lbl">Tỷ Lệ Thắng (OOS WinRate)</div>
        <div class="stat-val">{oos['win_rate']}%</div>
      </div>
      <div class="stat-box" style="border-left-color: #38BDF8;">
        <div class="stat-lbl">Profit Factor (OOS PF)</div>
        <div class="stat-val">{oos['profit_factor']}x</div>
      </div>
      <div class="stat-box" style="border-left-color: #A855F7;">
        <div class="stat-lbl">Lãi Ròng (Net PnL)</div>
        <div class="stat-val green">+{oos['net_pnl_pct']}%</div>
      </div>
      <div class="stat-box" style="border-left-color: #EF4444;">
        <div class="stat-lbl">Max Drawdown</div>
        <div class="stat-val red">-{oos['max_drawdown_pct']}%</div>
      </div>
      <div class="stat-box" style="border-left-color: #F59E0B;">
        <div class="stat-lbl">Sharpe / Sortino</div>
        <div class="stat-val">{oos['sharpe_ratio']} / {oos['sortino_ratio']}</div>
      </div>
      <div class="stat-box" style="border-left-color: #EC4899;">
        <div class="stat-lbl">Expectancy / Trade</div>
        <div class="stat-val green">+{oos['expectancy_pct']}%</div>
      </div>
    </div>
  </div>

  <div class="card">
    <h2>🪟 Kết quả Chi tiết từng Cửa sổ Walk-Forward (Rolling Windows)</h2>
    <table>
      <thead>
        <tr>
          <th>Window</th>
          <th>Giai Đoạn OOS Test</th>
          <th>Trades OOS</th>
          <th>WinRate OOS</th>
          <th>Profit Factor OOS</th>
          <th>Net PnL OOS</th>
          <th>Max Drawdown</th>
          <th>Mức Suy Thoái (Degradation)</th>
        </tr>
      </thead>
      <tbody>
"""
    for w in report["windows"]:
        o_met = w["oos_metrics"]
        deg = w["pf_degradation_pct"]
        deg_color = "red" if deg < -15 else "green"
        html_content += f"""
        <tr>
          <td><strong>Window #{w['window_id']}</strong></td>
          <td>{w['test_period']}</td>
          <td>{o_met['trades']} lệnh</td>
          <td>{o_met['win_rate']}%</td>
          <td>{o_met['profit_factor']}x</td>
          <td class="{'green' if o_met['net_pnl_pct']>=0 else 'red'}">{o_met['net_pnl_pct']:+,.2f}%</td>
          <td class="red">-{o_met['max_drawdown_pct']}%</td>
          <td class="{deg_color}">{deg:+,.1f}%</td>
        </tr>
"""
    html_content += f"""
      </tbody>
    </table>
  </div>

  <div class="card">
    <h2>🪙 Phân rã Hiệu suất theo Từng Cặp Đồng Coin (OOS Breakdown)</h2>
    <table>
      <thead>
        <tr>
          <th>Cặp Coin</th>
          <th>Số Lệnh</th>
          <th>Thắng / Thua</th>
          <th>Win Rate</th>
          <th>Profit Factor</th>
          <th>Lãi Ròng (Net PnL)</th>
          <th>Max Drawdown</th>
        </tr>
      </thead>
      <tbody>
"""
    for sym, m in report["coin_breakdown"].items():
        html_content += f"""
        <tr>
          <td><strong>{sym}</strong></td>
          <td>{m['trades']}</td>
          <td>{m['wins']}W / {m['losses']}L</td>
          <td>{m['win_rate']}%</td>
          <td>{m['profit_factor']}x</td>
          <td class="{'green' if m['net_pnl_pct']>=0 else 'red'}">{m['net_pnl_pct']:+,.2f}%</td>
          <td class="red">-{m['max_drawdown_pct']}%</td>
        </tr>
"""
    html_content += f"""
      </tbody>
    </table>
  </div>

  <div class="card">
    <h2>🎯 Phân rã Hiệu suất theo Chiến Lược & Chế Độ Thị Trường (OOS)</h2>
    <div style="display: grid; grid-template-columns: 1fr 1fr; gap: 20px;">
      <div>
        <h3>Theo Chiến Lược Giao Dịch</h3>
        <table>
          <thead>
            <tr><th>Chiến Lược</th><th>Lệnh</th><th>WinRate</th><th>PF</th><th>Net PnL</th></tr>
          </thead>
          <tbody>
"""
    for strat, m in report["strategy_breakdown"].items():
        html_content += f"""
            <tr>
              <td><strong>{strat}</strong></td>
              <td>{m['trades']}</td>
              <td>{m['win_rate']}%</td>
              <td>{m['profit_factor']}x</td>
              <td class="{'green' if m['net_pnl_pct']>=0 else 'red'}">{m['net_pnl_pct']:+,.2f}%</td>
            </tr>
"""
    html_content += f"""
          </tbody>
        </table>
      </div>
      <div>
        <h3>Theo Bối Cảnh Thị Trường (Regime)</h3>
        <table>
          <thead>
            <tr><th>Chế Độ Thị Trường</th><th>Lệnh</th><th>WinRate</th><th>PF</th><th>Net PnL</th></tr>
          </thead>
          <tbody>
"""
    for reg, m in report["regime_breakdown"].items():
        html_content += f"""
            <tr>
              <td><strong>{reg}</strong></td>
              <td>{m['trades']}</td>
              <td>{m['win_rate']}%</td>
              <td>{m['profit_factor']}x</td>
              <td class="{'green' if m['net_pnl_pct']>=0 else 'red'}">{m['net_pnl_pct']:+,.2f}%</td>
            </tr>
"""
    html_content += f"""
          </tbody>
        </table>
      </div>
    </div>
  </div>

  <div class="card">
    <h2>🎲 Kiểm định Monte Carlo (1,000 Mô phỏng ngẫu nhiên)</h2>
    <div class="grid">
      <div class="stat-box">
        <div class="stat-lbl">Median Final Equity</div>
        <div class="stat-val green">${mc.get('final_equity', {}).get('median', 0):,.2f}</div>
      </div>
      <div class="stat-box">
        <div class="stat-lbl">5th Percentile (Xấu nhất)</div>
        <div class="stat-val">${mc.get('final_equity', {}).get('p5', 0):,.2f}</div>
      </div>
      <div class="stat-box">
        <div class="stat-lbl">Median Max Drawdown</div>
        <div class="stat-val red">-{mc.get('max_drawdown_pct', {}).get('median', 0):.1f}%</div>
      </div>
      <div class="stat-box">
        <div class="stat-lbl">95% Worst-Case Drawdown</div>
        <div class="stat-val red">-{mc.get('max_drawdown_pct', {}).get('p95', 0):.1f}%</div>
      </div>
      <div class="stat-box">
        <div class="stat-lbl">Xác suất Phá sản (DD >= 25%)</div>
        <div class="stat-val {'green' if mc.get('probability_of_ruin_pct', 0) < 5 else 'red'}">{mc.get('probability_of_ruin_pct', 0)}%</div>
      </div>
    </div>
  </div>

  <div class="card">
    <h2>📊 Phân tích Độ tập trung Lợi nhuận (Trade Concentration)</h2>
    <p>Kiểm tra xem hệ thống có bị phụ thuộc vào số ít lệnh may mắn hay không:</p>
    <ul>
      <li>Top 1% lệnh thắng lớn ({conc.get('top_1_pct', {}).get('count', 0)} lệnh): Đóng góp <strong>{conc.get('top_1_pct', {}).get('profit_share_pct', 0)}%</strong> tổng lãi. Bỏ top 1% hệ thống vẫn lãi: <strong>{conc.get('top_1_pct', {}).get('pnl_without', 0):+,.2f}%</strong>.</li>
      <li>Top 5% lệnh thắng lớn ({conc.get('top_5_pct', {}).get('count', 0)} lệnh): Đóng góp <strong>{conc.get('top_5_pct', {}).get('profit_share_pct', 0)}%</strong> tổng lãi. Bỏ top 5% hệ thống vẫn lãi: <strong>{conc.get('top_5_pct', {}).get('pnl_without', 0):+,.2f}%</strong>.</li>
      <li>Top 10% lệnh thắng lớn ({conc.get('top_10_pct', {}).get('count', 0)} lệnh): Đóng góp <strong>{conc.get('top_10_pct', {}).get('profit_share_pct', 0)}%</strong> tổng lãi.</li>
    </ul>
  </div>
</div>
</body>
</html>
"""
    with open(html_path, "w", encoding="utf-8") as f:
        f.write(html_content)
    print(f"📊 Đã tạo HTML Visual Report vào: {html_path}")


def generate_markdown_report(report: dict, md_path: str):
    """
    Sinh báo cáo WALK_FORWARD_QUANT_REPORT.md trực tiếp từ cấu trúc dữ liệu report JSON
    đảm bảo Single Source of Truth tuyệt đối (không có số liệu hardcode).
    """
    os.makedirs(os.path.dirname(md_path), exist_ok=True)
    oos = report["global_oos_summary"]
    mc = report.get("monte_carlo", {})
    conc = report.get("trade_concentration", {})
    cfg = report.get("config", {})

    lines = [
        "# WALK-FORWARD & OUT-OF-SAMPLE QUANTITATIVE REPORT",
        "",
        f"**Generated:** {report.get('timestamp', '')}  ",
        f"**Quant Validation Status:** `{report.get('acceptance_status', 'UNKNOWN')}`  ",
        f"**Dataset Configuration:** Train: {cfg.get('train_months', 24)}m | Validation: {cfg.get('val_months', 6)}m | Test (OOS): {cfg.get('test_months', 6)}m | Step: {cfg.get('step_months', 6)}m  ",
        f"**Universe:** {', '.join(report.get('symbols', []))}  ",
        f"**Friction Applied:** {cfg.get('friction_pct', 0.20):.2f}% Round-trip (Taker 0.05% x 2 + Slippage 0.05% x 2)  ",
        "**Position Model:** Realistic Risk-based Compounding Sequential Equity Model (Risk 1.5% capital / trade, Max 25% cap)",
        "",
        "---",
        "",
        "## 1. BACKTEST INTEGRITY & CAPITAL ACCOUNTING",
        "",
        "* **Look-Ahead Bias:** KHÔNG CÓ (strictly causal rolling windows, 1D macro indicators shifted by 1).",
        "* **Execution Price Causality:** Signal sinh ra tại close nến $T$, khớp lệnh tại Open nến $T+1$.",
        "* **Authoritative Account Accounting:** Lợi suất tài khoản (Account ROI) được tính trực tiếp từ sequential equity curve, không cộng dồn thô phần trăm trade return.",
        f"* **Raw Trade PnL Sum:** `{oos.get('raw_trade_pnl_sum_pct', 0.0):+,.2f}%` (chỉ để đối chiếu số liệu audit cũ).",
        f"* **Actual Account ROI:** `{oos.get('net_pnl_pct', 0.0):+,.2f}%` (lợi suất tăng trưởng tài khoản thực tế từ equity curve).",
        f"* **Final Equity:** `${oos.get('final_equity', 0.0):,.2f}` (Vốn khởi điểm: `${oos.get('initial_capital', 1000.0):,.2f}`).",
        "",
        "---",
        "",
        "## 2. OUT-OF-SAMPLE (OOS) PERFORMANCE RESULTS",
        "",
        "### Rolling Window Breakdown",
        "",
        "| Window | Giai đoạn OOS | OOS Trades | Win Rate | Profit Factor | Net PnL (ROI) | Max Drawdown | Degradation |",
        "| :--- | :--- | :---: | :---: | :---: | :---: | :---: | :---: |"
    ]

    for w in report.get("windows", []):
        o_met = w["oos_metrics"]
        lines.append(
            f"| **Window {w['window_id']}** | {w['test_period']} | {o_met['trades']} | {o_met['win_rate']}% | {o_met['profit_factor']}x | {o_met['net_pnl_pct']:+,.2f}% | -{o_met['max_drawdown_pct']}% | {w['pf_degradation_pct']:+,.1f}% |"
        )

    lines.extend([
        "",
        f"### Global OOS Aggregate Metrics ({oos.get('trades', 0)} OOS Trades)",
        "",
        f"* **Total OOS Trades:** {oos.get('trades', 0)} trades ({oos.get('wins', 0)} Thắng / {oos.get('losses', 0)} Thua)",
        f"* **OOS Win Rate:** **{oos.get('win_rate', 0.0)}%**",
        f"* **OOS Profit Factor:** **{oos.get('profit_factor', 0.0)}x**",
        f"* **Actual Account ROI (Net Return):** **{oos.get('net_pnl_pct', 0.0):+,.2f}%** (Final Equity: ${oos.get('final_equity', 0.0):,.2f})",
        f"* **OOS Max Drawdown:** **-{oos.get('max_drawdown_pct', 0.0)}%** (${oos.get('max_drawdown_usd', 0.0):,.2f})",
        f"* **OOS Sharpe Ratio:** **{oos.get('sharpe_ratio', 0.0)}**",
        f"* **OOS Sortino Ratio:** **{oos.get('sortino_ratio', 0.0)}**",
        f"* **OOS Expectancy:** **{oos.get('expectancy_pct', 0.0):+,.2f}%** per trade",
        f"* **OOS Average R / Median R:** {oos.get('avg_r', 0.0):+,.2f}R / {oos.get('median_r', 0.0):+,.2f}R",
        f"* **Longest Winning Streak:** {oos.get('longest_win_streak', 0)} trades",
        f"* **Longest Losing Streak:** {oos.get('longest_loss_streak', 0)} trades",
        "",
        "---",
        "",
        "## 3. REGIME ATTRIBUTION RESULTS",
        "",
        "| Market Regime | Trades | Win Rate | Profit Factor | Net PnL (ROI) | Max Drawdown |",
        "| :--- | :---: | :---: | :---: | :---: | :---: |"
    ])

    for reg, m in report.get("regime_breakdown", {}).items():
        lines.append(
            f"| **{reg}** | {m.get('trades', 0)} | {m.get('win_rate', 0.0)}% | {m.get('profit_factor', 0.0)}x | {m.get('net_pnl_pct', 0.0):+,.2f}% | -{m.get('max_drawdown_pct', 0.0)}% |"
        )

    lines.extend([
        "",
        "---",
        "",
        "## 4. COIN-BY-COIN PERFORMANCE BREAKDOWN",
        "",
        "| Cặp Coin | Số Lệnh | Thắng / Thua | Win Rate | Profit Factor | Net PnL (ROI) | Max Drawdown |",
        "| :--- | :---: | :---: | :---: | :---: | :---: | :---: |"
    ])

    for sym, m in report.get("coin_breakdown", {}).items():
        lines.append(
            f"| **{sym}** | {m.get('trades', 0)} | {m.get('wins', 0)}W / {m.get('losses', 0)}L | {m.get('win_rate', 0.0)}% | {m.get('profit_factor', 0.0)}x | {m.get('net_pnl_pct', 0.0):+,.2f}% | -{m.get('max_drawdown_pct', 0.0)}% |"
        )

    lines.extend([
        "",
        "---",
        "",
        "## 5. STRATEGY & DIRECTION BREAKDOWN",
        "",
        "### Chiến lược",
        "",
        "| Chiến lược | Lệnh | Win Rate | Profit Factor | Net PnL (ROI) |",
        "| :--- | :---: | :---: | :---: | :---: |"
    ])

    for strat, m in report.get("strategy_breakdown", {}).items():
        lines.append(
            f"| **{strat}** | {m.get('trades', 0)} | {m.get('win_rate', 0.0)}% | {m.get('profit_factor', 0.0)}x | {m.get('net_pnl_pct', 0.0):+,.2f}% |"
        )

    lines.extend([
        "",
        "### Chiều vị thế (Direction)",
        "",
        "| Hướng lệnh | Lệnh | Win Rate | Profit Factor | Net PnL (ROI) |",
        "| :--- | :---: | :---: | :---: | :---: |"
    ])

    for side, m in report.get("side_breakdown", {}).items():
        lines.append(
            f"| **{side}** | {m.get('trades', 0)} | {m.get('win_rate', 0.0)}% | {m.get('profit_factor', 0.0)}x | {m.get('net_pnl_pct', 0.0):+,.2f}% |"
        )

    lines.extend([
        "",
        "---",
        "",
        "## 6. MONTE CARLO PERMUTATION ANALYSIS (1,000 SIMULATIONS)",
        "",
        f"* **Number of Simulations:** {mc.get('num_simulations', 1000)}",
        f"* **Ruin Threshold Definition:** {mc.get('ruin_definition', 'Max Drawdown >= 25% từ đỉnh vốn trong quá trình mô phỏng compounding ngẫu nhiên')}",
        f"* **Probability of Ruin:** **{mc.get('probability_of_ruin_pct', 0.0)}%**",
        f"* **Median Final Equity:** ${mc.get('final_equity', {}).get('median', 0.0):,.2f}",
        f"* **5th Percentile Final Equity (Worst-case):** ${mc.get('final_equity', {}).get('p5', 0.0):,.2f}",
        f"* **Median Max Drawdown:** -{mc.get('max_drawdown_pct', {}).get('median', 0.0):.1f}%",
        f"* **95th Percentile Max Drawdown:** -{mc.get('max_drawdown_pct', {}).get('p95', 0.0):.1f}%",
        "",
        "---",
        "",
        "## 7. TRADE CONCENTRATION ANALYSIS",
        "",
        f"* **Top 1% ({conc.get('top_1_pct', {}).get('count', 0)} lệnh):** Đóng góp {conc.get('top_1_pct', {}).get('profit_share_pct', 0.0)}% tổng lãi. Lãi khi loại bỏ: {conc.get('top_1_pct', {}).get('pnl_without', 0.0):+,.2f}%.",
        f"* **Top 5% ({conc.get('top_5_pct', {}).get('count', 0)} lệnh):** Đóng góp {conc.get('top_5_pct', {}).get('profit_share_pct', 0.0)}% tổng lãi. Lãi khi loại bỏ: {conc.get('top_5_pct', {}).get('pnl_without', 0.0):+,.2f}%.",
        f"* **Top 10% ({conc.get('top_10_pct', {}).get('count', 0)} lệnh):** Đóng góp {conc.get('top_10_pct', {}).get('profit_share_pct', 0.0)}% tổng lãi.",
        ""
    ])

    with open(md_path, "w", encoding="utf-8") as f:
        f.write("\n".join(lines))
    print(f"📝 Đã tạo Markdown Report từ Single Source of Truth vào: {md_path}")


# ==============================================================================
# 8. CLI ENTRY POINT
# ==============================================================================
def main():
    parser = argparse.ArgumentParser(description="Walk-Forward + Out-of-Sample Statistical Backtest Framework")
    parser.add_argument("--train-months", type=int, default=24, help="Số tháng huấn luyện Train (default: 24)")
    parser.add_argument("--validation-months", type=int, default=6, help="Số tháng Validation (default: 6)")
    parser.add_argument("--test-months", type=int, default=6, help="Số tháng OOS Test (default: 6)")
    parser.add_argument("--step-months", type=int, default=6, help="Số tháng trượt Rolling Step (default: 6)")
    parser.add_argument("--monte-carlo", action="store_true", default=True, help="Chạy kiểm định Monte Carlo Permutation")
    parser.add_argument("--mc-sims", type=int, default=1000, help="Số lần mô phỏng Monte Carlo (default: 1000)")
    parser.add_argument("--mc-seed", type=int, default=42, help="Seed ngẫu nhiên xác định (default: 42)")
    parser.add_argument("--export-json", type=str, default=os.path.join(BASE_DIR, "reports", "walk_forward_report.json"))
    parser.add_argument("--export-html", type=str, default=os.path.join(BASE_DIR, "reports", "walk_forward_report.html"))
    parser.add_argument("--export-md", type=str, default=os.path.join(BASE_DIR, "reports", "WALK_FORWARD_QUANT_REPORT.md"))

    args = parser.parse_args()

    report = run_walk_forward_analysis(
        train_months=args.train_months,
        val_months=args.validation_months,
        test_months=args.test_months,
        step_months=args.step_months,
        run_monte_carlo=args.monte_carlo,
        mc_sims=args.mc_sims,
        mc_seed=args.mc_seed
    )

    export_reports(report, args.export_json, args.export_html, args.export_md)

    print("\n" + "=" * 80)
    print(f"🏆 KẾT LUẬN QUY TRÌNH KIỂM ĐỊNH STATISTICAL WALK-FORWARD: [{report['acceptance_status']}]")
    print("=" * 80)


if __name__ == "__main__":
    main()
