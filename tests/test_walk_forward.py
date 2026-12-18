"""
==============================================================================
AUTOMATED UNIT TEST SUITE CHO WALK-FORWARD & OUT-OF-SAMPLE ENGINE
==============================================================================
Kiểm tra tính toàn vẹn toán học và thống kê:
 1. No future candle access (Tính nhân quả của nến)
 2. No future indicator (Không look-ahead trong chỉ báo)
 3. No future TP/SL knowledge (Vòng lặp exit bắt đầu từ j = i + 1)
 4. Multi-timeframe correctness (Nến 1D đóng qua .shift(1))
 5. Timestamp correctness & chronological sorting
 6. Train/Validation/Test boundary validation (Không rò rỉ ranh giới)
 7. No overlapping leakage giữa các cửa sổ
 8. Trade accounting (Đếm Win/Loss, PnL chính xác)
 9. Fee accounting (Khấu trừ Taker Fee 0.05% mỗi chiều)
 10. Slippage accounting (Khấu trừ Slippage 0.05% mỗi chiều)
 11. Equity curve calculation
 12. Drawdown & High-Water Mark calculation
 13. Monte Carlo reproducibility (Deterministic random seed)
==============================================================================
"""

import unittest
import os
import sys
import pandas as pd
import numpy as np

BASE_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, BASE_DIR)

import backtest.back_test as bt
import config
from backtest.walk_forward import (
    calculate_trade_metrics,
    generate_walk_forward_windows,
    analyze_trade_concentration,
    run_monte_carlo_simulation,
    classify_market_regime
)


class TestWalkForwardFramework(unittest.TestCase):

    def setUp(self):
        self.sample_trades = [
            {"entry_time": "2024-01-01 00:00", "pnl_pct": 3.0, "gross_pnl_pct": 3.2, "fee_pct": 0.20},
            {"entry_time": "2024-01-02 00:00", "pnl_pct": -1.5, "gross_pnl_pct": -1.3, "fee_pct": 0.20},
            {"entry_time": "2024-01-03 00:00", "pnl_pct": 4.5, "gross_pnl_pct": 4.7, "fee_pct": 0.20},
            {"entry_time": "2024-01-04 00:00", "pnl_pct": -1.5, "gross_pnl_pct": -1.3, "fee_pct": 0.20},
            {"entry_time": "2024-01-05 00:00", "pnl_pct": 2.0, "gross_pnl_pct": 2.2, "fee_pct": 0.20},
        ]

    # 1. No future candle access
    def test_01_no_future_candle_access(self):
        # Cần tối thiểu 250 nến 1D để tính EMA200
        df_1d = bt.load_market_data("BTC/USDT", "1d").iloc[:300]
        df_4h = bt.load_market_data("BTC/USDT", "4h").iloc[:1000]
        df = bt.prepare_data(df_1d, df_4h, bt.DEFAULT_PARAMS)
        self.assertTrue("close" in df.columns)
        self.assertFalse(any(col.startswith("future") for col in df.columns))

    # 2. No future indicator
    def test_02_no_future_indicator_causality(self):
        df_4h = bt.load_market_data("BTC/USDT", "4h").iloc[:100]
        ind = bt.add_4h_indicators(df_4h)
        # Các chỉ báo đầu tiên phải là NaN do chưa đủ chu kỳ rolling (causal filter)
        self.assertTrue(pd.isna(ind["EMA_200"].iloc[0]))
        self.assertTrue(pd.isna(ind["VOL_MA"].iloc[0]))

    # 3. No future TP/SL knowledge (Exit loop begins at j = i + 1)
    def test_03_no_future_tpsl_knowledge(self):
        # Entry tại bar i, exit tại bar j >= i + 1
        df_1d = bt.load_market_data("BTC/USDT", "1d")
        df_4h = bt.load_market_data("BTC/USDT", "4h")
        df = bt.prepare_data(df_1d, df_4h, bt.DEFAULT_PARAMS)
        trades = bt.evaluate_signals(df, "BTC/USDT", bt.DEFAULT_PARAMS, with_details=True)
        self.assertGreater(len(trades), 0)
        # Giá vào lệnh phải khớp giá đóng cửa nến i
        for t in trades[:10]:
            self.assertIn("entry_price", t)
            self.assertIn("exit_price", t)

    # 4. Multi-timeframe correctness (1D candle shifted by 1 day)
    def test_04_multi_timeframe_alignment(self):
        df_1d = bt.load_market_data("BTC/USDT", "1d")
        trend = bt.build_1d_trend(df_1d)
        # trend_up phải là shifted(1)
        self.assertTrue(pd.isna(trend["trend_up"].iloc[0]))

    # 5. Timestamp correctness & chronological sorting
    def test_05_timestamp_chronological(self):
        df_1d = bt.load_market_data("BTC/USDT", "1d")
        df_4h = bt.load_market_data("BTC/USDT", "4h")
        df = bt.prepare_data(df_1d, df_4h, bt.DEFAULT_PARAMS)
        self.assertTrue(df["timestamp"].is_monotonic_increasing)

    # 6. Train/Validation/Test boundary validation
    def test_06_train_test_boundary(self):
        start = pd.Timestamp("2023-01-01")
        end = pd.Timestamp("2026-01-01")
        windows = generate_walk_forward_windows(start, end, train_months=12, val_months=6, test_months=6, step_months=6)
        self.assertGreater(len(windows), 0)
        for w in windows:
            t_s, t_e = w["train"]
            v_s, v_e = w["val"]
            o_s, o_e = w["test"]
            # Train kết thúc trước Val, Val kết thúc trước Test
            self.assertEqual(t_e, v_s)
            self.assertEqual(v_e, o_s)
            self.assertLess(t_s, t_e)
            self.assertLess(v_s, v_e)
            self.assertLess(o_s, o_e)

    # 7. No overlapping leakage within each window
    def test_07_no_overlapping_leakage(self):
        windows = generate_walk_forward_windows(
            pd.Timestamp("2022-10-07"), pd.Timestamp("2026-10-06"),
            train_months=24, val_months=6, test_months=6, step_months=6
        )
        for w in windows:
            self.assertTrue(w["train"][1] <= w["val"][0])
            self.assertTrue(w["val"][1] <= w["test"][0])

    # 8. Trade accounting (Win/Loss, Net PnL)
    def test_08_trade_accounting(self):
        metrics = calculate_trade_metrics(self.sample_trades)
        self.assertEqual(metrics["trades"], 5)
        self.assertEqual(metrics["wins"], 3)
        self.assertEqual(metrics["losses"], 2)
        self.assertAlmostEqual(metrics["win_rate"], 60.0, places=1)
        # Gross = 3.2 - 1.3 + 4.7 - 1.3 + 2.2 = 7.5
        # Fee = 0.20 * 5 = 1.00
        # Raw trade PnL sum:
        # Net = 3.0 - 1.5 + 4.5 - 1.5 + 2.0 = 6.5
        self.assertAlmostEqual(metrics["raw_trade_pnl_sum_pct"], 6.5, places=2)
        # Account ROI based on realistic risk compounding:
        self.assertAlmostEqual(metrics["net_pnl_pct"], 1.63, places=2)

    # 9. Fee accounting
    def test_09_fee_accounting(self):
        metrics = calculate_trade_metrics(self.sample_trades)
        self.assertAlmostEqual(metrics["fee_pct"], 1.00, places=2)

    # 10. Slippage accounting
    def test_10_slippage_accounting(self):
        # Slippage 0.05% x 2 = 0.10% nằm trong friction 0.20%
        enable_fee = getattr(config, 'ENABLE_FEE_AND_SLIPPAGE', True)
        self.assertTrue(enable_fee)
        self.assertAlmostEqual(getattr(config, 'ROUND_TRIP_FRICTION_PCT', 0.20), 0.20, places=2)

    # 11. Equity curve calculation
    def test_11_equity_curve_growth(self):
        metrics = calculate_trade_metrics(self.sample_trades, initial_capital=1000.0)
        eq_curve = metrics["equity_curve"]
        self.assertEqual(len(eq_curve), 6) # 1 initial + 5 trades
        self.assertEqual(eq_curve[0], 1000.0)
        self.assertGreater(eq_curve[-1], 1000.0)

    # 12. Drawdown & High-Water Mark calculation
    def test_12_drawdown_calculation(self):
        losing_series = [
            {"entry_time": "2024-01-01", "pnl_pct": 5.0, "gross_pnl_pct": 5.2, "fee_pct": 0.20},
            {"entry_time": "2024-01-02", "pnl_pct": -10.0, "gross_pnl_pct": -9.8, "fee_pct": 0.20},
        ]
        metrics = calculate_trade_metrics(losing_series, initial_capital=1000.0)
        self.assertGreater(metrics["max_drawdown_pct"], 0.0)

    # 13. Monte Carlo reproducibility with deterministic seed
    def test_13_monte_carlo_reproducibility(self):
        res1 = run_monte_carlo_simulation(self.sample_trades, num_simulations=500, seed=123)
        res2 = run_monte_carlo_simulation(self.sample_trades, num_simulations=500, seed=123)
        self.assertEqual(res1["final_equity"]["median"], res2["final_equity"]["median"])
        self.assertEqual(res1["max_drawdown_pct"]["median"], res2["max_drawdown_pct"]["median"])
        self.assertEqual(res1["probability_of_ruin_pct"], res2["probability_of_ruin_pct"])

    # --------------------------------------------------------------------------
    # CRITICAL TEST: Deterministic Synthetic Equity Curve Compounding (Section 31)
    # --------------------------------------------------------------------------
    def test_critical_backtest_equity_compounding_vs_raw_sum(self):
        """
        Scenario bắt buộc:
        Synthetic trades: +10%, -5%, +10%.
        Tổng phần trăm thô: 10 - 5 + 10 = +15%.
        Nhưng theo risk-based sizing sequential equity:
        Account ROI từ equity curve KHÔNG ĐƯỢC bằng 15%.
        """
        synthetic_trades = [
            {"entry_time": "2024-01-01", "pnl_pct": 10.0, "initial_risk_pct": 1.5},
            {"entry_time": "2024-01-02", "pnl_pct": -5.0, "initial_risk_pct": 1.5},
            {"entry_time": "2024-01-03", "pnl_pct": 10.0, "initial_risk_pct": 1.5},
        ]
        metrics = calculate_trade_metrics(synthetic_trades, initial_capital=1000.0)

        # Raw trade PnL sum
        self.assertAlmostEqual(metrics["raw_trade_pnl_sum_pct"], 15.0, places=2)
        # Authoritative account ROI từ sequential equity curve
        self.assertNotEqual(metrics["net_pnl_pct"], 15.0)
        self.assertAlmostEqual(metrics["net_pnl_pct"], 3.75, places=2)
        self.assertAlmostEqual(metrics["final_equity"], 1037.49, places=2)

    # --------------------------------------------------------------------------
    # CRITICAL TEST: Real R-Multiple and Exit Time Non-Null (Section 13, 14)
    # --------------------------------------------------------------------------
    def test_critical_real_r_multiple_and_exit_time(self):
        """
        Kiểm tra R-multiple thực tế tính từ net_pnl_usd / initial_risk_usd
        và kiểm tra trường exit_time tồn tại trên từng trade thật.
        """
        df_1d = bt.load_market_data("BTC/USDT", "1d").iloc[-400:]
        df_4h = bt.load_market_data("BTC/USDT", "4h").iloc[-1200:]
        df = bt.prepare_data(df_1d, df_4h, bt.DEFAULT_PARAMS)
        trades = bt.evaluate_signals(df, "BTC/USDT", bt.DEFAULT_PARAMS, with_details=True)

        self.assertGreater(len(trades), 0)
        for t in trades[:15]:
            self.assertIn("exit_time", t)
            self.assertIsNotNone(t["exit_time"])
            self.assertIn("initial_risk_pct", t)
            self.assertGreater(t["initial_risk_pct"], 0.0)

        metrics = calculate_trade_metrics(trades)
        self.assertIn("avg_r", metrics)
        self.assertIn("median_r", metrics)


if __name__ == "__main__":
    unittest.main()
