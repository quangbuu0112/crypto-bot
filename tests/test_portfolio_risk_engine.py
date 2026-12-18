"""
==============================================================================
AUTOMATED UNIT TEST SUITE CHO PORTFOLIO RISK ENGINE
==============================================================================
Bao gồm 20 ca kiểm thử bắt buộc (Section 14) cùng các kiểm thử mở rộng:
 1. Normal trade -> ALLOW
 2. Trade risk > max -> REJECT (MAX_RISK_PER_TRADE_EXCEEDED)
 3. Portfolio risk exceeded -> REJECT (MAX_TOTAL_OPEN_RISK_EXCEEDED)
 4. Max positions reached -> REJECT (MAX_POSITIONS_REACHED)
 5. Long exposure exceeded -> REJECT (MAX_LONG_RISK_EXCEEDED)
 6. Short exposure exceeded -> REJECT (MAX_SHORT_RISK_EXCEEDED)
 7. Daily loss exceeded -> REJECT (DAILY_LOSS_LIMIT_EXCEEDED)
 8. Weekly loss exceeded -> REJECT (WEEKLY_LOSS_LIMIT_EXCEEDED)
 9. Correlation limit exceeded -> REJECT (CORRELATION_LIMIT_EXCEEDED)
 10. LONG risk calculation
 11. SHORT risk calculation
 12. Futures leverage
 13. Invalid stop
 14. Missing equity
 15. Zero equity
 16. Missing portfolio data
 17. Multiple positions
 18. Position partially closed
 19. Position already at breakeven
 20. Simultaneous long + short exposure
==============================================================================
"""

import unittest
import math
import sys
import os

# Đảm bảo import được từ workspace root
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import config
from portfolio_risk_engine import (
    calculate_trade_risk,
    get_portfolio_heat,
    get_correlation_adjusted_risk,
    check_daily_loss_limit,
    check_weekly_loss_limit,
    can_open_trade,
    RiskDecision
)


class TestPortfolioRiskEngine(unittest.TestCase):

    def setUp(self):
        # Thiết lập các thông số chuẩn cho test suite
        self.equity = 1000.0
        config.MAX_RISK_PER_TRADE = 0.015    # 1.5% = $15.0 trên $1000
        config.MAX_TOTAL_OPEN_RISK = 0.040  # 4.0% = $40.0 trên $1000
        config.MAX_OPEN_POSITIONS = 3       # Tối đa 3 vị thế
        config.MAX_LONG_RISK = 0.030        # 3.0%
        config.MAX_SHORT_RISK = 0.030       # 3.0%
        config.MAX_DAILY_LOSS = 0.030       # 3.0%
        config.MAX_WEEKLY_LOSS = 0.060      # 6.0%
        config.MAX_CORRELATION_RISK = 0.035 # 3.5%

    # --------------------------------------------------------------------------
    # TEST 1: Normal trade -> ALLOW
    # --------------------------------------------------------------------------
    def test_01_normal_trade_allowed(self):
        # Entry 100, Stop 98 -> SL 2%. Size $500 -> Risk $10 (1.0% equity < 1.5%)
        signal = {
            "symbol": "BTC/USDT",
            "side": "LONG",
            "strategy_type": "SNIPER_TREND",
            "entry_price": 100.0,
            "stop_loss": 98.0,
            "position_size_usdt": 500.0,
        }
        portfolio_state = {
            "equity": self.equity,
            "open_positions": [],
            "closed_trades": [],
        }
        decision = can_open_trade(signal, portfolio_state)
        self.assertTrue(decision.allowed)
        self.assertEqual(decision.reason_code, "ALLOWED")
        self.assertAlmostEqual(decision.new_trade_risk_pct, 0.01, places=3)

    # --------------------------------------------------------------------------
    # TEST 2: Trade risk > max -> REJECT
    # --------------------------------------------------------------------------
    def test_02_trade_risk_exceeds_max_rejected(self):
        # Entry 100, Stop 96 -> SL 4%. Size $500 -> Risk $20 (2.0% equity > 1.5%)
        signal = {
            "symbol": "BTC/USDT",
            "side": "LONG",
            "entry_price": 100.0,
            "stop_loss": 96.0,
            "position_size_usdt": 500.0,
        }
        portfolio_state = {
            "equity": self.equity,
            "open_positions": [],
        }
        decision = can_open_trade(signal, portfolio_state)
        self.assertFalse(decision.allowed)
        self.assertEqual(decision.reason_code, "MAX_RISK_PER_TRADE_EXCEEDED")
        self.assertIn("exceeds single-trade maximum limit", decision.reason)

    # --------------------------------------------------------------------------
    # TEST 3: Portfolio risk exceeded -> REJECT
    # --------------------------------------------------------------------------
    def test_03_portfolio_risk_exceeded_rejected(self):
        # Đã có 2 vị thế mở với rủi ro 3.2%
        existing_positions = [
            {
                "symbol": "BTC/USDT",
                "side": "LONG",
                "entry_price": 100.0,
                "stop_loss": 98.0,
                "position_size_usdt": 800.0,  # Risk $16 = 1.6%
            },
            {
                "symbol": "ETH/USDT",
                "side": "LONG",
                "entry_price": 200.0,
                "stop_loss": 196.0,
                "position_size_usdt": 800.0,  # Risk $16 = 1.6%
            }
        ]
        # Thêm trade mới 1.2% -> Tổng rủi ro = 1.6% + 1.6% + 1.2% = 4.4% > 4.0%
        signal = {
            "symbol": "BNB/USDT",
            "side": "LONG",
            "entry_price": 500.0,
            "stop_loss": 490.0,
            "position_size_usdt": 600.0,  # Risk $12 = 1.2%
        }
        portfolio_state = {
            "equity": self.equity,
            "open_positions": existing_positions,
        }
        decision = can_open_trade(signal, portfolio_state)
        self.assertFalse(decision.allowed)
        self.assertEqual(decision.reason_code, "MAX_TOTAL_OPEN_RISK_EXCEEDED")

    # --------------------------------------------------------------------------
    # TEST 4: Max positions reached -> REJECT
    # --------------------------------------------------------------------------
    def test_04_max_positions_reached_rejected(self):
        # Đã có 3 vị thế mở (đạt trần MAX_OPEN_POSITIONS = 3)
        open_pos = [
            {"symbol": "BTC/USDT", "side": "LONG", "entry_price": 100, "stop_loss": 99, "position_size_usdt": 100},
            {"symbol": "ETH/USDT", "side": "LONG", "entry_price": 100, "stop_loss": 99, "position_size_usdt": 100},
            {"symbol": "SOL/USDT", "side": "LONG", "entry_price": 100, "stop_loss": 99, "position_size_usdt": 100},
        ]
        signal = {
            "symbol": "BNB/USDT",
            "side": "LONG",
            "entry_price": 100.0,
            "stop_loss": 99.0,
            "position_size_usdt": 100.0,
        }
        portfolio_state = {
            "equity": self.equity,
            "open_positions": open_pos,
        }
        decision = can_open_trade(signal, portfolio_state)
        self.assertFalse(decision.allowed)
        self.assertEqual(decision.reason_code, "MAX_POSITIONS_REACHED")

    # --------------------------------------------------------------------------
    # TEST 5: Long exposure exceeded -> REJECT
    # --------------------------------------------------------------------------
    def test_05_long_exposure_exceeded_rejected(self):
        # Đang có 1 vị thế Long rủi ro $22 (2.2%)
        open_pos = [
            {"symbol": "BTC/USDT", "side": "LONG", "entry_price": 100, "stop_loss": 97.8, "position_size_usdt": 1000}, # 2.2%
        ]
        # Lệnh mới Long rủi ro 1.2% -> Tổng Long risk = 3.4% > MAX_LONG_RISK (3.0%)
        signal = {
            "symbol": "ETH/USDT",
            "side": "LONG",
            "entry_price": 100.0,
            "stop_loss": 98.0,
            "position_size_usdt": 600.0, # 1.2%
        }
        portfolio_state = {
            "equity": self.equity,
            "open_positions": open_pos,
        }
        decision = can_open_trade(signal, portfolio_state)
        self.assertFalse(decision.allowed)
        self.assertEqual(decision.reason_code, "MAX_LONG_RISK_EXCEEDED")

    # --------------------------------------------------------------------------
    # TEST 6: Short exposure exceeded -> REJECT
    # --------------------------------------------------------------------------
    def test_06_short_exposure_exceeded_rejected(self):
        # Đang có 1 vị thế Short rủi ro 2.2%
        open_pos = [
            {"symbol": "BNB/USDT", "side": "SHORT", "entry_price": 100, "stop_loss": 102.2, "position_size_usdt": 1000}, # 2.2%
        ]
        # Lệnh mới Short rủi ro 1.2% -> Tổng Short risk = 3.4% > MAX_SHORT_RISK (3.0%)
        signal = {
            "symbol": "SOL/USDT",
            "side": "SHORT",
            "strategy_type": "FUTURES_SHORT",
            "entry_price": 100.0,
            "stop_loss": 102.0,
            "position_size_usdt": 600.0, # 1.2%
        }
        portfolio_state = {
            "equity": self.equity,
            "open_positions": open_pos,
        }
        decision = can_open_trade(signal, portfolio_state)
        self.assertFalse(decision.allowed)
        self.assertEqual(decision.reason_code, "MAX_SHORT_RISK_EXCEEDED")

    # --------------------------------------------------------------------------
    # TEST 7: Daily loss exceeded -> REJECT
    # --------------------------------------------------------------------------
    def test_07_daily_loss_exceeded_rejected(self):
        # Lỗ ngày 3.5% > MAX_DAILY_LOSS (3.0%)
        portfolio_state = {
            "equity": self.equity,
            "daily_loss_pct": 0.035,
            "open_positions": [],
        }
        signal = {
            "symbol": "BTC/USDT",
            "side": "LONG",
            "entry_price": 100.0,
            "stop_loss": 99.0,
            "position_size_usdt": 100.0,
        }
        decision = can_open_trade(signal, portfolio_state)
        self.assertFalse(decision.allowed)
        self.assertEqual(decision.reason_code, "DAILY_LOSS_LIMIT_EXCEEDED")

    # --------------------------------------------------------------------------
    # TEST 8: Weekly loss exceeded -> REJECT
    # --------------------------------------------------------------------------
    def test_08_weekly_loss_exceeded_rejected(self):
        # Lỗ tuần 6.8% > MAX_WEEKLY_LOSS (6.0%)
        portfolio_state = {
            "equity": self.equity,
            "weekly_loss_pct": 0.068,
            "open_positions": [],
        }
        signal = {
            "symbol": "BTC/USDT",
            "side": "LONG",
            "entry_price": 100.0,
            "stop_loss": 99.0,
            "position_size_usdt": 100.0,
        }
        decision = can_open_trade(signal, portfolio_state)
        self.assertFalse(decision.allowed)
        self.assertEqual(decision.reason_code, "WEEKLY_LOSS_LIMIT_EXCEEDED")

    # --------------------------------------------------------------------------
    # TEST 9: Correlation limit exceeded -> REJECT
    # --------------------------------------------------------------------------
    def test_09_correlation_limit_exceeded_rejected(self):
        # 2 vị thế Long BTC & ETH với tương quan 0.85
        # Thêm SOL Long nữa sẽ đẩy rủi ro tương quan vượt 3.5%
        config.MAX_TOTAL_OPEN_RISK = 0.060  # Mở rộng total risk để kiểm tra riêng correlation
        config.MAX_LONG_RISK = 0.060
        config.MAX_CORRELATION_RISK = 0.032 # Ngưỡng tương quan 3.2%
        open_pos = [
            {"symbol": "BTC/USDT", "side": "LONG", "entry_price": 100, "stop_loss": 98.2, "position_size_usdt": 800}, # risk 1.44%
            {"symbol": "ETH/USDT", "side": "LONG", "entry_price": 100, "stop_loss": 98.2, "position_size_usdt": 800}, # risk 1.44%
        ]
        signal = {
            "symbol": "SOL/USDT",
            "side": "LONG",
            "entry_price": 100.0,
            "stop_loss": 98.2,
            "position_size_usdt": 800.0, # risk 1.44%
        }
        portfolio_state = {
            "equity": self.equity,
            "open_positions": open_pos,
        }
        decision = can_open_trade(signal, portfolio_state)
        self.assertFalse(decision.allowed)
        self.assertEqual(decision.reason_code, "CORRELATION_LIMIT_EXCEEDED")

    # --------------------------------------------------------------------------
    # TEST 10: LONG risk calculation
    # --------------------------------------------------------------------------
    def test_10_long_risk_calculation(self):
        entry = 60000.0
        stop = 58500.0
        qty = 0.05
        res = calculate_trade_risk(
            entry_price=entry,
            stop_price=stop,
            quantity=qty,
            account_equity=10000.0,
            side="LONG"
        )
        self.assertTrue(res["valid"])
        self.assertEqual(res["side"], "LONG")
        # stop_distance = 1500 * 0.05 = $75
        self.assertAlmostEqual(res["trade_risk_usd"], 75.0, places=2)
        # risk_pct = 75 / 10000 = 0.0075 (0.75%)
        self.assertAlmostEqual(res["trade_risk_pct"], 0.0075, places=4)
        self.assertAlmostEqual(res["notional_usd"], 3000.0, places=2)

    # --------------------------------------------------------------------------
    # TEST 11: SHORT risk calculation
    # --------------------------------------------------------------------------
    def test_11_short_risk_calculation(self):
        entry = 3000.0
        stop = 3090.0 # Short SL nằm TRÊN Entry
        pos_usd = 1500.0
        res = calculate_trade_risk(
            entry_price=entry,
            stop_price=stop,
            position_size_usd=pos_usd,
            account_equity=5000.0,
            side="SHORT"
        )
        self.assertTrue(res["valid"])
        self.assertEqual(res["side"], "SHORT")
        # SL distance = 90 / 3000 = 3%. Risk = 1500 * 3% = $45
        self.assertAlmostEqual(res["trade_risk_usd"], 45.0, places=2)
        # risk_pct = 45 / 5000 = 0.009 (0.9%)
        self.assertAlmostEqual(res["trade_risk_pct"], 0.009, places=4)

    # --------------------------------------------------------------------------
    # TEST 12: Futures leverage does not distort capital at risk
    # --------------------------------------------------------------------------
    def test_12_futures_leverage(self):
        entry = 100.0
        stop = 95.0
        qty = 10.0 # notional = $1000
        # Không có đòn bẩy
        res_1x = calculate_trade_risk(entry, stop, quantity=qty, account_equity=2000.0, leverage=1.0)
        # Có đòn bẩy 10x
        res_10x = calculate_trade_risk(entry, stop, quantity=qty, account_equity=2000.0, leverage=10.0)

        # Actual capital at risk PHẢI HOÀN TOÀN GIỐNG NHAU: $50 (2.5%)
        self.assertEqual(res_1x["trade_risk_usd"], res_10x["trade_risk_usd"])
        self.assertEqual(res_1x["trade_risk_pct"], res_10x["trade_risk_pct"])
        # Margin ký quỹ phải giảm tương ứng 10 lần
        self.assertAlmostEqual(res_10x["margin_required_usd"], res_1x["margin_required_usd"] / 10.0, places=2)

    # --------------------------------------------------------------------------
    # TEST 13: Invalid stop -> REJECT (Fail-safe)
    # --------------------------------------------------------------------------
    def test_13_invalid_stop_failsafe(self):
        # Long nhưng Stop >= Entry
        res_long_inv = calculate_trade_risk(100.0, 105.0, quantity=1.0, side="LONG")
        self.assertFalse(res_long_inv["valid"])

        # Short nhưng Stop <= Entry
        res_short_inv = calculate_trade_risk(100.0, 95.0, quantity=1.0, side="SHORT")
        self.assertFalse(res_short_inv["valid"])

        # Stop âm hoặc 0
        res_zero = calculate_trade_risk(100.0, 0.0, quantity=1.0, side="LONG")
        self.assertFalse(res_zero["valid"])

    # --------------------------------------------------------------------------
    # TEST 14: Missing equity -> REJECT
    # --------------------------------------------------------------------------
    def test_14_missing_equity_rejected(self):
        signal = {"symbol": "BTC/USDT", "side": "LONG", "entry_price": 100, "stop_loss": 98, "position_size_usdt": 100}
        portfolio_state = {"open_positions": []} # Không có equity
        decision = can_open_trade(signal, portfolio_state)
        self.assertFalse(decision.allowed)
        self.assertEqual(decision.reason_code, "INVALID_PORTFOLIO_STATE")

    # --------------------------------------------------------------------------
    # TEST 15: Zero equity -> REJECT
    # --------------------------------------------------------------------------
    def test_15_zero_equity_rejected(self):
        signal = {"symbol": "BTC/USDT", "side": "LONG", "entry_price": 100, "stop_loss": 98, "position_size_usdt": 100}
        portfolio_state = {"equity": 0.0, "open_positions": []}
        decision = can_open_trade(signal, portfolio_state)
        self.assertFalse(decision.allowed)
        self.assertEqual(decision.reason_code, "INVALID_PORTFOLIO_STATE")

    # --------------------------------------------------------------------------
    # TEST 16: Missing portfolio data / Corrupted state -> REJECT
    # --------------------------------------------------------------------------
    def test_16_missing_portfolio_data_rejected(self):
        signal = {"symbol": "BTC/USDT", "side": "LONG", "entry_price": 100, "stop_loss": 98, "position_size_usdt": 100}
        decision = can_open_trade(signal, "not_a_dictionary_corrupted")
        self.assertFalse(decision.allowed)
        self.assertEqual(decision.reason_code, "INVALID_PORTFOLIO_STATE")

    # --------------------------------------------------------------------------
    # TEST 17: Multiple positions heat calculation
    # --------------------------------------------------------------------------
    def test_17_multiple_positions_heat(self):
        portfolio_state = {
            "equity": 2000.0,
            "open_positions": [
                {"symbol": "BTC/USDT", "side": "LONG", "entry_price": 100, "stop_loss": 98, "position_size_usdt": 500},  # $10 risk
                {"symbol": "ETH/USDT", "side": "SHORT", "entry_price": 100, "stop_loss": 103, "position_size_usdt": 400}, # $12 risk
            ]
        }
        heat = get_portfolio_heat(portfolio_state)
        self.assertEqual(heat["open_positions"], 2)
        # Total risk = $10 + $12 = $22. Risk pct = 22 / 2000 = 1.1%
        self.assertAlmostEqual(heat["total_open_risk_usd"], 22.0, places=2)
        self.assertAlmostEqual(heat["total_open_risk_pct"], 0.011, places=4)
        self.assertAlmostEqual(heat["long_risk_pct"], 10.0 / 2000.0, places=4)
        self.assertAlmostEqual(heat["short_risk_pct"], 12.0 / 2000.0, places=4)

    # --------------------------------------------------------------------------
    # TEST 18: Position partially closed -> Risk calculated on remaining portion
    # --------------------------------------------------------------------------
    def test_18_position_partially_closed(self):
        # Vị thế 1000 USDT, ban đầu SL 2% (Risk $20). Nhưng đã chạm TP1 (chốt 35%)
        # Tỷ trọng còn lại là 65% ($650 USDT)
        portfolio_state = {
            "equity": 1000.0,
            "open_positions": [
                {
                    "symbol": "BTC/USDT",
                    "side": "LONG",
                    "entry_price": 100.0,
                    "stop_loss": 98.0,
                    "position_size_usdt": 1000.0,
                    "tp1_hit": True,
                    "tp1_share": 0.35
                }
            ]
        }
        heat = get_portfolio_heat(portfolio_state)
        # Chú ý: Khi tp1_hit = True, vị thế chuyển sang Risk-Free (hoặc tính trên remaining)
        # Ở đây tp1_hit = True -> open_risk_usd = 0.0
        self.assertEqual(heat["total_open_risk_usd"], 0.0)
        self.assertTrue(heat["positions_detail"][0]["is_breakeven"])

    # --------------------------------------------------------------------------
    # TEST 19: Position already at breakeven -> Risk is 0.0 (Budget freed!)
    # --------------------------------------------------------------------------
    def test_19_position_already_at_breakeven(self):
        portfolio_state = {
            "equity": 1000.0,
            "open_positions": [
                {
                    "symbol": "BTC/USDT",
                    "side": "LONG",
                    "entry_price": 100.0,
                    "stop_loss": 100.0, # Stop loss đã dời về đúng Entry hòa vốn
                    "position_size_usdt": 800.0,
                }
            ]
        }
        heat = get_portfolio_heat(portfolio_state)
        self.assertEqual(heat["total_open_risk_usd"], 0.0)
        self.assertEqual(heat["total_open_risk_pct"], 0.0)
        # Ngân sách rủi ro phải sẵn sàng trọn vẹn 4.0%
        self.assertAlmostEqual(heat["available_risk_budget_pct"], 0.040, places=4)

    # --------------------------------------------------------------------------
    # TEST 20: Simultaneous long + short exposure (Hedging behavior)
    # --------------------------------------------------------------------------
    def test_20_simultaneous_long_and_short_exposure(self):
        # 1 vị thế Long BTC ($15 risk) và 1 vị thế Short ETH ($15 risk)
        portfolio_state = {
            "equity": 1000.0,
            "open_positions": [
                {
                    "symbol": "BTC/USDT",
                    "side": "LONG",
                    "entry_price": 100.0,
                    "stop_loss": 97.0,
                    "position_size_usdt": 500.0, # risk $15 = 1.5%
                }
            ]
        }
        # Thử mở vị thế Short ETH rủi ro 1.5%
        new_short = {
            "symbol": "ETH/USDT",
            "side": "SHORT",
            "entry_price": 100.0,
            "stop_loss": 103.0,
            "position_size_usdt": 500.0, # risk $15 = 1.5%
        }
        decision = can_open_trade(new_short, portfolio_state)
        self.assertTrue(decision.allowed)

        # Kiểm tra tính chất bù trừ rủi ro tương quan:
        # Long và Short tương quan cao sẽ triệt tiêu phương sai, làm correlation risk < direct sum
        corr_res = get_correlation_adjusted_risk(
            portfolio_state["open_positions"],
            new_trade={"symbol": "ETH/USDT", "side": "SHORT", "trade_risk_usd": 15.0},
            account_equity=1000.0
        )
        direct_sum_risk = 0.015 + 0.015 # 3.0%
        # Vì có Short hedge Long, correlation-adjusted risk phải nhỏ hơn đáng kể direct sum!
        self.assertLess(corr_res["correlation_risk_pct"], direct_sum_risk)

    # --------------------------------------------------------------------------
    # CRITICAL TEST: Cross-Exchange Portfolio Risk Rejection (Section 27)
    # --------------------------------------------------------------------------
    def test_critical_cross_exchange_risk_rejection(self):
        """
        Scenario bắt buộc:
        Binance: BTC risk 1.5%, ETH risk 1.5%, SOL risk 1.0% (Tổng = 4.0%)
        Bybit: Thử mở XRP Long risk 1.0%
        MAX_TOTAL_OPEN_RISK = 4.0%
        -> PHẢI BỊ REJECT với reason MAX_TOTAL_OPEN_RISK_EXCEEDED
        """
        from portfolio_risk_engine import build_global_portfolio_state

        config.MAX_OPEN_POSITIONS = 5 # Cho phép mở 5 vị thế để kiểm tra trần rủi ro vốn

        binance_positions = [
            {"exchange": "binance", "symbol": "BTC/USDT", "side": "LONG", "entry_price": 100.0, "stop_loss": 98.0, "position_size_usdt": 750.0},
            {"exchange": "binance", "symbol": "ETH/USDT", "side": "LONG", "entry_price": 100.0, "stop_loss": 98.0, "position_size_usdt": 750.0},
            {"exchange": "binance", "symbol": "SOL/USDT", "side": "LONG", "entry_price": 100.0, "stop_loss": 98.0, "position_size_usdt": 500.0},
        ]
        bybit_positions = []

        global_state = build_global_portfolio_state(
            exchanges_data={
                "binance": {"equity": 600.0, "open_positions": binance_positions},
                "bybit": {"equity": 400.0, "open_positions": bybit_positions}
            },
            total_equity=1000.0
        )

        new_bybit_signal = {
            "exchange": "bybit",
            "symbol": "XRP/USDT",
            "side": "LONG",
            "entry_price": 1.0,
            "stop_loss": 0.98,
            "position_size_usdt": 500.0  # Risk $10 = 1.0%
        }

        decision = can_open_trade(new_bybit_signal, global_state)
        self.assertFalse(decision.allowed)
        self.assertEqual(decision.reason_code, "MAX_TOTAL_OPEN_RISK_EXCEEDED")
        self.assertIn("exceeds maximum limit", decision.reason)

    # --------------------------------------------------------------------------
    # CRITICAL TEST: Fail-Closed Risk Engine Failure (Section 28)
    # --------------------------------------------------------------------------
    def test_critical_risk_engine_failure_fail_closed(self):
        """
        Scenario bắt buộc:
        Bất kỳ Exception nào trong risk engine:
        -> PHẢI FAIL-CLOSED: allowed=False, is_error=True, alert được kích hoạt.
        """
        from unittest.mock import patch
        from portfolio_risk_engine import kill_switch

        signal = {
            "symbol": "BTC/USDT",
            "side": "LONG",
            "entry_price": 100.0,
            "stop_loss": 98.0,
            "position_size_usdt": 500.0,
        }
        portfolio_state = {
            "equity": 1000.0,
            "open_positions": [],
        }

        alerts = []
        kill_switch.set_telegram_callback(lambda msg: alerts.append(msg))

        with patch("portfolio_risk_engine.calculate_trade_risk", side_effect=RuntimeError("Simulated critical mathematical fault")):
            decision = can_open_trade(signal, portfolio_state)
            self.assertFalse(decision.allowed)
            self.assertTrue(decision.is_error)
            self.assertEqual(decision.reason_code, "RISK_ENGINE_EXCEPTION")
            self.assertIn("Simulated critical mathematical fault", decision.reason)
            self.assertGreater(len(alerts), 0)
            self.assertIn("RISK ENGINE FAILURE", alerts[0])


if __name__ == "__main__":
    unittest.main()
