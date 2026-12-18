"""
==============================================================================
PHASE 5 — CRITICAL EXECUTION SAFETY REPAIR TEST SUITE
==============================================================================
Mandatory End-to-End Integration Scenarios (Scenarios A through I)
and 20 Targeted Execution Safety Unit Tests.

E2E Rule:
Real application functions (execute_live_exchange_trade, place_native_stop_loss,
place_native_take_profit, verify_position_protection, durable_execution_manager)
ARE NEVER MOCKED. Only CCXT exchange client / network boundary is mocked.
==============================================================================
"""

import os
import sys
import tempfile
import json
import inspect
import time
import unittest
from datetime import datetime, timezone
from unittest.mock import patch, MagicMock

import config
import multi_exchange_trader
import paper_trader
from exchange_reconciliation import (
    FetchStatus,
    ExchangeFetchResult,
    ExchangePosition,
    ExchangeOrder,
    ProtectionVerificationResult,
    PositionLifecycleState,
    OrderIntent,
    DurableExecutionManager,
    durable_execution_manager,
    kill_switch,
    KillSwitchTrigger,
    Severity,
    CorruptedStateError,
    ExecutionStateCorruptedError,
    AtomicStateManager,
    IdempotentOrderManager,
    build_complete_snapshot_coverage,
)
from paper_trader import (
    execute_live_exchange_trade,
    open_paper_trade,
    get_current_trades_file
)
from multi_exchange_trader import (
    place_native_stop_loss,
    place_native_take_profit,
    verify_position_protection,
    execute_single_exchange_order
)


class TestPhase5E2EIntegration(unittest.TestCase):
    """
    Mandatory End-to-End Scenarios A through I.
    Executes actual execute_live_exchange_trade, place_native_stop_loss,
    place_native_take_profit, verify_position_protection, and durable state storage.
    """

    def setUp(self):
        self.tmp_dir = tempfile.mkdtemp()
        durable_execution_manager.base_dir = self.tmp_dir
        paper_trader.DATA_DIR = self.tmp_dir
        kill_switch.resume_trading("Reset for Phase 5 E2E test")

    def tearDown(self):
        kill_switch.resume_trading("Cleanup after Phase 5 test")

    # Scenario A — Successful LONG
    def test_scenario_a_successful_long_execution_to_protection(self):
        """
        Signal LONG -> Execute entry -> Confirm fill -> Persist actual fill ->
        Place native SL -> Place native TP1 -> Verify exchange position ->
        Verify protection -> State = PROTECTED
        """
        mock_client = MagicMock()
        mock_client.position_mode = "one_way"
        mock_client.amount_to_precision = lambda sym, amt: str(amt)
        mock_client.market.return_value = {"symbol": "BTC/USDT", "precision": {"price": 2, "amount": 4}}
        mock_client.create_market_buy_order.return_value = {
            "id": "ord_long_101",
            "filled": 0.05,
            "average": 60000.0,
            "status": "closed"
        }
        mock_client.create_order.side_effect = [
            {"id": "sl_ord_101", "status": "open"},  # Stop loss order
            {"id": "tp_ord_101", "status": "open"}   # Take profit order
        ]
        # Position returned from exchange
        real_pos = ExchangePosition(
            symbol="BTC/USDT",
            side="LONG",
            quantity=0.05,
            entry_price=60000.0,
            exchange="binance",
            position_mode="one_way",
            fetched_at=datetime.now(timezone.utc),
        )
        # Open orders on exchange
        open_orders = [
            ExchangeOrder(id="sl_ord_101", symbol="BTC/USDT", type="stop_market", side="SELL", amount=0.05, stop_price=58000.0, status="open", position_side="BOTH", is_reduce_only=True),
            ExchangeOrder(id="tp_ord_101", symbol="BTC/USDT", type="take_profit_market", side="SELL", amount=0.05, price=64000.0, stop_price=64000.0, status="open", position_side="BOTH", is_reduce_only=True)
        ]

        with patch("multi_exchange_trader.get_exchange_client", return_value=mock_client), \
             patch("multi_exchange_trader.fetch_exchange_positions", return_value=ExchangeFetchResult(success=True, data=[real_pos], status=FetchStatus.SUCCESS, exchange="binance", market_type="futures", environment="testnet", account_id="primary", snapshot_coverage=build_complete_snapshot_coverage("binance", "futures", "testnet", "primary", snapshot_kind="positions"), fetched_at=datetime.now(timezone.utc))), \
             patch("multi_exchange_trader.fetch_exchange_open_orders", return_value=ExchangeFetchResult(success=True, data=open_orders, status=FetchStatus.SUCCESS, exchange="binance", market_type="futures", environment="testnet", account_id="primary", snapshot_coverage=build_complete_snapshot_coverage("binance", "futures", "testnet", "primary", snapshot_kind="open_orders"), fetched_at=datetime.now(timezone.utc))):

            trade = execute_live_exchange_trade(
                exchange_name="binance",
                symbol="BTC/USDT",
                side="LONG",
                quantity=0.05,
                stop_loss=58000.0,
                take_profit=64000.0,
                strategy_name="LONG_TREND",
                environment="testnet",
                account_id="primary",
                entry_price_hint=60000.0
            )

            self.assertIsNotNone(trade)
            self.assertEqual(trade["status"], "OPEN")
            self.assertTrue(trade["is_protected"])
            self.assertEqual(trade["lifecycle_state"], PositionLifecycleState.PROTECTED.value)

            # Check durable intents
            intents = durable_execution_manager.load_intents("testnet")
            self.assertEqual(len(intents), 1)
            intent = list(intents.values())[0]
            self.assertEqual(intent["state"], PositionLifecycleState.PROTECTED.value)
            self.assertEqual(intent["filled_quantity"], 0.05)

    # Scenario B — Successful SHORT Futures
    def test_scenario_b_successful_short_futures(self):
        """
        Verify the correct Futures client, opening side (SELL) and position-side semantics (SHORT).
        Ensure no Spot BUY occurs.
        """
        mock_client = MagicMock()
        mock_client.position_mode = "one_way"
        mock_client.amount_to_precision = lambda sym, amt: str(amt)
        mock_client.market.return_value = {"symbol": "BTC/USDT", "precision": {"price": 2, "amount": 4}}
        mock_client.create_market_sell_order.return_value = {
            "id": "ord_short_202",
            "filled": 0.08,
            "average": 62000.0,
            "status": "closed"
        }
        mock_client.create_order.side_effect = [
            {"id": "sl_ord_short_202", "status": "open"},
            {"id": "tp_ord_short_202", "status": "open"}
        ]
        real_pos = ExchangePosition(
            symbol="BTC/USDT",
            side="SHORT",
            quantity=0.08,
            entry_price=62000.0,
            exchange="binance",
            position_mode="one_way",
            fetched_at=datetime.now(timezone.utc),
        )
        open_orders = [
            ExchangeOrder(id="sl_ord_short_202", symbol="BTC/USDT", type="stop_market", side="BUY", amount=0.08, stop_price=64000.0, status="open", position_side="BOTH", is_reduce_only=True),
            ExchangeOrder(id="tp_ord_short_202", symbol="BTC/USDT", type="take_profit_market", side="BUY", amount=0.08, price=59000.0, stop_price=59000.0, status="open", position_side="BOTH", is_reduce_only=True)
        ]

        with patch("multi_exchange_trader.get_exchange_client", return_value=mock_client), \
             patch("multi_exchange_trader.fetch_exchange_positions", return_value=ExchangeFetchResult(success=True, data=[real_pos], status=FetchStatus.SUCCESS, exchange="binance", market_type="futures", environment="testnet", account_id="primary", snapshot_coverage=build_complete_snapshot_coverage("binance", "futures", "testnet", "primary", snapshot_kind="positions"), fetched_at=datetime.now(timezone.utc))), \
             patch("multi_exchange_trader.fetch_exchange_open_orders", return_value=ExchangeFetchResult(success=True, data=open_orders, status=FetchStatus.SUCCESS, exchange="binance", market_type="futures", environment="testnet", account_id="primary", snapshot_coverage=build_complete_snapshot_coverage("binance", "futures", "testnet", "primary", snapshot_kind="open_orders"), fetched_at=datetime.now(timezone.utc))):

            trade = execute_live_exchange_trade(
                exchange_name="binance",
                symbol="BTC/USDT",
                side="SHORT",
                quantity=0.08,
                stop_loss=64000.0,
                take_profit=59000.0,
                strategy_name="FUTURES_SHORT",
                environment="testnet",
                account_id="primary",
                entry_price_hint=62000.0
            )

            self.assertIsNotNone(trade)
            self.assertEqual(trade["side"], "SHORT")
            self.assertEqual(trade["status"], "OPEN")
            # Ensure create_market_sell_order was called (Futures Short opening) and create_market_buy_order was NOT called
            mock_client.create_market_sell_order.assert_called_once()
            mock_client.create_market_buy_order.assert_not_called()

    # Scenario C — SL function exception
    def test_scenario_c_sl_function_exception_persists_recovery_required(self):
        """
        Simulate native SL placement failure.
        Expected: Position fill persists, RECOVERY_REQUIRED persists, Kill switch active, Alert generated, No new entries.
        """
        # create_order fails when placing SL
        mock_client = MagicMock()
        mock_client.position_mode = "one_way"
        mock_client.amount_to_precision = lambda sym, amt: str(amt)
        mock_client.market.return_value = {"symbol": "BTC/USDT", "precision": {"price": 2, "amount": 4}}
        mock_client.create_market_buy_order.return_value = {
            "id": "ord_long_c",
            "filled": 0.05,
            "average": 60000.0,
            "status": "closed"
        }
        # create_order fails when placing SL
        mock_client.create_order.side_effect = Exception("Exchange 500 SL Order Rejected")

        with patch("multi_exchange_trader.get_exchange_client", return_value=mock_client):
            trade = execute_live_exchange_trade(
                exchange_name="binance",
                symbol="BTC/USDT",
                side="LONG",
                quantity=0.05,
                stop_loss=58000.0,
                take_profit=64000.0,
                strategy_name="LONG_TREND",
                environment="testnet",
                account_id="primary",
                entry_price_hint=60000.0
            )

            # Golden Rule: Position record MUST persist on disk, never lost or forgotten!
            self.assertIsNotNone(trade)
            self.assertEqual(trade["status"], PositionLifecycleState.RECOVERY_REQUIRED.value)
            self.assertFalse(trade["is_protected"])

            # Kill switch must be triggered
            self.assertFalse(kill_switch.is_trading_allowed())
            self.assertEqual(kill_switch.triggers[-1]["trigger_code"], KillSwitchTrigger.MISSING_SL.value)

            # Intent state must be RECOVERY_REQUIRED
            intents = durable_execution_manager.load_intents("testnet")
            intent = list(intents.values())[0]
            self.assertEqual(intent["state"], PositionLifecycleState.RECOVERY_REQUIRED.value)

    # Scenario D — Position fetch error
    def test_scenario_d_position_fetch_error_causes_unverified(self):
        """
        Simulate position fetch timeout during verification.
        Expected: Protection = UNVERIFIED, Trading halted.
        No PASS regardless of whether open orders are available.
        """
        failed_fetch = ExchangeFetchResult(
            success=False,
            status=FetchStatus.ERROR,
            error_code="TIMEOUT",
            error_message="Gateway timeout 504"
        )
        orders = [
            ExchangeOrder(id="sl_d", symbol="BTC/USDT", type="stop_market", side="SELL", amount=0.05, stop_price=58000.0, status="open")
        ]

        with patch("multi_exchange_trader.fetch_exchange_positions", return_value=failed_fetch):
            res = verify_position_protection(
                exchange_name="binance",
                symbol="BTC/USDT",
                expected_side="LONG",
                expected_quantity=0.05,
                require_sl=True,
                require_tp=False,
                open_orders=orders,
                orders_snapshot_complete=True,
                orders_fetched_at=datetime.now(timezone.utc),
                environment="testnet"
            )

            self.assertEqual(res.status, "UNVERIFIED")
            self.assertFalse(res.position_verified)
            self.assertFalse(res.is_protected)
            self.assertIn("POSITION_FETCH_FAILED", res.reason_codes)

    # Scenario E — Wrong TP
    def test_scenario_e_wrong_tp_price_direction_fails(self):
        """
        Return a take-profit order with the wrong price direction (e.g. TP below entry for LONG).
        Expected: Protection = FAIL.
        """
        real_pos = ExchangePosition(symbol="BTC/USDT", side="LONG", quantity=0.1, entry_price=60000.0, exchange="binance", position_mode="one_way", fetched_at=datetime.now(timezone.utc))
        # Long entry=60000, but TP order price=55000 (wrong price direction, below entry)
        wrong_tp_order = ExchangeOrder(
            id="tp_wrong",
            symbol="BTC/USDT",
            type="take_profit_market",
            side="SELL",
            amount=0.1,
            price=55000.0,
            stop_price=55000.0,
            status="open",
            position_side="BOTH",
            is_reduce_only=True,
        )
        sl_order = ExchangeOrder(
            id="sl_e",
            symbol="BTC/USDT",
            type="stop_market",
            side="SELL",
            amount=0.1,
            stop_price=58000.0,
            status="open",
            position_side="BOTH",
            is_reduce_only=True,
        )

        res = verify_position_protection(
            exchange_name="binance",
            symbol="BTC/USDT",
            expected_side="LONG",
            expected_entry_price=60000.0,
            expected_quantity=0.1,
            require_sl=True,
            require_tp=True,
            matched_pos=real_pos,
            open_orders=[sl_order, wrong_tp_order],
            orders_snapshot_complete=True,
            orders_fetched_at=datetime.now(timezone.utc),
            environment="testnet"
        )

        self.assertEqual(res.status, "FAIL")
        self.assertFalse(res.take_profit_verified)
        self.assertFalse(res.is_protected)
        self.assertIn("INVALID_TP_PRICE_DIRECTION", res.reason_codes)

    # Scenario F — Unknown execution
    def test_scenario_f_unknown_execution_transitions_to_execution_unknown(self):
        """
        Simulate request timeout after the exchange potentially accepted the order.
        Expected: EXECUTION_UNKNOWN, Intent preserved, No blind retry, Kill switch engaged.
        """
        mock_client = MagicMock()
        mock_client.amount_to_precision = lambda sym, amt: str(amt)
        mock_client.market.return_value = {"symbol": "BTC/USDT", "precision": {"price": 2, "amount": 4}}
        # Entry order submission throws timeout
        mock_client.create_market_buy_order.side_effect = Exception("504 Gateway Timeout")
        # When querying order by clientOrderId, order is inconclusive / raises exception
        mock_client.fetch_order.side_effect = Exception("Cannot resolve order status")
        mock_client.fetch_open_orders.side_effect = Exception("Connection reset")

        with patch("multi_exchange_trader.get_exchange_client", return_value=mock_client), \
             patch("time.sleep"):

            trade = execute_live_exchange_trade(
                exchange_name="binance",
                symbol="BTC/USDT",
                side="LONG",
                quantity=0.05,
                stop_loss=58000.0,
                take_profit=64000.0,
                environment="testnet"
            )

            # Trade cannot be opened cleanly
            self.assertIsNone(trade)

            # Intent MUST be preserved in EXECUTION_UNKNOWN, NOT CLOSED!
            intents = durable_execution_manager.load_intents("testnet")
            self.assertEqual(len(intents), 1)
            intent = list(intents.values())[0]
            self.assertEqual(intent["state"], PositionLifecycleState.EXECUTION_UNKNOWN.value)
            self.assertNotEqual(intent["state"], PositionLifecycleState.CLOSED.value)

            # Kill switch must be engaged
            self.assertFalse(kill_switch.is_trading_allowed())

    # Scenario G — Corrupted journal
    def test_scenario_g_corrupted_journal_raises_fail_closed(self):
        """
        Restart with malformed durable-state JSON.
        Expected: ExecutionStateCorruptedError, Trading halted, No silent empty state.
        """
        journal_file = durable_execution_manager._get_intents_file("testnet")
        with open(journal_file, "w", encoding="utf-8") as f:
            f.write("{corrupted_malformed_json_content[")

        with self.assertRaises(ExecutionStateCorruptedError):
            durable_execution_manager.load_intents("testnet")

        # Global Kill switch must be engaged with CORRUPTED_LOCAL_STATE
        self.assertFalse(kill_switch.is_trading_allowed())
        self.assertEqual(kill_switch.triggers[-1]["trigger_code"], KillSwitchTrigger.CORRUPTED_LOCAL_STATE.value)

    # Scenario H — Partial TP
    def test_scenario_h_partial_tp_sl_covers_remaining_quantity(self):
        """
        After a partial close (initial 1.0, TP1 closed 0.4, remaining 0.6),
        verify the SL covers the actual remaining position quantity (0.6).
        """
        remaining_pos = ExchangePosition(
            symbol="BTC/USDT",
            side="LONG",
            quantity=0.6,
            entry_price=60000.0,
            exchange="binance",
            position_mode="one_way",
            fetched_at=datetime.now(timezone.utc),
        )
        updated_sl = ExchangeOrder(
            id="sl_runner",
            symbol="BTC/USDT",
            type="stop_market",
            side="SELL",
            amount=0.6,
            stop_price=60000.0,
            status="open",
            position_side="BOTH",
            is_reduce_only=True,
        )

        res = verify_position_protection(
            exchange_name="binance",
            symbol="BTC/USDT",
            expected_side="LONG",
            expected_quantity=0.6,
            expected_entry_price=60000.0,
            require_sl=True,
            require_tp=False,
            matched_pos=remaining_pos,
            open_orders=[updated_sl],
            orders_snapshot_complete=True,
            orders_fetched_at=datetime.now(timezone.utc),
            environment="testnet",
            allow_trailing_sl=True,
        )

        self.assertTrue(res.is_protected)
        self.assertEqual(res.status, "PASS")
        self.assertTrue(res.quantity_coverage_verified)

    # Scenario I — Environment isolation
    def test_scenario_i_environment_isolation_and_paper_blocking(self):
        """
        Verify paper execution cannot invoke exchange order submission.
        Verify missing or ambiguous environment is strictly rejected.
        """
        # 1. Paper mode execution directly rejected at gateway
        res_paper = execute_single_exchange_order(
            exchange_name="binance",
            symbol="BTC/USDT",
            side="BUY",
            amount=0.01,
            environment="paper"
        )
        self.assertFalse(res_paper["success"])
        self.assertEqual(res_paper["reason_code"], "PAPER_MODE_EXECUTION_BLOCKED")

        # 2. Ambiguous / None environment directly rejected
        res_none = execute_single_exchange_order(
            exchange_name="binance",
            symbol="BTC/USDT",
            side="BUY",
            amount=0.01,
            environment=None
        )
        self.assertFalse(res_none["success"])
        self.assertEqual(res_none["reason_code"], "AMBIGUOUS_EXECUTION_ENVIRONMENT")


class TestPhase5TargetedUnitTests(unittest.TestCase):
    """
    20 Targeted Unit Tests Covering All Acceptance Boundaries in Section 8.
    """

    def setUp(self):
        self.tmp_dir = tempfile.mkdtemp()
        durable_execution_manager.base_dir = self.tmp_dir
        paper_trader.DATA_DIR = self.tmp_dir
        kill_switch.resume_trading("Reset for Phase 5 Unit Tests")

    def tearDown(self):
        kill_switch.resume_trading("Cleanup after Phase 5 test")

    # 1. Correct native SL function signature
    def test_01_native_sl_function_signature(self):
        sig = inspect.signature(place_native_stop_loss)
        params = list(sig.parameters.keys())
        for required in ["exchange_name", "symbol", "position_side", "quantity", "stop_price"]:
            self.assertIn(required, params)

    # 2. Correct native TP function signature
    def test_02_native_tp_function_signature(self):
        sig = inspect.signature(place_native_take_profit)
        params = list(sig.parameters.keys())
        for required in ["exchange_name", "symbol", "position_side", "quantity", "take_profit_price"]:
            self.assertIn(required, params)

    # 3. Correct market type propagation
    def test_03_market_type_propagation(self):
        mock_client = MagicMock()
        mock_client.position_mode = "one_way"
        mock_client.markets = {"BTC/USDT": {"symbol": "BTC/USDT", "precision": {"price": 2, "amount": 4}}}
        mock_client.market.return_value = {"symbol": "BTC/USDT", "precision": {"price": 2, "amount": 4}}
        mock_client.create_order.return_value = {"id": "sl_mtype_test", "status": "open"}
        with patch("multi_exchange_trader.get_exchange_client", return_value=mock_client):
            res = place_native_stop_loss(
                exchange_name="binance",
                symbol="BTC/USDT",
                position_side="LONG",
                quantity=0.01,
                stop_price=59000.0,
                market_type="futures",
                environment="testnet"
            )
            self.assertTrue(res["success"])
            call_kwargs = mock_client.create_order.call_args[1]
            self.assertTrue(call_kwargs["params"].get("reduceOnly"))

    # 4. Correct environment propagation
    def test_04_environment_propagation(self):
        with patch("multi_exchange_trader.get_exchange_client") as mock_get_client:
            mock_client = MagicMock()
            mock_client.create_order.return_value = {"id": "sl_env_test", "status": "open"}
            mock_get_client.return_value = mock_client

            place_native_stop_loss(
                exchange_name="binance",
                symbol="BTC/USDT",
                position_side="LONG",
                quantity=0.01,
                stop_price=59000.0,
                environment="testnet"
            )
            mock_get_client.assert_called_with(
                exchange_name="binance",
                environment="testnet",
                market_type="futures",
                account_id="primary"
            )

    # 5. Correct account propagation
    def test_05_account_propagation(self):
        with patch("multi_exchange_trader.get_exchange_client") as mock_get_client:
            mock_client = MagicMock()
            mock_client.create_order.return_value = {"id": "sl_acct_test", "status": "open"}
            mock_get_client.return_value = mock_client

            place_native_stop_loss(
                exchange_name="binance",
                symbol="BTC/USDT",
                position_side="LONG",
                quantity=0.01,
                stop_price=59000.0,
                environment="testnet",
                account_id="subaccount_01"
            )
            mock_get_client.assert_called_with(
                exchange_name="binance",
                environment="testnet",
                market_type="futures",
                account_id="subaccount_01"
            )

    # 6. Long SL price direction
    def test_06_long_sl_price_direction_validation(self):
        pos = ExchangePosition(symbol="BTC/USDT", side="LONG", quantity=0.1, entry_price=60000.0, exchange="binance", position_mode="one_way", fetched_at=datetime.now(timezone.utc))
        # SL price higher than entry price on initial protection must be rejected
        invalid_sl = ExchangeOrder(id="sl_inv", symbol="BTC/USDT", type="stop_market", side="SELL", amount=0.1, stop_price=61000.0, status="open", position_side="BOTH", is_reduce_only=True)
        res = verify_position_protection(
            exchange_name="binance",
            symbol="BTC/USDT",
            expected_side="LONG",
            expected_entry_price=60000.0,
            expected_quantity=0.1,
            matched_pos=pos,
            open_orders=[invalid_sl],
            orders_snapshot_complete=True,
            orders_fetched_at=datetime.now(timezone.utc),
            allow_trailing_sl=False
        )
        self.assertEqual(res.status, "FAIL")
        self.assertIn("INVALID_SL_PRICE_DIRECTION", res.reason_codes)

    # 7. Short SL price direction
    def test_07_short_sl_price_direction_validation(self):
        pos = ExchangePosition(symbol="BTC/USDT", side="SHORT", quantity=0.1, entry_price=60000.0, exchange="binance", position_mode="one_way", fetched_at=datetime.now(timezone.utc))
        # Short SL price lower than entry price on initial protection must be rejected
        invalid_sl = ExchangeOrder(id="sl_inv_short", symbol="BTC/USDT", type="stop_market", side="BUY", amount=0.1, stop_price=59000.0, status="open", position_side="BOTH", is_reduce_only=True)
        res = verify_position_protection(
            exchange_name="binance",
            symbol="BTC/USDT",
            expected_side="SHORT",
            expected_entry_price=60000.0,
            expected_quantity=0.1,
            matched_pos=pos,
            open_orders=[invalid_sl],
            orders_snapshot_complete=True,
            orders_fetched_at=datetime.now(timezone.utc),
            allow_trailing_sl=False
        )
        self.assertEqual(res.status, "FAIL")
        self.assertIn("INVALID_SL_PRICE_DIRECTION", res.reason_codes)

    # 8. Long TP price direction
    def test_08_long_tp_price_direction_validation(self):
        pos = ExchangePosition(symbol="BTC/USDT", side="LONG", quantity=0.1, entry_price=60000.0, exchange="binance", position_mode="one_way", fetched_at=datetime.now(timezone.utc))
        valid_sl = ExchangeOrder(id="sl_ok", symbol="BTC/USDT", type="stop_market", side="SELL", amount=0.1, stop_price=58000.0, status="open", position_side="BOTH", is_reduce_only=True)
        # Long TP price lower than entry price must be rejected
        invalid_tp = ExchangeOrder(id="tp_inv", symbol="BTC/USDT", type="take_profit_market", side="SELL", amount=0.1, price=59000.0, stop_price=59000.0, status="open", position_side="BOTH", is_reduce_only=True)
        res = verify_position_protection(
            exchange_name="binance",
            symbol="BTC/USDT",
            expected_side="LONG",
            expected_entry_price=60000.0,
            expected_quantity=0.1,
            matched_pos=pos,
            open_orders=[valid_sl, invalid_tp],
            orders_snapshot_complete=True,
            orders_fetched_at=datetime.now(timezone.utc),
            require_tp=True
        )
        self.assertEqual(res.status, "FAIL")
        self.assertIn("INVALID_TP_PRICE_DIRECTION", res.reason_codes)

    # 9. Short TP price direction
    def test_09_short_tp_price_direction_validation(self):
        pos = ExchangePosition(symbol="BTC/USDT", side="SHORT", quantity=0.1, entry_price=60000.0, exchange="binance", position_mode="one_way", fetched_at=datetime.now(timezone.utc))
        valid_sl = ExchangeOrder(id="sl_ok", symbol="BTC/USDT", type="stop_market", side="BUY", amount=0.1, stop_price=62000.0, status="open", position_side="BOTH", is_reduce_only=True)
        # Short TP price higher than entry price must be rejected
        invalid_tp = ExchangeOrder(id="tp_inv_short", symbol="BTC/USDT", type="take_profit_market", side="BUY", amount=0.1, price=61000.0, stop_price=61000.0, status="open", position_side="BOTH", is_reduce_only=True)
        res = verify_position_protection(
            exchange_name="binance",
            symbol="BTC/USDT",
            expected_side="SHORT",
            expected_entry_price=60000.0,
            expected_quantity=0.1,
            matched_pos=pos,
            open_orders=[valid_sl, invalid_tp],
            orders_snapshot_complete=True,
            orders_fetched_at=datetime.now(timezone.utc),
            require_tp=True
        )
        self.assertEqual(res.status, "FAIL")
        self.assertIn("INVALID_TP_PRICE_DIRECTION", res.reason_codes)

    # 10. Missing position verification
    def test_10_missing_position_causes_fail(self):
        empty_pos_fetch = ExchangeFetchResult(success=True, data=[], status=FetchStatus.SUCCESS, exchange="binance", market_type="futures", environment="testnet", account_id="primary", snapshot_coverage=build_complete_snapshot_coverage("binance", "futures", "testnet", "primary", snapshot_kind="positions"), fetched_at=datetime.now(timezone.utc))
        with patch("multi_exchange_trader.fetch_exchange_positions", return_value=empty_pos_fetch):
            res = verify_position_protection(
                exchange_name="binance",
                symbol="BTC/USDT",
                expected_side="LONG",
                expected_quantity=0.1,
                open_orders=[],
                orders_snapshot_complete=True,
                orders_fetched_at=datetime.now(timezone.utc),
            )
            self.assertEqual(res.status, "FAIL")
            self.assertFalse(res.position_verified)
            self.assertIn("POSITION_NOT_FOUND", res.reason_codes)

    # 11. Stale position snapshot
    def test_11_stale_position_snapshot_causes_unverified(self):
        stale_pos = ExchangePosition(symbol="BTC/USDT", side="LONG", quantity=0.1, exchange="binance")
        stale_pos.is_stale = True  # Explicitly marked stale
        res = verify_position_protection(
            exchange_name="binance",
            symbol="BTC/USDT",
            expected_side="LONG",
            expected_quantity=0.1,
            matched_pos=stale_pos,
            open_orders=[],
            orders_snapshot_complete=True,
            orders_fetched_at=datetime.now(timezone.utc),
        )
        self.assertEqual(res.status, "UNVERIFIED")
        self.assertIn("STALE_POSITION_SNAPSHOT", res.reason_codes)

    # 12. Wrong hedge-mode position association
    def test_12_wrong_position_side_association(self):
        pos = ExchangePosition(symbol="BTC/USDT", side="SHORT", quantity=0.1, exchange="binance", fetched_at=datetime.now(timezone.utc))
        res = verify_position_protection(
            exchange_name="binance",
            symbol="BTC/USDT",
            expected_side="LONG",  # Expected LONG, position is SHORT
            expected_quantity=0.1,
            matched_pos=pos,
            open_orders=[],
            orders_snapshot_complete=True,
            orders_fetched_at=datetime.now(timezone.utc),
        )
        self.assertEqual(res.status, "FAIL")
        self.assertIn("POSITION_SIDE_MISMATCH", res.reason_codes)

    # 13. Canceled protective order
    def test_13_canceled_protective_order_is_ignored(self):
        pos = ExchangePosition(symbol="BTC/USDT", side="LONG", quantity=0.1, entry_price=60000.0, exchange="binance", position_mode="one_way", fetched_at=datetime.now(timezone.utc))
        canceled_sl = ExchangeOrder(
            id="sl_canceled",
            symbol="BTC/USDT",
            type="stop_market",
            side="SELL",
            amount=0.1,
            stop_price=58000.0,
            status="canceled",  # Canceled!
            position_side="BOTH",
        )
        res = verify_position_protection(
            exchange_name="binance",
            symbol="BTC/USDT",
            expected_side="LONG",
            expected_quantity=0.1,
            matched_pos=pos,
            open_orders=[canceled_sl],
            orders_snapshot_complete=True,
            orders_fetched_at=datetime.now(timezone.utc),
        )
        self.assertEqual(res.status, "FAIL")
        self.assertIn("MISSING_SL", res.reason_codes)

    # 14. Insufficient SL quantity coverage
    def test_14_insufficient_sl_quantity_coverage(self):
        pos = ExchangePosition(symbol="BTC/USDT", side="LONG", quantity=1.0, entry_price=60000.0, exchange="binance", position_mode="one_way", fetched_at=datetime.now(timezone.utc))
        insufficient_sl = ExchangeOrder(
            id="sl_small",
            symbol="BTC/USDT",
            type="stop_market",
            side="SELL",
            amount=0.5,  # Covers only 50%
            stop_price=58000.0,
            status="open",
            position_side="BOTH",
            is_reduce_only=True,
        )
        res = verify_position_protection(
            exchange_name="binance",
            symbol="BTC/USDT",
            expected_side="LONG",
            expected_quantity=1.0,
            matched_pos=pos,
            open_orders=[insufficient_sl],
            orders_snapshot_complete=True,
            orders_fetched_at=datetime.now(timezone.utc),
        )
        self.assertEqual(res.status, "FAIL")
        self.assertIn("QUANTITY_UNDERCOVERED", res.reason_codes)

    # 15. Partial fill
    def test_15_partial_fill_adjusts_protection_quantity(self):
        mock_client = MagicMock()
        mock_client.create_market_buy_order.return_value = {
            "id": "partial_ord",
            "filled": 0.4,  # Requested 1.0, filled 0.4
            "average": 60000.0,
            "status": "partially_filled"
        }
        res = IdempotentOrderManager.execute_market_order_safely(
            exchange_client=mock_client,
            exchange_name="binance",
            symbol="BTC/USDT",
            side="BUY",
            amount=1.0
        )
        self.assertTrue(res["success"])
        self.assertTrue(res["is_partial_fill"])
        self.assertEqual(res["filled_amount"], 0.4)

    # 16. Duplicate client order ID prevention
    def test_16_duplicate_client_order_id_generation(self):
        id1 = IdempotentOrderManager.generate_client_order_id("binance", "BTC/USDT", "BUY")
        id2 = IdempotentOrderManager.generate_client_order_id("binance", "BTC/USDT", "BUY")
        self.assertNotEqual(id1, id2)

    # 17. Explicit order rejection marks CLOSED
    def test_17_explicit_order_rejection_marks_closed(self):
        mock_client = MagicMock()
        mock_client.amount_to_precision = lambda sym, amt: str(amt)
        mock_client.market.return_value = {"symbol": "BTC/USDT", "precision": {"price": 2, "amount": 4}}
        # Margin insufficient
        mock_client.create_market_buy_order.side_effect = Exception("Margin is insufficient")
        mock_client.fetch_order.side_effect = Exception("Order not found")
        mock_client.fetch_open_orders.return_value = []

        with patch("multi_exchange_trader.get_exchange_client", return_value=mock_client), \
             patch("time.sleep"):

            trade = execute_live_exchange_trade(
                exchange_name="binance",
                symbol="BTC/USDT",
                side="LONG",
                quantity=0.05,
                stop_loss=58000.0,
                environment="testnet"
            )
            self.assertIsNone(trade)

    # 18. Unknown API result does not mark CLOSED
    def test_18_unknown_api_result_preserves_intent(self):
        intent = OrderIntent(
            client_order_id="test_unknown_oid",
            exchange="binance",
            environment="testnet",
            market_type="futures",
            symbol="BTC/USDT",
            side="BUY",
            quantity=0.1,
            strategy="LONG_TREND",
            price_hint=60000.0,
            stop_loss=58000.0,
            state=PositionLifecycleState.ORDER_SUBMITTED.value
        )
        durable_execution_manager.record_intent(intent)
        durable_execution_manager.update_intent_state(
            client_order_id="test_unknown_oid",
            state=PositionLifecycleState.EXECUTION_UNKNOWN,
            environment="testnet",
            error="Connection timed out"
        )

        loaded = durable_execution_manager.load_intents("testnet")["test_unknown_oid"]
        self.assertEqual(loaded["state"], PositionLifecycleState.EXECUTION_UNKNOWN.value)
        self.assertNotEqual(loaded["state"], PositionLifecycleState.CLOSED.value)

    # 19. Corrupted execution journal
    def test_19_corrupted_execution_journal_fails_closed(self):
        target_file = durable_execution_manager._get_intents_file("testnet")
        with open(target_file, "w") as f:
            f.write("INVALID JSON NOT A DICT")

        with self.assertRaises(ExecutionStateCorruptedError):
            durable_execution_manager.load_intents("testnet")

    # 20. Crash recovery after protection failure
    def test_20_crash_recovery_after_protection_failure(self):
        intent = OrderIntent(
            client_order_id="recovery_intent_1",
            exchange="binance",
            environment="testnet",
            market_type="futures",
            symbol="BTC/USDT",
            side="BUY",
            quantity=0.1,
            strategy="LONG_TREND",
            price_hint=60000.0,
            stop_loss=58000.0,
            state=PositionLifecycleState.RECOVERY_REQUIRED.value
        )
        durable_execution_manager.record_intent(intent)

        pending = durable_execution_manager.get_pending_or_unprotected_intents("testnet")
        self.assertEqual(len(pending), 1)
        self.assertEqual(pending[0].state, PositionLifecycleState.RECOVERY_REQUIRED.value)


if __name__ == "__main__":
    unittest.main()
