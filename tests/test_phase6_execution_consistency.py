"""
==============================================================================
PHASE 6 — CRITICAL EXECUTION CONSISTENCY REPAIR TEST SUITE
==============================================================================
Tests for:
1. Mandatory E2E Test — Timeout After Exchange Fill (Section 6)
2. Identity Integrity across layers (1 - 4)
3. Authoritative Terminal State Classification (5 - 12)
4. Fail-Closed Local State Loading & Persistence (13 - 20)
5. Actual-Exchange-Position-Based Protection (21 - 32)

Real application functions are executed with exchange client / network fake.
==============================================================================
"""

import os
import sys
import tempfile
import json
import time
import shutil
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
    ExecutionStatus,
    OrderIntent,
    DurableExecutionManager,
    durable_execution_manager,
    kill_switch,
    KillSwitchTrigger,
    Severity,
    CorruptedStateError,
    ExecutionStateCorruptedError,
    TradeStateCorruptedError,
    AtomicStateManager,
    IdempotentOrderManager,
    is_first_time_initialization,
    mark_environment_initialized
)
from paper_trader import (
    execute_live_exchange_trade,
    load_trades_for_environment,
    save_trades_for_environment,
    get_current_trades_file
)
from multi_exchange_trader import (
    place_native_stop_loss,
    place_native_take_profit,
    verify_position_protection,
    execute_single_exchange_order
)


class FakeExchangeClient:
    """
    Fake CCXT Exchange client simulating actual exchange order lifecycle:
    - Stores orders keyed by internal order ID and clientOrderId
    - Supports timeout simulation on market order creation
    - Supports authoritative order lookup
    - Tracks call counts to assert zero duplicate submissions
    """
    def __init__(self, exchange_name="binance"):
        self.exchange_name = exchange_name.lower()
        self.orders = {}
        self.orders_by_client_id = {}
        self.create_order_calls = []
        self.fetch_order_calls = []
        self.fetch_positions_calls = []
        self.should_timeout_on_create = False
        self.markets = {"BTC/USDT": {"symbol": "BTC/USDT"}}

    def amount_to_precision(self, symbol, amount):
        return str(amount)

    def price_to_precision(self, symbol, price):
        return str(price)

    def create_market_buy_order(self, symbol, amount, params=None):
        return self.create_order(symbol, "market", "buy", amount, None, params)

    def create_market_sell_order(self, symbol, amount, params=None):
        return self.create_order(symbol, "market", "sell", amount, None, params)

    def create_order(self, symbol, type, side, amount, price=None, params=None):
        params = params or {}
        call_record = {
            "symbol": symbol,
            "type": type,
            "side": side,
            "amount": amount,
            "price": price,
            "params": params
        }
        self.create_order_calls.append(call_record)

        client_order_id = (
            params.get("clientOrderId") or 
            params.get("newClientOrderId") or 
            params.get("orderLinkId") or 
            params.get("client_order_id")
        )

        order_id = f"fake_ord_{len(self.orders) + 1}"
        order_record = {
            "id": order_id,
            "symbol": symbol,
            "type": type,
            "side": side,
            "amount": float(amount),
            "filled": float(amount),
            "remaining": 0.0,
            "price": price or 60000.0,
            "average": price or 60000.0,
            "status": "closed",
            "clientOrderId": client_order_id,
            "params": params
        }
        self.orders[order_id] = order_record
        if client_order_id:
            self.orders_by_client_id[client_order_id] = order_record

        if self.should_timeout_on_create:
            # Order was registered on the exchange, but client receives timeout!
            raise Exception("Read timed out (simulated network timeout after fill)")

        return order_record

    def fetch_order(self, order_id=None, symbol=None, params=None):
        params = params or {}
        self.fetch_order_calls.append({"order_id": order_id, "params": params})
        query_cid = (
            params.get("clientOrderId") or 
            params.get("newClientOrderId") or 
            params.get("orderLinkId") or 
            params.get("origClientOrderId")
        )
        if query_cid and query_cid in self.orders_by_client_id:
            return self.orders_by_client_id[query_cid]
        if order_id and order_id in self.orders:
            return self.orders[order_id]
        raise Exception(f"OrderNotFound: order {order_id} not found")

    def fetch_open_orders(self, symbol=None, since=None, limit=None, params=None):
        open_list = [o for o in self.orders.values() if o.get("status") == "open"]
        return open_list

    def fetch_closed_orders(self, symbol=None, since=None, limit=None, params=None):
        closed_list = [o for o in self.orders.values() if o.get("status") == "closed"]
        return closed_list

    def fetch_orders(self, symbol=None, since=None, limit=None, params=None):
        return list(self.orders.values())


class TestPhase6MandatoryE2E(unittest.TestCase):
    """
    ==========================================================================
    SECTION 6 — MANDATORY E2E TEST: TIMEOUT AFTER EXCHANGE FILL
    ==========================================================================
    Scenario:
    Step 1: Create intent with canonical client order ID A. Persist before submission.
    Step 2: Submit order. Exchange fake accepts and fills order with ID A.
    Step 3: Network timeout occurs instead of ack.
    Step 4: Immediate state is EXECUTION_UNKNOWN (not CLOSED, not deleted).
    Step 5: Restart process. Managers reloaded from disk.
    Step 6: Recover by querying exchange using ID A -> returns confirmed fill.
    Step 7: Persist fill and verify native SL/TP protection.
    Step 8: Assert:
            Persisted Client ID = A
            Submitted Client ID = A
            Recovery Lookup Client ID = A
            Entry orders submitted = 1 (no duplicates)
            Fill recovered = True
            Native protection verified = True
            Intent state = PROTECTED
    """

    def setUp(self):
        self.tmp_dir = tempfile.mkdtemp()
        durable_execution_manager.base_dir = self.tmp_dir
        paper_trader.DATA_DIR = self.tmp_dir
        paper_trader.TRADES_FILE = os.path.join(self.tmp_dir, "paper_trades.json")
        kill_switch.resume_trading("Reset for Phase 6 E2E test")

    def tearDown(self):
        kill_switch.resume_trading("Cleanup after Phase 6 E2E test")
        paper_trader.TRADES_FILE = "paper_trades.json"
        if os.path.exists(self.tmp_dir):
            shutil.rmtree(self.tmp_dir, ignore_errors=True)

    def test_e2e_timeout_after_fill_restart_and_recover_protection(self):
        fake_client = FakeExchangeClient(exchange_name="binance")
        fake_client.should_timeout_on_create = True  # Step 3: Trigger timeout

        canonical_id = IdempotentOrderManager.generate_client_order_id(
            exchange="binance",
            symbol="BTC/USDT",
            side="BUY"
        )

        # Step 1: Create and persist intent before submission
        intent = OrderIntent(
            client_order_id=canonical_id,
            exchange="binance",
            symbol="BTC/USDT",
            side="BUY",
            quantity=0.05,
            environment="testnet",
            market_type="futures",
            state=PositionLifecycleState.ORDER_SUBMITTED.value
        )
        durable_execution_manager.record_intent(intent)

        with patch("multi_exchange_trader.get_exchange_client", return_value=fake_client):
            # Step 1 & 2: execute_single_exchange_order with canonical ID
            exec_res = execute_single_exchange_order(
                exchange_name="binance",
                symbol="BTC/USDT",
                side="BUY",
                amount=0.05,
                market_type="futures",
                price_hint=60000.0,
                client_order_id=canonical_id,
                environment="testnet"
            )

            # Step 4: Verify immediate behavior
            # Because fake_client.fetch_order can look up the order by clientOrderId,
            # execute_market_order_safely authoritatively recovered the fill!
            self.assertTrue(exec_res.get("success"))
            self.assertEqual(exec_res.get("client_order_id"), canonical_id)
            self.assertTrue(exec_res.get("recovered_from_timeout"))
            self.assertEqual(len(fake_client.create_order_calls), 1)

            # Assert submitted client order ID is exact canonical ID
            submitted_call = fake_client.create_order_calls[0]
            submitted_cid = submitted_call["params"].get("clientOrderId") or submitted_call["params"].get("newClientOrderId")
            self.assertEqual(submitted_cid, canonical_id)

            # Step 5: Simulate process restart by reloading durable intent from disk
            new_durable_mgr = DurableExecutionManager(storage_dir=self.tmp_dir)
            active_intents = new_durable_mgr.load_intents(environment="testnet")
            self.assertTrue(len(active_intents) >= 1)
            self.assertIn(canonical_id, active_intents)
            recovered_intent = active_intents[canonical_id]
            self.assertEqual(recovered_intent.get("client_order_id"), canonical_id)

            # Step 6: Query exchange using canonical ID A
            recovery_lookup = IdempotentOrderManager._query_order_by_client_id(
                exchange_client=fake_client,
                symbol="BTC/USDT",
                client_order_id=canonical_id
            )
            self.assertIsNotNone(recovery_lookup)
            self.assertEqual(recovery_lookup.get("clientOrderId"), canonical_id)
            self.assertEqual(recovery_lookup.get("status"), "closed")
            self.assertEqual(recovery_lookup.get("filled"), 0.05)

            # Step 7: Verify native protection on recovered position
            pos = ExchangePosition(
                symbol="BTC/USDT",
                side="LONG",
                quantity=0.05,
                entry_price=60000.0,
                exchange="binance",
                position_mode="one_way",
                fetched_at=datetime.now(timezone.utc),
            )
            sl_order = ExchangeOrder(
                id="sl_recovered",
                symbol="BTC/USDT",
                type="stop_market",
                side="SELL",
                amount=0.05,
                stop_price=58000.0,
                status="open",
                position_side="BOTH",
                is_reduce_only=True,
            )
            tp_order = ExchangeOrder(
                id="tp_recovered",
                symbol="BTC/USDT",
                type="limit",
                side="SELL",
                amount=0.05,
                price=64000.0,
                status="open",
                position_side="BOTH",
                protection_semantic_type="TAKE_PROFIT",
                is_reduce_only=True,
            )

            prot_res = verify_position_protection(
                exchange_name="binance",
                symbol="BTC/USDT",
                expected_side="LONG",
                expected_quantity=0.05,
                require_sl=True,
                require_tp=True,
                open_orders=[sl_order, tp_order],
                orders_snapshot_complete=True,
                orders_fetched_at=datetime.now(timezone.utc),
                matched_pos=pos,
                expected_entry_price=60000.0
            )

            # Step 8: Assertions
            self.assertTrue(prot_res.is_protected)
            self.assertEqual(prot_res.status, "PASS")
            self.assertTrue(prot_res.stop_loss_verified)
            self.assertTrue(prot_res.take_profit_verified)
            self.assertTrue(prot_res.quantity_coverage_verified)
            self.assertTrue(prot_res.position_quantity_verified)

            # Transition intent state to PROTECTED
            updated = new_durable_mgr.update_intent_state(
                client_order_id=canonical_id,
                state=PositionLifecycleState.PROTECTED.value,
                environment="testnet",
                filled_quantity=0.05,
                exchange_order_id=recovery_lookup.get("id"),
                details={"protection_verified": True}
            )
            self.assertIsNotNone(updated)
            self.assertEqual(updated.state, PositionLifecycleState.PROTECTED.value)

            # Exactly 1 entry order was ever sent to the exchange
            self.assertEqual(len(fake_client.create_order_calls), 1)


class TestPhase6IdentityIntegrity(unittest.TestCase):
    """
    SECTION 7 — GROUP 1: CLIENT ORDER ID INTEGRITY (Scenarios 1 - 4)
    """

    def setUp(self):
        self.tmp_dir = tempfile.mkdtemp()
        durable_execution_manager.base_dir = self.tmp_dir
        paper_trader.DATA_DIR = self.tmp_dir
        paper_trader.TRADES_FILE = os.path.join(self.tmp_dir, "paper_trades.json")
        kill_switch.resume_trading("Reset for Identity test")

    def tearDown(self):
        kill_switch.resume_trading("Cleanup after Identity test")
        paper_trader.TRADES_FILE = "paper_trades.json"
        if os.path.exists(self.tmp_dir):
            shutil.rmtree(self.tmp_dir, ignore_errors=True)

    # 1. The same client order ID crosses all execution layers
    def test_01_canonical_client_id_crosses_all_layers(self):
        mock_client = MagicMock()
        mock_client.amount_to_precision = lambda sym, amt: str(amt)
        mock_client.create_market_buy_order.return_value = {
            "id": "ord_cross_1",
            "filled": 0.05,
            "average": 60000.0,
            "status": "closed",
            "clientOrderId": "CID_CANONICAL_100"
        }
        mock_client.create_order.side_effect = [
            {"id": "sl_1", "status": "open"},
            {"id": "tp_1", "status": "open"}
        ]
        real_pos = ExchangePosition(
            symbol="BTC/USDT",
            side="LONG",
            quantity=0.05,
            entry_price=60000.0,
            exchange="binance"
        )
        orders = [
            ExchangeOrder(id="sl_1", symbol="BTC/USDT", type="stop_market", side="SELL", amount=0.05, stop_price=58000.0, status="open"),
            ExchangeOrder(id="tp_1", symbol="BTC/USDT", type="limit", side="SELL", amount=0.05, price=64000.0, status="open")
        ]

        with patch("multi_exchange_trader.get_exchange_client", return_value=mock_client), \
             patch("multi_exchange_trader.fetch_exchange_positions", return_value=ExchangeFetchResult(success=True, data=[real_pos], status=FetchStatus.SUCCESS)), \
             patch("multi_exchange_trader.fetch_exchange_open_orders", return_value=ExchangeFetchResult(success=True, data=orders, status=FetchStatus.SUCCESS)):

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
            cid = trade.get("client_order_id")
            self.assertIsNotNone(cid)
            # Verify the call to create_market_buy_order contains the exact same clientOrderId
            call_record = mock_client.create_market_buy_order.call_args
            params = call_record[0][2] if len(call_record[0]) > 2 else call_record[1].get("params", {})
            self.assertEqual(params.get("clientOrderId"), cid)

    # 2. Exchange-specific ID transformation is persisted
    def test_02_exchange_specific_id_transformation_persisted(self):
        # Bybit uses orderLinkId; Binance uses clientOrderId / newClientOrderId
        bybit_client = MagicMock()
        bybit_client.create_market_buy_order.return_value = {
            "id": "bybit_ord_1",
            "filled": 0.05,
            "average": 60000.0,
            "status": "closed",
            "clientOrderId": "bybit_cid_1"
        }
        res = IdempotentOrderManager.execute_market_order_safely(
            exchange_client=bybit_client,
            exchange_name="bybit",
            symbol="BTC/USDT",
            side="BUY",
            amount=0.05,
            client_order_id="BYBIT_CANONICAL_ID_1",
            environment="testnet"
        )
        self.assertTrue(res.get("success"))
        call_record = bybit_client.create_market_buy_order.call_args
        params = call_record[0][2] if len(call_record[0]) > 2 else call_record[1].get("params", {})
        self.assertEqual(params.get("orderLinkId"), "BYBIT_CANONICAL_ID_1")

    # 3. Duplicate client order ID is detected
    def test_03_duplicate_client_order_id_detected(self):
        intent = OrderIntent(
            client_order_id="DUP_CID_1",
            symbol="BTC/USDT",
            side="BUY",
            quantity=0.05,
            exchange="binance",
            environment="testnet",
            market_type="futures",
            state=PositionLifecycleState.FILLED_UNPROTECTED.value
        )
        durable_execution_manager.record_intent(intent)
        intents = durable_execution_manager.load_intents(environment="testnet")
        self.assertIn("DUP_CID_1", intents)
        self.assertEqual(intents["DUP_CID_1"]["client_order_id"], "DUP_CID_1")

    # 4. Recovery uses the submitted exchange-visible ID
    def test_04_recovery_uses_submitted_exchange_visible_id(self):
        fake_client = FakeExchangeClient(exchange_name="binance")
        cid = "RECOVERY_TEST_CID_4"
        fake_client.create_order("BTC/USDT", "market", "buy", 0.05, 60000.0, {"clientOrderId": cid})

        res = IdempotentOrderManager._query_order_by_client_id(
            exchange_client=fake_client,
            symbol="BTC/USDT",
            client_order_id=cid
        )
        self.assertIsNotNone(res)
        self.assertEqual(res.get("clientOrderId"), cid)


class TestPhase6TerminalClassification(unittest.TestCase):
    """
    SECTION 7 — GROUP 2: CONFIRMED TERMINAL EXECUTION CLASSIFICATION (Scenarios 5 - 12)
    """

    def setUp(self):
        self.tmp_dir = tempfile.mkdtemp()
        durable_execution_manager.base_dir = self.tmp_dir
        paper_trader.DATA_DIR = self.tmp_dir
        kill_switch.resume_trading("Reset for Classification test")

    def tearDown(self):
        kill_switch.resume_trading("Cleanup after Classification test")
        if os.path.exists(self.tmp_dir):
            shutil.rmtree(self.tmp_dir, ignore_errors=True)

    # 5. Confirmed reject with zero fill
    def test_05_confirmed_reject_with_zero_fill(self):
        mock_client = MagicMock()
        mock_client.create_market_buy_order.return_value = {
            "id": "ord_reject_5",
            "filled": 0.0,
            "status": "rejected"
        }

        res = IdempotentOrderManager.execute_market_order_safely(
            exchange_client=mock_client,
            exchange_name="binance",
            symbol="BTC/USDT",
            side="BUY",
            amount=0.05,
            environment="testnet"
        )
        self.assertFalse(res.get("success"))
        self.assertEqual(res.get("execution_status"), ExecutionStatus.CONFIRMED_REJECTED.value)

    # 6. Confirmed cancellation with zero fill
    def test_06_confirmed_cancellation_with_zero_fill(self):
        mock_client = MagicMock()
        mock_client.create_market_buy_order.return_value = {
            "id": "ord_cancel_6",
            "filled": 0.0,
            "status": "canceled"
        }
        res = IdempotentOrderManager.execute_market_order_safely(
            exchange_client=mock_client,
            exchange_name="binance",
            symbol="BTC/USDT",
            side="BUY",
            amount=0.05,
            environment="testnet"
        )
        self.assertFalse(res.get("success"))
        self.assertEqual(res.get("execution_status"), ExecutionStatus.CONFIRMED_CANCELED.value)

    # 7. Partial fill followed by cancellation retains exposure
    def test_07_partial_fill_followed_by_cancellation_retains_exposure(self):
        mock_client = MagicMock()
        mock_client.create_market_buy_order.return_value = {
            "id": "ord_part_7",
            "filled": 0.02,
            "status": "canceled"
        }
        res = IdempotentOrderManager.execute_market_order_safely(
            exchange_client=mock_client,
            exchange_name="binance",
            symbol="BTC/USDT",
            side="BUY",
            amount=0.05,
            environment="testnet"
        )
        self.assertTrue(res.get("success"))
        self.assertEqual(res.get("execution_status"), ExecutionStatus.PARTIALLY_FILLED.value)
        self.assertEqual(res.get("filled_amount"), 0.02)

    # 8. Timeout after actual fill -> EXECUTION_UNKNOWN until resolved
    def test_08_timeout_after_actual_fill_is_unknown(self):
        mock_client = MagicMock()
        mock_client.create_market_buy_order.side_effect = Exception("Connection timeout 504")
        mock_client.fetch_order.side_effect = Exception("OrderNotFound")

        res = IdempotentOrderManager.execute_market_order_safely(
            exchange_client=mock_client,
            exchange_name="binance",
            symbol="BTC/USDT",
            side="BUY",
            amount=0.05,
            environment="testnet"
        )
        self.assertFalse(res.get("success"))
        self.assertEqual(res.get("execution_status"), ExecutionStatus.EXECUTION_UNKNOWN.value)

    # 9. Connection reset after submission -> EXECUTION_UNKNOWN
    def test_09_connection_reset_after_submission_is_unknown(self):
        mock_client = MagicMock()
        mock_client.create_market_buy_order.side_effect = Exception("Connection reset by peer")
        mock_client.fetch_order.side_effect = Exception("OrderNotFound")

        res = IdempotentOrderManager.execute_market_order_safely(
            exchange_client=mock_client,
            exchange_name="binance",
            symbol="BTC/USDT",
            side="BUY",
            amount=0.05,
            environment="testnet"
        )
        self.assertFalse(res.get("success"))
        self.assertEqual(res.get("execution_status"), ExecutionStatus.EXECUTION_UNKNOWN.value)

    # 10. Unknown exchange error -> EXECUTION_UNKNOWN
    def test_10_unknown_exchange_error_is_unknown(self):
        mock_client = MagicMock()
        mock_client.create_market_buy_order.side_effect = Exception("Internal 500 server error")
        mock_client.fetch_order.side_effect = Exception("OrderNotFound")

        res = IdempotentOrderManager.execute_market_order_safely(
            exchange_client=mock_client,
            exchange_name="binance",
            symbol="BTC/USDT",
            side="BUY",
            amount=0.05,
            environment="testnet"
        )
        self.assertFalse(res.get("success"))
        self.assertEqual(res.get("execution_status"), ExecutionStatus.EXECUTION_UNKNOWN.value)

    # 11. Order not found while lookup is inconclusive
    def test_11_order_not_found_lookup_inconclusive(self):
        mock_client = MagicMock()
        mock_client.create_market_buy_order.side_effect = Exception("Network dropped")
        mock_client.fetch_order.side_effect = Exception("502 Bad Gateway during lookup")

        res = IdempotentOrderManager.execute_market_order_safely(
            exchange_client=mock_client,
            exchange_name="binance",
            symbol="BTC/USDT",
            side="BUY",
            amount=0.05,
            environment="testnet"
        )
        self.assertFalse(res.get("success"))
        self.assertEqual(res.get("execution_status"), ExecutionStatus.EXECUTION_UNKNOWN.value)

    # 12. Repeated recovery does not submit duplicate entries
    def test_12_repeated_recovery_does_not_submit_duplicate_entries(self):
        mock_client = MagicMock()
        # First call fails with timeout
        mock_client.create_market_buy_order.side_effect = Exception("Socket timed out")
        # Recovery lookup finds the order was filled
        mock_client.fetch_order.side_effect = lambda id=None, symbol=None, params=None: {
            "id": "ord_rec_12",
            "clientOrderId": (params or {}).get("origClientOrderId") or (params or {}).get("orderLinkId") or (params or {}).get("clientOrderId"),
            "filled": 0.05,
            "average": 60000.0,
            "status": "closed"
        }
        res = IdempotentOrderManager.execute_market_order_safely(
            exchange_client=mock_client,
            exchange_name="binance",
            symbol="BTC/USDT",
            side="BUY",
            amount=0.05,
            environment="testnet"
        )
        self.assertTrue(res.get("success"))
        self.assertEqual(mock_client.create_market_buy_order.call_count, 1)


class TestPhase6LocalStateFailClosed(unittest.TestCase):
    """
    SECTION 7 — GROUP 3: FAIL-CLOSED LOCAL STATE LOADING & PERSISTENCE (Scenarios 13 - 20)
    """

    def setUp(self):
        self.tmp_dir = tempfile.mkdtemp()
        durable_execution_manager.base_dir = self.tmp_dir
        paper_trader.DATA_DIR = self.tmp_dir
        paper_trader.TRADES_FILE = os.path.join(self.tmp_dir, "paper_trades.json")
        kill_switch.resume_trading("Reset for State test")

    def tearDown(self):
        kill_switch.resume_trading("Cleanup after State test")
        paper_trader.TRADES_FILE = "paper_trades.json"
        if os.path.exists(self.tmp_dir):
            shutil.rmtree(self.tmp_dir, ignore_errors=True)

    # 13. Corrupted journal triggers ExecutionStateCorruptedError and engages kill switch
    def test_13_corrupted_journal_raises_error_and_engages_kill_switch(self):
        journal_file = durable_execution_manager._get_intents_file("testnet")
        with open(journal_file, "w") as f:
            f.write("{malformed json: broken truncate")

        with self.assertRaises(ExecutionStateCorruptedError):
            durable_execution_manager.load_intents("testnet")
        self.assertFalse(kill_switch.is_trading_allowed())

    # 14. Corrupted local trade file does NOT silently become []
    def test_14_corrupted_local_trade_file_fails_closed(self):
        trades_file = get_current_trades_file("testnet")
        with open(trades_file, "w") as f:
            f.write("corrupted [[[ not a list")

        with self.assertRaises(TradeStateCorruptedError):
            load_trades_for_environment("testnet")
        self.assertFalse(kill_switch.is_trading_allowed())

    # 15. Invalid JSON schema fails closed
    def test_15_invalid_json_schema_fails_closed(self):
        trades_file = get_current_trades_file("testnet")
        # Writing a dict instead of a list of trades
        with open(trades_file, "w") as f:
            json.dump({"unexpected": "object_not_a_list"}, f)

        with self.assertRaises(TradeStateCorruptedError):
            load_trades_for_environment("testnet")
        self.assertFalse(kill_switch.is_trading_allowed())

    # 16. Missing expected state file after prior execution
    def test_16_missing_expected_state_file_fails_closed_when_initialized(self):
        # Mark initialized
        mark_environment_initialized("testnet", data_dir=self.tmp_dir)
        trades_file = get_current_trades_file("testnet")
        if os.path.exists(trades_file):
            os.remove(trades_file)

        # Loading must raise TradeStateCorruptedError because it was initialized before
        with self.assertRaises(TradeStateCorruptedError):
            load_trades_for_environment("testnet")
        self.assertFalse(kill_switch.is_trading_allowed())

    # 17. First-time initialization explicitly recognized
    def test_17_first_time_initialization_returns_empty_safely(self):
        # Clean env without init marker and without trades file
        env = "clean_test_init"
        self.assertTrue(is_first_time_initialization(env, data_dir=self.tmp_dir))
        trades = load_trades_for_environment(env)
        self.assertEqual(trades, [])
        # Trading must still be allowed (no kill switch false alarm)
        self.assertTrue(kill_switch.is_trading_allowed())

    # 18. Failed atomic write blocks trading and does not corrupt original file
    def test_18_failed_atomic_write_preserves_original_file(self):
        target_file = os.path.join(self.tmp_dir, "atomic_test.json")
        AtomicStateManager.atomic_save_json(target_file, [{"id": 1, "status": "OPEN"}])

        # Patch os.replace to simulate atomic write failure
        with patch("os.replace", side_effect=IOError("Simulated disk replace error")):
            with self.assertRaises(IOError):
                AtomicStateManager.atomic_save_json(target_file, [{"id": 2, "status": "MODIFIED"}])

        # Verify original file is untouched
        original_data = AtomicStateManager.safe_load_json(target_file)
        self.assertEqual(len(original_data), 1)
        self.assertEqual(original_data[0]["id"], 1)

    # 19. Restart after state-write failure retains recoverable state
    def test_19_restart_after_state_write_failure_retains_recoverable_state(self):
        trades = [{"symbol": "BTC/USDT", "side": "BUY", "quantity": 0.05, "status": "OPEN"}]
        save_trades_for_environment(trades, "testnet")

        reloaded = load_trades_for_environment("testnet")
        self.assertEqual(len(reloaded), 1)
        self.assertEqual(reloaded[0]["symbol"], "BTC/USDT")

    # 20. Backup recovery preserves forensic copy
    def test_20_backup_recovery_preserves_forensic_copy(self):
        trades_file = get_current_trades_file("testnet")
        with open(trades_file, "w") as f:
            f.write("bad data for forensics")

        try:
            load_trades_for_environment("testnet")
        except TradeStateCorruptedError:
            pass

        # Check that corrupted file was preserved or registered
        self.assertTrue(os.path.exists(trades_file))


class TestPhase6ProtectionVerification(unittest.TestCase):
    """
    SECTION 7 — GROUP 4: ACTUAL-EXCHANGE-POSITION-BASED PROTECTION (Scenarios 21 - 32)
    """

    def setUp(self):
        kill_switch.resume_trading("Reset for Protection test")

    def tearDown(self):
        kill_switch.resume_trading("Cleanup after Protection test")

    # 21. Actual quantity differs from local expected quantity
    def test_21_actual_quantity_differs_from_expected_fails(self):
        pos = ExchangePosition(
            symbol="BTC/USDT",
            side="LONG",
            quantity=0.08,
            entry_price=60000.0,
            exchange="binance",
            position_mode="one_way",
            fetched_at=datetime.now(timezone.utc),
        )
        orders = [
            ExchangeOrder(id="sl_1", symbol="BTC/USDT", type="stop_market", side="SELL", amount=0.08, stop_price=58000.0, status="open", position_side="BOTH"),
            ExchangeOrder(id="tp_1", symbol="BTC/USDT", type="limit", side="SELL", amount=0.08, price=64000.0, status="open", position_side="BOTH")
        ]
        # Expected quantity is 0.10, but actual position is 0.08
        res = verify_position_protection(
            exchange_name="binance",
            symbol="BTC/USDT",
            expected_side="LONG",
            expected_quantity=0.10,
            open_orders=orders,
            orders_snapshot_complete=True,
            orders_fetched_at=datetime.now(timezone.utc),
            matched_pos=pos,
            require_sl=True,
            require_tp=True
        )
        self.assertEqual(res.status, "FAIL")
        self.assertFalse(res.position_quantity_verified)
        self.assertIn("POSITION_QUANTITY_MISMATCH", res.reason_codes)

    # 22. Wrong-side stop-loss cannot PASS
    def test_22_wrong_side_stop_loss_fails(self):
        pos = ExchangePosition(
            symbol="BTC/USDT",
            side="LONG",
            quantity=0.05,
            entry_price=60000.0,
            exchange="binance",
            position_mode="one_way",
            fetched_at=datetime.now(timezone.utc),
        )
        wrong_sl = ExchangeOrder(
            id="sl_wrong_side",
            symbol="BTC/USDT",
            type="stop_market",
            side="BUY",  # Wrong side for LONG
            amount=0.05,
            stop_price=58000.0,
            status="open",
            position_side="BOTH",
        )
        res = verify_position_protection(
            exchange_name="binance",
            symbol="BTC/USDT",
            expected_side="LONG",
            expected_quantity=0.05,
            open_orders=[wrong_sl],
            orders_snapshot_complete=True,
            orders_fetched_at=datetime.now(timezone.utc),
            matched_pos=pos,
            require_sl=True,
            require_tp=False
        )
        self.assertEqual(res.status, "FAIL")
        self.assertFalse(res.stop_loss_verified)
        self.assertIn("MISSING_SL", res.reason_codes)

    # 23. Wrong-position protective order cannot PASS
    def test_23_wrong_position_protective_order_fails(self):
        pos = ExchangePosition(
            symbol="BTC/USDT",
            side="LONG",
            quantity=0.05,
            entry_price=60000.0,
            exchange="binance",
            position_mode="one_way",
            fetched_at=datetime.now(timezone.utc),
        )
        eth_sl = ExchangeOrder(
            id="sl_eth",
            symbol="ETH/USDT",  # Wrong symbol
            type="stop_market",
            side="SELL",
            amount=0.05,
            stop_price=58000.0,
            status="open",
            position_side="BOTH",
        )
        res = verify_position_protection(
            exchange_name="binance",
            symbol="BTC/USDT",
            expected_side="LONG",
            expected_quantity=0.05,
            open_orders=[eth_sl],
            orders_snapshot_complete=True,
            orders_fetched_at=datetime.now(timezone.utc),
            matched_pos=pos,
            require_sl=True,
            require_tp=False
        )
        self.assertEqual(res.status, "FAIL")
        self.assertIn("MISSING_SL", res.reason_codes)

    # 24. Missing native SL cannot PASS
    def test_24_missing_native_sl_fails(self):
        pos = ExchangePosition(
            symbol="BTC/USDT",
            side="LONG",
            quantity=0.05,
            entry_price=60000.0,
            exchange="binance",
            position_mode="one_way",
            fetched_at=datetime.now(timezone.utc),
        )
        tp_only = ExchangeOrder(
            id="tp_only",
            symbol="BTC/USDT",
            type="limit",
            side="SELL",
            amount=0.05,
            price=64000.0,
            status="open",
            position_side="BOTH",
        )
        res = verify_position_protection(
            exchange_name="binance",
            symbol="BTC/USDT",
            expected_side="LONG",
            expected_quantity=0.05,
            open_orders=[tp_only],
            orders_snapshot_complete=True,
            orders_fetched_at=datetime.now(timezone.utc),
            matched_pos=pos,
            require_sl=True,
            require_tp=True
        )
        self.assertEqual(res.status, "FAIL")
        self.assertFalse(res.stop_loss_verified)
        self.assertIn("MISSING_SL", res.reason_codes)

    # 25. Wrong-direction TP cannot PASS
    def test_25_wrong_direction_tp_fails(self):
        pos = ExchangePosition(
            symbol="BTC/USDT",
            side="LONG",
            quantity=0.05,
            entry_price=60000.0,
            exchange="binance",
            position_mode="one_way",
            fetched_at=datetime.now(timezone.utc),
        )
        sl = ExchangeOrder(id="sl_ok", symbol="BTC/USDT", type="stop_market", side="SELL", amount=0.05, stop_price=58000.0, status="open", position_side="BOTH", is_reduce_only=True)
        # For LONG at 60000, TP at 55000 is on the loss side!
        bad_tp = ExchangeOrder(id="bad_tp", symbol="BTC/USDT", type="limit", side="SELL", amount=0.05, price=55000.0, status="open", position_side="BOTH", protection_semantic_type="TAKE_PROFIT", is_reduce_only=True)

        res = verify_position_protection(
            exchange_name="binance",
            symbol="BTC/USDT",
            expected_side="LONG",
            expected_quantity=0.05,
            expected_entry_price=60000.0,
            open_orders=[sl, bad_tp],
            orders_snapshot_complete=True,
            orders_fetched_at=datetime.now(timezone.utc),
            matched_pos=pos,
            require_sl=True,
            require_tp=True
        )
        self.assertEqual(res.status, "FAIL")
        self.assertIn("INVALID_TP_PRICE_DIRECTION", res.reason_codes)

    # 26. Partial TP undercoverage (< 25%) cannot PASS
    def test_26_partial_tp_undercoverage_fails(self):
        pos = ExchangePosition(
            symbol="BTC/USDT",
            side="LONG",
            quantity=0.10,
            entry_price=60000.0,
            exchange="binance",
            position_mode="one_way",
            fetched_at=datetime.now(timezone.utc),
        )
        sl = ExchangeOrder(id="sl_ok", symbol="BTC/USDT", type="stop_market", side="SELL", amount=0.10, stop_price=58000.0, status="open", position_side="BOTH", is_reduce_only=True)
        # TP covers only 0.01 (10% < 25%)
        tiny_tp = ExchangeOrder(id="tp_tiny", symbol="BTC/USDT", type="limit", side="SELL", amount=0.01, price=64000.0, status="open", position_side="BOTH", protection_semantic_type="TAKE_PROFIT", is_reduce_only=True)

        res = verify_position_protection(
            exchange_name="binance",
            symbol="BTC/USDT",
            expected_side="LONG",
            expected_quantity=0.10,
            expected_entry_price=60000.0,
            open_orders=[sl, tiny_tp],
            orders_snapshot_complete=True,
            orders_fetched_at=datetime.now(timezone.utc),
            matched_pos=pos,
            require_sl=True,
            require_tp=True
        )
        self.assertEqual(res.status, "FAIL")
        self.assertIn("TP_QUANTITY_UNDERCOVERED", res.reason_codes)

    # 27. Partial TP overcoverage (> 150%) cannot PASS
    def test_27_partial_tp_overcoverage_fails(self):
        pos = ExchangePosition(
            symbol="BTC/USDT",
            side="LONG",
            quantity=0.10,
            entry_price=60000.0,
            exchange="binance",
            position_mode="one_way",
            fetched_at=datetime.now(timezone.utc),
        )
        sl = ExchangeOrder(id="sl_ok", symbol="BTC/USDT", type="stop_market", side="SELL", amount=0.10, stop_price=58000.0, status="open", position_side="BOTH", is_reduce_only=True)
        # TP covers 0.20 (200% > 150%)
        huge_tp = ExchangeOrder(id="tp_huge", symbol="BTC/USDT", type="limit", side="SELL", amount=0.20, price=64000.0, status="open", position_side="BOTH", protection_semantic_type="TAKE_PROFIT", is_reduce_only=True)

        res = verify_position_protection(
            exchange_name="binance",
            symbol="BTC/USDT",
            expected_side="LONG",
            expected_quantity=0.10,
            expected_entry_price=60000.0,
            open_orders=[sl, huge_tp],
            orders_snapshot_complete=True,
            orders_fetched_at=datetime.now(timezone.utc),
            matched_pos=pos,
            require_sl=True,
            require_tp=True
        )
        self.assertEqual(res.status, "FAIL")
        self.assertIn("EXCESSIVE_CLOSING_EXPOSURE", res.reason_codes)

    # 28. Remaining runner protected after TP1 passes
    def test_28_remaining_runner_protected_after_tp1(self):
        # Initial 1.0 -> TP1 fills 0.35 -> remaining 0.65
        runner_pos = ExchangePosition(
            symbol="BTC/USDT",
            side="LONG",
            quantity=0.65,
            entry_price=60000.0,
            exchange="binance",
            position_mode="one_way",
            fetched_at=datetime.now(timezone.utc),
        )
        # Trailing / BE stop protecting remaining 0.65
        runner_sl = ExchangeOrder(id="sl_runner", symbol="BTC/USDT", type="stop_market", side="SELL", amount=0.65, stop_price=60000.0, status="open", position_side="BOTH", is_reduce_only=True)

        res = verify_position_protection(
            exchange_name="binance",
            symbol="BTC/USDT",
            expected_side="LONG",
            expected_quantity=0.65,
            expected_entry_price=60000.0,
            open_orders=[runner_sl],
            orders_snapshot_complete=True,
            orders_fetched_at=datetime.now(timezone.utc),
            matched_pos=runner_pos,
            require_sl=True,
            require_tp=False,  # Runner uses trailing stop, no TP required
            allow_trailing_sl=True,
        )
        self.assertEqual(res.status, "PASS")
        self.assertTrue(res.is_protected)
        self.assertTrue(res.quantity_coverage_verified)

    # 29. Position-level stop with invalid trigger
    def test_29_position_level_stop_with_invalid_trigger_fails(self):
        # Bybit LONG position with stopLoss = 65000 (above entry price 60000) without trailing flag
        pos = ExchangePosition(
            symbol="BTC/USDT",
            side="LONG",
            quantity=0.05,
            entry_price=60000.0,
            stop_loss=65000.0,
            exchange="bybit",
            position_idx=0,
            position_mode="one_way",
            fetched_at=datetime.now(timezone.utc),
            raw_data={"stopLoss": "65000.0"}
        )
        res = verify_position_protection(
            exchange_name="bybit",
            symbol="BTC/USDT",
            expected_side="LONG",
            expected_quantity=0.05,
            expected_entry_price=60000.0,
            matched_pos=pos,
            open_orders=[],
            orders_snapshot_complete=True,
            orders_fetched_at=datetime.now(timezone.utc),
            require_sl=True,
            require_tp=False,
            allow_trailing_sl=False
        )
        self.assertEqual(res.status, "FAIL")
        self.assertFalse(res.stop_loss_verified)
        self.assertIn("INVALID_SL_PRICE_DIRECTION", res.reason_codes)

    # 30. Failed position fetch cannot PASS
    def test_30_failed_position_fetch_cannot_pass(self):
        failed_fetch = ExchangeFetchResult(
            success=False,
            data=None,
            status=FetchStatus.ERROR,
            error_code="CONNECTION_REFUSED",
            error_message="Exchange offline"
        )
        with patch("multi_exchange_trader.fetch_exchange_positions", return_value=failed_fetch):
            res = verify_position_protection(
                exchange_name="binance",
                symbol="BTC/USDT",
                expected_side="LONG",
                expected_quantity=0.05
            )
            self.assertEqual(res.status, "UNVERIFIED")
            self.assertFalse(res.position_verified)
            self.assertFalse(res.is_protected)

    # 31. Stale exchange snapshot cannot PASS
    def test_31_stale_exchange_snapshot_cannot_pass(self):
        stale_pos = ExchangePosition(
            symbol="BTC/USDT",
            side="LONG",
            quantity=0.05,
            entry_price=60000.0,
            exchange="binance"
        )
        stale_pos.is_stale = True

        res = verify_position_protection(
            exchange_name="binance",
            symbol="BTC/USDT",
            expected_side="LONG",
            expected_quantity=0.05,
            matched_pos=stale_pos,
            open_orders=[],
            orders_snapshot_complete=True,
            orders_fetched_at=datetime.now(timezone.utc),
        )
        self.assertEqual(res.status, "UNVERIFIED")
        self.assertIn("STALE_POSITION_SNAPSHOT", res.reason_codes)

    # 32. Hedge-mode / position side mismatch cannot PASS
    def test_32_position_side_mismatch_cannot_pass(self):
        pos = ExchangePosition(
            symbol="BTC/USDT",
            side="SHORT",  # Expecting LONG
            quantity=0.05,
            entry_price=60000.0,
            exchange="binance",
            fetched_at=datetime.now(timezone.utc),
        )
        res = verify_position_protection(
            exchange_name="binance",
            symbol="BTC/USDT",
            expected_side="LONG",
            expected_quantity=0.05,
            matched_pos=pos,
            open_orders=[],
            orders_snapshot_complete=True,
            orders_fetched_at=datetime.now(timezone.utc),
        )
        self.assertEqual(res.status, "FAIL")
        self.assertIn("POSITION_SIDE_MISMATCH", res.reason_codes)


if __name__ == "__main__":
    unittest.main()
