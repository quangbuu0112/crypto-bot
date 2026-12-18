"""
==============================================================================
PHASE 7 — EXECUTION SAFETY & CRASH RECOVERY COMPREHENSIVE TEST SUITE
==============================================================================
Targeted tests for:
1. Strict Execution Response Parsing (Tests 1 - 7)
2. Actual-Exchange-Position Protection Verification (Tests 8 - 17)
3. Automated Startup Recovery & E2E Lifecycle (Tests 18 - 25)
4. State Initialization & Client Order ID Identity Verification (Tests 26 - 30)

Non-negotiable safety rules:
- Never submit live orders during automated tests (ENABLE_LIVE_TRADING = False).
- Fail closed on execution uncertainty.
- Zero duplicate order submissions.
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
from decimal import Decimal
from unittest.mock import patch, MagicMock

import config
import multi_exchange_trader
import paper_trader
from exchange_reconciliation import (
    FetchStatus,
    ExchangeFetchResult,
    ExchangePosition,
    ExchangeOrder,
    ExchangeLiveState,
    ExchangeReconciliationEngine,
    ProtectionVerificationResult,
    PositionLifecycleState,
    ExecutionStatus,
    ExecutionEvidence,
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
    CrashRecoveryManager,
    StartupRecoveryManager,
    is_first_time_initialization,
    mark_environment_initialized,
    build_complete_snapshot_coverage,
)


class StateIsolatedTestCase(unittest.TestCase):
    """Base test case providing isolated temporary state directories and clean kill switch."""
    def setUp(self):
        self.temp_dir = tempfile.mkdtemp()
        self.state_dir = os.path.join(self.temp_dir, "state", "testnet")
        os.makedirs(self.state_dir, exist_ok=True)
        self.trades_file = os.path.join(self.state_dir, "paper_trades.json")
        self.intents_file = os.path.join(self.state_dir, "order_intents.json")

        # Initialize clean empty trades file
        with open(self.trades_file, "w") as f:
            json.dump([], f)

        # Reset kill switch
        kill_switch.state = "RUNNING"
        kill_switch.triggers = []

        # Instantiate isolated managers
        self.exec_mgr = DurableExecutionManager(storage_dir=os.path.join(self.temp_dir, "state"))
        self.recovery_mgr = StartupRecoveryManager(execution_manager=self.exec_mgr)

    def tearDown(self):
        shutil.rmtree(self.temp_dir, ignore_errors=True)
        kill_switch.state = "RUNNING"
        kill_switch.triggers = []


# ==============================================================================
# SECTION 1: STRICT EXECUTION RESPONSE PARSING (TESTS 1 - 7)
# ==============================================================================
class TestPhase7ExecutionParsing(StateIsolatedTestCase):
    """Verifies strict execution response parsing and authoritative classification."""

    def test_01_missing_filled_field_classified_as_unknown(self):
        """Missing 'filled' cannot default to requested quantity; classified as EXECUTION_UNKNOWN."""
        raw_order = {
            "id": "ord_missing_filled",
            "clientOrderId": "CID_01",
            "status": "closed",
            "amount": 1.0,
            # 'filled' is missing
        }
        status, evidence, details = IdempotentOrderManager.parse_execution_evidence(
            order_data=raw_order,
            requested_amount=1.0,
            client_order_id="CID_01"
        )
        self.assertEqual(status, ExecutionStatus.EXECUTION_UNKNOWN)
        self.assertIsNone(evidence.confirmed_filled_quantity)

    def test_02_missing_status_classified_as_unknown(self):
        """Missing 'status' cannot produce FILLED or CLOSED; classified as EXECUTION_UNKNOWN."""
        raw_order = {
            "id": "ord_missing_status",
            "clientOrderId": "CID_02",
            "filled": 1.0,
            "amount": 1.0,
            # 'status' is missing
        }
        status, evidence, details = IdempotentOrderManager.parse_execution_evidence(
            order_data=raw_order,
            requested_amount=1.0,
            client_order_id="CID_02"
        )
        self.assertEqual(status, ExecutionStatus.EXECUTION_UNKNOWN)
        self.assertIsNone(evidence.raw_status)

    def test_03_invalid_numerical_fields(self):
        """Invalid or non-numeric filled quantity classified as EXECUTION_UNKNOWN."""
        raw_order = {
            "id": "ord_invalid_num",
            "clientOrderId": "CID_03",
            "status": "closed",
            "amount": 1.0,
            "filled": "not_a_number"
        }
        status, evidence, details = IdempotentOrderManager.parse_execution_evidence(
            order_data=raw_order,
            requested_amount=1.0,
            client_order_id="CID_03"
        )
        self.assertEqual(status, ExecutionStatus.EXECUTION_UNKNOWN)
        self.assertIsNone(evidence.confirmed_filled_quantity)

    def test_04_conflicting_order_fill_values(self):
        """Inconsistent quantities (e.g. filled + remaining != amount) classified as unknown/reconciliation required."""
        raw_order = {
            "id": "ord_conflicting",
            "clientOrderId": "CID_04",
            "status": "closed",
            "amount": 1.0,
            "filled": 0.8,
            "remaining": 0.5  # 0.8 + 0.5 = 1.3 != 1.0
        }
        status, evidence, details = IdempotentOrderManager.parse_execution_evidence(
            order_data=raw_order,
            requested_amount=1.0,
            client_order_id="CID_04"
        )
        self.assertEqual(status, ExecutionStatus.EXECUTION_UNKNOWN)

    def test_05_partial_fill_then_cancellation_preserves_actual_exposure(self):
        """Verified cancellation after partial fill preserves confirmed filled exposure."""
        raw_order = {
            "id": "ord_partial_cancel",
            "clientOrderId": "CID_05",
            "status": "canceled",
            "amount": 1.0,
            "filled": 0.35,
            "remaining": 0.65,
            "average": 62000.0
        }
        status, evidence, details = IdempotentOrderManager.parse_execution_evidence(
            order_data=raw_order,
            requested_amount=1.0,
            client_order_id="CID_05"
        )
        self.assertEqual(status, ExecutionStatus.PARTIALLY_FILLED)
        self.assertEqual(evidence.confirmed_filled_quantity, Decimal("0.35"))
        self.assertEqual(evidence.remaining_quantity, Decimal("0.65"))

    def test_06_confirmed_zero_fill_rejection(self):
        """Verified rejection with zero fill classified as CONFIRMED_REJECTED."""
        raw_order = {
            "id": "ord_rejected",
            "clientOrderId": "CID_06",
            "status": "rejected",
            "amount": 1.0,
            "filled": 0.0,
            "remaining": 1.0
        }
        status, evidence, details = IdempotentOrderManager.parse_execution_evidence(
            order_data=raw_order,
            requested_amount=1.0,
            client_order_id="CID_06"
        )
        self.assertEqual(status, ExecutionStatus.CONFIRMED_REJECTED)
        self.assertEqual(evidence.confirmed_filled_quantity, Decimal("0.0"))

    def test_07_timeout_after_exchange_acceptance_keeps_execution_unknown(self):
        """HTTP timeout on market order + failed lookup persists EXECUTION_UNKNOWN and activates kill switch."""
        mock_client = MagicMock()
        mock_client.create_market_buy_order.side_effect = Exception("HTTP 504 Gateway Timeout")
        mock_client.fetch_order.side_effect = Exception("Connection refused on recovery lookup")
        mock_client.fetch_open_orders.return_value = []
        mock_client.fetch_closed_orders.return_value = []

        cid = "BOT_BI_BTCUSDT_B_1792000000007_test07"
        with patch("multi_exchange_trader.get_exchange_client", return_value=mock_client), \
             patch("time.sleep"):
            res = IdempotentOrderManager.execute_market_order_safely(
                mock_client,
                exchange_name="binance",
                symbol="BTC/USDT",
                side="BUY",
                amount=0.1,
                client_order_id=cid,
                environment="testnet"
            )

        self.assertFalse(res.get("success", False))
        self.assertEqual(res.get("execution_status"), ExecutionStatus.EXECUTION_UNKNOWN.value)
        self.assertFalse(kill_switch.is_trading_allowed())


# ==============================================================================
# SECTION 2: ACTUAL EXCHANGE POSITION PROTECTION VERIFICATION (TESTS 8 - 17)
# ==============================================================================
class TestPhase7ProtectionVerification(unittest.TestCase):
    """Verifies that native SL/TP checks depend exclusively on actual exchange positions."""

    def test_08_no_verified_exchange_position_returns_unverified(self):
        """Protection cannot pass when matched_pos is None."""
        ok, res = multi_exchange_trader.verify_position_protection(
            exchange_name="binance",
            symbol="BTC/USDT",
            expected_side="LONG",
            expected_quantity=0.5,
            require_sl=True,
            require_tp=True,
            matched_pos=None
        )
        self.assertFalse(ok)
        self.assertEqual(res.status, "UNVERIFIED")
        self.assertFalse(res.position_verified)

    def test_09_caller_passes_expected_quantity_without_actual_position(self):
        """Caller expected_quantity without actual position cannot mark position verified."""
        orders = [
            ExchangeOrder(id="sl_1", symbol="BTC/USDT", type="stop_market", side="SELL", amount=1.0, stop_price=59000.0)
        ]
        ok, res = multi_exchange_trader.verify_position_protection(
            exchange_name="binance",
            symbol="BTC/USDT",
            expected_side="LONG",
            expected_quantity=1.0,
            require_sl=True,
            open_orders=orders,
            matched_pos=None
        )
        self.assertFalse(ok)
        self.assertFalse(res.position_verified)
        self.assertFalse(res.quantity_verified)
        self.assertEqual(res.status, "UNVERIFIED")

    def test_10_wrong_position_side(self):
        """Mismatched position side fails protection verification."""
        pos = ExchangePosition(symbol="BTC/USDT", side="SHORT", quantity=1.0, entry_price=60000.0, fetched_at=datetime.now(timezone.utc))
        ok, res = multi_exchange_trader.verify_position_protection(
            exchange_name="binance",
            symbol="BTC/USDT",
            expected_side="LONG",
            expected_quantity=1.0,
            open_orders=[],
            orders_snapshot_complete=True,
            orders_fetched_at=datetime.now(timezone.utc),
            matched_pos=pos
        )
        self.assertFalse(ok)
        self.assertFalse(res.side_verified)
        self.assertIn("POSITION_SIDE_MISMATCH", res.reason_codes)

    def test_11_wrong_hedge_mode_index(self):
        """Position with wrong hedge mode index is rejected."""
        pos = ExchangePosition(
            symbol="BTC/USDT",
            side="LONG",
            quantity=1.0,
            entry_price=60000.0,
            exchange="bybit",
            position_idx=2  # Index 2 is SHORT in hedge mode
        )
        ok, res = multi_exchange_trader.verify_position_protection(
            exchange_name="bybit",
            symbol="BTC/USDT",
            expected_side="LONG",
            expected_quantity=1.0,
            open_orders=[],
            orders_snapshot_complete=True,
            orders_fetched_at=datetime.now(timezone.utc),
            matched_pos=pos
        )
        self.assertFalse(ok)
        self.assertIn("INVALID_POSITION_INDEX", res.reason_codes)

    def test_12_wrong_sl_trigger_direction(self):
        """Stop-loss above entry price for a standard LONG without trailing enabled is rejected."""
        pos = ExchangePosition(symbol="BTC/USDT", side="LONG", quantity=1.0, entry_price=60000.0, exchange="binance", position_mode="one_way", fetched_at=datetime.now(timezone.utc))
        orders = [
            ExchangeOrder(id="sl_bad", symbol="BTC/USDT", type="stop_market", side="SELL", amount=1.0, stop_price=65000.0, position_side="BOTH", is_reduce_only=True)
        ]
        ok, res = multi_exchange_trader.verify_position_protection(
            exchange_name="binance",
            symbol="BTC/USDT",
            expected_side="LONG",
            expected_quantity=1.0,
            expected_entry_price=60000.0,
            require_sl=True,
            require_tp=False,
            open_orders=orders,
            orders_snapshot_complete=True,
            orders_fetched_at=datetime.now(timezone.utc),
            matched_pos=pos,
            allow_trailing_sl=False
        )
        self.assertFalse(ok)
        self.assertIn("INVALID_SL_PRICE_DIRECTION", res.reason_codes)

    def test_13_tp1_undercoverage(self):
        """Take profit covering less than 25% of actual position is rejected."""
        pos = ExchangePosition(symbol="BTC/USDT", side="LONG", quantity=1.0, entry_price=60000.0, exchange="binance", position_mode="one_way", fetched_at=datetime.now(timezone.utc))
        orders = [
            ExchangeOrder(id="sl_1", symbol="BTC/USDT", type="stop_market", side="SELL", amount=1.0, stop_price=59000.0, position_side="BOTH", is_reduce_only=True),
            ExchangeOrder(id="tp_small", symbol="BTC/USDT", type="limit", side="SELL", amount=0.1, price=65000.0, position_side="BOTH", protection_semantic_type="TAKE_PROFIT", is_reduce_only=True)  # 10% < 25%
        ]
        ok, res = multi_exchange_trader.verify_position_protection(
            exchange_name="binance",
            symbol="BTC/USDT",
            expected_side="LONG",
            expected_quantity=1.0,
            expected_entry_price=60000.0,
            require_sl=True,
            require_tp=True,
            open_orders=orders,
            orders_snapshot_complete=True,
            orders_fetched_at=datetime.now(timezone.utc),
            matched_pos=pos
        )
        self.assertFalse(ok)
        self.assertIn("TP_QUANTITY_UNDERCOVERED", res.reason_codes)

    def test_14_tp1_overcoverage(self):
        """Take profit exceeding 150% of position quantity is rejected as excessive closing exposure."""
        pos = ExchangePosition(symbol="BTC/USDT", side="LONG", quantity=1.0, entry_price=60000.0, exchange="binance", position_mode="one_way", fetched_at=datetime.now(timezone.utc))
        orders = [
            ExchangeOrder(id="sl_1", symbol="BTC/USDT", type="stop_market", side="SELL", amount=1.0, stop_price=59000.0, position_side="BOTH", is_reduce_only=True),
            ExchangeOrder(id="tp_huge", symbol="BTC/USDT", type="limit", side="SELL", amount=1.8, price=65000.0, position_side="BOTH", protection_semantic_type="TAKE_PROFIT", is_reduce_only=True)
        ]
        ok, res = multi_exchange_trader.verify_position_protection(
            exchange_name="binance",
            symbol="BTC/USDT",
            expected_side="LONG",
            expected_quantity=1.0,
            expected_entry_price=60000.0,
            require_sl=True,
            require_tp=True,
            open_orders=orders,
            orders_snapshot_complete=True,
            orders_fetched_at=datetime.now(timezone.utc),
            matched_pos=pos
        )
        self.assertFalse(ok)
        self.assertIn("EXCESSIVE_CLOSING_EXPOSURE", res.reason_codes)

    def test_15_remaining_runner_after_partial_close(self):
        """Position with partial take profit executed (0.35 closed, 0.65 runner) verifies properly."""
        pos = ExchangePosition(symbol="BTC/USDT", side="LONG", quantity=0.65, entry_price=60000.0, exchange="binance", position_mode="one_way", fetched_at=datetime.now(timezone.utc))
        orders = [
            ExchangeOrder(id="sl_runner", symbol="BTC/USDT", type="stop_market", side="SELL", amount=0.65, stop_price=60000.0, position_side="BOTH", is_reduce_only=True)
        ]
        ok, res = multi_exchange_trader.verify_position_protection(
            exchange_name="binance",
            symbol="BTC/USDT",
            expected_side="LONG",
            expected_quantity=0.65,
            expected_entry_price=60000.0,
            require_sl=True,
            require_tp=False,
            open_orders=orders,
            orders_snapshot_complete=True,
            orders_fetched_at=datetime.now(timezone.utc),
            matched_pos=pos,
            allow_trailing_sl=True
        )
        self.assertTrue(ok)
        self.assertTrue(res.is_protected)
        self.assertEqual(res.target_quantity, 0.65)

    def test_16_stale_snapshot_rejected(self):
        """Position snapshot older than maximum freshness is rejected as unverified."""
        stale_time = time.time() - 300  # 5 minutes old
        pos = ExchangePosition(
            symbol="BTC/USDT",
            side="LONG",
            quantity=1.0,
            entry_price=60000.0,
            raw_data={"snapshot_timestamp": stale_time}
        )
        ok, res = multi_exchange_trader.verify_position_protection(
            exchange_name="binance",
            symbol="BTC/USDT",
            expected_side="LONG",
            expected_quantity=1.0,
            open_orders=[],
            orders_snapshot_complete=True,
            orders_fetched_at=datetime.now(timezone.utc),
            matched_pos=pos,
            max_snapshot_age_seconds=60
        )
        self.assertFalse(ok)
        self.assertEqual(res.status, "UNVERIFIED")
        self.assertIn("STALE_POSITION_SNAPSHOT", res.reason_codes)

    def test_17_exchange_position_quantity_mismatch(self):
        """Expected quantity 1.0 but exchange reports 0.8 flags POSITION_QUANTITY_MISMATCH."""
        pos = ExchangePosition(symbol="BTC/USDT", side="LONG", quantity=0.8, entry_price=60000.0, exchange="binance", position_mode="one_way", fetched_at=datetime.now(timezone.utc))
        orders = [
            ExchangeOrder(id="sl_1", symbol="BTC/USDT", type="stop_market", side="SELL", amount=0.8, stop_price=59000.0, position_side="BOTH")
        ]
        ok, res = multi_exchange_trader.verify_position_protection(
            exchange_name="binance",
            symbol="BTC/USDT",
            expected_side="LONG",
            expected_quantity=1.0,
            require_sl=True,
            open_orders=orders,
            orders_snapshot_complete=True,
            orders_fetched_at=datetime.now(timezone.utc),
            matched_pos=pos
        )
        self.assertFalse(ok)
        self.assertFalse(res.quantity_verified)
        self.assertIn("POSITION_QUANTITY_MISMATCH", res.reason_codes)


# ==============================================================================
# SECTION 3: AUTOMATED STARTUP RECOVERY (TESTS 18 - 25)
# ==============================================================================
class TestPhase7AutomatedStartupRecovery(StateIsolatedTestCase):
    """Verifies crash recovery orchestration across process lifecycles."""

    def test_18_mandatory_e2e_timeout_restart_recovery_steps_a_to_f(self):
        """
        MANDATORY E2E TEST:
        Step A: Initial execution submitted (Client Order ID = A). Exchange accepts & fills.
        Step B: Entry request times out. Order lookup also times out. Bot persists EXECUTION_UNKNOWN, kill switch active.
        Step C: Simulate process termination & restart with fresh in-memory managers pointing to state directory.
        Step D: Invoke real StartupRecoveryManager.perform_startup_recovery().
        Step E: Exchange returns previously filled order on lookup. Recovery recovers fill, places protection, verifies, persists PROTECTED.
        Step F: Assert client ID = A, entry order count = 1 (no duplicates), fill correct, SL verified, durable state PROTECTED.
        """
        cid = "BOT_BI_BTCUSDT_B_1792999999999_aaaaaa"

        # Record initial intent before submission
        self.exec_mgr.record_intent(
            client_order_id=cid,
            exchange="binance",
            symbol="BTC/USDT",
            side="BUY",
            amount=0.5,
            state=PositionLifecycleState.ORDER_SUBMITTED,
            environment="testnet"
        )

        # --- STEP A & B: Simulate Execution & Initial Timeout ---
        fake_client = MagicMock()
        # Initial submission times out
        fake_client.create_market_buy_order.side_effect = Exception("Read timed out after exchange acceptance")
        # Initial immediate lookup also times out
        fake_client.fetch_order.side_effect = Exception("Socket timeout on initial recovery lookup")
        fake_client.fetch_open_orders.side_effect = Exception("Lookup unavailable")
        fake_client.fetch_closed_orders.side_effect = Exception("Lookup unavailable")

        with patch("multi_exchange_trader.get_exchange_client", return_value=fake_client), \
             patch("time.sleep"):
            res = IdempotentOrderManager.execute_market_order_safely(
                fake_client,
                exchange_name="binance",
                symbol="BTC/USDT",
                side="BUY",
                amount=0.5,
                environment="testnet",
                client_order_id=cid
            )

        self.assertFalse(res.get("success", False))
        self.assertFalse(kill_switch.is_trading_allowed())

        # Update intent state to EXECUTION_UNKNOWN to reflect double timeout
        self.exec_mgr.update_intent_state(
            client_order_id=cid,
            state=PositionLifecycleState.EXECUTION_UNKNOWN,
            environment="testnet"
        )

        # Verify durable intent on disk
        persisted_intents = self.exec_mgr.get_unresolved_intents(environment="testnet")
        self.assertEqual(len(persisted_intents), 1)
        self.assertEqual(persisted_intents[0].client_order_id, cid)
        self.assertEqual(persisted_intents[0].state, PositionLifecycleState.EXECUTION_UNKNOWN)

        # --- STEP C: Simulate Process Termination ---
        del self.exec_mgr
        del self.recovery_mgr

        # Re-instantiate managers from the persisted state directory
        fresh_exec_mgr = DurableExecutionManager(storage_dir=os.path.join(self.temp_dir, "state"))
        fresh_recovery_mgr = StartupRecoveryManager(execution_manager=fresh_exec_mgr)

        # --- STEP D & E: Invoke Startup Recovery Orchestrator ---
        # Exchange now successfully responds with the filled order for clientOrderId = cid
        recovered_order = {
            "id": "exchange_order_999",
            "clientOrderId": cid,
            "symbol": "BTC/USDT",
            "status": "closed",
            "amount": 0.5,
            "filled": 0.5,
            "remaining": 0.0,
            "average": 61250.0,
            "price": 61250.0
        }

        # Positions endpoint confirms the 0.5 BTC position
        mock_position = ExchangePosition(
            symbol="BTC/USDT",
            side="LONG",
            quantity=0.5,
            entry_price=61250.0,
            exchange="binance",
            position_mode="one_way",
            fetched_at=datetime.now(timezone.utc),
        )

        recovery_client = MagicMock()
        recovery_client.position_mode = "one_way"
        recovery_client.markets = {"BTC/USDT": {"symbol": "BTC/USDT", "precision": {"price": 2, "amount": 4}}}
        recovery_client.fetch_order.return_value = recovered_order
        recovery_client.create_order.return_value = {
            "id": "sl_placed_by_recovery",
            "symbol": "BTC/USDT",
            "status": "open",
            "amount": 0.5,
            "type": "stop_market"
        }

        _sl_rec = ExchangeOrder(id="sl_placed_by_recovery", symbol="BTC/USDT", type="stop_market", side="SELL", amount=0.5, stop_price=59000.0, position_side="BOTH", is_reduce_only=True)
        _tp_rec = ExchangeOrder(id="tp_placed_by_recovery", symbol="BTC/USDT", type="limit", side="SELL", amount=0.5, price=65000.0, position_side="BOTH", protection_semantic_type="TAKE_PROFIT", is_reduce_only=True)
        _p_rec_res = ExchangeFetchResult(
            success=True, status=FetchStatus.SUCCESS, data=[mock_position], exchange="binance",
            market_type="futures", environment="testnet", account_id="primary",
            snapshot_coverage=build_complete_snapshot_coverage("binance", "futures", "testnet", "primary", snapshot_kind="positions"),
            fetched_at=datetime.now(timezone.utc),
        )
        _o_rec_res = ExchangeFetchResult(
            success=True, status=FetchStatus.SUCCESS, data=[_sl_rec, _tp_rec], exchange="binance",
            market_type="futures", environment="testnet", account_id="primary",
            snapshot_coverage=build_complete_snapshot_coverage("binance", "futures", "testnet", "primary", snapshot_kind="open_orders"),
            fetched_at=datetime.now(timezone.utc),
        )
        with patch("multi_exchange_trader.get_exchange_client", return_value=recovery_client), \
             patch("multi_exchange_trader.fetch_exchange_positions", return_value=_p_rec_res), \
             patch("multi_exchange_trader.fetch_exchange_open_orders", return_value=_o_rec_res), \
             patch("multi_exchange_trader.check_all_testnet_balances", return_value={"binance": {"success": True}}), \
             patch("exchange_reconciliation.fetch_live_exchange_state", return_value=ExchangeLiveState(
                 pos_map={"binance": [mock_position]},
                 ord_map={"binance": [_sl_rec, _tp_rec]},
                 fetch_results={"binance": {"positions": _p_rec_res, "orders": _o_rec_res}},
                 is_verified=True
             )), \
             patch.object(ExchangeReconciliationEngine, "reconcile_portfolio", return_value={}):

            ready, report = fresh_recovery_mgr.perform_startup_recovery(
                local_trades_file=self.trades_file,
                active_exchanges=["binance"],
                environment="testnet"
            )

        # --- STEP F: Assertions ---
        # 1. Entry order count must be exactly 1; NO DUPLICATE SUBMISSION
        self.assertEqual(fake_client.create_market_buy_order.call_count, 1)
        self.assertEqual(recovery_client.create_market_buy_order.call_count, 0)

        # 2. Durable state updated to PROTECTED
        recovered_intent = fresh_exec_mgr.get_intent(cid, environment="testnet")
        self.assertIsNotNone(recovered_intent)
        self.assertEqual(recovered_intent.state, PositionLifecycleState.PROTECTED)
        self.assertEqual(recovered_intent.filled_quantity, 0.5)
        self.assertEqual(recovered_intent.average_price, 61250.0)
        self.assertEqual(recovered_intent.exchange_order_id, "exchange_order_999")

        # 3. Synchronized trade file created
        with open(self.trades_file, "r") as f:
            trades = json.load(f)
        self.assertEqual(len(trades), 1)
        self.assertEqual(trades[0]["client_order_id"], cid)
        self.assertEqual(trades[0]["quantity"], 0.5)
        self.assertEqual(trades[0]["status"], "PROTECTED")

    def test_19_restart_while_lookup_unavailable_fails_closed(self):
        """If lookup is still unavailable after restart, trading remains blocked and no retry occurs."""
        cid = "BOT_BI_BTCUSDT_B_1792888888888_bbbbbb"
        self.exec_mgr.record_intent(
            client_order_id=cid,
            exchange="binance",
            symbol="BTC/USDT",
            side="BUY",
            amount=0.1,
            state=PositionLifecycleState.EXECUTION_UNKNOWN,
            environment="testnet"
        )

        recovery_client = MagicMock()
        recovery_client.fetch_order.side_effect = Exception("503 Service Unavailable")
        recovery_client.fetch_open_orders.side_effect = Exception("503 Service Unavailable")
        recovery_client.fetch_closed_orders.side_effect = Exception("503 Service Unavailable")

        with patch("multi_exchange_trader.get_exchange_client", return_value=recovery_client):
            ready, report = self.recovery_mgr.perform_startup_recovery(
                local_trades_file=self.trades_file,
                active_exchanges=["binance"],
                environment="testnet"
            )

        self.assertFalse(ready)
        self.assertFalse(kill_switch.is_trading_allowed())
        intent = self.exec_mgr.get_intent(cid, environment="testnet")
        self.assertEqual(intent.state, PositionLifecycleState.EXECUTION_UNKNOWN)

    def test_20_restart_with_partial_fill(self):
        """Restart with order canceled after partial fill preserves filled exposure."""
        cid = "BOT_BI_BTCUSDT_B_1792777777777_cccccc"
        self.exec_mgr.record_intent(
            client_order_id=cid,
            exchange="binance",
            symbol="BTC/USDT",
            side="BUY",
            amount=1.0,
            state=PositionLifecycleState.ORDER_SUBMITTED,
            environment="testnet"
        )

        recovery_client = MagicMock()
        recovery_client.position_mode = "one_way"
        recovery_client.markets = {"BTC/USDT": {"symbol": "BTC/USDT", "precision": {"price": 2, "amount": 4}}}
        recovery_client.fetch_order.return_value = {
            "id": "ord_part_cancel",
            "clientOrderId": cid,
            "symbol": "BTC/USDT",
            "status": "canceled",
            "amount": 1.0,
            "filled": 0.4,
            "remaining": 0.6,
            "average": 60000.0
        }

        mock_pos = ExchangePosition(symbol="BTC/USDT", side="LONG", quantity=0.4, entry_price=60000.0, exchange="binance", position_mode="one_way", fetched_at=datetime.now(timezone.utc))
        _sl_p = ExchangeOrder(id="sl_part", symbol="BTC/USDT", type="stop_market", side="SELL", amount=0.4, stop_price=59000.0, position_side="BOTH", is_reduce_only=True)
        _tp_p = ExchangeOrder(id="tp_part", symbol="BTC/USDT", type="limit", side="SELL", amount=0.4, price=65000.0, position_side="BOTH", protection_semantic_type="TAKE_PROFIT", is_reduce_only=True)
        _p_res = ExchangeFetchResult(
            success=True, status=FetchStatus.SUCCESS, data=[mock_pos], exchange="binance",
            market_type="futures", environment="testnet", account_id="primary",
            snapshot_coverage=build_complete_snapshot_coverage("binance", "futures", "testnet", "primary", snapshot_kind="positions"),
            fetched_at=datetime.now(timezone.utc),
        )
        _o_res = ExchangeFetchResult(
            success=True, status=FetchStatus.SUCCESS, data=[_sl_p, _tp_p], exchange="binance",
            market_type="futures", environment="testnet", account_id="primary",
            snapshot_coverage=build_complete_snapshot_coverage("binance", "futures", "testnet", "primary", snapshot_kind="open_orders"),
            fetched_at=datetime.now(timezone.utc),
        )

        with patch("multi_exchange_trader.get_exchange_client", return_value=recovery_client), \
             patch("multi_exchange_trader.fetch_exchange_positions", return_value=_p_res), \
             patch("multi_exchange_trader.fetch_exchange_open_orders", return_value=_o_res), \
             patch("multi_exchange_trader.check_all_testnet_balances", return_value={"binance": {"success": True}}), \
             patch("exchange_reconciliation.fetch_live_exchange_state", return_value=ExchangeLiveState(
                 pos_map={"binance": [mock_pos]},
                 ord_map={"binance": [_sl_p, _tp_p]},
                 fetch_results={"binance": {"positions": _p_res, "orders": _o_res}},
                 is_verified=True
             )), \
             patch.object(ExchangeReconciliationEngine, "reconcile_portfolio", return_value={}):

            ready, report = self.recovery_mgr.perform_startup_recovery(
                local_trades_file=self.trades_file,
                active_exchanges=["binance"],
                environment="testnet"
            )

        intent = self.exec_mgr.get_intent(cid, environment="testnet")
        self.assertEqual(intent.filled_quantity, 0.4)
        self.assertEqual(intent.state, PositionLifecycleState.PROTECTED)

    def test_21_restart_with_missing_sl_places_protection(self):
        """When recovered filled position lacks SL on exchange, recovery places SL."""
        cid = "BOT_BI_BTCUSDT_B_1792666666666_dddddd"
        self.exec_mgr.record_intent(
            client_order_id=cid,
            exchange="binance",
            symbol="BTC/USDT",
            side="BUY",
            amount=0.2,
            stop_loss=58000.0,
            take_profit=66000.0,
            state=PositionLifecycleState.ORDER_SUBMITTED,
            environment="testnet"
        )

        recovery_client = MagicMock()
        recovery_client.position_mode = "one_way"
        recovery_client.markets = {"BTC/USDT": {"symbol": "BTC/USDT", "precision": {"price": 2, "amount": 4}}}
        recovery_client.fetch_order.return_value = {
            "id": "ord_filled_nosl",
            "clientOrderId": cid,
            "symbol": "BTC/USDT",
            "status": "closed",
            "amount": 0.2,
            "filled": 0.2,
            "average": 60000.0
        }
        recovery_client.create_order.return_value = {"id": "sl_new", "status": "open"}

        mock_pos = ExchangePosition(symbol="BTC/USDT", side="LONG", quantity=0.2, entry_price=60000.0, exchange="binance", position_mode="one_way", fetched_at=datetime.now(timezone.utc))

        # First query: missing SL. Second query (after placement): SL and TP verified
        call_count = {"orders": 0}
        _sl_n = ExchangeOrder(id="sl_new", symbol="BTC/USDT", type="stop_market", side="SELL", amount=0.2, stop_price=58000.0, position_side="BOTH", is_reduce_only=True)
        _tp_n = ExchangeOrder(id="tp_new", symbol="BTC/USDT", type="limit", side="SELL", amount=0.2, price=66000.0, position_side="BOTH", protection_semantic_type="TAKE_PROFIT", is_reduce_only=True)
        def mock_open_orders(*args, **kwargs):
            call_count["orders"] += 1
            if call_count["orders"] == 1:
                return ExchangeFetchResult(success=True, status=FetchStatus.SUCCESS, data=[], exchange="binance", market_type="futures", environment="testnet", account_id="primary", snapshot_coverage=build_complete_snapshot_coverage("binance", "futures", "testnet", "primary", snapshot_kind="open_orders"), fetched_at=datetime.now(timezone.utc))
            return ExchangeFetchResult(
                success=True,
                status=FetchStatus.SUCCESS,
                data=[_sl_n, _tp_n],
                exchange="binance",
                market_type="futures",
                environment="testnet",
                account_id="primary",
                snapshot_coverage=build_complete_snapshot_coverage("binance", "futures", "testnet", "primary", snapshot_kind="open_orders"),
                fetched_at=datetime.now(timezone.utc),
            )

        _p21 = ExchangeFetchResult(success=True, status=FetchStatus.SUCCESS, data=[mock_pos], exchange="binance", market_type="futures", environment="testnet", account_id="primary", snapshot_coverage=build_complete_snapshot_coverage("binance", "futures", "testnet", "primary", snapshot_kind="positions"), fetched_at=datetime.now(timezone.utc))
        _o21 = ExchangeFetchResult(success=True, status=FetchStatus.SUCCESS, data=[_sl_n, _tp_n], exchange="binance", market_type="futures", environment="testnet", account_id="primary", snapshot_coverage=build_complete_snapshot_coverage("binance", "futures", "testnet", "primary", snapshot_kind="open_orders"), fetched_at=datetime.now(timezone.utc))
        with patch("multi_exchange_trader.get_exchange_client", return_value=recovery_client), \
             patch("multi_exchange_trader.fetch_exchange_positions", return_value=_p21), \
             patch("multi_exchange_trader.fetch_exchange_open_orders", side_effect=mock_open_orders), \
             patch("multi_exchange_trader.check_all_testnet_balances", return_value={"binance": {"success": True}}), \
             patch("exchange_reconciliation.fetch_live_exchange_state", return_value=ExchangeLiveState(
                 pos_map={"binance": [mock_pos]},
                 ord_map={"binance": [_sl_n, _tp_n]},
                 fetch_results={"binance": {"positions": _p21, "orders": _o21}},
                 is_verified=True
             )), \
             patch.object(ExchangeReconciliationEngine, "reconcile_portfolio", return_value={}):

            ready, report = self.recovery_mgr.perform_startup_recovery(
                local_trades_file=self.trades_file,
                active_exchanges=["binance"],
                environment="testnet"
            )

        self.assertTrue(recovery_client.create_order.called)
        intent = self.exec_mgr.get_intent(cid, environment="testnet")
        self.assertEqual(intent.state, PositionLifecycleState.PROTECTED)

    def test_22_restart_with_missing_tp_places_protection(self):
        """When recovered filled position has SL but lacks TP, recovery places native TP."""
        cid = "BOT_BI_BTCUSDT_B_1792555555555_eeeeee"
        self.exec_mgr.record_intent(
            client_order_id=cid,
            exchange="binance",
            symbol="BTC/USDT",
            side="BUY",
            amount=0.2,
            stop_loss=58000.0,
            take_profit=66000.0,
            state=PositionLifecycleState.ORDER_SUBMITTED,
            environment="testnet"
        )

        recovery_client = MagicMock()
        recovery_client.position_mode = "one_way"
        recovery_client.markets = {"BTC/USDT": {"symbol": "BTC/USDT", "precision": {"price": 2, "amount": 4}}}
        recovery_client.fetch_order.return_value = {
            "id": "ord_filled_notp",
            "clientOrderId": cid,
            "symbol": "BTC/USDT",
            "status": "closed",
            "amount": 0.2,
            "filled": 0.2,
            "average": 60000.0
        }
        recovery_client.create_order.return_value = {"id": "tp_new", "status": "open"}

        mock_pos = ExchangePosition(symbol="BTC/USDT", side="LONG", quantity=0.2, entry_price=60000.0, exchange="binance", position_mode="one_way", fetched_at=datetime.now(timezone.utc))

        call_count = {"orders": 0}
        _sl22 = ExchangeOrder(id="sl_1", symbol="BTC/USDT", type="stop_market", side="SELL", amount=0.2, stop_price=58000.0, position_side="BOTH", is_reduce_only=True)
        _tp22 = ExchangeOrder(id="tp_new", symbol="BTC/USDT", type="limit", side="SELL", amount=0.2, price=66000.0, position_side="BOTH", protection_semantic_type="TAKE_PROFIT", is_reduce_only=True)
        def mock_open_orders(*args, **kwargs):
            call_count["orders"] += 1
            if call_count["orders"] == 1:
                return ExchangeFetchResult(
                    success=True,
                    status=FetchStatus.SUCCESS,
                    data=[_sl22],
                    exchange="binance",
                    market_type="futures",
                    environment="testnet",
                    account_id="primary",
                    snapshot_coverage=build_complete_snapshot_coverage("binance", "futures", "testnet", "primary", snapshot_kind="open_orders"),
                    fetched_at=datetime.now(timezone.utc),
                )
            return ExchangeFetchResult(
                success=True,
                status=FetchStatus.SUCCESS,
                data=[_sl22, _tp22],
                exchange="binance",
                market_type="futures",
                environment="testnet",
                account_id="primary",
                snapshot_coverage=build_complete_snapshot_coverage("binance", "futures", "testnet", "primary", snapshot_kind="open_orders"),
                fetched_at=datetime.now(timezone.utc),
            )

        _p22 = ExchangeFetchResult(success=True, status=FetchStatus.SUCCESS, data=[mock_pos], exchange="binance", market_type="futures", environment="testnet", account_id="primary", snapshot_coverage=build_complete_snapshot_coverage("binance", "futures", "testnet", "primary", snapshot_kind="positions"), fetched_at=datetime.now(timezone.utc))
        _o22 = ExchangeFetchResult(success=True, status=FetchStatus.SUCCESS, data=[_sl22, _tp22], exchange="binance", market_type="futures", environment="testnet", account_id="primary", snapshot_coverage=build_complete_snapshot_coverage("binance", "futures", "testnet", "primary", snapshot_kind="open_orders"), fetched_at=datetime.now(timezone.utc))
        with patch("multi_exchange_trader.get_exchange_client", return_value=recovery_client), \
             patch("multi_exchange_trader.fetch_exchange_positions", return_value=_p22), \
             patch("multi_exchange_trader.fetch_exchange_open_orders", side_effect=mock_open_orders), \
             patch("multi_exchange_trader.check_all_testnet_balances", return_value={"binance": {"success": True}}), \
             patch("exchange_reconciliation.fetch_live_exchange_state", return_value=ExchangeLiveState(
                 pos_map={"binance": [mock_pos]},
                 ord_map={"binance": [_sl22, _tp22]},
                 fetch_results={"binance": {"positions": _p22, "orders": _o22}},
                 is_verified=True
             )), \
             patch.object(ExchangeReconciliationEngine, "reconcile_portfolio", return_value={}):

            ready, report = self.recovery_mgr.perform_startup_recovery(
                local_trades_file=self.trades_file,
                active_exchanges=["binance"],
                environment="testnet"
            )

        self.assertTrue(recovery_client.create_order.called)
        intent = self.exec_mgr.get_intent(cid, environment="testnet")
        self.assertEqual(intent.state, PositionLifecycleState.PROTECTED)

    def test_23_restart_with_corrupted_journal_halts(self):
        """Corrupted local intent journal halts startup recovery immediately without placing orders."""
        with open(self.intents_file, "w") as f:
            f.write("{ INVALID_JSON_DATA_CORRUPT")

        ready, report = self.recovery_mgr.perform_startup_recovery(
            local_trades_file=self.trades_file,
            active_exchanges=["binance"],
            environment="testnet"
        )
        self.assertFalse(ready)
        self.assertFalse(kill_switch.is_trading_allowed())
        self.assertTrue(any(t.get("trigger") == KillSwitchTrigger.CORRUPTED_LOCAL_STATE.value for t in kill_switch.triggers))

    def test_24_restart_with_wrong_order_returned_by_lookup(self):
        """If lookup returns an order with mismatched clientOrderId, it is rejected and intent remains unresolved."""
        cid = "BOT_BI_BTCUSDT_B_1792444444444_ffffff"
        self.exec_mgr.record_intent(
            client_order_id=cid,
            exchange="binance",
            symbol="BTC/USDT",
            side="BUY",
            amount=0.5,
            state=PositionLifecycleState.EXECUTION_UNKNOWN,
            environment="testnet"
        )

        recovery_client = MagicMock()
        # Returns an order with completely different client order ID
        recovery_client.fetch_order.return_value = {
            "id": "exchange_order_wrong",
            "clientOrderId": "COMPLETELY_DIFFERENT_CID",
            "symbol": "BTC/USDT",
            "status": "closed",
            "amount": 0.5,
            "filled": 0.5
        }

        with patch("multi_exchange_trader.get_exchange_client", return_value=recovery_client):
            ready, report = self.recovery_mgr.perform_startup_recovery(
                local_trades_file=self.trades_file,
                active_exchanges=["binance"],
                environment="testnet"
            )

        self.assertFalse(ready)
        intent = self.exec_mgr.get_intent(cid, environment="testnet")
        self.assertEqual(intent.state, PositionLifecycleState.EXECUTION_UNKNOWN)

    def test_25_repeat_startup_recovery_is_idempotent(self):
        """Consecutive runs of startup recovery produce identical state without duplicate actions."""
        ready_first, _ = self.recovery_mgr.perform_startup_recovery(
            local_trades_file=self.trades_file,
            active_exchanges=["binance"],
            environment="testnet"
        )
        ready_second, _ = self.recovery_mgr.perform_startup_recovery(
            local_trades_file=self.trades_file,
            active_exchanges=["binance"],
            environment="testnet"
        )
        self.assertEqual(ready_first, ready_second)


# ==============================================================================
# SECTION 4: INITIALIZATION & IDENTITY VERIFICATION (TESTS 26 - 30)
# ==============================================================================
class TestPhase7InitializationAndIdentity(unittest.TestCase):
    """Verifies fail-safe environment initialization and client order ID integrity."""

    def setUp(self):
        self.temp_dir = tempfile.mkdtemp()
        self.env_dir = os.path.join(self.temp_dir, "testnet")
        os.makedirs(self.env_dir, exist_ok=True)

    def tearDown(self):
        shutil.rmtree(self.temp_dir, ignore_errors=True)

    def test_26_first_ever_start_with_no_historical_evidence(self):
        """Clean directory with zero files is verified as first-time initialization."""
        is_first = is_first_time_initialization(self.env_dir)
        self.assertTrue(is_first)

    def test_27_missing_marker_but_existing_journal(self):
        """Missing marker cannot reset state when order intents journal exists."""
        intents_file = os.path.join(self.env_dir, "order_intents.json")
        with open(intents_file, "w") as f:
            json.dump({"intent_1": {"state": "PROTECTED"}}, f)

        is_first = is_first_time_initialization(self.env_dir)
        self.assertFalse(is_first)

    def test_28_missing_marker_but_existing_trade_state(self):
        """Missing marker cannot reset state when paper trades file exists with records."""
        trades_file = os.path.join(self.env_dir, "paper_trades.json")
        with open(trades_file, "w") as f:
            json.dump([{"id": "trade_1", "status": "OPEN"}], f)

        is_first = is_first_time_initialization(self.env_dir)
        self.assertFalse(is_first)

    def test_29_corrupted_initialization_metadata(self):
        """Corrupted marker content fails closed (returns False, blocks blind reset)."""
        marker_file = os.path.join(self.env_dir, ".init_marker")
        with open(marker_file, "w") as f:
            f.write("{ BAD_CORRUPTED_JSON")

        is_first = is_first_time_initialization(self.env_dir)
        self.assertFalse(is_first)

    def test_30_wrong_client_order_id_response_rejected(self):
        """Client order ID lookup rejects response containing mismatched clientOrderId."""
        mock_client = MagicMock()
        # Return an order with mismatched clientOrderId
        mock_client.fetch_order.return_value = {
            "id": "ord_999",
            "clientOrderId": "ANOTHER_CLIENT_ORDER_ID",
            "symbol": "BTC/USDT",
            "status": "closed"
        }

        with patch("multi_exchange_trader.get_exchange_client", return_value=mock_client):
            res = IdempotentOrderManager._query_order_by_client_id(
                exchange_client=mock_client,
                symbol="BTC/USDT",
                client_order_id="EXPECTED_CLIENT_ORDER_ID",
                exchange_name="binance",
                environment="testnet"
            )

        self.assertIsNone(res)


if __name__ == "__main__":
    unittest.main()
