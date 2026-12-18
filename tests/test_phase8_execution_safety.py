"""
==============================================================================
PHASE 8 — EXECUTION SAFETY HARDENING TEST SUITE
==============================================================================
Covers:
1. P0.1 — Verified Exchange Position Gate (10 Fail-Closed Criteria)
2. P0.2 — Strict Client Order ID Lookup & Validation
3. P0.3 — Exchange Precision-Based Execution Parsing (MarketPrecisionContext)
4. P1   — Stateful End-to-End Startup Recovery & Fake Exchange Simulation
5. Startup Authorization Safety & Mode Isolation
==============================================================================
"""

import os
import sys
import json
import time
import shutil
import tempfile
import unittest
from decimal import Decimal
from datetime import datetime, timezone, timedelta
from unittest.mock import MagicMock, patch

# Ensure root directory is in sys.path
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import config
from exchange_reconciliation import (
    IdempotentOrderManager,
    MarketPrecisionContext,
    VerifiedPosition,
    CrashRecoveryManager,
    StartupRecoveryManager,
    DurableExecutionManager,
    OrderIntent,
    ExecutionStatus,
    ExecutionEvidence,
    PositionLifecycleState,
    ExchangePosition,
    ExchangeOrder,
    ExchangeFetchResult,
    FetchStatus,
    GlobalTradingState,
    kill_switch,
    KillSwitchTrigger,
    Severity,
    verify_exchange_position_gate,
    is_first_time_initialization,
    build_complete_snapshot_coverage,
)


class StatefulFakeExchange:
    """
    Sàn giao dịch giả lập có lưu trữ trạng thái thực tế (Stateful Fake Exchange):
    - Quản lý orders, fills, positions, open_orders theo thời gian thực.
    - Cập nhật trạng thái chỉ khi ứng dụng thực sự gọi API đặt/hủy lệnh.
    - Không trả về SL/TP trước khi ứng dụng thực sự gọi lệnh bảo vệ.
    """
    def __init__(self, name="binance", environment="testnet", market_type="futures", account_id="primary"):
        self.name = name.lower()
        self.environment = environment
        self.market_type = market_type
        self.account_id = account_id
        self.position_mode = "one_way"
        
        self.orders = {}           # order_id -> dict
        self.orders_by_cid = {}    # client_order_id -> dict
        self.positions = {}        # symbol -> ExchangePosition
        self.open_orders = {}      # order_id -> ExchangeOrder
        self.fills = []
        
        self.order_counter = 1000
        self.entry_orders_submitted = 0
        self.sl_orders_submitted = 0
        self.tp_orders_submitted = 0
        
        # Mô phỏng lỗi mạng / sàn
        self.simulate_fetch_order_timeout = False
        self.simulate_fetch_positions_failure = False
        self.simulate_sl_rejection = False
        self.simulate_tp_rejection = False

    def create_market_buy_order(self, symbol, amount, params=None):
        params = params or {}
        cid = params.get("clientOrderId") or params.get("newClientOrderId") or params.get("orderLinkId")
        self.order_counter += 1
        oid = str(self.order_counter)
        self.entry_orders_submitted += 1

        order = {
            "id": oid,
            "clientOrderId": cid,
            "symbol": symbol,
            "type": "market",
            "side": "buy",
            "price": 50000.0,
            "average": 50000.0,
            "amount": float(amount),
            "filled": float(amount),
            "remaining": 0.0,
            "status": "closed",
            "timestamp": int(time.time() * 1000),
            "info": {"clientOrderId": cid, "status": "FILLED"}
        }
        self.orders[oid] = order
        if cid:
            self.orders_by_cid[cid] = order
        self.fills.append({"order_id": oid, "symbol": symbol, "side": "buy", "amount": float(amount), "price": 50000.0})

        # Cập nhật vị thế thực tế trên sàn
        self.positions[symbol] = ExchangePosition(
            symbol=symbol,
            side="LONG",
            quantity=float(amount),
            entry_price=50000.0,
            leverage=1.0,
            exchange=self.name,
            position_mode=self.position_mode,
            position_idx=1,
            fetched_at=datetime.now(timezone.utc),
        )
        return order

    def fetch_order(self, id=None, symbol=None, params=None):
        if self.simulate_fetch_order_timeout:
            raise Exception("Connection timed out (simulated network failure)")

        params = params or {}
        cid = params.get("origClientOrderId") or params.get("orderLinkId") or params.get("clientOrderId")
        if cid and cid in self.orders_by_cid:
            return self.orders_by_cid[cid]
        if id and str(id) in self.orders:
            return self.orders[str(id)]
        return None

    def fetch_open_orders(self, symbol=None, since=None, limit=None, params=None):
        orders = list(self.open_orders.values())
        if symbol:
            clean_s = symbol.replace("/", "").replace("_", "").upper()
            orders = [o for o in orders if o.symbol.replace("/", "").replace("_", "").upper() == clean_s]
        # Return as list of dicts for CCXT compatibility
        return [o.to_dict() for o in orders]

    def fetch_positions(self, symbols=None, params=None):
        if self.simulate_fetch_positions_failure:
            raise Exception("Failed to fetch positions: Exchange 502 Bad Gateway")
        res = []
        for pos in self.positions.values():
            res.append(pos)
        return res

    def place_stop_loss(self, symbol=None, stop_price=None, quantity=None, position_side="LONG", *args, **kwargs):
        if self.simulate_sl_rejection:
            raise Exception("SL order rejected by exchange: Insufficient margin or invalid price")
        symbol = symbol or kwargs.get("symbol")
        stop_price = stop_price or kwargs.get("stop_price")
        quantity = quantity or kwargs.get("quantity") or kwargs.get("amount")
        position_side = position_side or kwargs.get("position_side") or "LONG"

        self.order_counter += 1
        oid = str(self.order_counter)
        self.sl_orders_submitted += 1
        close_side = "SELL" if str(position_side).upper() in ("LONG", "BUY") else "BUY"

        sl_order = ExchangeOrder(
            id=oid,
            symbol=symbol,
            type="stop_market",
            side=close_side,
            amount=float(quantity),
            price=float(stop_price),
            stop_price=float(stop_price),
            status="open",
            client_order_id=f"SL_{oid}",
            exchange=self.name,
            position_side="BOTH" if self.position_mode == "one_way" else position_side,
            is_reduce_only=True
        )
        self.open_orders[oid] = sl_order
        if symbol in self.positions:
            self.positions[symbol].stop_loss = float(stop_price)
        return {"success": True, "order_id": oid, "order": sl_order.to_dict()}

    def place_take_profit(self, symbol=None, tp_price=None, quantity=None, position_side="LONG", *args, **kwargs):
        if self.simulate_tp_rejection:
            raise Exception("TP order rejected by exchange: Invalid price")
        symbol = symbol or kwargs.get("symbol")
        tp_price = tp_price or kwargs.get("take_profit_price") or kwargs.get("tp_price")
        quantity = quantity or kwargs.get("quantity") or kwargs.get("amount")
        position_side = position_side or kwargs.get("position_side") or "LONG"

        self.order_counter += 1
        oid = str(self.order_counter)
        self.tp_orders_submitted += 1
        close_side = "SELL" if str(position_side).upper() in ("LONG", "BUY") else "BUY"

        tp_order = ExchangeOrder(
            id=oid,
            symbol=symbol,
            type="take_profit_market",
            side=close_side,
            amount=float(quantity),
            price=float(tp_price),
            stop_price=float(tp_price),
            status="open",
            client_order_id=f"TP_{oid}",
            exchange=self.name,
            position_side="BOTH" if self.position_mode == "one_way" else position_side,
            is_reduce_only=True
        )
        self.open_orders[oid] = tp_order
        if symbol in self.positions:
            self.positions[symbol].take_profit = float(tp_price)
        return {"success": True, "order_id": oid, "order": tp_order.to_dict()}


class TestPhase8ExecutionSafety(unittest.TestCase):
    def setUp(self):
        self.temp_dir = tempfile.mkdtemp(prefix="phase8_test_")
        self.testnet_dir = os.path.join(self.temp_dir, "testnet")
        os.makedirs(self.testnet_dir, exist_ok=True)
        self.exec_mgr = DurableExecutionManager(storage_dir=self.temp_dir)
        kill_switch.state = GlobalTradingState.RUNNING

    def tearDown(self):
        shutil.rmtree(self.temp_dir, ignore_errors=True)

    # ==========================================================================
    # 1. FIX 1 — VERIFIED EXCHANGE POSITION GATE (ACCEPTANCE TESTS)
    # ==========================================================================
    @patch("multi_exchange_trader.fetch_exchange_positions")
    def test_01_gate_position_fetch_timeout_blocks_sl_placement(self, mock_fetch):
        """Position fetch timeout -> VerifiedPosition is None, no SL/TP submitted."""
        mock_fetch.return_value = ExchangeFetchResult(
            success=False,
            status=FetchStatus.ERROR,
            error_code="TIMEOUT",
            error_message="HTTP 504 Gateway Timeout"
        )

        verified_pos, reason = verify_exchange_position_gate(
            exchange_name="binance",
            symbol="BTC/USDT",
            expected_side="LONG",
            environment="testnet"
        )

        self.assertIsNone(verified_pos)
        self.assertIn("POSITION_FETCH_FAILED", reason)

    @patch("multi_exchange_trader.fetch_exchange_positions")
    def test_02_gate_empty_position_response_blocks_sl_placement(self, mock_fetch):
        """Empty position list from exchange -> VerifiedPosition is None, blocks blind protective orders."""
        mock_fetch.return_value = ExchangeFetchResult(
            success=True,
            status=FetchStatus.SUCCESS,
            data=[],
            exchange="binance",
            market_type="futures",
            environment="testnet",
            account_id="primary",
            fetched_at=datetime.now(timezone.utc),
            snapshot_coverage=build_complete_snapshot_coverage("binance", "futures", "testnet", "primary", snapshot_kind="positions"),
        )

        verified_pos, reason = verify_exchange_position_gate(
            exchange_name="binance",
            symbol="BTC/USDT",
            expected_side="LONG",
            environment="testnet"
        )

        self.assertIsNone(verified_pos)
        self.assertIn("POSITION_NOT_FOUND", reason)

    @patch("multi_exchange_trader.fetch_exchange_positions")
    def test_03_gate_wrong_side_blocks_sl_placement(self, mock_fetch):
        """Expected LONG but actual position is SHORT -> Gate blocks recovery."""
        pos = ExchangePosition(
            symbol="BTC/USDT",
            side="SHORT",
            quantity=0.5,
            entry_price=50000.0,
            exchange="binance"
        )
        mock_fetch.return_value = ExchangeFetchResult(
            success=True,
            status=FetchStatus.SUCCESS,
            data=[pos],
            exchange="binance",
            market_type="futures",
            environment="testnet",
            account_id="primary",
            fetched_at=datetime.now(timezone.utc),
            snapshot_coverage=build_complete_snapshot_coverage("binance", "futures", "testnet", "primary", snapshot_kind="positions"),
        )

        verified_pos, reason = verify_exchange_position_gate(
            exchange_name="binance",
            symbol="BTC/USDT",
            expected_side="LONG",
            environment="testnet"
        )

        self.assertIsNone(verified_pos)
        self.assertIn("POSITION_SIDE_MISMATCH", reason)

    @patch("multi_exchange_trader.fetch_exchange_positions")
    def test_04_gate_wrong_account_or_env_blocks_sl_placement(self, mock_fetch):
        """Environment mismatch in return payload -> Gate blocks recovery."""
        pos = ExchangePosition(
            symbol="BTC/USDT",
            side="LONG",
            quantity=0.5,
            entry_price=50000.0,
            exchange="binance"
        )
        mock_fetch.return_value = ExchangeFetchResult(
            success=True,
            status=FetchStatus.SUCCESS,
            data=[pos],
            exchange="binance",
            market_type="futures",
            environment="live",  # Expected testnet!
            account_id="primary",
            fetched_at=datetime.now(timezone.utc),
            snapshot_coverage=build_complete_snapshot_coverage("binance", "futures", "live", "primary", snapshot_kind="positions"),
        )

        verified_pos, reason = verify_exchange_position_gate(
            exchange_name="binance",
            symbol="BTC/USDT",
            expected_side="LONG",
            environment="testnet"
        )

        self.assertIsNone(verified_pos)
        self.assertIn("ENVIRONMENT_MISMATCH", reason)

    @patch("multi_exchange_trader.fetch_exchange_positions")
    def test_05_gate_wrong_hedge_mode_index_blocks_sl_placement(self, mock_fetch):
        """Hedge mode index 2 (Short) with Long side -> Gate blocks recovery."""
        pos = ExchangePosition(
            symbol="BTC/USDT",
            side="LONG",
            quantity=0.5,
            entry_price=50000.0,
            exchange="bybit",
            position_idx=2  # Incompatible with LONG
        )
        mock_fetch.return_value = ExchangeFetchResult(
            success=True,
            status=FetchStatus.SUCCESS,
            data=[pos],
            exchange="bybit",
            market_type="futures",
            environment="testnet",
            account_id="primary",
            fetched_at=datetime.now(timezone.utc),
            snapshot_coverage=build_complete_snapshot_coverage("bybit", "futures", "testnet", "primary", snapshot_kind="positions"),
        )

        verified_pos, reason = verify_exchange_position_gate(
            exchange_name="bybit",
            symbol="BTC/USDT",
            expected_side="LONG",
            environment="testnet"
        )

        self.assertIsNone(verified_pos)
        self.assertIn("POSITION_INDEX_MISMATCH", reason)

    @patch("multi_exchange_trader.fetch_exchange_positions")
    def test_06_gate_valid_position_passes_with_exact_quantity(self, mock_fetch):
        """Valid verified position -> Gate passes, returns VerifiedPosition with Decimal quantity."""
        pos = ExchangePosition(
            symbol="BTC/USDT",
            side="LONG",
            quantity=0.75,
            entry_price=52000.0,
            exchange="binance",
            position_mode="hedge",
            position_idx=1
        )
        mock_fetch.return_value = ExchangeFetchResult(
            success=True,
            status=FetchStatus.SUCCESS,
            data=[pos],
            exchange="binance",
            market_type="futures",
            environment="testnet",
            account_id="primary",
            fetched_at=datetime.now(timezone.utc),
            snapshot_coverage=build_complete_snapshot_coverage("binance", "futures", "testnet", "primary", snapshot_kind="positions"),
        )

        verified_pos, reason = verify_exchange_position_gate(
            exchange_name="binance",
            symbol="BTC/USDT",
            expected_side="LONG",
            environment="testnet"
        )

        self.assertIsNotNone(verified_pos)
        self.assertEqual(reason, "OK")
        self.assertEqual(verified_pos.quantity, Decimal("0.75"))
        self.assertEqual(verified_pos.side, "LONG")
        self.assertEqual(verified_pos.symbol, "BTC/USDT")

    # ==========================================================================
    # 2. FIX 2 — STRICT CLIENT ORDER ID LOOKUP (ACCEPTANCE TESTS)
    # ==========================================================================
    def test_07_strict_lookup_matching_client_id_passes(self):
        """Matching clientOrderId passes validation."""
        mock_client = MagicMock()
        mock_client.fetch_order.return_value = {
            "id": "ord_1001",
            "clientOrderId": "BOT_BN_BTCUSDT_B_1000_abc",
            "symbol": "BTC/USDT",
            "side": "buy",
            "status": "closed",
            "filled": 0.5,
            "remaining": 0.0
        }

        res = IdempotentOrderManager._query_order_by_client_id(
            exchange_client=mock_client,
            symbol="BTC/USDT",
            client_order_id="BOT_BN_BTCUSDT_B_1000_abc",
            exchange_name="binance"
        )

        self.assertIsNotNone(res)
        self.assertEqual(res["id"], "ord_1001")

    def test_08_strict_lookup_mismatched_client_id_fails(self):
        """Returned order has mismatched clientOrderId -> Rejected immediately."""
        mock_client = MagicMock()
        mock_client.fetch_order.return_value = {
            "id": "ord_1002",
            "clientOrderId": "SOME_OTHER_BOT_ORDER",
            "symbol": "BTC/USDT",
            "side": "buy",
            "status": "closed",
            "filled": 0.5,
            "remaining": 0.0
        }
        mock_client.fetch_open_orders.return_value = []
        mock_client.fetch_closed_orders.return_value = []

        res = IdempotentOrderManager._query_order_by_client_id(
            exchange_client=mock_client,
            symbol="BTC/USDT",
            client_order_id="BOT_BN_BTCUSDT_B_1000_abc",
            exchange_name="binance"
        )

        self.assertIsNone(res)

    def test_09_strict_lookup_missing_client_id_without_persisted_oid_unverified(self):
        """Order has None clientOrderId and no persisted exchange order ID -> Rejected."""
        mock_client = MagicMock()
        mock_client.fetch_order.side_effect = Exception("fetch_order by client ID unsupported")
        mock_client.fetch_open_orders.return_value = [{
            "id": "ord_1003",
            "clientOrderId": None,
            "symbol": "BTC/USDT",
            "side": "buy",
            "status": "closed"
        }]
        mock_client.fetch_closed_orders.return_value = []

        res = IdempotentOrderManager._query_order_by_client_id(
            exchange_client=mock_client,
            symbol="BTC/USDT",
            client_order_id="BOT_BN_BTCUSDT_B_1000_abc",
            exchange_name="binance"
        )

        self.assertIsNone(res)

    def test_10_strict_lookup_missing_client_id_with_matching_persisted_oid_passes(self):
        """Order has None clientOrderId but persisted_exchange_order_id matches -> Accepted."""
        mock_client = MagicMock()
        mock_client.fetch_order.return_value = {
            "id": "ex_ord_authoritative_99",
            "clientOrderId": None,
            "symbol": "BTC/USDT",
            "side": "buy",
            "status": "closed",
            "filled": 0.5,
            "remaining": 0.0
        }

        res = IdempotentOrderManager._query_order_by_client_id(
            exchange_client=mock_client,
            symbol="BTC/USDT",
            client_order_id="BOT_BN_BTCUSDT_B_1000_abc",
            exchange_name="binance",
            persisted_exchange_order_id="ex_ord_authoritative_99"
        )

        self.assertIsNotNone(res)
        self.assertEqual(res["id"], "ex_ord_authoritative_99")

    def test_11_strict_lookup_symbol_mismatch_fails(self):
        """Order ID matches but symbol is different -> Rejected."""
        mock_client = MagicMock()
        mock_client.fetch_order.return_value = {
            "id": "ord_1004",
            "clientOrderId": "BOT_BN_BTCUSDT_B_1000_abc",
            "symbol": "ETH/USDT",  # Mismatch!
            "side": "buy",
            "status": "closed"
        }

        res = IdempotentOrderManager._query_order_by_client_id(
            exchange_client=mock_client,
            symbol="BTC/USDT",
            client_order_id="BOT_BN_BTCUSDT_B_1000_abc",
            exchange_name="binance"
        )

        self.assertIsNone(res)

    def test_12_strict_lookup_side_mismatch_fails(self):
        """Order ID and symbol match but side is opposite -> Rejected."""
        mock_client = MagicMock()
        mock_client.fetch_order.return_value = {
            "id": "ord_1005",
            "clientOrderId": "BOT_BN_BTCUSDT_B_1000_abc",
            "symbol": "BTC/USDT",
            "side": "sell",  # Opposite side!
            "status": "closed"
        }

        res = IdempotentOrderManager._query_order_by_client_id(
            exchange_client=mock_client,
            symbol="BTC/USDT",
            client_order_id="BOT_BN_BTCUSDT_B_1000_abc",
            exchange_name="binance",
            expected_side="BUY"
        )

        self.assertIsNone(res)

    # ==========================================================================
    # 3. FIX 3 — EXCHANGE PRECISION-BASED EXECUTION PARSING (ACCEPTANCE TESTS)
    # ==========================================================================
    def test_13_precision_valid_rounding_within_lot_size(self):
        """Slight difference within market step size (e.g. 0.001) is verified as full fill."""
        order_data = {
            "id": "ord_prec_1",
            "status": "closed",
            "filled": 0.499,
            "remaining": 0.001,
            "average": 50000.0
        }
        ctx = MarketPrecisionContext(amount_precision=3, step_size=Decimal("0.001"))

        status, evidence, details = IdempotentOrderManager.parse_execution_evidence(
            order_data=order_data,
            requested_amount=0.5,
            client_order_id="CID_PREC_1",
            market_context=ctx
        )

        self.assertEqual(status, ExecutionStatus.FILLED)
        self.assertEqual(evidence.confirmed_filled_quantity, Decimal("0.499"))

    def test_14_precision_invalid_overfill_rejected(self):
        """Overfill beyond step size is rejected as EXECUTION_UNKNOWN (INVALID_OVERFILL)."""
        order_data = {
            "id": "ord_prec_2",
            "status": "closed",
            "filled": 0.52,  # Requested 0.50, step size 0.001 -> overfilled!
            "remaining": 0.0,
            "average": 50000.0
        }
        ctx = MarketPrecisionContext(amount_precision=3, step_size=Decimal("0.001"))

        status, evidence, details = IdempotentOrderManager.parse_execution_evidence(
            order_data=order_data,
            requested_amount=0.5,
            client_order_id="CID_PREC_2",
            market_context=ctx
        )

        self.assertEqual(status, ExecutionStatus.EXECUTION_UNKNOWN)
        self.assertEqual(details.get("failure_reason"), "INVALID_OVERFILL")

    def test_15_precision_filled_plus_remaining_inconsistency_rejected(self):
        """filled + remaining != requested exceeding step size -> LOT_STEP_SIZE_EXCEEDED."""
        order_data = {
            "id": "ord_prec_3",
            "status": "open",
            "filled": 0.20,
            "remaining": 0.10,  # 0.20 + 0.10 = 0.30 != 0.50!
            "average": 50000.0
        }
        ctx = MarketPrecisionContext(amount_precision=3, step_size=Decimal("0.001"))

        status, evidence, details = IdempotentOrderManager.parse_execution_evidence(
            order_data=order_data,
            requested_amount=0.5,
            client_order_id="CID_PREC_3",
            market_context=ctx
        )

        self.assertEqual(status, ExecutionStatus.EXECUTION_UNKNOWN)
        self.assertEqual(details.get("failure_reason"), "LOT_STEP_SIZE_EXCEEDED")

    def test_16_precision_missing_metadata_with_discrepancy_fails_closed(self):
        """When metadata is missing, discrepancy cannot be guessed -> MISSING_PRECISION_METADATA."""
        order_data = {
            "id": "ord_prec_4",
            "status": "closed",
            "filled": 0.498,
            "remaining": 0.002,
            "average": 50000.0
        }
        # Zero metadata provided
        ctx = MarketPrecisionContext()

        status, evidence, details = IdempotentOrderManager.parse_execution_evidence(
            order_data=order_data,
            requested_amount=0.5,
            client_order_id="CID_PREC_4",
            market_context=ctx
        )

        self.assertEqual(status, ExecutionStatus.EXECUTION_UNKNOWN)
        self.assertEqual(details.get("failure_reason"), "MISSING_PRECISION_METADATA")

    def test_17_precision_futures_contract_size_multiplier(self):
        """Futures contract conversion applies multiplier to confirmed fill quantity."""
        order_data = {
            "id": "ord_prec_5",
            "status": "closed",
            "filled": 5,  # 5 contracts
            "remaining": 0,
            "units": "contracts",
            "average": 50000.0
        }
        # 1 contract = 0.1 BTC
        ctx = MarketPrecisionContext(contract_size=Decimal("0.1"), amount_precision=2, step_size=Decimal("0.01"))

        status, evidence, details = IdempotentOrderManager.parse_execution_evidence(
            order_data=order_data,
            requested_amount=0.5,
            client_order_id="CID_PREC_5",
            market_context=ctx
        )

        self.assertEqual(status, ExecutionStatus.FILLED)
        self.assertEqual(evidence.confirmed_filled_quantity, Decimal("0.5"))

    def test_18_precision_partial_fill_followed_by_cancellation(self):
        """Partial fill with canceled remainder is classified as PARTIALLY_FILLED."""
        order_data = {
            "id": "ord_prec_6",
            "status": "canceled",
            "filled": 0.25,
            "remaining": 0.25,
            "average": 50000.0
        }
        ctx = MarketPrecisionContext(amount_precision=2, step_size=Decimal("0.01"))

        status, evidence, details = IdempotentOrderManager.parse_execution_evidence(
            order_data=order_data,
            requested_amount=0.5,
            client_order_id="CID_PREC_6",
            market_context=ctx
        )

        self.assertEqual(status, ExecutionStatus.PARTIALLY_FILLED)
        self.assertEqual(details.get("reason_code"), "PARTIAL_FILL_CANCELED_REMAINDER")

    def test_19_precision_missing_critical_fields_fails_closed(self):
        """Missing status or filled field fails closed to EXECUTION_UNKNOWN."""
        # Missing filled
        status1, _, details1 = IdempotentOrderManager.parse_execution_evidence(
            order_data={"id": "1", "status": "closed"},
            requested_amount=0.5,
            client_order_id="CID_1"
        )
        self.assertEqual(status1, ExecutionStatus.EXECUTION_UNKNOWN)
        self.assertEqual(details1.get("reason_code"), "MISSING_FILLED_QUANTITY")

        # Missing status
        status2, _, details2 = IdempotentOrderManager.parse_execution_evidence(
            order_data={"id": "2", "filled": 0.5},
            requested_amount=0.5,
            client_order_id="CID_2"
        )
        self.assertEqual(status2, ExecutionStatus.EXECUTION_UNKNOWN)
        self.assertEqual(details2.get("reason_code"), "MISSING_STATUS_FIELD")

    def test_20_precision_negative_or_nan_values_rejected(self):
        """Negative or NaN values reject order to INVALID_NUMERICAL_FIELDS."""
        order_data = {
            "id": "ord_neg",
            "status": "closed",
            "filled": -0.5,
            "remaining": 0.0
        }
        status, _, details = IdempotentOrderManager.parse_execution_evidence(
            order_data=order_data,
            requested_amount=0.5,
            client_order_id="CID_NEG"
        )
        self.assertEqual(status, ExecutionStatus.EXECUTION_UNKNOWN)
        self.assertEqual(details.get("reason_code"), "INVALID_NUMERICAL_FIELDS")

    # ==========================================================================
    # 4. FIX 4 — MANDATORY STATEFUL END-TO-END STARTUP RECOVERY SCENARIO
    # ==========================================================================
    def test_21_mandatory_stateful_e2e_recovery_scenario(self):
        """
        KỊCH BẢN TỔNG THỂ BẮT BUỘC (MANDATORY E2E SCENARIO):
        1. Tạo intent A, lưu đĩa.
        2. Sàn ghi nhận và khớp lệnh, tạo vị thế thực tế BTC/USDT 0.5 LONG.
        3. Mô phỏng mất mạng/timeout -> EXECUTION_UNKNOWN, Kill Switch kích hoạt.
        4. Bot khởi động lại: Hủy toàn bộ manager trong RAM, tái tạo từ đĩa.
        5. Phục hồi thực tế: Tra cứu theo ID A, xác thực vị thế, đặt SL/TP trên sàn thật,
           xác thực bảo vệ thành công, chuyển sang PROTECTED.
        6. Kiểm tra không sinh lệnh trùng lặp và ghi file PHASE8_E2E_RECOVERY_TRACE.json.
        """
        trace = {
            "timestamp": datetime.now(timezone.utc).isoformat(),
            "scenario": "MANDATORY_STATEFUL_E2E_RECOVERY",
            "steps": []
        }

        # Khởi tạo Stateful Fake Exchange
        fake_ex = StatefulFakeExchange(name="binance", environment="testnet", market_type="futures")

        client_order_id = "BOT_BI_BTCUSDT_B_1799000000_e2e01"
        symbol = "BTC/USDT"
        side = "BUY"
        qty = 0.5
        sl_price = 48000.0
        tp_price = 55000.0

        # STEP 1: Submit Entry Intent & Persist
        intent = self.exec_mgr.record_intent(
            client_order_id=client_order_id,
            exchange="binance",
            symbol=symbol,
            side=side,
            quantity=qty,
            environment="testnet",
            market_type="futures",
            account_id="primary",
            strategy="TREND_LONG",
            stop_loss=sl_price,
            take_profit=tp_price,
            price_hint=50000.0,
            state=PositionLifecycleState.INTENT_CREATED.value
        )
        self.assertEqual(intent.state, PositionLifecycleState.INTENT_CREATED.value)
        intent_state_str = intent.state.value if hasattr(intent.state, "value") else str(intent.state)
        trace["steps"].append({"step": 1, "action": "CREATE_INTENT", "client_order_id": client_order_id, "state": intent_state_str})

        # STEP 2: Sàn giả lập nhận lệnh và khớp thực tế
        fake_order = fake_ex.create_market_buy_order(symbol, qty, {"clientOrderId": client_order_id})
        self.assertEqual(fake_ex.entry_orders_submitted, 1)
        self.assertIn(symbol, fake_ex.positions)
        self.assertEqual(fake_ex.positions[symbol].quantity, 0.5)
        # Ban đầu trên sàn KHÔNG có lệnh SL/TP
        self.assertIsNone(fake_ex.positions[symbol].stop_loss)
        self.assertEqual(len(fake_ex.open_orders), 0)
        trace["steps"].append({
            "step": 2,
            "action": "EXCHANGE_FILLED_ORDER",
            "exchange_order_id": fake_order["id"],
            "position_created": True,
            "initial_sl_absent": True
        })

        # STEP 3: Mô phỏng lỗi giao tiếp (Timeout) khi bot cố tra cứu kết quả
        self.exec_mgr.update_intent_state(
            client_order_id=client_order_id,
            state=PositionLifecycleState.EXECUTION_UNKNOWN,
            environment="testnet",
            details={"error": "Connection timeout after order submission"}
        )
        kill_switch.trigger(
            trigger_code=KillSwitchTrigger.DUPLICATE_ORDER,
            severity=Severity.CRITICAL,
            reason="Timeout on entry order execution"
        )
        self.assertEqual(kill_switch.state, GlobalTradingState.RECOVERY_REQUIRED)
        trace["steps"].append({"step": 3, "action": "SIMULATE_TIMEOUT", "state": "EXECUTION_UNKNOWN", "kill_switch": kill_switch.state.value})

        # STEP 4: Bot Crash & Restart -> Xóa toàn bộ managers trong RAM, tạo lại từ đĩa
        del self.exec_mgr
        fresh_exec_mgr = DurableExecutionManager(storage_dir=self.temp_dir)
        reloaded_intents = fresh_exec_mgr.get_pending_or_unprotected_intents(environment="testnet")
        self.assertEqual(len(reloaded_intents), 1)
        self.assertEqual(reloaded_intents[0].client_order_id, client_order_id)
        trace["steps"].append({"step": 4, "action": "RELOAD_FROM_DISK", "reloaded_intent_count": len(reloaded_intents)})

        # STEP 5: Thực hiện Phục hồi Thực tế (Actual Startup Recovery)
        # Kết nối client và multi_exchange_trader với Fake Exchange
        def fake_get_client(exchange_name, environment="testnet", market_type="futures", account_id="primary"):
            return fake_ex

        def fake_fetch_pos(exchange_name, environment="testnet", market_type="futures", account_id="primary"):
            return ExchangeFetchResult(
                success=True,
                status=FetchStatus.SUCCESS,
                data=fake_ex.fetch_positions(),
                exchange=exchange_name,
                market_type=market_type,
                environment=environment,
                account_id=account_id,
                fetched_at=datetime.now(timezone.utc),
                snapshot_coverage=build_complete_snapshot_coverage(exchange_name, market_type, environment, account_id, snapshot_kind="positions"),
            )

        def fake_fetch_open_orders(exchange_name, symbol=None, environment="testnet", market_type="futures", account_id="primary"):
            raw_orders = fake_ex.fetch_open_orders(symbol=symbol)
            order_objs = []
            for o in raw_orders:
                order_objs.append(ExchangeOrder(
                    id=o["id"],
                    symbol=o["symbol"],
                    type=o["type"],
                    side=o["side"],
                    amount=o["amount"],
                    price=o["price"],
                    stop_price=o.get("stop_price"),
                    status=o["status"],
                    client_order_id=o.get("client_order_id"),
                    exchange=exchange_name,
                    position_side=o.get("position_side", "BOTH"),
                    is_reduce_only=o.get("is_reduce_only", True),
                ))
            return ExchangeFetchResult(
                success=True,
                status=FetchStatus.SUCCESS,
                data=order_objs,
                exchange=exchange_name,
                market_type=market_type,
                environment=environment,
                account_id=account_id,
                fetched_at=datetime.now(timezone.utc),
                snapshot_coverage=build_complete_snapshot_coverage(exchange_name, market_type, environment, account_id, snapshot_kind="open_orders"),
            )

        def fake_place_sl(exchange_name, symbol, stop_price, quantity, position_side="LONG", **kwargs):
            return fake_ex.place_stop_loss(symbol, stop_price, quantity, position_side)

        def fake_place_tp(exchange_name, symbol, take_profit_price, quantity, position_side="LONG", **kwargs):
            return fake_ex.place_take_profit(symbol, take_profit_price, quantity, position_side)

        recovery_mgr = CrashRecoveryManager(execution_manager=fresh_exec_mgr)

        with patch("multi_exchange_trader.get_exchange_client", side_effect=fake_get_client), \
             patch("multi_exchange_trader.fetch_exchange_positions", side_effect=fake_fetch_pos), \
             patch("multi_exchange_trader.fetch_exchange_open_orders", side_effect=fake_fetch_open_orders), \
             patch("multi_exchange_trader.place_native_stop_loss", side_effect=fake_place_sl), \
             patch("multi_exchange_trader.place_native_take_profit", side_effect=fake_place_tp):

            trades_file = os.path.join(self.testnet_dir, "paper_trades.json")
            ok, errors = recovery_mgr.recover_unresolved_execution_intents(
                environment="testnet",
                local_trades_file=trades_file
            )

        # STEP 6: Assertions & Evidence Trace
        self.assertTrue(ok, f"Recovery failed with errors: {errors}")
        self.assertEqual(len(errors), 0)

        # 6.1 Check No Duplicate Orders
        self.assertEqual(fake_ex.entry_orders_submitted, 1, "Duplicate entry orders submitted!")
        self.assertEqual(fake_ex.sl_orders_submitted, 1, "More than 1 SL order submitted!")
        self.assertEqual(fake_ex.tp_orders_submitted, 1, "More than 1 TP order submitted!")

        # 6.2 Check Exchange State Mutations
        self.assertEqual(fake_ex.positions[symbol].stop_loss, 48000.0)
        self.assertEqual(fake_ex.positions[symbol].take_profit, 55000.0)
        self.assertEqual(len(fake_ex.open_orders), 2, "Expected 2 protective orders in exchange state")

        # 6.3 Check Final Durable State
        recovered_intent = fresh_exec_mgr.get_intent(client_order_id, environment="testnet")
        self.assertIsNotNone(recovered_intent)
        recovered_state_str = recovered_intent.state.value if hasattr(recovered_intent.state, "value") else str(recovered_intent.state)
        self.assertEqual(recovered_state_str, PositionLifecycleState.PROTECTED.value)
        self.assertEqual(recovered_intent.filled_quantity, 0.5)

        trace["steps"].append({
            "step": 6,
            "action": "ASSERTIONS_PASSED",
            "entry_orders_submitted": fake_ex.entry_orders_submitted,
            "sl_orders_submitted": fake_ex.sl_orders_submitted,
            "tp_orders_submitted": fake_ex.tp_orders_submitted,
            "position_stop_loss": fake_ex.positions[symbol].stop_loss,
            "position_take_profit": fake_ex.positions[symbol].take_profit,
            "final_intent_state": recovered_state_str,
            "protection_verified": True
        })

        # Save Trace Artifact
        trace_file = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "PHASE8_E2E_RECOVERY_TRACE.json")
        with open(trace_file, "w", encoding="utf-8") as f:
            json.dump(trace, f, indent=2)

    # ==========================================================================
    # 5. NEGATIVE RECOVERY SCENARIOS & REPEATED RECOVERY (IDEMPOTENCY)
    # ==========================================================================
    def test_22_recovery_position_fetch_timeout_keeps_recovery_required(self):
        """If exchange position fetch times out during recovery, protective order is NOT placed."""
        fake_ex = StatefulFakeExchange()
        fake_order = fake_ex.create_market_buy_order("BTC/USDT", 0.5, {"clientOrderId": "CID_NEG_1"})

        intent = self.exec_mgr.record_intent(
            client_order_id="CID_NEG_1",
            exchange="binance",
            symbol="BTC/USDT",
            side="BUY",
            quantity=0.5,
            environment="testnet",
            stop_loss=48000.0
        )
        self.exec_mgr.update_intent_state("CID_NEG_1", PositionLifecycleState.EXECUTION_UNKNOWN, environment="testnet")

        # Simulate position fetch timeout
        def fake_fetch_pos_error(*args, **kwargs):
            return ExchangeFetchResult(success=False, status=FetchStatus.ERROR, error_code="TIMEOUT", error_message="Timeout")

        recovery_mgr = CrashRecoveryManager(execution_manager=self.exec_mgr)
        with patch("multi_exchange_trader.get_exchange_client", return_value=fake_ex), \
             patch("multi_exchange_trader.fetch_exchange_positions", side_effect=fake_fetch_pos_error), \
             patch("multi_exchange_trader.place_native_stop_loss") as mock_sl:

            ok, errors = recovery_mgr.recover_unresolved_execution_intents(environment="testnet")

        self.assertFalse(ok)
        mock_sl.assert_not_called()
        recovered_intent = self.exec_mgr.get_intent("CID_NEG_1", environment="testnet")
        self.assertEqual(recovered_intent.state, PositionLifecycleState.RECOVERY_REQUIRED)

    def test_23_recovery_repeated_twice_is_strictly_idempotent(self):
        """Running recovery twice in succession does not create duplicate protective orders."""
        fake_ex = StatefulFakeExchange()
        fake_ex.create_market_buy_order("BTC/USDT", 0.5, {"clientOrderId": "CID_IDEMP"})

        self.exec_mgr.record_intent(
            client_order_id="CID_IDEMP",
            exchange="binance",
            symbol="BTC/USDT",
            side="BUY",
            quantity=0.5,
            environment="testnet",
            stop_loss=48000.0,
            take_profit=55000.0
        )
        self.exec_mgr.update_intent_state("CID_IDEMP", PositionLifecycleState.EXECUTION_UNKNOWN, environment="testnet")

        def fake_fetch_pos(*args, **kwargs):
            return ExchangeFetchResult(
                success=True,
                status=FetchStatus.SUCCESS,
                data=fake_ex.fetch_positions(),
                exchange="binance",
                market_type="futures",
                environment="testnet",
                account_id="primary",
                fetched_at=datetime.now(timezone.utc),
                snapshot_coverage=build_complete_snapshot_coverage("binance", "futures", "testnet", "primary", snapshot_kind="positions"),
            )

        def fake_fetch_open_orders(*args, **kwargs):
            order_objs = []
            for o in fake_ex.fetch_open_orders():
                order_objs.append(ExchangeOrder(
                    id=o["id"],
                    symbol=o["symbol"],
                    type=o["type"],
                    side=o["side"],
                    amount=o["amount"],
                    price=o["price"],
                    stop_price=o.get("stop_price"),
                    status=o["status"],
                    exchange="binance",
                    position_side=o.get("position_side", "BOTH"),
                    is_reduce_only=o.get("is_reduce_only", True),
                ))
            return ExchangeFetchResult(
                success=True, status=FetchStatus.SUCCESS, data=order_objs,
                exchange="binance", market_type="futures", environment="testnet", account_id="primary",
                fetched_at=datetime.now(timezone.utc),
                snapshot_coverage=build_complete_snapshot_coverage("binance", "futures", "testnet", "primary", snapshot_kind="open_orders"),
            )

        recovery_mgr = CrashRecoveryManager(execution_manager=self.exec_mgr)

        with patch("multi_exchange_trader.get_exchange_client", return_value=fake_ex), \
             patch("multi_exchange_trader.fetch_exchange_positions", side_effect=fake_fetch_pos), \
             patch("multi_exchange_trader.fetch_exchange_open_orders", side_effect=fake_fetch_open_orders), \
             patch("multi_exchange_trader.place_native_stop_loss", side_effect=fake_ex.place_stop_loss), \
             patch("multi_exchange_trader.place_native_take_profit", side_effect=fake_ex.place_take_profit):

            # First recovery run
            ok1, errors1 = recovery_mgr.recover_unresolved_execution_intents(environment="testnet")
            self.assertTrue(ok1)
            self.assertEqual(fake_ex.sl_orders_submitted, 1)
            self.assertEqual(fake_ex.tp_orders_submitted, 1)

            # Second recovery run
            ok2, errors2 = recovery_mgr.recover_unresolved_execution_intents(environment="testnet")
            self.assertTrue(ok2)
            # Counts must NOT increase!
            self.assertEqual(fake_ex.sl_orders_submitted, 1, "Duplicate SL submitted on 2nd recovery run!")
            self.assertEqual(fake_ex.tp_orders_submitted, 1, "Duplicate TP submitted on 2nd recovery run!")

    # ==========================================================================
    # 6. STARTUP AUTHORIZATION SAFETY & INITIALIZATION GATE
    # ==========================================================================
    @patch("multi_exchange_trader.fetch_exchange_positions")
    def test_24_startup_authorization_missing_marker_with_active_exchange_positions_blocks_fresh_init(self, mock_fetch):
        """Missing local marker does not prove fresh account if exchange has active open positions."""
        empty_dir = os.path.join(self.temp_dir, "empty_env_testnet")
        os.makedirs(empty_dir, exist_ok=True)

        active_pos = ExchangePosition(symbol="BTC/USDT", side="LONG", quantity=1.0, entry_price=50000.0, exchange="binance")
        mock_fetch.return_value = ExchangeFetchResult(
            success=True,
            status=FetchStatus.SUCCESS,
            data=[active_pos],
            fetched_at=datetime.now(timezone.utc)
        )

        # With verify_exchange=True
        is_fresh = is_first_time_initialization("testnet", data_dir=self.temp_dir, verify_exchange=True)
        self.assertFalse(is_fresh, "Account with active exchange positions was falsely approved as fresh initialization!")


if __name__ == "__main__":
    unittest.main()
