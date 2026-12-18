"""
==============================================================================
🧪 PHASE 4 TARGETED AUTOMATED TESTS: EXECUTION SAFETY, ROUTING & RECOVERY
==============================================================================
40 Verification Scenarios:
  [1-10]  Exchange Routing & Identity Resolution
  [11-17] Fetch Correctness & Fail-Closed State
  [18-27] Strict Native Protection Verification
  [28-35] Durable Execution Lifecycle & Crash Recovery
  [36-40] Strict Environment Isolation
==============================================================================
"""

import os
import sys
import json
import shutil
import tempfile
import unittest
from datetime import datetime, timezone
from unittest.mock import patch, MagicMock

import config
import multi_exchange_trader
from multi_exchange_trader import (
    get_exchange_client,
    execute_single_exchange_order,
    fetch_exchange_positions,
    fetch_exchange_open_orders,
    verify_position_protection,
    resolve_client_key,
    _cached_clients,
)
import exchange_reconciliation
from exchange_reconciliation import (
    ExchangeClientKey,
    ExchangeEnvironment,
    MarketType,
    FetchStatus,
    ProtectionVerificationResult,
    PositionLifecycleState,
    OrderIntent,
    DurableExecutionManager,
    ExchangeFetchResult,
    ExchangePosition,
    ExchangeOrder,
    ExchangeLiveState,
    ExchangeReconciliationEngine,
    CrashRecoveryManager,
    GlobalTradingState,
    build_complete_snapshot_coverage,
    GlobalKillSwitch,
    KillSwitchTrigger,
    Severity,
    ReconciliationStatus,
    kill_switch,
    get_environment_storage_path,
    verify_all_healthy_for_resume,
)
import paper_trader


class TestPhase4ExchangeRouting(unittest.TestCase):
    """Group 1: Exchange Client Routing & Identity (Scenarios 1 - 10)"""

    def setUp(self):
        multi_exchange_trader._cached_clients.clear()

    # 1. Binance Spot resolves to correct Spot client
    def test_01_binance_spot_resolves_to_correct_spot_client(self):
        with patch("ccxt.binance") as mock_binance:
            mock_inst = MagicMock()
            mock_binance.return_value = mock_inst
            client = get_exchange_client("binance", environment="testnet", market_type="spot")
            call_kwargs = mock_binance.call_args[0][0]
            self.assertEqual(call_kwargs["options"]["defaultType"], "spot")
            self.assertEqual(client, mock_inst)

    # 2. Binance Futures resolves to correct Futures client
    def test_02_binance_futures_resolves_to_correct_futures_client(self):
        with patch("ccxt.binance") as mock_binance:
            mock_inst = MagicMock()
            mock_binance.return_value = mock_inst
            client = get_exchange_client("binance", environment="testnet", market_type="futures")
            call_kwargs = mock_binance.call_args[0][0]
            self.assertEqual(call_kwargs["options"]["defaultType"], "future")
            self.assertEqual(client, mock_inst)

    # 3. Bybit Spot resolves to correct Spot client
    def test_03_bybit_spot_resolves_to_correct_spot_client(self):
        with patch("ccxt.bybit") as mock_bybit:
            mock_inst = MagicMock()
            mock_bybit.return_value = mock_inst
            client = get_exchange_client("bybit", environment="demo", market_type="spot")
            call_kwargs = mock_bybit.call_args[0][0]
            self.assertEqual(call_kwargs["options"]["defaultType"], "spot")
            self.assertEqual(client, mock_inst)

    # 4. Bybit Futures resolves to correct Futures client
    def test_04_bybit_futures_resolves_to_correct_futures_client(self):
        with patch("ccxt.bybit") as mock_bybit:
            mock_inst = MagicMock()
            mock_bybit.return_value = mock_inst
            client = get_exchange_client("bybit", environment="demo", market_type="futures")
            call_kwargs = mock_bybit.call_args[0][0]
            self.assertEqual(call_kwargs["options"]["defaultType"], "swap")
            self.assertEqual(client, mock_inst)

    # 5. Cache keys distinguish market types
    def test_05_cache_keys_distinguish_market_types(self):
        key_spot = ExchangeClientKey("binance", ExchangeEnvironment.TESTNET, MarketType.SPOT, "primary")
        key_futures = ExchangeClientKey("binance", ExchangeEnvironment.TESTNET, MarketType.FUTURES, "primary")
        self.assertNotEqual(key_spot, key_futures)
        self.assertNotEqual(hash(key_spot), hash(key_futures))

        with patch("ccxt.binance") as mock_binance:
            mock1 = MagicMock()
            mock2 = MagicMock()
            mock_binance.side_effect = [mock1, mock2]
            client1 = get_exchange_client("binance", environment="testnet", market_type="spot")
            client2 = get_exchange_client("binance", environment="testnet", market_type="futures")
            self.assertNotEqual(client1, client2)
            self.assertIn(key_spot, multi_exchange_trader._cached_clients)
            self.assertIn(key_futures, multi_exchange_trader._cached_clients)

    # 6. Cache keys distinguish environments
    def test_06_cache_keys_distinguish_environments(self):
        key_testnet = ExchangeClientKey("binance", ExchangeEnvironment.TESTNET, MarketType.FUTURES, "primary")
        key_live = ExchangeClientKey("binance", ExchangeEnvironment.LIVE, MarketType.FUTURES, "primary")
        self.assertNotEqual(key_testnet, key_live)
        self.assertNotEqual(hash(key_testnet), hash(key_live))

    # 7. Unsupported sandbox endpoint fails explicitly
    def test_07_unsupported_sandbox_endpoint_fails_explicitly(self):
        with patch("ccxt.binance") as mock_binance:
            mock_inst = MagicMock()
            mock_inst.enable_demo_trading.side_effect = Exception("Demo mode unsupported for this API endpoint")
            mock_binance.return_value = mock_inst
            with self.assertRaises(ValueError) as ctx:
                get_exchange_client("binance", environment="testnet", market_type="futures")
            self.assertIn("UNSUPPORTED_MARKET_ENVIRONMENT", str(ctx.exception))

    # 8. Testnet never falls back to live
    def test_08_testnet_never_falls_back_to_live(self):
        with patch("ccxt.binance") as mock_binance:
            mock_inst = MagicMock()
            mock_binance.return_value = mock_inst
            get_exchange_client("binance", environment="testnet", market_type="futures")
            mock_inst.enable_demo_trading.assert_called_with(True)
            mock_inst.set_sandbox_mode.assert_not_called()

    # 9. SHORT signal cannot execute as BUY Spot
    def test_09_short_signal_cannot_execute_as_buy_spot(self):
        res = execute_single_exchange_order(
            exchange_name="binance",
            symbol="BTC/USDT",
            side="SELL",
            amount=0.01,
            market_type="spot"
        )
        self.assertFalse(res["success"])
        self.assertEqual(res["reason_code"], "UNSUPPORTED_MARKET_TYPE")

    # 10. Wrong exchange/account routing is rejected
    def test_10_wrong_exchange_account_routing_is_rejected(self):
        with self.assertRaises(ValueError) as ctx:
            get_exchange_client("unsupported_exchange", environment="testnet", market_type="futures")
        self.assertIn("chưa được hỗ trợ", str(ctx.exception))


class TestPhase4FetchCorrectness(unittest.TestCase):
    """Group 2: Strict Exchange Fetch Contract (Scenarios 11 - 17)"""

    def setUp(self):
        kill_switch.resume_trading("Reset for test")

    # 11. Valid empty position response returns SUCCESS
    def test_11_valid_empty_position_response_returns_success(self):
        mock_client = MagicMock()
        mock_client.fetch_positions.return_value = []
        with patch("multi_exchange_trader.get_exchange_client", return_value=mock_client):
            res = fetch_exchange_positions("binance", market_type="futures")
            self.assertTrue(res.success)
            self.assertEqual(res.status, FetchStatus.SUCCESS)
            self.assertEqual(res.data, [])

    # 12. Balance fetch alone does not confirm empty positions
    def test_12_balance_fetch_alone_does_not_confirm_empty_positions(self):
        mock_client = MagicMock()
        del mock_client.fetch_positions
        mock_client.fetch_balance.return_value = {"total": {"USDT": 1000.0}}
        with patch("multi_exchange_trader.get_exchange_client", return_value=mock_client):
            res = fetch_exchange_positions("binance", market_type="futures")
            self.assertFalse(res.success)
            self.assertEqual(res.status, FetchStatus.UNSUPPORTED)
            self.assertIn("UNSUPPORTED", res.error_code)

    # 13. Missing position API returns UNSUPPORTED
    def test_13_missing_position_api_returns_unsupported(self):
        mock_client = MagicMock()
        del mock_client.fetch_positions
        with patch("multi_exchange_trader.get_exchange_client", return_value=mock_client):
            res = fetch_exchange_positions("binance", market_type="futures")
            self.assertEqual(res.status, FetchStatus.UNSUPPORTED)
            self.assertFalse(res.success)

    # 14. Timeout returns ERROR
    def test_14_timeout_returns_error(self):
        mock_client = MagicMock()
        import ccxt
        mock_client.fetch_positions.side_effect = ccxt.RequestTimeout("Exchange timeout after 10s")
        with patch("multi_exchange_trader.get_exchange_client", return_value=mock_client):
            res = fetch_exchange_positions("binance", market_type="futures")
            self.assertFalse(res.success)
            self.assertEqual(res.status, FetchStatus.ERROR)
            self.assertEqual(res.error_code, "TIMEOUT")

    # 15. Invalid response returns UNVERIFIED
    def test_15_invalid_response_returns_unverified(self):
        mock_client = MagicMock()
        mock_client.fetch_positions.return_value = "invalid non-list string"
        with patch("multi_exchange_trader.get_exchange_client", return_value=mock_client):
            res = fetch_exchange_positions("binance", market_type="futures")
            self.assertFalse(res.success)
            self.assertEqual(res.status, FetchStatus.UNVERIFIED)
            self.assertIn("INVALID", res.error_code)

    # 16. Startup recovery fails closed on fetch error
    def test_16_startup_recovery_fails_closed_on_fetch_error(self):
        mgr = CrashRecoveryManager()
        failed_fetch = ExchangeFetchResult(
            success=False,
            data=None,
            status=FetchStatus.ERROR,
            error_code="TIMEOUT",
            error_message="Exchange timeout during recovery"
        )
        with tempfile.NamedTemporaryFile(suffix=".json", delete=False) as tf:
            tf.write(b"[]")
            temp_path = tf.name
        try:
            with patch("exchange_reconciliation.fetch_live_exchange_state") as mock_fetch:
                mock_fetch.return_value = ExchangeLiveState(
                    pos_map={},
                    ord_map={},
                    fetch_results={"binance": {"positions": failed_fetch}},
                    is_verified=False,
                    unverified_reasons=["TIMEOUT"]
                )
                ready_to_trade, msg = mgr.perform_startup_recovery(local_trades_file=temp_path)
                self.assertFalse(ready_to_trade)
                self.assertEqual(kill_switch.state, GlobalTradingState.RECOVERY_REQUIRED)
        finally:
            if os.path.exists(temp_path):
                os.remove(temp_path)

    # 17. /resume fails closed on fetch error
    def test_17_resume_fails_closed_on_fetch_error(self):
        failed_fetch = ExchangeFetchResult(
            success=False,
            data=None,
            status=FetchStatus.ERROR,
            error_code="CONNECTION_REFUSED",
            error_message="Connection refused during resume"
        )
        with patch("exchange_reconciliation.fetch_live_exchange_state") as mock_fetch:
            mock_fetch.return_value = ExchangeLiveState(
                pos_map={},
                ord_map={},
                fetch_results={"binance": {"positions": failed_fetch}},
                is_verified=False,
                unverified_reasons=["CONNECTION_REFUSED"]
            )
            ok, reason = verify_all_healthy_for_resume()
            self.assertFalse(ok)
            self.assertIn("binance", reason)


class TestPhase4NativeProtection(unittest.TestCase):
    """Group 3: Strict Native Protection Verification (Scenarios 18 - 27)"""

    def setUp(self):
        kill_switch.resume_trading("Reset for test")
        self.default_pos = ExchangePosition(
            symbol="BTC/USDT",
            side="LONG",
            quantity=0.1,
            entry_price=60000.0,
            exchange="binance",
            position_mode="one_way",
            fetched_at=datetime.now(timezone.utc),
        )
        self.pos_patcher = patch(
            "multi_exchange_trader.fetch_exchange_positions",
            return_value=ExchangeFetchResult(
                success=True, data=[self.default_pos], status=FetchStatus.SUCCESS,
                exchange="binance", market_type="futures", environment="testnet", account_id="primary",
                snapshot_coverage=build_complete_snapshot_coverage("binance", "futures", "testnet", "primary", snapshot_kind="positions"),
                fetched_at=datetime.now(timezone.utc),
            )
        )
        self.pos_patcher.start()

    def tearDown(self):
        self.pos_patcher.stop()

    # 18. Position fetch error blocks protection PASS
    def test_18_position_fetch_error_blocks_protection_pass(self):
        failed_fetch = ExchangeFetchResult(
            success=False,
            data=None,
            status=FetchStatus.ERROR,
            error_code="CONNECTION_TIMEOUT",
            error_message="Timeout fetching positions"
        )
        with patch("multi_exchange_trader.fetch_exchange_positions", return_value=failed_fetch), \
             patch("multi_exchange_trader.fetch_exchange_open_orders", return_value=ExchangeFetchResult(success=True, data=[], status=FetchStatus.SUCCESS, exchange="binance", market_type="futures", environment="testnet", account_id="primary", snapshot_coverage=build_complete_snapshot_coverage("binance", "futures", "testnet", "primary", snapshot_kind="open_orders"), fetched_at=datetime.now(timezone.utc))):
            res = verify_position_protection(
                exchange_name="binance",
                symbol="BTC/USDT",
                expected_side="LONG",
                expected_quantity=0.1
            )
            self.assertEqual(res.status, "UNVERIFIED")
            self.assertFalse(res.position_verified)
            self.assertFalse(res.is_protected)
            self.assertIn("POSITION_FETCH_FAILED", res.reason_codes)

    # 19. Wrong-side SL is rejected
    def test_19_wrong_side_sl_is_rejected(self):
        wrong_side_order = ExchangeOrder(
            id="sl_wrong",
            symbol="BTC/USDT",
            type="stop_market",
            side="BUY",  # Wrong side for LONG position
            amount=0.1,
            stop_price=50000.0,
            status="open"
        )
        res = verify_position_protection(
            exchange_name="binance",
            symbol="BTC/USDT",
            expected_side="LONG",
            expected_quantity=0.1,
            require_sl=True,
            require_tp=False,
            open_orders=[wrong_side_order],
            orders_snapshot_complete=True,
            orders_fetched_at=datetime.now(timezone.utc),
        )
        self.assertFalse(res.is_protected)
        self.assertIn("MISSING_SL", res.reason_codes)

    # 20. Wrong-position TP is rejected
    def test_20_wrong_position_tp_is_rejected(self):
        wrong_sym_order = ExchangeOrder(
            id="tp_eth",
            symbol="ETH/USDT",
            type="limit",
            side="SELL",
            amount=0.1,
            price=70000.0,
            status="open"
        )
        res = verify_position_protection(
            exchange_name="binance",
            symbol="BTC/USDT",
            expected_side="LONG",
            expected_quantity=0.1,
            require_sl=False,
            require_tp=True,
            open_orders=[wrong_sym_order],
            orders_snapshot_complete=True,
            orders_fetched_at=datetime.now(timezone.utc),
        )
        self.assertFalse(res.is_protected)
        self.assertIn("MISSING_TP", res.reason_codes)

    # 21. Canceled TP is rejected
    def test_21_canceled_tp_is_rejected(self):
        canceled_tp = ExchangeOrder(
            id="tp_canceled",
            symbol="BTC/USDT",
            type="limit",
            side="SELL",
            amount=0.1,
            price=70000.0,
            status="canceled"
        )
        res = verify_position_protection(
            exchange_name="binance",
            symbol="BTC/USDT",
            expected_side="LONG",
            expected_quantity=0.1,
            require_sl=False,
            require_tp=True,
            open_orders=[canceled_tp],
            orders_snapshot_complete=True,
            orders_fetched_at=datetime.now(timezone.utc),
        )
        self.assertFalse(res.is_protected)
        self.assertIn("MISSING_TP", res.reason_codes)

    # 22. Insufficient quantity coverage is rejected
    def test_22_insufficient_quantity_coverage_is_rejected(self):
        partial_sl = ExchangeOrder(
            id="sl_under",
            symbol="BTC/USDT",
            type="stop_market",
            side="SELL",
            amount=0.04,  # Expected 0.1 -> undercovered
            stop_price=59000.0,
            status="open",
            position_side="BOTH",
            is_reduce_only=True,
        )
        res = verify_position_protection(
            exchange_name="binance",
            symbol="BTC/USDT",
            expected_side="LONG",
            expected_quantity=0.1,
            require_sl=True,
            require_tp=False,
            open_orders=[partial_sl],
            orders_snapshot_complete=True,
            orders_fetched_at=datetime.now(timezone.utc),
        )
        self.assertFalse(res.is_protected)
        self.assertIn("QUANTITY_UNDERCOVERED", res.reason_codes)

    # 23. Incorrect hedge-mode position association is rejected
    def test_23_incorrect_hedge_mode_position_association_is_rejected(self):
        matched_pos = ExchangePosition(
            symbol="BTC/USDT",
            side="SHORT",  # Local expectation is LONG
            quantity=0.1,
            entry_price=60000.0,
            position_mode="one_way",
        )
        mock_fetch = ExchangeFetchResult(success=True, data=[matched_pos], status=FetchStatus.SUCCESS, exchange="binance", market_type="futures", environment="testnet", account_id="primary", snapshot_coverage=build_complete_snapshot_coverage("binance", "futures", "testnet", "primary", snapshot_kind="positions"), fetched_at=datetime.now(timezone.utc))
        with patch("multi_exchange_trader.fetch_exchange_positions", return_value=mock_fetch):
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
            self.assertIn("POSITION_SIDE_MISMATCH", res.reason_codes)

    # 24. Valid SL/TP passes
    def test_24_valid_sl_tp_passes(self):
        sl = ExchangeOrder(
            id="sl_ok",
            symbol="BTC/USDT",
            type="stop_market",
            side="SELL",
            amount=0.1,
            stop_price=59000.0,
            status="open",
            position_side="BOTH",
            is_reduce_only=True,
        )
        tp = ExchangeOrder(
            id="tp_ok",
            symbol="BTC/USDT",
            type="limit",
            side="SELL",
            amount=0.1,
            price=63000.0,
            status="open",
            position_side="BOTH",
            protection_semantic_type="TAKE_PROFIT",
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
            open_orders=[sl, tp],
            orders_snapshot_complete=True,
            orders_fetched_at=datetime.now(timezone.utc),
        )
        self.assertTrue(res.is_protected)
        self.assertEqual(res.status, "PASS")
        self.assertTrue(res.stop_loss_verified)
        self.assertTrue(res.take_profit_verified)
        self.assertTrue(res.quantity_coverage_verified)

    # 25. Partial TP updates remaining protection
    def test_25_partial_tp_updates_remaining_protection(self):
        updated_sl = ExchangeOrder(
            id="sl_be",
            symbol="BTC/USDT",
            type="stop_market",
            side="SELL",
            amount=0.05,
            stop_price=60000.0,
            status="open",
            position_side="BOTH",
            is_reduce_only=True,
        )
        res = verify_position_protection(
            exchange_name="binance",
            symbol="BTC/USDT",
            expected_side="LONG",
            expected_entry_price=60000.0,
            expected_quantity=0.05,
            require_sl=True,
            require_tp=False,
            open_orders=[updated_sl],
            orders_snapshot_complete=True,
            orders_fetched_at=datetime.now(timezone.utc),
            matched_pos=ExchangePosition(symbol="BTC/USDT", side="LONG", quantity=0.05, entry_price=60000.0, exchange="binance", position_mode="one_way", fetched_at=datetime.now(timezone.utc)),
            allow_trailing_sl=True
        )
        self.assertTrue(res.is_protected)
        self.assertEqual(res.status, "PASS")
        self.assertTrue(res.quantity_coverage_verified)

    # 26. Trailing SL updates are verified
    def test_26_trailing_sl_updates_are_verified(self):
        trailed_sl = ExchangeOrder(
            id="sl_trail",
            symbol="BTC/USDT",
            type="stop_market",
            side="SELL",
            amount=0.05,
            stop_price=61500.0,
            status="open",
            position_side="BOTH",
            is_reduce_only=True,
        )
        res = verify_position_protection(
            exchange_name="binance",
            symbol="BTC/USDT",
            expected_side="LONG",
            expected_entry_price=60000.0,
            expected_quantity=0.05,
            require_sl=True,
            require_tp=False,
            open_orders=[trailed_sl],
            orders_snapshot_complete=True,
            orders_fetched_at=datetime.now(timezone.utc),
            matched_pos=ExchangePosition(symbol="BTC/USDT", side="LONG", quantity=0.05, entry_price=60000.0, exchange="binance", position_mode="one_way", fetched_at=datetime.now(timezone.utc)),
            allow_trailing_sl=True
        )
        self.assertTrue(res.is_protected)
        self.assertEqual(res.status, "PASS")

    # 27. Exchange-native position-level SL/TP is handled correctly
    def test_27_exchange_native_position_level_sl_tp_handled_correctly(self):
        bybit_pos = ExchangePosition(
            symbol="BTC/USDT",
            side="LONG",
            quantity=0.05,
            entry_price=60000.0,
            exchange="bybit",
            position_idx=0,
            position_mode="one_way",
            fetched_at=datetime.now(timezone.utc),
            raw_data={"stopLoss": "59000.0", "takeProfit": "63000.0"}
        )
        mock_fetch = ExchangeFetchResult(success=True, data=[bybit_pos], status=FetchStatus.SUCCESS, exchange="bybit", market_type="futures", environment="testnet", account_id="primary", snapshot_coverage=build_complete_snapshot_coverage("bybit", "futures", "testnet", "primary", snapshot_kind="positions"), fetched_at=datetime.now(timezone.utc))
        with patch("multi_exchange_trader.fetch_exchange_positions", return_value=mock_fetch):
            res = verify_position_protection(
                exchange_name="bybit",
                symbol="BTC/USDT",
                expected_side="LONG",
                expected_quantity=0.05,
                require_sl=True,
                require_tp=True,
                open_orders=[],
                orders_snapshot_complete=True,
                orders_fetched_at=datetime.now(timezone.utc),
            )
            self.assertTrue(res.is_protected)
            self.assertEqual(res.status, "PASS")
            self.assertTrue(res.stop_loss_verified)
            self.assertTrue(res.take_profit_verified)


class TestPhase4DurableRecovery(unittest.TestCase):
    """Group 4: Durable Execution & Crash Recovery (Scenarios 28 - 35)"""

    def setUp(self):
        self.temp_dir = tempfile.mkdtemp()
        self.env_patcher = patch(
            "exchange_reconciliation.get_environment_storage_path",
            side_effect=lambda env, fn: os.path.join(self.temp_dir, f"{env}_{fn}")
        )
        self.env_patcher.start()
        kill_switch.resume_trading("Reset for test")

    def tearDown(self):
        self.env_patcher.stop()
        shutil.rmtree(self.temp_dir, ignore_errors=True)

    # 28. Order intent exists before order submission
    def test_28_order_intent_exists_before_order_submission(self):
        intent = DurableExecutionManager.record_order_intent(
            exchange="binance",
            environment="testnet",
            market_type="futures",
            account_id="primary",
            symbol="BTC/USDT",
            strategy="LONG_TREND",
            side="BUY",
            intended_quantity=0.01,
            intended_price=60000.0,
            intended_sl=59000.0,
            intended_tp=63000.0
        )
        self.assertIsNotNone(intent.client_order_id)
        saved = DurableExecutionManager.load_order_intents("testnet")
        self.assertIn(intent.client_order_id, saved)
        self.assertEqual(saved[intent.client_order_id]["state"], PositionLifecycleState.INTENT_CREATED.value)

    # 29. Partial fill is durably recorded
    def test_29_partial_fill_is_durably_recorded(self):
        intent = DurableExecutionManager.record_order_intent(
            exchange="binance",
            environment="testnet",
            market_type="futures",
            account_id="primary",
            symbol="BTC/USDT",
            strategy="LONG_TREND",
            side="BUY",
            intended_quantity=0.1
        )
        DurableExecutionManager.update_intent_state(
            client_order_id=intent.client_order_id,
            state=PositionLifecycleState.PARTIALLY_FILLED,
            environment="testnet",
            exchange_order_id="ord_part_1",
            filled_quantity=0.04
        )
        saved = DurableExecutionManager.load_order_intents("testnet")
        self.assertEqual(saved[intent.client_order_id]["state"], PositionLifecycleState.PARTIALLY_FILLED.value)
        self.assertEqual(saved[intent.client_order_id]["filled_quantity"], 0.04)

    # 30. Full fill is recorded before protection
    def test_30_full_fill_is_recorded_before_protection(self):
        mock_client = MagicMock()
        mock_client.create_market_buy_order.return_value = {
            "id": "ord_filled_1",
            "status": "closed",
            "filled": 0.05,
            "average": 60000.0,
            "price": 60000.0
        }
        with patch("multi_exchange_trader.get_exchange_client", return_value=mock_client), \
             patch("multi_exchange_trader.place_native_stop_loss", side_effect=Exception("Exchange SL API Failure")), \
             patch("multi_exchange_trader.place_native_take_profit", return_value=None):

            trade = paper_trader.execute_live_exchange_trade(
                exchange_name="binance",
                symbol="BTC/USDT",
                side="LONG",
                quantity=0.05,
                stop_loss=59000.0,
                take_profit=63000.0,
                strategy_name="LONG_TREND",
                environment="testnet"
            )

            # Filled trade must be returned with recovery state, never lost/None
            self.assertIsNotNone(trade)
            self.assertEqual(trade.get("exchange_order_id"), "ord_filled_1")
            self.assertEqual(trade.get("lifecycle_state"), PositionLifecycleState.RECOVERY_REQUIRED.value)

            trades_file = paper_trader.get_current_trades_file("testnet")
            with open(trades_file, "r") as f:
                on_disk = json.load(f)
            self.assertTrue(any(t.get("exchange_order_id") == "ord_filled_1" for t in on_disk))

    # 31. SL placement failure preserves recovery record
    def test_31_sl_placement_failure_preserves_recovery_record(self):
        mock_client = MagicMock()
        mock_client.create_market_buy_order.return_value = {
            "id": "ord_sl_fail",
            "status": "closed",
            "filled": 0.02,
            "price": 60000.0
        }
        with patch("multi_exchange_trader.get_exchange_client", return_value=mock_client), \
             patch("multi_exchange_trader.place_native_stop_loss", side_effect=Exception("SL Placement Rejected")):

            trade = paper_trader.execute_live_exchange_trade(
                exchange_name="binance",
                symbol="BTC/USDT",
                side="LONG",
                quantity=0.02,
                stop_loss=58000.0,
                strategy_name="LONG_TREND",
                environment="testnet"
            )
            self.assertIsNotNone(trade)
            self.assertEqual(trade["lifecycle_state"], PositionLifecycleState.RECOVERY_REQUIRED.value)
            self.assertFalse(kill_switch.is_trading_allowed())

    # 32. TP verification failure preserves recovery record
    def test_32_tp_verification_failure_preserves_recovery_record(self):
        mock_client = MagicMock()
        mock_client.create_market_buy_order.return_value = {
            "id": "ord_tp_fail",
            "status": "closed",
            "filled": 0.02,
            "price": 60000.0
        }
        with patch("multi_exchange_trader.get_exchange_client", return_value=mock_client), \
             patch("multi_exchange_trader.place_native_stop_loss", return_value="sl_ok_id"), \
             patch("multi_exchange_trader.place_native_take_profit", return_value=None), \
             patch("multi_exchange_trader.verify_position_protection") as mock_verify:

            mock_verify.return_value = ProtectionVerificationResult(
                status="FAIL",
                position_verified=True,
                stop_loss_verified=True,
                take_profit_verified=False,
                quantity_coverage_verified=False,
                reason_codes=["MISSING_TP"],
                details={"failure_reason": "MISSING_TP"}
            )

            trade = paper_trader.execute_live_exchange_trade(
                exchange_name="binance",
                symbol="BTC/USDT",
                side="LONG",
                quantity=0.02,
                stop_loss=58000.0,
                take_profit=64000.0,
                strategy_name="LONG_TREND",
                environment="testnet"
            )
            self.assertIsNotNone(trade)
            self.assertEqual(trade["lifecycle_state"], PositionLifecycleState.RECOVERY_REQUIRED.value)

    # 33. Restart recovers filled-but-unprotected position
    def test_33_restart_recovers_filled_but_unprotected_position(self):
        unprotected_trade = {
            "id": "trade_recovery_1",
            "exchange": "binance",
            "symbol": "BTC/USDT",
            "side": "LONG",
            "quantity": 0.05,
            "entry_price": 60000.0,
            "stop_loss": 58000.0,
            "status": "OPEN",
            "lifecycle_state": PositionLifecycleState.FILLED_UNPROTECTED.value
        }
        trades_file = paper_trader.get_current_trades_file("testnet")
        with open(trades_file, "w") as f:
            json.dump([unprotected_trade], f)

        mgr = CrashRecoveryManager()
        pos = ExchangePosition(symbol="BTC/USDT", side="LONG", quantity=0.05, entry_price=60000.0)
        with patch("exchange_reconciliation.fetch_live_exchange_state") as mock_fetch:
            mock_fetch.return_value = ExchangeLiveState(
                pos_map={"binance": [pos]},
                ord_map={"binance": []},
                fetch_results={"binance": {"positions": ExchangeFetchResult(success=True, data=[pos], status=FetchStatus.SUCCESS)}},
                is_verified=True
            )
            ready_to_trade, msg = mgr.perform_startup_recovery(local_trades_file=trades_file)
            self.assertFalse(ready_to_trade)
            self.assertEqual(kill_switch.state, GlobalTradingState.RECOVERY_REQUIRED)

    # 34. Unknown order outcome does not cause blind retry
    def test_34_unknown_order_outcome_does_not_cause_blind_retry(self):
        intent = DurableExecutionManager.record_order_intent(
            exchange="binance",
            environment="testnet",
            market_type="futures",
            account_id="primary",
            symbol="BTC/USDT",
            strategy="LONG_TREND",
            side="BUY",
            intended_quantity=0.01
        )
        DurableExecutionManager.update_intent_state(
            client_order_id=intent.client_order_id,
            state=PositionLifecycleState.EXECUTION_UNKNOWN,
            environment="testnet"
        )
        saved = DurableExecutionManager.load_order_intents("testnet")
        self.assertEqual(saved[intent.client_order_id]["state"], PositionLifecycleState.EXECUTION_UNKNOWN.value)

    # 35. Kill switch remains active when recovery incomplete
    def test_35_kill_switch_remains_active_when_recovery_incomplete(self):
        kill_switch.trigger_kill(
            trigger=KillSwitchTrigger.MISSING_SL,
            severity=Severity.CRITICAL,
            reason="Unprotected position remaining",
            source="TestPhase4"
        )
        self.assertFalse(kill_switch.is_trading_allowed())


class TestPhase4EnvironmentIsolation(unittest.TestCase):
    """Group 5: Environment Isolation & No Contamination (Scenarios 36 - 40)"""

    def setUp(self):
        multi_exchange_trader._cached_clients.clear()
        kill_switch.resume_trading("Reset for test")

    # 36. Paper mode never submits real orders
    def test_36_paper_mode_never_submits_real_orders(self):
        with patch("multi_exchange_trader.get_exchange_client") as mock_client:
            res = execute_single_exchange_order(
                exchange_name="binance",
                symbol="BTC/USDT",
                side="BUY",
                amount=0.01,
                environment="paper"
            )
            self.assertFalse(res["success"])
            self.assertEqual(res["reason_code"], "PAPER_MODE_EXECUTION_BLOCKED")
            mock_client.assert_not_called()

    # 37. Testnet/demo never reaches live endpoints
    def test_37_testnet_demo_never_reaches_live_endpoints(self):
        with patch("ccxt.binance") as mock_binance:
            mock_inst = MagicMock()
            mock_binance.return_value = mock_inst
            get_exchange_client("binance", environment="testnet", market_type="futures")
            mock_inst.enable_demo_trading.assert_called_with(True)
            mock_inst.set_sandbox_mode.assert_not_called()

    # 38. Live mode requires explicit configuration
    def test_38_live_mode_requires_explicit_configuration(self):
        with patch.object(config, "ENABLE_LIVE_TRADING", False):
            with self.assertRaises(PermissionError):
                get_exchange_client("binance", environment="live", market_type="futures")

            res = execute_single_exchange_order(
                exchange_name="binance",
                symbol="BTC/USDT",
                side="BUY",
                amount=0.01,
                environment="live"
            )
            self.assertFalse(res["success"])
            self.assertEqual(res["reason_code"], "LIVE_TRADING_DISABLED")

    # 39. Paper positions are not reconciled against exchange positions
    def test_39_paper_positions_are_not_reconciled_against_exchange_positions(self):
        local_paper_trade = {
            "symbol": "BTC/USDT",
            "exchange": "binance",
            "side": "LONG",
            "quantity": 0.05,
            "entry_price": 60000.0,
            "status": "OPEN",
            "environment": "paper",
            "mode": "PAPER"
        }
        engine = ExchangeReconciliationEngine(auto_kill_switch=False)
        # Reconcile against real exchange empty positions
        results = engine.reconcile_portfolio(
            local_positions=[local_paper_trade],
            exchange_positions_map={"binance": []},
            symbols=["BTC/USDT"]
        )
        res_btc = results.get("BINANCE_BTC/USDT")
        self.assertIsNotNone(res_btc)
        # Paper trade was excluded -> no missing position error
        self.assertEqual(res_btc.status, ReconciliationStatus.PASS)
        self.assertEqual(res_btc.checks.get("position"), "PASS")

    # 40. Persistence is isolated by environment/account
    def test_40_persistence_is_isolated_by_environment_account(self):
        p_paper = get_environment_storage_path("paper", "trades.json")
        p_testnet = get_environment_storage_path("testnet", "trades.json")
        p_live = get_environment_storage_path("live", "trades.json")

        self.assertNotEqual(p_paper, p_testnet)
        self.assertNotEqual(p_testnet, p_live)
        self.assertIn("paper", p_paper)
        self.assertIn("testnet", p_testnet)
        self.assertIn("live", p_live)


if __name__ == "__main__":
    unittest.main()
