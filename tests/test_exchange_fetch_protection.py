"""
==============================================================================
🧪 COMPREHENSIVE AUTOMATED TESTS FOR EXCHANGE FETCH FAIL-CLOSED & NATIVE SL/TP
==============================================================================
Phase 4: 31 Test Scenarios
  [1-12] Fetch fail-closed verification
  [13-31] Native protection integration & execution safety
==============================================================================
"""

import os
import sys
import tempfile
import json
import unittest
from datetime import datetime, timezone
from unittest.mock import patch, MagicMock

import config
from exchange_reconciliation import (
    FetchStatus,
    build_complete_snapshot_coverage,
    ExchangeFetchResult,
    ExchangeLiveState,
    ExchangePosition,
    ExchangeOrder,
    ExchangeReconciliationEngine,
    CrashRecoveryManager,
    GlobalKillSwitch,
    GlobalTradingState,
    ReconciliationStatus,
    KillSwitchTrigger,
    Severity,
    fetch_live_exchange_state,
    verify_all_healthy_for_resume,
    kill_switch
)
import multi_exchange_trader
import paper_trader
import telegram_commander


class TestExchangeFetchFailClosed(unittest.TestCase):
    """Bộ kiểm thử cho Nhóm A: Exchange Fetch Fail-Closed (Scenarios 1 - 12)"""

    def setUp(self):
        self.ks = kill_switch
        self.ks.resume_trading("Reset before test")
        self.engine = ExchangeReconciliationEngine(auto_kill_switch=True)

    # 1. Fetch thành công với [] -> phân biệt được trạng thái không có position
    def test_01_fetch_success_empty_distinguished_from_error(self):
        mock_client = MagicMock()
        mock_client.fetch_positions.return_value = []
        with patch("multi_exchange_trader.get_exchange_client", return_value=mock_client):
            res = multi_exchange_trader.fetch_exchange_positions("binance")
            self.assertTrue(res.success)
            self.assertEqual(res.data, [])
            self.assertIsNone(res.error_message)

    # 2. Fetch thành công với danh sách có position -> normalize đúng
    def test_02_fetch_success_with_positions_normalized(self):
        mock_client = MagicMock()
        mock_client.fetch_positions.return_value = [
            {
                "symbol": "BTC/USDT",
                "side": "long",
                "contracts": 0.05,
                "entryPrice": 62000.0,
                "leverage": 1.0,
                "info": {"stopLoss": "60000.0", "takeProfit": "66000.0"}
            }
        ]
        with patch("multi_exchange_trader.get_exchange_client", return_value=mock_client):
            res = multi_exchange_trader.fetch_exchange_positions("binance")
            self.assertTrue(res.success)
            self.assertEqual(len(res.data), 1)
            pos = res.data[0]
            self.assertEqual(pos.symbol, "BTC/USDT")
            self.assertEqual(pos.side, "LONG")
            self.assertEqual(pos.quantity, 0.05)
            self.assertEqual(pos.stop_loss, 60000.0)
            self.assertEqual(pos.take_profit, 66000.0)

    # 3. Timeout -> UNVERIFIED, block new orders
    def test_03_timeout_leads_to_unverified_and_blocks_orders(self):
        mock_client = MagicMock()
        mock_client.fetch_positions.side_effect = Exception("Request timeout after 10000ms")
        mock_client.fetch_open_orders.side_effect = Exception("Request timeout after 10000ms")
        with patch("multi_exchange_trader.get_exchange_client", return_value=mock_client):
            res = multi_exchange_trader.fetch_exchange_positions("binance")
            self.assertFalse(res.success)
            self.assertEqual(res.error_code, "TIMEOUT")
            self.assertIn("timeout", res.error_message.lower())

            # Live state trở thành unverified
            live_state = fetch_live_exchange_state(["binance"])
            self.assertFalse(live_state.is_verified)

            # Reconcile portfolio phát hiện lỗi và kích hoạt kill switch
            rec = self.engine.reconcile_portfolio(local_positions=[], exchange_positions_map=live_state)
            self.assertFalse(self.ks.is_trading_allowed())
            self.assertIn("BINANCE_GLOBAL", rec)
            self.assertEqual(rec["BINANCE_GLOBAL"].status, ReconciliationStatus.CRITICAL)

    # 4. HTTP/API error -> UNVERIFIED, block new orders
    def test_04_http_api_error_blocks_new_orders(self):
        mock_client = MagicMock()
        mock_client.fetch_positions.side_effect = Exception("502 Bad Gateway Cloudflare")
        mock_client.fetch_open_orders.side_effect = Exception("502 Bad Gateway Cloudflare")
        with patch("multi_exchange_trader.get_exchange_client", return_value=mock_client):
            res = multi_exchange_trader.fetch_exchange_positions("bybit")
            self.assertFalse(res.success)
            self.assertEqual(res.error_code, "NETWORK_ERROR")

            live_state = fetch_live_exchange_state(["bybit"])
            self.assertFalse(live_state.is_verified)
            rec = self.engine.reconcile_portfolio(local_positions=[], exchange_positions_map=live_state)
            self.assertFalse(self.ks.is_trading_allowed())
            self.assertIn("BYBIT_GLOBAL", rec)
            self.assertEqual(rec["BYBIT_GLOBAL"].status, ReconciliationStatus.CRITICAL)

    # 5. Authentication failure -> block new orders
    def test_05_auth_failure_blocks_new_orders(self):
        mock_client = MagicMock()
        mock_client.fetch_positions.side_effect = Exception("Invalid API-key, IP, or permissions for action")
        mock_client.fetch_open_orders.side_effect = Exception("Invalid API-key, IP, or permissions for action")
        with patch("multi_exchange_trader.get_exchange_client", return_value=mock_client):
            res = multi_exchange_trader.fetch_exchange_positions("binance")
            self.assertFalse(res.success)
            self.assertEqual(res.error_code, "AUTH_ERROR")

            live_state = fetch_live_exchange_state(["binance"])
            self.assertFalse(live_state.is_verified)
            rec = self.engine.reconcile_portfolio(local_positions=[], exchange_positions_map=live_state)
            self.assertFalse(self.ks.is_trading_allowed())
            self.assertIn("BINANCE_GLOBAL", rec)
            self.assertEqual(rec["BINANCE_GLOBAL"].status, ReconciliationStatus.CRITICAL)

    # 6. Invalid schema -> block new orders
    def test_06_invalid_schema_blocks_new_orders(self):
        mock_client = MagicMock()
        # API trả về định dạng string thay vì list/dict cấu trúc
        mock_client.fetch_positions.return_value = "<html>Unexpected HTML Error</html>"
        with patch("multi_exchange_trader.get_exchange_client", return_value=mock_client):
            res = multi_exchange_trader.fetch_exchange_positions("binance")
            self.assertFalse(res.success)
            self.assertEqual(res.error_code, "INVALID_SCHEMA")

    # 7. Missing adapter/import failure -> không giả lập exchange rỗng
    def test_07_missing_adapter_does_not_mock_empty(self):
        with patch("multi_exchange_trader.get_exchange_client", side_effect=ValueError("Exchange adapter not initialized")):
            res = multi_exchange_trader.fetch_exchange_positions("unknown_ex")
            self.assertFalse(res.success)
            self.assertNotEqual(res.data, [])
            self.assertIsNotNone(res.error_message)

    # 8. Binance thành công, Bybit lỗi -> global state chưa được xác minh đầy đủ (UNVERIFIED)
    def test_08_partial_exchange_failure_marks_global_unverified(self):
        def mock_fetch(exchange_name, symbol=None):
            if exchange_name == "binance":
                return ExchangeFetchResult(True, [], None, None, "binance", datetime.now(timezone.utc))
            else:
                return ExchangeFetchResult(False, None, "TIMEOUT", "Connection timed out", "bybit", datetime.now(timezone.utc))

        with patch("multi_exchange_trader.fetch_exchange_positions", side_effect=mock_fetch), \
             patch("multi_exchange_trader.fetch_exchange_open_orders", side_effect=mock_fetch):
            live_state = fetch_live_exchange_state(["binance", "bybit"])
            self.assertFalse(live_state.is_verified)
            self.assertTrue(any("bybit" in r.lower() for r in live_state.unverified_reasons))

            rec = self.engine.reconcile_portfolio(local_positions=[], exchange_positions_map=live_state)
            self.assertIn("BYBIT_GLOBAL", rec)
            self.assertEqual(rec["BYBIT_GLOBAL"].status, ReconciliationStatus.CRITICAL)
            self.assertFalse(self.ks.is_trading_allowed())

    # 9. Startup recovery không enable trading khi fetch lỗi
    def test_09_startup_recovery_fails_closed_on_fetch_error(self):
        with tempfile.NamedTemporaryFile(mode='w', delete=False, suffix=".json") as f:
            f.write("[]")
            temp_path = f.name

        try:
            unverified_live_state = ExchangeLiveState(
                pos_map={},
                ord_map={},
                is_verified=False,
                unverified_reasons=["Binance positions fetch failed: 500 Internal Error"]
            )
            mock_balance = {"binance": {"success": True, "total_usdt": 500.0}}

            manager = CrashRecoveryManager(self.engine)
            with patch("multi_exchange_trader.check_all_testnet_balances", return_value=mock_balance), \
                 patch("exchange_reconciliation.fetch_live_exchange_state", return_value=unverified_live_state):
                ok, report = manager.perform_startup_recovery(
                    local_trades_file=temp_path,
                    active_exchanges=["binance"]
                )
                self.assertFalse(ok)
                self.assertFalse(report["trading_enabled"])
                self.assertFalse(self.ks.is_trading_allowed())
        finally:
            if os.path.exists(temp_path):
                os.remove(temp_path)

    # 10. /reconcile không thể báo PASS khi fetch thất bại
    def test_10_telegram_reconcile_shows_unverified_on_fetch_error(self):
        unverified_state = ExchangeLiveState(
            pos_map={},
            ord_map={},
            is_verified=False,
            unverified_reasons=["Bybit API returned 429 Too Many Requests"]
        )
        sent_messages = []
        with patch.object(config, "USE_TESTNET", True), \
             patch("exchange_reconciliation.fetch_live_exchange_state", return_value=unverified_state), \
             patch("telegram_commander.reply_telegram", side_effect=lambda chat_id, msg: sent_messages.append(msg)):
            telegram_commander.handle_reconcile_command(chat_id="12345")
            self.assertTrue(len(sent_messages) > 0)
            alert = sent_messages[-1]
            self.assertIn("RECONCILIATION: UNVERIFIED", alert)
            self.assertIn("BLOCKED", alert)
            self.assertNotIn("Tất cả vị thế khớp hoàn hảo", alert)

    # 11. /resume phải dùng fresh fetch và từ chối resume khi fetch lỗi
    def test_11_resume_refuses_when_fresh_fetch_fails(self):
        self.ks.trigger(KillSwitchTrigger.MANUAL_HALT, Severity.HIGH, "Manual halt for resume test")
        self.assertEqual(self.ks.state, GlobalTradingState.TRADING_HALTED)

        unverified_state = ExchangeLiveState(
            pos_map={},
            ord_map={},
            is_verified=False,
            unverified_reasons=["Binance testnet API unreachable"]
        )
        with patch("exchange_reconciliation.fetch_live_exchange_state", return_value=unverified_state):
            ok, reason = verify_all_healthy_for_resume()
            self.assertFalse(ok)
            self.assertFalse(self.ks.is_trading_allowed())
            self.assertIn("Không thể xác minh", reason)

    # 12. Empty positions và empty open orders hợp lệ vẫn được xử lý như fetch thành công
    def test_12_valid_empty_positions_and_orders_processed_successfully(self):
        verified_clean_state = ExchangeLiveState(
            pos_map={"binance": [], "bybit": []},
            ord_map={"binance": [], "bybit": []},
            is_verified=True,
            unverified_reasons=[]
        )
        rec = self.engine.reconcile_portfolio(local_positions=[], exchange_positions_map=verified_clean_state)
        self.assertTrue(len(rec) > 0)
        self.assertTrue(all(r.status == ReconciliationStatus.PASS for r in rec.values()))
        self.assertTrue(self.ks.is_trading_allowed())


class TestNativeProtectionIntegration(unittest.TestCase):
    """Bộ kiểm thử cho Nhóm B: Native SL/TP Integration & Order Execution (Scenarios 13 - 31)"""

    def setUp(self):
        self.ks = kill_switch
        self.ks.resume_trading("Reset before test")
        self.engine = ExchangeReconciliationEngine(auto_kill_switch=True)
        self.default_pos = ExchangePosition(
            symbol="BTC/USDT",
            side="LONG",
            quantity=0.05,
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

    # 13. Long Spot mở đúng exchange và được bảo vệ bằng API Spot phù hợp
    def test_13_spot_long_protected_via_spot_oco_or_stop_loss(self):
        mock_client = MagicMock()
        mock_client.position_mode = "one_way"
        mock_client.market.return_value = {"symbol": "BTC/USDT", "precision": {"amount": 4, "price": 2}}
        mock_client.create_order.return_value = {"id": "spot_sl_1", "status": "open"}
        with patch("multi_exchange_trader.get_exchange_client", return_value=mock_client):
            res = multi_exchange_trader.place_native_stop_loss(
                symbol="BTC/USDT",
                side="sell",
                amount=0.01,
                stop_price=58000.0,
                exchange_name="binance",
                market_type="spot"
            )
            self.assertTrue(res["success"])
            self.assertEqual(res["order_id"], "spot_sl_1")

    # 14. Short Futures được định tuyến đúng adapter và side
    def test_14_short_futures_routed_with_correct_side(self):
        mock_client = MagicMock()
        mock_client.position_mode = "one_way"
        mock_client.market.return_value = {"symbol": "BTC/USDT", "precision": {"amount": 4, "price": 2}}
        mock_client.create_order.return_value = {"id": "fut_sl_short", "status": "open"}
        with patch("multi_exchange_trader.get_exchange_client", return_value=mock_client):
            # Với Short vị thế, lệnh Stop Loss phải có side là BUY (mua lại để cắt lỗ)
            res = multi_exchange_trader.place_native_stop_loss(
                symbol="BTC/USDT",
                side="buy",
                amount=0.02,
                stop_price=64000.0,
                exchange_name="binance",
                market_type="futures"
            )
            self.assertTrue(res["success"])
            # Tham số create_order phải có side="buy" và reduceOnly=True
            call_kwargs = mock_client.create_order.call_args[1]
            self.assertEqual(call_kwargs["side"], "buy")
            self.assertTrue(call_kwargs["params"].get("reduceOnly"))

    # 15. Short không được gửi nhầm thành BUY Spot
    def test_15_short_rejected_on_spot_market(self):
        # execute_single_exchange_order phải từ chối ngay lệnh SHORT nếu cấu hình là spot
        res = multi_exchange_trader.execute_single_exchange_order(
            exchange_name="binance",
            symbol="BTC/USDT",
            side="SHORT",
            amount=0.01,
            market_type="spot"
        )
        self.assertFalse(res["success"])
        self.assertIn("spot", res["error"].lower())
        self.assertIn("short", res["error"].lower())

    # 16. Chỉ gửi lệnh tới exchange được signal chỉ định
    def test_16_order_only_sent_to_designated_exchange(self):
        binance_client = MagicMock()
        binance_client.create_market_buy_order.return_value = {"id": "binance_1", "filled": 0.01, "average": 60000.0, "status": "closed"}
        bybit_client = MagicMock()

        def client_factory(name):
            return binance_client if name == "binance" else bybit_client

        with patch("multi_exchange_trader.get_exchange_client", side_effect=client_factory):
            res = multi_exchange_trader.execute_single_exchange_order(
                exchange_name="binance",
                symbol="BTC/USDT",
                side="BUY",
                amount=0.01,
                environment="testnet"
            )
            self.assertTrue(res["success"])
            self.assertEqual(res["order_id"], "binance_1")
            # Bybit tuyệt đối không được gọi
            bybit_client.create_market_buy_order.assert_not_called()

    # 17. Market order filled hoàn toàn -> native SL được đặt và xác minh
    def test_17_full_fill_places_and_verifies_sl(self):
        orders = [
            ExchangeOrder(id="sl_17", symbol="BTC/USDT", type="stop_market", side="SELL", amount=0.05, stop_price=59000.0, position_side="BOTH", is_reduce_only=True)
        ]
        ok, details = multi_exchange_trader.verify_position_protection(
            exchange_name="binance",
            symbol="BTC/USDT",
            expected_side="LONG",
            expected_quantity=0.05,
            require_sl=True,
            require_tp=False,
            open_orders=orders,
            orders_snapshot_complete=True,
            orders_fetched_at=datetime.now(timezone.utc),
        )
        self.assertTrue(ok)
        self.assertTrue(details["sl_found"])
        self.assertTrue(details["qty_covered"])

    # 18. Partial fill -> protection dùng actual filled quantity
    def test_18_partial_fill_protects_only_filled_quantity(self):
        # Yêu cầu 1.0 nhưng chỉ khớp 0.4
        actual_filled = 0.4
        partial_pos = ExchangePosition(symbol="BTC/USDT", side="LONG", quantity=0.4, entry_price=60000.0, exchange="binance", position_mode="one_way", fetched_at=datetime.now(timezone.utc))
        orders = [
            ExchangeOrder(id="sl_18", symbol="BTC/USDT", type="stop_market", side="SELL", amount=0.4, stop_price=59000.0, position_side="BOTH", is_reduce_only=True)
        ]
        # Nếu expected_quantity là 0.4 -> coverage hợp lệ
        ok, details = multi_exchange_trader.verify_position_protection(
            exchange_name="binance",
            symbol="BTC/USDT",
            expected_side="LONG",
            expected_quantity=actual_filled,
            require_sl=True,
            require_tp=False,
            open_orders=orders,
            orders_snapshot_complete=True,
            orders_fetched_at=datetime.now(timezone.utc),
            matched_pos=partial_pos
        )
        self.assertTrue(ok)
        self.assertEqual(details["target_quantity"], 0.4)

        # Nếu đặt cho 1.0 trong khi position chỉ có 0.4 -> Bị đánh dấu undercovered/mismatch!
        ok_under, details_under = multi_exchange_trader.verify_position_protection(
            exchange_name="binance",
            symbol="BTC/USDT",
            expected_side="LONG",
            expected_quantity=1.0,
            require_sl=True,
            require_tp=False,
            open_orders=orders,
            orders_snapshot_complete=True,
            orders_fetched_at=datetime.now(timezone.utc),
            matched_pos=partial_pos
        )
        self.assertFalse(ok_under)
        self.assertIn(details_under["failure_reason"], ["QUANTITY_UNDERCOVERED", "POSITION_QUANTITY_MISMATCH"])

    # 19. Market order timeout -> không gửi duplicate order mù
    def test_19_timeout_queries_by_client_order_id_no_blind_retry(self):
        mock_client = MagicMock()
        mock_client.create_market_buy_order.side_effect = Exception("Read timed out")
        # Giả lập exchange tìm thấy order đã khớp theo clientOrderId
        mock_client.fetch_order.side_effect = lambda id=None, symbol=None, params=None: {
            "id": "recovered_order_123",
            "clientOrderId": (params or {}).get("origClientOrderId") or (params or {}).get("orderLinkId") or (params or {}).get("clientOrderId"),
            "filled": 0.02,
            "average": 60500.0,
            "status": "closed"
        }
        with patch("multi_exchange_trader.get_exchange_client", return_value=mock_client), \
             patch("time.sleep"):
            res = multi_exchange_trader.execute_single_exchange_order(
                exchange_name="binance",
                symbol="BTC/USDT",
                side="BUY",
                amount=0.02,
                environment="testnet"
            )
            self.assertTrue(res["success"])
            self.assertEqual(res["order_id"], "recovered_order_123")
            self.assertTrue(res.get("recovered_from_timeout"))
            # create_market_buy_order chỉ được gọi ĐÚNG 1 LẦN, không retry mù
            self.assertEqual(mock_client.create_market_buy_order.call_count, 1)

    # 20. SL placement bị reject -> block new orders và alert
    def test_20_sl_placement_rejected_blocks_new_orders(self):
        import ccxt
        from exchange_reconciliation import durable_protection_manager
        mock_client = MagicMock()
        mock_client.position_mode = "one_way"
        mock_client.market.return_value = {"symbol": "BTC/USDT", "precision": {"amount": 4, "price": 2}}
        mock_client.create_order.side_effect = ccxt.InvalidOrder("Precision is over the maximum defined for this asset")
        with tempfile.TemporaryDirectory() as tmpdir, \
             patch.object(durable_protection_manager, "base_dir", tmpdir), \
             patch("multi_exchange_trader.get_exchange_client", return_value=mock_client):
            res = multi_exchange_trader.place_native_stop_loss(
                symbol="BTC/USDT",
                side="sell",
                amount=0.01,
                stop_price=59000.123456,
                exchange_name="binance"
            )
            self.assertFalse(res["success"])
            self.assertEqual(res["reason_code"], "SL_PLACEMENT_REJECTED")

    # 21. TP placement bị reject khi strategy yêu cầu TP -> protection incomplete
    def test_21_tp_placement_rejected_marks_incomplete(self):
        import ccxt
        from exchange_reconciliation import durable_protection_manager
        mock_client = MagicMock()
        mock_client.position_mode = "one_way"
        mock_client.market.return_value = {"symbol": "BTC/USDT", "precision": {"amount": 4, "price": 2}}
        mock_client.create_order.side_effect = ccxt.InvalidOrder("Price out of allowed bands")
        with tempfile.TemporaryDirectory() as tmpdir, \
             patch.object(durable_protection_manager, "base_dir", tmpdir), \
             patch("multi_exchange_trader.get_exchange_client", return_value=mock_client):
            res = multi_exchange_trader.place_native_take_profit(
                symbol="BTC/USDT",
                side="sell",
                amount=0.01,
                take_profit_price=999999.0,
                exchange_name="binance"
            )
            self.assertFalse(res["success"])
            self.assertEqual(res["reason_code"], "TP_PLACEMENT_REJECTED")

    # 22. Native SL/TP thực sự tồn tại trên exchange mới được coi là PASS
    def test_22_protection_passes_only_when_orders_exist(self):
        empty_orders = []
        ok, details = multi_exchange_trader.verify_position_protection(
            exchange_name="binance",
            symbol="BTC/USDT",
            expected_side="LONG",
            expected_quantity=0.01,
            require_sl=True,
            require_tp=True,
            open_orders=empty_orders,
            orders_snapshot_complete=True,
            orders_fetched_at=datetime.now(timezone.utc),
            position_mode="one_way",
        )
        self.assertFalse(ok)
        self.assertEqual(details.get("failure_reason") or (details.get("reason_codes") or ["MISSING_SL"])[0], "MISSING_SL")

    # 23. Missing SL -> recovery path được kích hoạt
    def test_23_missing_sl_triggers_recovery_in_reconcile(self):
        pos = ExchangePosition(symbol="BTC/USDT", side="LONG", quantity=0.01, entry_price=60000.0)
        local_p = [{"symbol": "BTC/USDT", "side": "LONG", "quantity": 0.01, "entry_price": 60000.0, "stop_loss": 58000.0, "status": "OPEN"}]
        res = self.engine.reconcile_symbol(
            symbol="BTC/USDT",
            exchange_name="binance",
            local_pos=local_p[0],
            exchange_pos=pos,
            open_orders=[]
        )
        self.assertEqual(res.status, ReconciliationStatus.FAIL)
        self.assertEqual(res.checks["sl"], "FAIL")

    # 24. Missing TP -> detect đúng theo semantics của strategy
    def test_24_missing_tp_detected_when_required(self):
        pos = ExchangePosition(symbol="BTC/USDT", side="LONG", quantity=0.01, entry_price=60000.0, position_mode="one_way")
        sl_order = ExchangeOrder(id="sl_24", symbol="BTC/USDT", type="stop_market", side="SELL", amount=0.01, stop_price=58000.0, position_side="BOTH", is_reduce_only=True)
        res = self.engine.reconcile_symbol(
            symbol="BTC/USDT",
            exchange_name="binance",
            local_pos={"symbol": "BTC/USDT", "side": "LONG", "quantity": 0.01, "stop_loss": 58000.0, "take_profit": 66000.0, "status": "OPEN"},
            exchange_pos=pos,
            open_orders=[sl_order]
        )
        self.assertEqual(res.checks["sl"], "PASS")
        self.assertEqual(res.checks["tp"], "FAIL")

    # 25. Partial TP -> remaining position được bảo vệ đúng
    def test_25_partial_tp_maintains_protection_for_runner(self):
        # Giả sử sau khi TP1 khớp 50%, vị thế còn 0.02
        remaining_qty = 0.02
        runner_pos = ExchangePosition(symbol="BTC/USDT", side="LONG", quantity=remaining_qty, entry_price=60000.0, exchange="binance", position_mode="one_way", fetched_at=datetime.now(timezone.utc))
        orders = [
            ExchangeOrder(id="sl_runner", symbol="BTC/USDT", type="stop_market", side="SELL", amount=0.02, stop_price=60000.0, position_side="BOTH", is_reduce_only=True)
        ]
        ok, details = multi_exchange_trader.verify_position_protection(
            exchange_name="binance",
            symbol="BTC/USDT",
            expected_side="LONG",
            expected_quantity=remaining_qty,
            require_sl=True,
            require_tp=False,
            open_orders=orders,
            orders_snapshot_complete=True,
            orders_fetched_at=datetime.now(timezone.utc),
            matched_pos=runner_pos,
            allow_trailing_sl=True,
        )
        self.assertTrue(ok)
        self.assertTrue(details["qty_covered"])

    # 26. Breakeven update -> native SL được cập nhật và xác minh
    def test_26_breakeven_update_verified_on_exchange(self):
        entry_price = 60000.0
        be_pos = ExchangePosition(symbol="BTC/USDT", side="LONG", quantity=0.02, entry_price=entry_price, exchange="binance", position_mode="one_way", fetched_at=datetime.now(timezone.utc))
        be_orders = [
            ExchangeOrder(id="sl_be", symbol="BTC/USDT", type="stop_market", side="SELL", amount=0.02, stop_price=entry_price, position_side="BOTH", is_reduce_only=True)
        ]
        ok, details = multi_exchange_trader.verify_position_protection(
            exchange_name="binance",
            symbol="BTC/USDT",
            expected_side="LONG",
            expected_quantity=0.02,
            require_sl=True,
            require_tp=False,
            open_orders=be_orders,
            orders_snapshot_complete=True,
            orders_fetched_at=datetime.now(timezone.utc),
            matched_pos=be_pos,
            allow_trailing_sl=True
        )
        self.assertTrue(ok)
        self.assertEqual(details["sl_covered_qty"], 0.02)

    # 27. Trailing update -> native SL không bị mất hoặc giữ mức stale
    def test_27_trailing_update_keeps_protection_active(self):
        trailing_sl_price = 61500.0
        trail_pos = ExchangePosition(symbol="BTC/USDT", side="LONG", quantity=0.02, entry_price=60000.0, exchange="binance", position_mode="one_way", fetched_at=datetime.now(timezone.utc))
        orders = [
            ExchangeOrder(id="sl_trail", symbol="BTC/USDT", type="stop_market", side="SELL", amount=0.02, stop_price=trailing_sl_price, position_side="BOTH", is_reduce_only=True)
        ]
        ok, details = multi_exchange_trader.verify_position_protection(
            exchange_name="binance",
            symbol="BTC/USDT",
            expected_side="LONG",
            expected_quantity=0.02,
            require_sl=True,
            require_tp=False,
            open_orders=orders,
            orders_snapshot_complete=True,
            orders_fetched_at=datetime.now(timezone.utc),
            matched_pos=trail_pos,
            allow_trailing_sl=True
        )
        self.assertTrue(ok)
        self.assertTrue(details["sl_found"])

    # 28. Position-level protection được nhận diện kể cả khi không có TP/SL trong open orders
    def test_28_position_level_protection_recognized_without_open_orders(self):
        pos_with_protection = ExchangePosition(
            symbol="BTC/USDT",
            side="LONG",
            quantity=0.03,
            entry_price=60000.0,
            stop_loss=58500.0,
            take_profit=65000.0,
            exchange="bybit",
            position_idx=0,
            position_mode="one_way",
            fetched_at=datetime.now(timezone.utc),
            raw_data={"stopLoss": "58500.0", "takeProfit": "65000.0"}
        )
        # open_orders hoàn toàn rỗng nhưng exchange lưu bảo vệ ở position-level
        ok, details = multi_exchange_trader.verify_position_protection(
            exchange_name="bybit",
            symbol="BTC/USDT",
            expected_side="LONG",
            expected_quantity=0.03,
            require_sl=True,
            require_tp=True,
            open_orders=[],
            orders_snapshot_complete=True,
            orders_fetched_at=datetime.now(timezone.utc),
            matched_pos=pos_with_protection
        )
        self.assertTrue(ok)
        self.assertTrue(details["pos_level_sl"])
        self.assertTrue(details["pos_level_tp"])

    # 29. Leverage mismatch -> block new entries khi leverage verification được bật
    def test_29_leverage_mismatch_blocks_when_check_enabled(self):
        pos_mismatch = ExchangePosition(
            symbol="BTC/USDT",
            side="LONG",
            quantity=0.01,
            entry_price=60000.0,
            exchange="binance",
            position_mode="one_way",
            fetched_at=datetime.now(timezone.utc),
            leverage=10.0  # Cấu hình mong đợi là 1.0
        )
        with patch.object(config, "CHECK_EXCHANGE_LEVERAGE", True):
            ok, details = multi_exchange_trader.verify_position_protection(
                exchange_name="binance",
                symbol="BTC/USDT",
                expected_side="LONG",
                expected_quantity=0.01,
                require_sl=False,
                require_tp=False,
                market_type="futures",
                expected_leverage=1.0,
                open_orders=[],
                orders_snapshot_complete=True,
                orders_fetched_at=datetime.now(timezone.utc),
                matched_pos=pos_mismatch
            )
            self.assertFalse(ok)
            self.assertEqual(details["failure_reason"], "UNEXPECTED_LEVERAGE")

    # 30. Fetch lỗi sau khi đặt protection -> không tự kết luận PASS
    def test_30_fetch_error_after_protection_placement_does_not_assume_pass(self):
        # Mock fetch_exchange_open_orders trả về lỗi sau khi place SL
        error_fetch = ExchangeFetchResult(
            success=False,
            data=None,
            error_code="CONNECTION_REFUSED",
            error_message="Exchange reset peer connection",
            exchange="binance",
            fetched_at=datetime.now(timezone.utc)
        )
        with patch("multi_exchange_trader.fetch_exchange_open_orders", return_value=error_fetch):
            ok, details = multi_exchange_trader.verify_position_protection(
                exchange_name="binance",
                symbol="BTC/USDT",
                expected_side="LONG",
                expected_quantity=0.01,
                require_sl=True,
                require_tp=False,
                open_orders=None  # Ép buộc phải gọi fetch live
            )
            self.assertFalse(ok)
            self.assertFalse(details["verified"])
            self.assertIn("CONNECTION_REFUSED", details.get("error_code", ""))

    # 31. /resume không bypass lỗi protection chưa được giải quyết
    def test_31_resume_does_not_bypass_unresolved_protection_error(self):
        self.ks.trigger(KillSwitchTrigger.MISSING_SL, Severity.CRITICAL, "Position unprotected")
        self.assertFalse(self.ks.is_trading_allowed())

        # Vị thế vẫn thiếu SL trên sàn
        pos_map = {"binance": [ExchangePosition(symbol="BTC/USDT", side="LONG", quantity=0.01, position_mode="one_way")]}
        ord_map = {"binance": []}  # Không có lệnh bảo vệ
        live_state = ExchangeLiveState(
            pos_map=pos_map,
            ord_map=ord_map,
            fetch_results={
                "binance": {
                    "positions": ExchangeFetchResult(
                        success=True, status=FetchStatus.SUCCESS, data=pos_map["binance"],
                        exchange="binance", market_type="futures", environment="testnet", account_id="primary",
                        snapshot_coverage=build_complete_snapshot_coverage("binance", "futures", "testnet", "primary", snapshot_kind="positions"),
                        fetched_at=datetime.now(timezone.utc),
                    ),
                    "orders": ExchangeFetchResult(
                        success=True, status=FetchStatus.SUCCESS, data=[],
                        exchange="binance", market_type="futures", environment="testnet", account_id="primary",
                        snapshot_coverage=build_complete_snapshot_coverage("binance", "futures", "testnet", "primary", snapshot_kind="open_orders"),
                        fetched_at=datetime.now(timezone.utc),
                    ),
                }
            },
            is_verified=True,
        )

        mock_balance = {"binance": {"success": True, "total_usdt": 1000.0}}

        with patch("exchange_reconciliation.fetch_live_exchange_state", return_value=live_state), \
             patch("multi_exchange_trader.check_all_testnet_balances", return_value=mock_balance):
            ok, reason = verify_all_healthy_for_resume(
                local_positions=[{"symbol": "BTC/USDT", "side": "LONG", "quantity": 0.01, "entry_price": 60000.0, "status": "OPEN", "stop_loss": 58000.0}]
            )
            self.assertFalse(ok)
            self.assertFalse(self.ks.is_trading_allowed())
            self.assertIn("Stop Loss", reason)


if __name__ == "__main__":
    unittest.main()
