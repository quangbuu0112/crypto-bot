"""
==============================================================================
🧪 UNIT & INTEGRATION TESTS: EXCHANGE RECONCILIATION & SAFETY ENGINE
==============================================================================
Kiểm thử toàn diện:
  1. Test Matrix Đối soát (Reconciliation Scenarios A-J)
  2. Vòng đời vị thế (Position Lifecycle State Machine)
  3. Global Kill Switch & 14 Triggers & Chặn lệnh mở mới
  4. Cơ chế Idempotent Order & Tra cứu Timeout & Chống Duplicate Order
  5. Xử lý Khớp một phần (Partial Fill)
  6. Bền vững trạng thái nguyên tử (Atomic File IO & Corrupted State Guard)
  7. Khôi phục khởi động (Startup Recovery Barrier)
==============================================================================
"""

import os
import json
import tempfile
import unittest
from unittest.mock import MagicMock, patch

from exchange_reconciliation import (
    PositionLifecycleState, Severity, GlobalTradingState, ReconciliationStatus,
    ReconciliationAction, KillSwitchTrigger, ExchangePosition, ExchangeOrder,
    AtomicStateManager, CorruptedStateError, GlobalKillSwitch,
    ExchangeReconciliationEngine, IdempotentOrderManager, CrashRecoveryManager
)


class TestReconciliationScenariosMatrix(unittest.TestCase):
    """
    Kiểm định Ma trận Đối soát theo đúng Section 22:
      | Local        | Exchange        | Expected |
      | No position  | No position     | PASS     |
      | Long 1       | Long 1          | PASS     |
      | Long 1       | Long 2          | FAIL     |
      | Long         | Short           | CRITICAL |
      | Local open   | Exchange closed | CRITICAL |
      | Local closed | Exchange open   | CRITICAL |
      | SL exists    | SL exists       | PASS     |
      | SL exists    | SL missing      | HALT     |
      | TP exists    | TP missing      | HALT     |
    """

    def setUp(self):
        # Tạo engine độc lập không kích hoạt kill switch toàn cục để test matrix
        self.engine = ExchangeReconciliationEngine(
            qty_tolerance_pct=0.02,
            price_tolerance_pct=0.015,
            auto_kill_switch=False
        )

    def test_matrix_01_no_pos_no_pos(self):
        """No position vs No position -> PASS"""
        res = self.engine.reconcile_symbol(
            symbol="BTC/USDT",
            exchange_name="binance",
            local_pos=None,
            exchange_pos=None,
            open_orders=[]
        )
        self.assertEqual(res.status, ReconciliationStatus.PASS)
        self.assertEqual(res.action, ReconciliationAction.NO_ACTION)

    def test_matrix_02_long1_long1_match(self):
        """Long 1.0 vs Long 1.0 -> PASS"""
        local_pos = {
            "id": "1", "symbol": "BTC/USDT", "side": "LONG", "status": "OPEN",
            "quantity": 1.0, "entry_price": 50000.0
        }
        ex_pos = ExchangePosition(
            symbol="BTC/USDT", side="LONG", quantity=1.0, entry_price=50000.0
        )
        res = self.engine.reconcile_symbol(
            symbol="BTC/USDT",
            exchange_name="binance",
            local_pos=local_pos,
            exchange_pos=ex_pos,
            open_orders=[]
        )
        self.assertEqual(res.status, ReconciliationStatus.PASS)
        self.assertEqual(res.checks["quantity"], "PASS")
        self.assertEqual(res.checks["side"], "PASS")

    def test_matrix_03_quantity_mismatch_long1_long2(self):
        """Long 1.0 vs Long 2.0 -> FAIL (Quantity Mismatch)"""
        local_pos = {
            "id": "1", "symbol": "BTC/USDT", "side": "LONG", "status": "OPEN",
            "quantity": 1.0, "entry_price": 50000.0
        }
        ex_pos = ExchangePosition(
            symbol="BTC/USDT", side="LONG", quantity=2.0, entry_price=50000.0
        )
        res = self.engine.reconcile_symbol(
            symbol="BTC/USDT",
            exchange_name="binance",
            local_pos=local_pos,
            exchange_pos=ex_pos,
            open_orders=[]
        )
        self.assertEqual(res.status, ReconciliationStatus.FAIL)
        self.assertEqual(res.checks["quantity"], "FAIL")
        self.assertEqual(res.action, ReconciliationAction.HALT_NEW_ORDERS)

    def test_matrix_04_side_mismatch_long_short(self):
        """Long vs Short -> CRITICAL (Side Mismatch)"""
        local_pos = {
            "id": "1", "symbol": "ETH/USDT", "side": "LONG", "status": "OPEN",
            "quantity": 10.0, "entry_price": 2500.0
        }
        ex_pos = ExchangePosition(
            symbol="ETH/USDT", side="SHORT", quantity=10.0, entry_price=2500.0
        )
        res = self.engine.reconcile_symbol(
            symbol="ETH/USDT",
            exchange_name="binance",
            local_pos=local_pos,
            exchange_pos=ex_pos,
            open_orders=[]
        )
        self.assertEqual(res.status, ReconciliationStatus.CRITICAL)
        self.assertEqual(res.checks["side"], "FAIL")
        self.assertEqual(res.action, ReconciliationAction.HALT_NEW_ORDERS)

    def test_matrix_05_missing_position_local_open_ex_closed(self):
        """Local open vs Exchange closed -> CRITICAL (Missing Position)"""
        local_pos = {
            "id": "1", "symbol": "SOL/USDT", "side": "LONG", "status": "OPEN",
            "quantity": 50.0, "entry_price": 140.0
        }
        res = self.engine.reconcile_symbol(
            symbol="SOL/USDT",
            exchange_name="binance",
            local_pos=local_pos,
            exchange_pos=None,
            open_orders=[]
        )
        self.assertEqual(res.status, ReconciliationStatus.CRITICAL)
        self.assertEqual(res.checks["position"], "FAIL")
        self.assertEqual(res.action, ReconciliationAction.HALT_NEW_ORDERS)

    def test_matrix_06_ghost_position_local_closed_ex_open(self):
        """Local closed vs Exchange open -> CRITICAL (Ghost Position)"""
        ex_pos = ExchangePosition(
            symbol="BNB/USDT", side="LONG", quantity=5.0, entry_price=600.0
        )
        res = self.engine.reconcile_symbol(
            symbol="BNB/USDT",
            exchange_name="binance",
            local_pos=None,
            exchange_pos=ex_pos,
            open_orders=[]
        )
        self.assertEqual(res.status, ReconciliationStatus.CRITICAL)
        self.assertEqual(res.checks["position"], "FAIL")
        self.assertEqual(res.action, ReconciliationAction.HALT_NEW_ORDERS)

    def test_matrix_07_sl_exists_sl_exists(self):
        """SL exists on exchange -> PASS"""
        local_pos = {
            "id": "1", "symbol": "XRP/USDT", "side": "LONG", "status": "OPEN",
            "quantity": 1000.0, "entry_price": 0.55
        }
        ex_pos = ExchangePosition(
            symbol="XRP/USDT", side="LONG", quantity=1000.0, entry_price=0.55
        )
        sl_order = ExchangeOrder(
            id="sl_123", symbol="XRP/USDT", type="stop_market", side="SELL",
            amount=1000.0, stop_price=0.52
        )
        res = self.engine.reconcile_symbol(
            symbol="XRP/USDT",
            exchange_name="binance",
            local_pos=local_pos,
            exchange_pos=ex_pos,
            open_orders=[sl_order]
        )
        self.assertEqual(res.checks["sl"], "PASS")

    def test_matrix_08_missing_sl_when_required(self):
        """Position open but native SL missing when configured required -> FAIL / ATTACH_PROTECTION"""
        local_pos = {
            "id": "1", "symbol": "BTC/USDT", "side": "LONG", "status": "OPEN",
            "quantity": 0.1, "entry_price": 60000.0
        }
        ex_pos = ExchangePosition(
            symbol="BTC/USDT", side="LONG", quantity=0.1, entry_price=60000.0
        )
        with patch.object(self.engine, 'qty_tolerance_pct', 0.02):
            import config
            with patch.object(config, 'REQUIRE_NATIVE_EXCHANGE_SL', True):
                res = self.engine.reconcile_symbol(
                    symbol="BTC/USDT",
                    exchange_name="binance",
                    local_pos=local_pos,
                    exchange_pos=ex_pos,
                    open_orders=[]  # Không có SL order
                )
                self.assertEqual(res.checks["sl"], "FAIL")
                self.assertEqual(res.status, ReconciliationStatus.FAIL)
                self.assertEqual(res.action, ReconciliationAction.ATTACH_PROTECTION)

    def test_matrix_09_orphan_order(self):
        """Exchange has order but no position exists anywhere -> WARNING / Orphan Order"""
        orphan = ExchangeOrder(
            id="orp_999", symbol="ETH/USDT", type="limit", side="BUY", amount=1.0, price=2000.0
        )
        res = self.engine.reconcile_symbol(
            symbol="ETH/USDT",
            exchange_name="binance",
            local_pos=None,
            exchange_pos=None,
            open_orders=[orphan]
        )
        self.assertEqual(res.checks["orphan_orders"], "WARNING")
        self.assertEqual(res.status, ReconciliationStatus.WARNING)


class TestGlobalKillSwitch(unittest.TestCase):
    """Kiểm tra hoạt động của Global Kill Switch"""

    def setUp(self):
        self.ks = GlobalKillSwitch()
        self.ks.resume_trading("Reset for test")

    def test_default_running_state(self):
        self.assertEqual(self.ks.state, GlobalTradingState.RUNNING)
        self.assertTrue(self.ks.is_trading_allowed())

    def test_kill_switch_trigger_halts_trading(self):
        self.ks.trigger(
            trigger_code=KillSwitchTrigger.POSITION_MISMATCH,
            severity=Severity.HIGH,
            reason="Position mismatch detected"
        )
        self.assertEqual(self.ks.state, GlobalTradingState.TRADING_HALTED)
        self.assertFalse(self.ks.is_trading_allowed())

    def test_kill_switch_critical_trigger_recovery_required(self):
        self.ks.trigger(
            trigger_code=KillSwitchTrigger.SIDE_MISMATCH,
            severity=Severity.CRITICAL,
            reason="Long vs Short side mismatch"
        )
        self.assertEqual(self.ks.state, GlobalTradingState.RECOVERY_REQUIRED)
        self.assertFalse(self.ks.is_trading_allowed())

    def test_safe_resume_trading(self):
        self.ks.trigger(
            trigger_code=KillSwitchTrigger.DAILY_LOSS_LIMIT,
            severity=Severity.HIGH,
            reason="Daily loss 4%"
        )
        self.assertFalse(self.ks.is_trading_allowed())
        self.ks.resume_trading(reason="Admin reset day")
        self.assertEqual(self.ks.state, GlobalTradingState.RUNNING)
        self.assertTrue(self.ks.is_trading_allowed())


class TestAtomicStateManager(unittest.TestCase):
    """Kiểm tra đọc ghi an toàn nguyên tử & phát hiện file hỏng"""

    def setUp(self):
        self.temp_dir = tempfile.TemporaryDirectory()

    def tearDown(self):
        self.temp_dir.cleanup()

    def test_atomic_save_and_safe_load_success(self):
        file_path = os.path.join(self.temp_dir.name, "state.json")
        sample_data = [{"id": "1", "symbol": "BTC/USDT", "status": "OPEN"}]

        AtomicStateManager.atomic_save_json(file_path, sample_data, backup=True)
        self.assertTrue(os.path.exists(file_path))

        loaded = AtomicStateManager.safe_load_json(file_path)
        self.assertEqual(loaded, sample_data)

    def test_corrupted_empty_file_raises_error(self):
        """File 0 byte phải ném CorruptedStateError, KHÔNG được nuốt lỗi trả về []"""
        file_path = os.path.join(self.temp_dir.name, "empty_state.json")
        with open(file_path, 'w') as f:
            pass  # Tạo file 0 byte

        with self.assertRaises(CorruptedStateError):
            AtomicStateManager.safe_load_json(file_path, allow_missing=False)

    def test_corrupted_syntax_json_raises_error(self):
        """File lỗi cú pháp phải ném CorruptedStateError"""
        file_path = os.path.join(self.temp_dir.name, "bad_syntax.json")
        with open(file_path, 'w') as f:
            f.write("{ incomplete json ...")

        with self.assertRaises(CorruptedStateError):
            AtomicStateManager.safe_load_json(file_path, allow_missing=False)


class TestIdempotentOrderManager(unittest.TestCase):
    """Kiểm tra Idempotency & Tra cứu Timeout & Partial Fill"""

    def setUp(self):
        self.ks = GlobalKillSwitch()
        self.ks.resume_trading("Reset for order test")

    def test_generate_unique_client_order_id(self):
        cid1 = IdempotentOrderManager.generate_client_order_id("binance", "BTC/USDT", "BUY")
        cid2 = IdempotentOrderManager.generate_client_order_id("binance", "BTC/USDT", "BUY")
        self.assertNotEqual(cid1, cid2)
        self.assertTrue(cid1.startswith("BOT_BI_BTCUSDT_B_"))

    def test_order_blocked_when_kill_switch_engaged(self):
        self.ks.trigger(KillSwitchTrigger.MANUAL_HALT, Severity.CRITICAL, "Emergency halt")
        mock_client = MagicMock()

        res = IdempotentOrderManager.execute_market_order_safely(
            exchange_client=mock_client,
            exchange_name="binance",
            symbol="BTC/USDT",
            side="BUY",
            amount=0.01
        )
        self.assertFalse(res["success"])
        self.assertTrue(res.get("kill_switch_blocked"))
        mock_client.create_market_buy_order.assert_not_called()

    def test_successful_market_order_full_fill(self):
        mock_client = MagicMock()
        mock_client.create_market_buy_order.return_value = {
            "id": "order_12345",
            "status": "closed",
            "filled": 0.05,
            "average": 65000.0
        }

        res = IdempotentOrderManager.execute_market_order_safely(
            exchange_client=mock_client,
            exchange_name="binance",
            symbol="BTC/USDT",
            side="BUY",
            amount=0.05,
            price_hint=65000.0
        )
        self.assertTrue(res["success"])
        self.assertEqual(res["status"], PositionLifecycleState.OPEN.value)
        self.assertEqual(res["filled_amount"], 0.05)
        self.assertFalse(res["is_partial_fill"])

    def test_partial_fill_handling(self):
        """Requested 1.0, filled 0.4 -> PARTIALLY_FILLED"""
        mock_client = MagicMock()
        mock_client.create_market_buy_order.return_value = {
            "id": "order_partial",
            "status": "open",
            "filled": 0.4,
            "average": 2000.0
        }

        res = IdempotentOrderManager.execute_market_order_safely(
            exchange_client=mock_client,
            exchange_name="binance",
            symbol="ETH/USDT",
            side="BUY",
            amount=1.0,
            price_hint=2000.0
        )
        self.assertTrue(res["success"])
        self.assertEqual(res["status"], PositionLifecycleState.PARTIALLY_FILLED.value)
        self.assertEqual(res["filled_amount"], 0.4)
        self.assertTrue(res["is_partial_fill"])

    def test_timeout_order_recovery_by_client_order_id(self):
        """Lệnh bị timeout mạng nhưng tra cứu thành công trên sàn -> Khôi phục an toàn"""
        mock_client = MagicMock()
        mock_client.create_market_buy_order.side_effect = Exception("ReadTimeout from exchange")
        # Giả lập CCXT fetch_order tìm thấy lệnh theo clientOrderId
        mock_client.fetch_order.return_value = {
            "id": "order_recovered_777",
            "status": "closed",
            "filled": 0.1,
            "average": 60000.0
        }

        res = IdempotentOrderManager.execute_market_order_safely(
            exchange_client=mock_client,
            exchange_name="binance",
            symbol="BTC/USDT",
            side="BUY",
            amount=0.1
        )
        self.assertTrue(res["success"])
        self.assertEqual(res["order_id"], "order_recovered_777")
        self.assertTrue(res.get("recovered_from_timeout"))


class TestCrashRecoveryManager(unittest.TestCase):
    """Kiểm tra chốt chặn khởi động và khôi phục sự cố"""

    def setUp(self):
        self.temp_dir = tempfile.TemporaryDirectory()
        self.ks = GlobalKillSwitch()
        self.ks.resume_trading("Reset for startup test")

    def tearDown(self):
        self.temp_dir.cleanup()

    def test_startup_recovery_success_with_clean_state(self):
        state_file = os.path.join(self.temp_dir.name, "paper_trades.json")
        AtomicStateManager.atomic_save_json(state_file, [], backup=False)

        manager = CrashRecoveryManager()
        ok, report = manager.perform_startup_recovery(
            local_trades_file=state_file,
            active_exchanges=["binance"]
        )
        self.assertTrue(ok)
        self.assertTrue(report["trading_enabled"])
        self.assertTrue(self.ks.is_trading_allowed())

    def test_startup_recovery_blocks_when_state_corrupted(self):
        state_file = os.path.join(self.temp_dir.name, "corrupt_trades.json")
        with open(state_file, 'w') as f:
            f.write("corrupted json syntax...")

        manager = CrashRecoveryManager()
        ok, report = manager.perform_startup_recovery(
            local_trades_file=state_file,
            active_exchanges=["binance"]
        )
        self.assertFalse(ok)
        self.assertFalse(report["trading_enabled"])
        self.assertFalse(self.ks.is_trading_allowed())
        self.assertEqual(self.ks.state, GlobalTradingState.RECOVERY_REQUIRED)


if __name__ == "__main__":
    unittest.main()
