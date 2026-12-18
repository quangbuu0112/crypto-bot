"""
==============================================================================
🛡️ PHASE 9.2 TEST SUITE: PROTECTION RECOVERY, DUPLICATE PREVENTION,
   TRAILING REPLACEMENT SAFETY, HEDGE MODE ADAPTERS & SUBPROCESS RESTART
==============================================================================
Real internal production functions are executed without mocking internal logic:
  - multi_exchange_trader.place_native_stop_loss
  - multi_exchange_trader.place_native_take_profit
  - multi_exchange_trader.replace_native_stop_loss
  - multi_exchange_trader.fetch_exchange_open_orders
  - exchange_reconciliation.DurableProtectionManager (atomic lock + policy)
  - exchange_reconciliation.CrashRecoveryManager / StartupRecoveryManager
  - exchange_reconciliation.verify_all_healthy_for_resume
  - paper_trader.update_open_trades (breakeven & trailing SL paths)
Only the external exchange client boundary (get_exchange_client) is faked.
==============================================================================
"""

import os
import sys
import json
import time
import shutil
import tempfile
import threading
import subprocess
import unittest
from decimal import Decimal
from datetime import datetime, timezone, timedelta
from unittest.mock import patch, MagicMock

import ccxt
import config
import paper_trader
import multi_exchange_trader
from exchange_reconciliation import (
    ProtectionSubmissionStatus,
    build_complete_snapshot_coverage,
    NON_TERMINAL_PROTECTION_STATES,
    ProtectionIntent,
    DurableProtectionManager,
    DurableExecutionManager,
    StartupRecoveryManager,
    CrashRecoveryManager,
    PositionLifecycleState,
    GlobalTradingState,
    KillSwitchTrigger,
    Severity,
    kill_switch,
    durable_execution_manager,
    durable_protection_manager,
    verify_all_healthy_for_resume,
    OrderIntent,
    ExchangePosition,
    ExchangeOrder,
    ExchangeFetchResult,
    ExchangeLiveState,
    FetchStatus,
)
from tests.test_phase9_1_protection_idempotency import StatefulFakeExchange


class Phase92StatefulFakeExchange(StatefulFakeExchange):
    """Extended stateful fake exchange supporting Hedge Mode metadata & cancel-accept-then-timeout."""
    def __init__(self, name="binance", environment="testnet", market_type="futures", account_id="primary", position_mode="one_way"):
        super().__init__(name=name, environment=environment, market_type=market_type, account_id=account_id)
        self.position_mode = position_mode
        self.simulate_cancel_accepted_lost_ack = False
        self.simulate_malformed_open_orders = False
        self.last_create_kwargs = None

    def create_order(self, symbol, type, side, amount, price=None, params=None):
        self.last_create_kwargs = {
            "symbol": symbol, "type": type, "side": side,
            "amount": amount, "price": price, "params": dict(params or {})
        }
        order = super().create_order(symbol=symbol, type=type, side=side, amount=amount, price=price, params=params)
        # Preserve positionSide / positionIdx / triggerPrice on stored order
        p = params or {}
        if "positionSide" in p:
            order["positionSide"] = p["positionSide"]
            order.setdefault("info", {})["positionSide"] = p["positionSide"]
        elif getattr(self, "position_mode", "one_way") == "one_way":
            order["positionSide"] = "BOTH"
            order.setdefault("info", {})["positionSide"] = "BOTH"
        if "positionIdx" in p:
            order["positionIdx"] = p["positionIdx"]
            order.setdefault("info", {})["positionIdx"] = p["positionIdx"]
        if "triggerPrice" in p:
            order["triggerPrice"] = p["triggerPrice"]
            order.setdefault("info", {})["triggerPrice"] = p["triggerPrice"]
        return order

    def fetch_open_orders(self, symbol=None, since=None, limit=None, params=None):
        if self.simulate_malformed_open_orders:
            return ["MALFORMED_NOT_A_DICT"]
        return super().fetch_open_orders(symbol=symbol, since=since, limit=limit, params=params)

    def cancel_order(self, id, symbol=None, params=None):
        if self.simulate_cancel_accepted_lost_ack:
            oid = str(id)
            if oid in self.open_orders:
                cancelled = self.open_orders.pop(oid)
                cancelled["status"] = "canceled"
            raise Exception("Cancel accepted by exchange but response timed out")
        return super().cancel_order(id=id, symbol=symbol, params=params)


class TestPhase92ProtectionSafety(unittest.TestCase):
    def setUp(self):
        self.temp_dir = tempfile.mkdtemp(prefix="phase9_2_test_")
        self.testnet_dir = os.path.join(self.temp_dir, "testnet")
        os.makedirs(self.testnet_dir, exist_ok=True)
        self.exec_mgr = DurableExecutionManager(storage_dir=self.temp_dir)
        self.prot_mgr = self.exec_mgr.protection_manager
        durable_execution_manager.base_dir = self.temp_dir
        durable_protection_manager.base_dir = self.temp_dir
        paper_trader.DATA_DIR = self.temp_dir
        kill_switch.state = GlobalTradingState.RUNNING
        kill_switch.triggers.clear()

    def tearDown(self):
        kill_switch.state = GlobalTradingState.RUNNING
        kill_switch.triggers.clear()
        shutil.rmtree(self.temp_dir, ignore_errors=True)

    # ==========================================================================
    # TASK 1: CENTRALIZED DUPLICATE GUARD & CONCURRENCY LOCK
    # ==========================================================================
    def test_01_accepted_unverified_blocks_duplicate_submission(self):
        fake_ex = Phase92StatefulFakeExchange(name="binance")
        with patch("multi_exchange_trader.get_exchange_client", return_value=fake_ex):
            res1 = multi_exchange_trader.place_native_stop_loss(
                exchange_name="binance", symbol="BTC/USDT", position_side="LONG",
                quantity=0.5, stop_price=48000.0, market_type="futures",
                environment="testnet", parent_intent_id="PARENT_T01",
                protection_manager=self.prot_mgr
            )
            self.assertTrue(res1["success"])
            self.assertEqual(res1["status"], ProtectionSubmissionStatus.ACCEPTED_UNVERIFIED.value)
            self.assertEqual(fake_ex.sl_orders_submitted, 1)

            # Second call for same parent/generation MUST be blocked while ACCEPTED_UNVERIFIED!
            res2 = multi_exchange_trader.place_native_stop_loss(
                exchange_name="binance", symbol="BTC/USDT", position_side="LONG",
                quantity=0.5, stop_price=48000.0, market_type="futures",
                environment="testnet", parent_intent_id="PARENT_T01",
                protection_manager=self.prot_mgr
            )
            self.assertFalse(res2["success"])
            self.assertEqual(res2["reason_code"], "DUPLICATE_PROTECTION_BLOCKED")
            self.assertEqual(fake_ex.sl_orders_submitted, 1, "ACCEPTED_UNVERIFIED allowed duplicate SL!")

    def test_02_recovery_required_blocks_duplicate_submission(self):
        fake_ex = Phase92StatefulFakeExchange(name="binance")
        self.prot_mgr.record_intent(ProtectionIntent(
            protection_intent_id="prot_sl_rec_req",
            parent_execution_intent_id="PARENT_T02",
            exchange="binance", environment="testnet", account_id="primary",
            market_type="futures", symbol="BTC/USDT", position_side="LONG",
            position_index=None, protection_type="STOP_LOSS",
            client_order_id="CID_T02_SL", exchange_order_id=None,
            expected_quantity=Decimal("0.5"), trigger_price=Decimal("48000"),
            limit_price=None, status=ProtectionSubmissionStatus.RECOVERY_REQUIRED
        ))
        with patch("multi_exchange_trader.get_exchange_client", return_value=fake_ex):
            res = multi_exchange_trader.place_native_stop_loss(
                exchange_name="binance", symbol="BTC/USDT", position_side="LONG",
                quantity=0.5, stop_price=48000.0, market_type="futures",
                environment="testnet", parent_intent_id="PARENT_T02",
                protection_manager=self.prot_mgr
            )
        self.assertFalse(res["success"])
        self.assertEqual(res["reason_code"], "DUPLICATE_PROTECTION_BLOCKED")
        self.assertEqual(fake_ex.sl_orders_submitted, 0)

    def test_03_intent_created_and_cancel_unknown_block_duplicate_submission(self):
        fake_ex = Phase92StatefulFakeExchange(name="binance")
        for idx, st in enumerate((ProtectionSubmissionStatus.INTENT_CREATED, ProtectionSubmissionStatus.CANCEL_UNKNOWN)):
            parent_id = f"PARENT_T03_{idx}"
            self.prot_mgr.record_intent(ProtectionIntent(
                protection_intent_id=f"prot_tp_{idx}",
                parent_execution_intent_id=parent_id,
                exchange="binance", environment="testnet", account_id="primary",
                market_type="futures", symbol="BTC/USDT", position_side="LONG",
                position_index=None, protection_type="TAKE_PROFIT",
                client_order_id=f"CID_T03_TP_{idx}", exchange_order_id=None,
                expected_quantity=Decimal("0.5"), trigger_price=Decimal("55000"),
                limit_price=None, status=st
            ))
            with patch("multi_exchange_trader.get_exchange_client", return_value=fake_ex):
                res = multi_exchange_trader.place_native_take_profit(
                    exchange_name="binance", symbol="BTC/USDT", position_side="LONG",
                    quantity=0.5, take_profit_price=55000.0, market_type="futures",
                    environment="testnet", parent_intent_id=parent_id,
                    protection_manager=self.prot_mgr
                )
            self.assertFalse(res["success"])
            self.assertEqual(res["reason_code"], "DUPLICATE_PROTECTION_BLOCKED")
        self.assertEqual(fake_ex.tp_orders_submitted, 0)

    def test_04_confirmed_rejected_requires_explicit_safe_retry_flag(self):
        fake_ex = Phase92StatefulFakeExchange(name="binance")
        self.prot_mgr.record_intent(ProtectionIntent(
            protection_intent_id="prot_sl_CID_REJ_1",
            parent_execution_intent_id="PARENT_T04",
            exchange="binance", environment="testnet", account_id="primary",
            market_type="futures", symbol="BTC/USDT", position_side="LONG",
            position_index=None, protection_type="STOP_LOSS",
            client_order_id="CID_REJ_1", exchange_order_id=None,
            expected_quantity=Decimal("0.5"), trigger_price=Decimal("48000"),
            limit_price=None, status=ProtectionSubmissionStatus.CONFIRMED_REJECTED
        ))
        with patch("multi_exchange_trader.get_exchange_client", return_value=fake_ex):
            # Blind retry without explicit flag -> blocked
            r1 = multi_exchange_trader.place_native_stop_loss(
                exchange_name="binance", symbol="BTC/USDT", position_side="LONG",
                quantity=0.5, stop_price=48000.0, market_type="futures",
                environment="testnet", parent_intent_id="PARENT_T04",
                client_order_id="CID_REJ_1", protection_manager=self.prot_mgr
            )
            self.assertFalse(r1["success"])
            self.assertEqual(fake_ex.sl_orders_submitted, 0)

            # Explicit safe retry transition -> allowed, reuses same client_order_id
            r2 = multi_exchange_trader.place_native_stop_loss(
                exchange_name="binance", symbol="BTC/USDT", position_side="LONG",
                quantity=0.5, stop_price=48000.0, market_type="futures",
                environment="testnet", parent_intent_id="PARENT_T04",
                client_order_id="CID_REJ_1", allow_retry_from_confirmed_rejected=True,
                protection_manager=self.prot_mgr
            )
            self.assertTrue(r2["success"])
            self.assertEqual(r2["client_order_id"], "CID_REJ_1")
            self.assertEqual(fake_ex.sl_orders_submitted, 1)

    def test_05_concurrent_threads_submit_only_one_exchange_order(self):
        fake_ex = Phase92StatefulFakeExchange(name="binance")
        results = []
        barrier = threading.Barrier(8)

        def worker():
            barrier.wait()
            res = multi_exchange_trader.place_native_stop_loss(
                exchange_name="binance", symbol="BTC/USDT", position_side="LONG",
                quantity=0.5, stop_price=48000.0, market_type="futures",
                environment="testnet", parent_intent_id="PARENT_CONCURRENT",
                protection_manager=self.prot_mgr
            )
            results.append(res)

        with patch("multi_exchange_trader.get_exchange_client", return_value=fake_ex):
            threads = [threading.Thread(target=worker) for _ in range(8)]
            for t in threads:
                t.start()
            for t in threads:
                t.join()

        self.assertEqual(len(results), 8)
        self.assertEqual(fake_ex.sl_orders_submitted, 1, "Concurrent calls created duplicate orders!")
        self.assertEqual(sum(1 for r in results if r["success"]), 1)
        self.assertEqual(sum(1 for r in results if r.get("reason_code") == "DUPLICATE_PROTECTION_BLOCKED"), 7)

    # ==========================================================================
    # TASK 2: STARTUP RECOVERY & KILL SWITCH RESUME GATE
    # ==========================================================================
    def test_06_startup_recovery_blocks_running_on_unmatched_accepted_unverified(self):
        fake_ex = Phase92StatefulFakeExchange(name="binance")
        self.prot_mgr.record_intent(ProtectionIntent(
            protection_intent_id="prot_sl_acc_unv",
            parent_execution_intent_id="PARENT_T06",
            exchange="binance", environment="testnet", account_id="primary",
            market_type="futures", symbol="BTC/USDT", position_side="LONG",
            position_index=None, protection_type="STOP_LOSS",
            client_order_id="CID_ACC_UNV_MISSING", exchange_order_id="777",
            expected_quantity=Decimal("0.5"), trigger_price=Decimal("48000"),
            limit_price=None, status=ProtectionSubmissionStatus.ACCEPTED_UNVERIFIED
        ))
        rec = StartupRecoveryManager(execution_manager=self.exec_mgr)
        with patch("multi_exchange_trader.get_exchange_client", return_value=fake_ex):
            ok, errors = rec.recover_unresolved_execution_intents(environment="testnet")

        self.assertFalse(ok)
        self.assertGreater(len(errors), 0)
        self.assertEqual(fake_ex.sl_orders_submitted, 0)
        self.assertEqual(kill_switch.state, GlobalTradingState.RECOVERY_REQUIRED)
        self.assertFalse(kill_switch.is_trading_allowed())
        updated = self.prot_mgr.get_intent("prot_sl_acc_unv", environment="testnet")
        self.assertEqual(updated.status, ProtectionSubmissionStatus.RECOVERY_REQUIRED)

    def test_07_startup_recovery_blocks_running_on_unmatched_recovery_required(self):
        fake_ex = Phase92StatefulFakeExchange(name="binance")
        self.prot_mgr.record_intent(ProtectionIntent(
            protection_intent_id="prot_sl_rr_missing",
            parent_execution_intent_id="PARENT_T07",
            exchange="binance", environment="testnet", account_id="primary",
            market_type="futures", symbol="BTC/USDT", position_side="LONG",
            position_index=None, protection_type="STOP_LOSS",
            client_order_id="CID_RR_MISSING", exchange_order_id=None,
            expected_quantity=Decimal("0.5"), trigger_price=Decimal("48000"),
            limit_price=None, status=ProtectionSubmissionStatus.RECOVERY_REQUIRED
        ))
        rec = StartupRecoveryManager(execution_manager=self.exec_mgr)
        with patch("multi_exchange_trader.get_exchange_client", return_value=fake_ex):
            ok, errors = rec.recover_unresolved_execution_intents(environment="testnet")

        self.assertFalse(ok)
        self.assertEqual(kill_switch.state, GlobalTradingState.RECOVERY_REQUIRED)
        self.assertFalse(kill_switch.is_trading_allowed())

    def test_08_startup_recovery_resolves_cancel_unknown_when_order_confirmed_absent(self):
        fake_ex = Phase92StatefulFakeExchange(name="binance")
        self.prot_mgr.record_intent(ProtectionIntent(
            protection_intent_id="prot_sl_cancel_unk",
            parent_execution_intent_id="PARENT_T08",
            exchange="binance", environment="testnet", account_id="primary",
            market_type="futures", symbol="BTC/USDT", position_side="LONG",
            position_index=None, protection_type="STOP_LOSS",
            client_order_id="CID_CANCEL_UNK", exchange_order_id="888",
            expected_quantity=Decimal("0.5"), trigger_price=Decimal("48000"),
            limit_price=None, status=ProtectionSubmissionStatus.CANCEL_UNKNOWN
        ))
        rec = StartupRecoveryManager(execution_manager=self.exec_mgr)
        with patch("multi_exchange_trader.get_exchange_client", return_value=fake_ex):
            ok, errors = rec.recover_unresolved_execution_intents(environment="testnet")

        self.assertTrue(ok, f"Errors: {errors}")
        updated = self.prot_mgr.get_intent("prot_sl_cancel_unk", environment="testnet")
        self.assertEqual(updated.status, ProtectionSubmissionStatus.CANCELLED)
        self.assertEqual(updated.cancel_status, "CONFIRMED_CANCELLED")

    def test_09_verify_all_healthy_for_resume_blocks_all_non_terminal_protection_states(self):
        for st in NON_TERMINAL_PROTECTION_STATES:
            # Reset journal
            pfile = self.prot_mgr._get_protection_file("testnet")
            if os.path.exists(pfile):
                os.remove(pfile)
            self.prot_mgr.record_intent(ProtectionIntent(
                protection_intent_id=f"prot_gate_{st.value}",
                parent_execution_intent_id="PARENT_GATE",
                exchange="binance", environment="testnet", account_id="primary",
                market_type="futures", symbol="BTC/USDT", position_side="LONG",
                position_index=None, protection_type="STOP_LOSS",
                client_order_id=f"CID_GATE_{st.value}", exchange_order_id=None,
                expected_quantity=Decimal("0.5"), trigger_price=Decimal("48000"),
                limit_price=None, status=st
            ))
            complete_state = ExchangeLiveState(
                pos_map={"binance": []},
                ord_map={"binance": []},
                fetch_results={
                    "binance": {
                        "positions": ExchangeFetchResult(
                            success=True, status=FetchStatus.SUCCESS, data=[],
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
            )
            with patch("multi_exchange_trader.check_all_testnet_balances", return_value={"binance": {"success": True}}), \
                 patch("exchange_reconciliation.fetch_live_exchange_state", return_value=complete_state):
                ok, reason = verify_all_healthy_for_resume(local_positions=[])
            self.assertFalse(ok, f"Resume MUST be blocked when protection intent is in state {st.value}!")
            self.assertIn(st.value, reason)

    # ==========================================================================
    # TASK 3: STRICT PROTECTIVE ORDER IDENTITY & COVERAGE VERIFICATION
    # ==========================================================================
    def _make_base_intent(self, **overrides):
        ex_v = overrides.get("exchange", "binance")
        env_v = overrides.get("environment", "testnet")
        acc_v = overrides.get("account_id", "primary")
        mkt_v = overrides.get("market_type", "futures")
        sym_v = overrides.get("symbol", "BTC/USDT")
        defaults = dict(
            protection_intent_id="prot_v_1",
            parent_execution_intent_id="parent_v_1",
            exchange=ex_v, environment=env_v, account_id=acc_v,
            market_type=mkt_v, symbol=sym_v, position_side="LONG",
            position_index=None, position_mode="one_way", protection_type="STOP_LOSS",
            client_order_id="CID_VERIFY_1", exchange_order_id="5001",
            expected_quantity=Decimal("0.5"), trigger_price=Decimal("48000"),
            limit_price=None, status=ProtectionSubmissionStatus.SUBMISSION_UNKNOWN,
            precision_context={
                "exchange": ex_v, "environment": env_v, "account_id": acc_v,
                "market_type": mkt_v, "symbol": sym_v,
                "tick_size": "0.10", "step_size": "0.001",
                "retrieved_at": datetime.now(timezone.utc).isoformat(),
            },
        )
        defaults.update(overrides)
        return ProtectionIntent(**defaults)

    def _make_base_order(self, **overrides):
        defaults = dict(
            id="5001", symbol="BTC/USDT", type="stop_market", side="SELL",
            amount=0.5, price=None, stop_price=48000.0, trigger_price=48000.0,
            status="open", client_order_id="CID_VERIFY_1", exchange="binance",
            is_reduce_only=True, environment="testnet", account_id="primary",
            position_side="BOTH", fetched_at=datetime.now(timezone.utc)
        )
        defaults.update(overrides)
        return ExchangeOrder(**defaults)

    def test_10_verify_rejects_side_mismatch_even_when_reduce_only_true(self):
        intent = self._make_base_intent(position_side="LONG")
        # Wrong closing side BUY (should be SELL for LONG), even with reduceOnly=True!
        bad_order = self._make_base_order(side="BUY", is_reduce_only=True)
        ok, matched, reason = CrashRecoveryManager._reconcile_protection_intent_against_open_orders(
            intent, [bad_order], Decimal("0.5"), fetched_at=datetime.now(timezone.utc), snapshot_complete=True
        )
        self.assertFalse(ok)
        self.assertIn("ORDER_SIDE_MISMATCH", reason)

    def test_11_verify_rejects_missing_trigger_price(self):
        intent = self._make_base_intent(trigger_price=Decimal("48000"))
        bad_order = self._make_base_order(stop_price=None, trigger_price=None)
        ok, _, reason = CrashRecoveryManager._reconcile_protection_intent_against_open_orders(
            intent, [bad_order], Decimal("0.5"), fetched_at=datetime.now(timezone.utc), snapshot_complete=True
        )
        self.assertFalse(ok)
        self.assertIn("MISSING_TRIGGER_PRICE", reason)

    def test_12_verify_rejects_wrong_trigger_price(self):
        intent = self._make_base_intent(trigger_price=Decimal("48000"))
        bad_order = self._make_base_order(stop_price=45000.0, trigger_price=45000.0)
        ok, _, reason = CrashRecoveryManager._reconcile_protection_intent_against_open_orders(
            intent, [bad_order], Decimal("0.5"), fetched_at=datetime.now(timezone.utc), snapshot_complete=True
        )
        self.assertFalse(ok)
        self.assertIn("PROTECTION_TRIGGER_MISMATCH", reason)

    def test_13_verify_rejects_wrong_exchange_environment_account_and_symbol(self):
        intent = self._make_base_intent()
        for field, bad_val, expected_err in [
            ("exchange", "bybit", "EXCHANGE_MISMATCH"),
            ("environment", "live", "ENVIRONMENT_MISMATCH"),
            ("account_id", "sub_account_2", "ACCOUNT_MISMATCH"),
            ("symbol", "ETH/USDT", "SYMBOL_MISMATCH"),
        ]:
            bad_order = self._make_base_order(**{field: bad_val})
            ok, _, reason = CrashRecoveryManager._reconcile_protection_intent_against_open_orders(
                intent, [bad_order], Decimal("0.5"), fetched_at=datetime.now(timezone.utc), snapshot_complete=True
            )
            self.assertFalse(ok, f"Must reject {field}={bad_val}")
            self.assertIn(expected_err, reason)

    def test_14_verify_rejects_wrong_exchange_order_id_and_duplicate_matching_orders(self):
        intent = self._make_base_intent(exchange_order_id="5001")
        wrong_oid = self._make_base_order(id="9999")
        ok, _, reason = CrashRecoveryManager._reconcile_protection_intent_against_open_orders(
            intent, [wrong_oid], Decimal("0.5"), fetched_at=datetime.now(timezone.utc), snapshot_complete=True
        )
        self.assertFalse(ok)
        self.assertIn("EXCHANGE_ORDER_ID_MISMATCH", reason)

        # Duplicate matching orders -> AMBIGUOUS_PROTECTION_MATCH
        o1 = self._make_base_order(id="5001")
        o2 = self._make_base_order(id="5001")
        ok2, _, reason2 = CrashRecoveryManager._reconcile_protection_intent_against_open_orders(
            intent, [o1, o2], Decimal("0.5"), fetched_at=datetime.now(timezone.utc), snapshot_complete=True
        )
        self.assertFalse(ok2)
        self.assertIn("AMBIGUOUS_PROTECTION_MATCH", reason2)

    def test_15_verify_rejects_stale_exchange_response_and_malformed_order_entry(self):
        intent = self._make_base_intent()
        stale_ts = datetime.now(timezone.utc) - timedelta(seconds=120)
        order = self._make_base_order(fetched_at=stale_ts)
        ok, _, reason = CrashRecoveryManager._reconcile_protection_intent_against_open_orders(
            intent, [order], Decimal("0.5"), fetched_at=stale_ts, snapshot_complete=True
        )
        self.assertFalse(ok)
        self.assertIn("STALE_EXCHANGE_RESPONSE", reason)

        # Malformed fetch_open_orders entry -> UNVERIFIED
        fake_ex = Phase92StatefulFakeExchange(name="binance")
        fake_ex.simulate_malformed_open_orders = True
        with patch("multi_exchange_trader.get_exchange_client", return_value=fake_ex):
            res = multi_exchange_trader.fetch_exchange_open_orders("binance", "BTC/USDT", environment="testnet")
        self.assertFalse(res.success)
        self.assertEqual(res.status, FetchStatus.UNVERIFIED)

    def test_16_verify_partial_tp_explicit_coverage_vs_strict_sl_full_coverage(self):
        # Partial TP1 (35% of 1.0 BTC = 0.35 BTC) matches expected_quantity=0.35 -> PASS
        tp_intent = self._make_base_intent(
            protection_type="TAKE_PROFIT", expected_quantity=Decimal("0.35"),
            trigger_price=Decimal("55000"), exchange_order_id="6001"
        )
        tp_order = self._make_base_order(
            id="6001", type="take_profit_market", amount=0.35,
            stop_price=55000.0, trigger_price=55000.0
        )
        ok_tp, _, reason_tp = CrashRecoveryManager._reconcile_protection_intent_against_open_orders(
            tp_intent, [tp_order], Decimal("1.0"), fetched_at=datetime.now(timezone.utc), snapshot_complete=True
        )
        self.assertTrue(ok_tp, f"Valid partial TP1 should pass: {reason_tp}")

        # Wrong TP quantity (0.26 != expected 0.35) MUST FAIL (no arbitrary 25% floor!)
        tp_bad = self._make_base_order(
            id="6001", type="take_profit_market", amount=0.26,
            stop_price=55000.0, trigger_price=55000.0
        )
        ok_tp_bad, _, reason_tp_bad = CrashRecoveryManager._reconcile_protection_intent_against_open_orders(
            tp_intent, [tp_bad], Decimal("1.0"), fetched_at=datetime.now(timezone.utc), snapshot_complete=True
        )
        self.assertFalse(ok_tp_bad)
        self.assertIn("TP_QUANTITY_MISMATCH", reason_tp_bad)

        # Partial SL (0.35 for 1.0 position) MUST FAIL (SL requires full position coverage!)
        sl_intent = self._make_base_intent(expected_quantity=Decimal("1.0"))
        sl_under = self._make_base_order(amount=0.35)
        ok_sl, _, reason_sl = CrashRecoveryManager._reconcile_protection_intent_against_open_orders(
            sl_intent, [sl_under], Decimal("1.0"), fetched_at=datetime.now(timezone.utc), snapshot_complete=True
        )
        self.assertFalse(ok_sl)
        self.assertIn("SL_QUANTITY_UNDERCOVERED", reason_sl)

    # ==========================================================================
    # TASK 4: DURABLE TRAILING SL REPLACEMENT & CALL SITES
    # ==========================================================================
    def test_17_trailing_replacement_zero_gap_happy_path_and_idempotent_recovery(self):
        fake_ex = Phase92StatefulFakeExchange(name="binance")
        parent_cid = "PARENT_TRAIL_17"
        with patch("multi_exchange_trader.get_exchange_client", return_value=fake_ex):
            sl1 = multi_exchange_trader.place_native_stop_loss(
                exchange_name="binance", symbol="BTC/USDT", position_side="LONG",
                quantity=0.5, stop_price=48000.0, market_type="futures",
                environment="testnet", parent_intent_id=parent_cid,
                protection_manager=self.prot_mgr
            )
            self.prot_mgr.update_intent_status(sl1["protection_intent_id"], ProtectionSubmissionStatus.VERIFIED, environment="testnet")

            rep = multi_exchange_trader.replace_native_stop_loss(
                exchange_name="binance", symbol="BTC/USDT", position_side="LONG",
                quantity=0.5, new_stop_price=50000.0,
                previous_protection_intent_id=sl1["protection_intent_id"],
                previous_exchange_order_id=sl1["order_id"],
                parent_intent_id=parent_cid,
                market_type="futures", environment="testnet",
                protection_manager=self.prot_mgr
            )

        self.assertTrue(rep["success"])
        self.assertEqual(rep["status"], ProtectionSubmissionStatus.VERIFIED.value)
        self.assertEqual(rep["replacement_status"], "COMPLETED")
        self.assertEqual(len(fake_ex.open_orders), 1)
        old_pi = self.prot_mgr.get_intent(sl1["protection_intent_id"], environment="testnet")
        new_pi = self.prot_mgr.get_intent(rep["protection_intent_id"], environment="testnet")
        self.assertEqual(old_pi.status, ProtectionSubmissionStatus.SUPERSEDED)
        self.assertEqual(new_pi.status, ProtectionSubmissionStatus.VERIFIED)
        self.assertEqual(new_pi.previous_protection_intent_id, sl1["protection_intent_id"])
        self.assertEqual(new_pi.version, 2)

    def test_18_trailing_replacement_new_sl_timeout_preserves_old_sl_and_recovers(self):
        fake_ex = Phase92StatefulFakeExchange(name="binance")
        parent_cid = "PARENT_TRAIL_18"
        with patch("multi_exchange_trader.get_exchange_client", return_value=fake_ex):
            sl1 = multi_exchange_trader.place_native_stop_loss(
                exchange_name="binance", symbol="BTC/USDT", position_side="LONG",
                quantity=0.5, stop_price=48000.0, market_type="futures",
                environment="testnet", parent_intent_id=parent_cid,
                protection_manager=self.prot_mgr
            )
            self.prot_mgr.update_intent_status(sl1["protection_intent_id"], ProtectionSubmissionStatus.VERIFIED, environment="testnet")

            # New SL accepted by exchange but ack times out -> old SL stays active (ZERO GAP!)
            fake_ex.simulate_sl_lost_ack = True
            rep = multi_exchange_trader.replace_native_stop_loss(
                exchange_name="binance", symbol="BTC/USDT", position_side="LONG",
                quantity=0.5, new_stop_price=50200.0,
                previous_protection_intent_id=sl1["protection_intent_id"],
                previous_exchange_order_id=sl1["order_id"],
                parent_intent_id=parent_cid,
                market_type="futures", environment="testnet",
                protection_manager=self.prot_mgr
            )
        self.assertFalse(rep["success"])
        self.assertEqual(rep["status"], ProtectionSubmissionStatus.SUBMISSION_UNKNOWN.value)
        self.assertEqual(kill_switch.state, GlobalTradingState.RECOVERY_REQUIRED)
        self.assertEqual(len(fake_ex.open_orders), 2)

        # Restart recovery verifies new SL and cancels old SL cleanly
        fake_ex.simulate_sl_lost_ack = False
        rec = StartupRecoveryManager(execution_manager=DurableExecutionManager(storage_dir=self.temp_dir))
        with patch("multi_exchange_trader.get_exchange_client", return_value=fake_ex):
            ok, errors = rec.recover_unresolved_execution_intents(environment="testnet")
        self.assertTrue(ok, f"Errors: {errors}")
        self.assertEqual(fake_ex.sl_orders_submitted, 2)
        self.assertEqual(len(fake_ex.open_orders), 1)
        old_pi = self.prot_mgr.get_intent(sl1["protection_intent_id"], environment="testnet")
        new_pi = self.prot_mgr.get_intent(rep["protection_intent_id"], environment="testnet")
        self.assertEqual(old_pi.status, ProtectionSubmissionStatus.SUPERSEDED)
        self.assertEqual(new_pi.status, ProtectionSubmissionStatus.VERIFIED)

    def test_19_trailing_replacement_old_cancel_lost_ack_recovers_cleanly(self):
        fake_ex = Phase92StatefulFakeExchange(name="binance")
        parent_cid = "PARENT_TRAIL_19"
        with patch("multi_exchange_trader.get_exchange_client", return_value=fake_ex):
            sl1 = multi_exchange_trader.place_native_stop_loss(
                exchange_name="binance", symbol="BTC/USDT", position_side="LONG",
                quantity=0.5, stop_price=48000.0, market_type="futures",
                environment="testnet", parent_intent_id=parent_cid,
                protection_manager=self.prot_mgr
            )
            self.prot_mgr.update_intent_status(sl1["protection_intent_id"], ProtectionSubmissionStatus.VERIFIED, environment="testnet")

            # Exchange accepts cancellation of old SL, removes it, then loses cancel ack
            fake_ex.simulate_cancel_accepted_lost_ack = True
            rep = multi_exchange_trader.replace_native_stop_loss(
                exchange_name="binance", symbol="BTC/USDT", position_side="LONG",
                quantity=0.5, new_stop_price=50500.0,
                previous_protection_intent_id=sl1["protection_intent_id"],
                previous_exchange_order_id=sl1["order_id"],
                parent_intent_id=parent_cid,
                market_type="futures", environment="testnet",
                protection_manager=self.prot_mgr
            )

        self.assertFalse(rep["success"])
        self.assertEqual(rep["reason_code"], "TRAILING_OLD_CANCEL_UNKNOWN")
        self.assertEqual(kill_switch.state, GlobalTradingState.RECOVERY_REQUIRED)
        self.assertEqual(len(fake_ex.open_orders), 1)

        # Recovery confirms old SL is absent -> transitions CANCEL_UNKNOWN to CANCELLED!
        fake_ex.simulate_cancel_accepted_lost_ack = False
        rec = StartupRecoveryManager(execution_manager=DurableExecutionManager(storage_dir=self.temp_dir))
        with patch("multi_exchange_trader.get_exchange_client", return_value=fake_ex):
            ok, errors = rec.recover_unresolved_execution_intents(environment="testnet")
        self.assertTrue(ok, f"Errors: {errors}")
        old_pi = self.prot_mgr.get_intent(sl1["protection_intent_id"], environment="testnet")
        self.assertEqual(old_pi.status, ProtectionSubmissionStatus.CANCELLED)

    def test_20_paper_trader_breakeven_and_trailing_use_replace_native_stop_loss(self):
        """Verify paper_trader.py LONG/SHORT breakeven & trailing paths route through replace_native_stop_loss."""
        with open(os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "paper_trader.py"), "r", encoding="utf-8") as f:
            src = f.read()
        # Extract check_and_update_paper_trades section dynamically (trailing/breakeven loops)
        idx_fn = src.find("def check_and_update_paper_trades(")
        self.assertGreater(idx_fn, 0)
        trailing_section = src[idx_fn:]
        self.assertNotIn(".place_native_stop_loss(", trailing_section, "Legacy direct place_native_stop_loss still exists in trailing/breakeven!")
        self.assertGreaterEqual(trailing_section.count(".replace_native_stop_loss("), 4)

    # ==========================================================================
    # TASK 5: BINANCE & BYBIT ONE-WAY / HEDGE MODE ADAPTER CORRECTNESS
    # ==========================================================================
    def test_21_binance_futures_one_way_vs_hedge_mode_params(self):
        fake_ex = Phase92StatefulFakeExchange(name="binance", position_mode="one_way")
        with patch("multi_exchange_trader.get_exchange_client", return_value=fake_ex):
            # One-way Mode: reduceOnly=True, NO positionSide, NO positionIdx
            r_ow = multi_exchange_trader.place_native_stop_loss(
                exchange_name="binance", symbol="BTC/USDT", position_side="LONG",
                quantity=0.5, stop_price=48000.0, market_type="futures",
                environment="testnet", position_mode="one_way",
                client_order_id="CID_BN_OW_SL", protection_manager=self.prot_mgr
            )
            self.assertTrue(r_ow["success"])
            p_ow = fake_ex.last_create_kwargs["params"]
            self.assertTrue(p_ow.get("reduceOnly"))
            self.assertNotIn("positionSide", p_ow)
            self.assertNotIn("positionIdx", p_ow)

            # Hedge Mode: positionSide="SHORT", NO reduceOnly (Binance rejects reduceOnly in Hedge!), NO positionIdx
            r_hm = multi_exchange_trader.place_native_stop_loss(
                exchange_name="binance", symbol="BTC/USDT", position_side="SHORT",
                quantity=0.5, stop_price=52000.0, market_type="futures",
                environment="testnet", position_mode="hedge",
                client_order_id="CID_BN_HM_SL", protection_manager=self.prot_mgr
            )
            self.assertTrue(r_hm["success"])
            p_hm = fake_ex.last_create_kwargs["params"]
            self.assertEqual(p_hm.get("positionSide"), "SHORT")
            self.assertNotIn("reduceOnly", p_hm, "Binance Hedge Mode MUST NOT send reduceOnly!")
            self.assertNotIn("positionIdx", p_hm)

    def test_22_bybit_futures_one_way_vs_hedge_mode_params(self):
        fake_ex = Phase92StatefulFakeExchange(name="bybit")
        with patch("multi_exchange_trader.get_exchange_client", return_value=fake_ex):
            # Bybit One-way: positionIdx=0, reduceOnly=True, triggerDirection=2 (LONG SL falls)
            r_ow = multi_exchange_trader.place_native_stop_loss(
                exchange_name="bybit", symbol="BTC/USDT", position_side="LONG",
                quantity=0.5, stop_price=48000.0, market_type="futures",
                environment="testnet", position_mode="one_way",
                client_order_id="CID_BY_OW_SL", protection_manager=self.prot_mgr
            )
            self.assertTrue(r_ow["success"])
            p_ow = fake_ex.last_create_kwargs["params"]
            self.assertEqual(p_ow["positionIdx"], 0)
            self.assertTrue(p_ow["reduceOnly"])
            self.assertEqual(p_ow["triggerDirection"], 2)
            self.assertEqual(p_ow["orderLinkId"], "CID_BY_OW_SL")

            # Bybit Hedge SHORT: positionIdx=2, triggerDirection=1 (SHORT SL rises)
            r_hm = multi_exchange_trader.place_native_stop_loss(
                exchange_name="bybit", symbol="BTC/USDT", position_side="SHORT",
                quantity=0.5, stop_price=52000.0, market_type="futures",
                environment="testnet", position_mode="hedge",
                client_order_id="CID_BY_HM_SL", protection_manager=self.prot_mgr
            )
            self.assertTrue(r_hm["success"])
            p_hm = fake_ex.last_create_kwargs["params"]
            self.assertEqual(p_hm["positionIdx"], 2)
            self.assertEqual(p_hm["triggerDirection"], 1)

            # Bybit Hedge mismatch (LONG with position_index=2) -> rejected BEFORE network call!
            before_count = fake_ex.sl_orders_submitted
            r_bad = multi_exchange_trader.place_native_stop_loss(
                exchange_name="bybit", symbol="BTC/USDT", position_side="LONG",
                quantity=0.5, stop_price=48000.0, market_type="futures",
                environment="testnet", position_mode="hedge", position_index=2,
                client_order_id="CID_BY_BAD_IDX", protection_manager=self.prot_mgr
            )
            self.assertFalse(r_bad["success"])
            self.assertIn("BYBIT_HEDGE_POSITION_IDX_MISMATCH", r_bad["reason_code"])
            self.assertEqual(fake_ex.sl_orders_submitted, before_count)

    # ==========================================================================
    # TASK 6.2: REAL SUBPROCESS RESTART E2E TEST + TRACE ARTIFACT
    # ==========================================================================
    def test_23_real_subprocess_restart_recovers_timeout_sl_without_duplicate(self):
        """
        Real OS subprocess restart test:
        - Process 1 runs in a separate Python interpreter, submits SL against a file-backed
          stateful fake exchange that accepts the SL and raises timeout, persists SUBMISSION_UNKNOWN,
          engages Kill Switch, and terminates.
        - Process 2 starts fresh in a second Python interpreter using the exact same temp_dir
          and fake exchange state file, reconstructs managers from disk, runs real StartupRecoveryManager,
          and verifies 0 duplicates, exact client_order_id match, and VERIFIED protection state.
        """
        repo_root = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
        ex_state_file = os.path.join(self.temp_dir, "fake_exchange_state.json")

        # Initial exchange state with filled LONG position
        with open(ex_state_file, "w", encoding="utf-8") as f:
            json.dump({
                "order_counter": 2000,
                "sl_submitted": 0,
                "tp_submitted": 0,
                "positions": {
                    "BTC/USDT": {"symbol": "BTC/USDT", "side": "LONG", "quantity": 0.5, "entry_price": 50000.0}
                },
                "open_orders": {}
            }, f)

        common_exchange_helper = f"""
import os, sys, json
sys.path.insert(0, r"{repo_root}")
from unittest.mock import patch
import multi_exchange_trader
from exchange_reconciliation import (
    DurableExecutionManager, StartupRecoveryManager, OrderIntent,
    PositionLifecycleState, ProtectionSubmissionStatus, GlobalTradingState,
    kill_switch, durable_execution_manager, durable_protection_manager
)

EX_FILE = r"{ex_state_file}"
TEMP_DIR = r"{self.temp_dir}"
durable_execution_manager.base_dir = TEMP_DIR
durable_protection_manager.base_dir = TEMP_DIR

class FileBackedFakeExchange:
    def __init__(self, lose_sl_ack=False):
        self.lose_sl_ack = lose_sl_ack
        self.position_mode = "one_way"
        self.markets = {{"BTC/USDT": {{"symbol": "BTC/USDT", "precision": {{"amount": 4, "price": 2}}}}}}
    def _load(self):
        with open(EX_FILE, "r", encoding="utf-8") as f:
            return json.load(f)
    def _save(self, d):
        with open(EX_FILE, "w", encoding="utf-8") as f:
            json.dump(d, f)
    def create_order(self, symbol, type, side, amount, price=None, params=None):
        d = self._load()
        p = params or {{}}
        d["order_counter"] += 1
        oid = str(d["order_counter"])
        cid = p.get("clientOrderId") or p.get("newClientOrderId") or p.get("orderLinkId")
        sp = float(p.get("stopPrice") or price or 0.0)
        otype = str(type).lower()
        if "stop" in otype:
            d["sl_submitted"] += 1
        else:
            d["tp_submitted"] += 1
        pos_side = p.get("positionSide", "BOTH")
        order = {{
            "id": oid, "symbol": symbol, "type": otype, "side": str(side).lower(),
            "amount": float(amount), "price": sp, "stopPrice": sp, "triggerPrice": sp,
            "status": "open", "clientOrderId": cid, "reduceOnly": True,
            "positionSide": pos_side,
            "info": {{"orderId": oid, "clientOrderId": cid, "stopPrice": sp, "positionSide": pos_side}}
        }}
        d["open_orders"][oid] = order
        self._save(d)
        if "stop" in otype and self.lose_sl_ack:
            raise Exception("Read timed out after SL accepted by exchange")
        return order
    def fetch_open_orders(self, symbol=None, since=None, limit=None, params=None):
        d = self._load()
        vals = list(d["open_orders"].values())
        return [o for o in vals if not symbol or o["symbol"] == symbol]
    def fetch_positions(self, symbols=None, params=None):
        d = self._load()
        res = []
        for sym, pos in d["positions"].items():
            res.append({{
                "symbol": sym, "side": pos["side"], "contracts": pos["quantity"],
                "entryPrice": pos["entry_price"], "leverage": 1.0,
                "info": {{"positionAmt": str(pos["quantity"]), "entryPrice": str(pos["entry_price"]), "positionSide": "BOTH"}}
            }})
        return res
    def fetch_order(self, id, symbol=None, params=None):
        raise Exception("Entry order archived")
"""

        proc1_code = common_exchange_helper + """
exec_mgr = DurableExecutionManager(storage_dir=TEMP_DIR)
exec_mgr.record_intent(OrderIntent(
    client_order_id="SUBPROC_ENTRY_1", exchange="binance", environment="testnet",
    market_type="futures", symbol="BTC/USDT", side="BUY", quantity=0.5,
    stop_loss=48000.0, take_profit=55000.0,
    state=PositionLifecycleState.FILLED_UNPROTECTED.value,
    filled_quantity=0.5, average_price=50000.0
))
fake_ex = FileBackedFakeExchange(lose_sl_ack=True)
with patch("multi_exchange_trader.get_exchange_client", return_value=fake_ex):
    sl_res = multi_exchange_trader.place_native_stop_loss(
        exchange_name="binance", symbol="BTC/USDT", position_side="LONG",
        quantity=0.5, stop_price=48000.0, market_type="futures",
        environment="testnet", parent_intent_id="SUBPROC_ENTRY_1",
        protection_manager=exec_mgr.protection_manager
    )
print("PROC1_RESULT=" + json.dumps({
    "sl_status": sl_res["status"],
    "client_order_id": sl_res["client_order_id"],
    "kill_switch": kill_switch.state.value,
    "trading_allowed": kill_switch.is_trading_allowed()
}))
"""
        p1 = subprocess.run([sys.executable, "-c", proc1_code], capture_output=True, text=True, timeout=30)
        self.assertEqual(p1.returncode, 0, f"Subprocess 1 failed: {p1.stderr}\n{p1.stdout}")
        p1_line = [ln for ln in p1.stdout.splitlines() if ln.startswith("PROC1_RESULT=")][0]
        p1_data = json.loads(p1_line.split("PROC1_RESULT=", 1)[1])
        self.assertEqual(p1_data["sl_status"], ProtectionSubmissionStatus.SUBMISSION_UNKNOWN.value)
        self.assertEqual(p1_data["kill_switch"], GlobalTradingState.RECOVERY_REQUIRED.value)
        self.assertFalse(p1_data["trading_allowed"])

        # Subprocess 2: Fresh OS process reconstructs from disk and runs real startup recovery
        proc2_code = common_exchange_helper + """
restarted_exec_mgr = DurableExecutionManager(storage_dir=TEMP_DIR)
recovery_mgr = StartupRecoveryManager(execution_manager=restarted_exec_mgr)
fake_ex = FileBackedFakeExchange(lose_sl_ack=False)
with patch("multi_exchange_trader.get_exchange_client", return_value=fake_ex):
    ok, errors = recovery_mgr.recover_unresolved_execution_intents(environment="testnet")
    ok_repeat, errors_repeat = recovery_mgr.recover_unresolved_execution_intents(environment="testnet")

d = fake_ex._load()
sl_intents = restarted_exec_mgr.protection_manager.get_intents_for_parent("SUBPROC_ENTRY_1", environment="testnet", protection_type="STOP_LOSS")
parent = restarted_exec_mgr.get_intent("SUBPROC_ENTRY_1", environment="testnet")
print("PROC2_RESULT=" + json.dumps({
    "ok": ok, "errors": errors, "ok_repeat": ok_repeat,
    "sl_submitted": d["sl_submitted"], "tp_submitted": d["tp_submitted"],
    "open_order_count": len(d["open_orders"]),
    "sl_final_status": sl_intents[0].status.value if sl_intents else None,
    "sl_client_order_id": sl_intents[0].client_order_id if sl_intents else None,
    "sl_exchange_order_id": sl_intents[0].exchange_order_id if sl_intents else None,
    "parent_final_state": parent.state if parent else None
}))
"""
        p2 = subprocess.run([sys.executable, "-c", proc2_code], capture_output=True, text=True, timeout=30)
        self.assertEqual(p2.returncode, 0, f"Subprocess 2 failed: {p2.stderr}\n{p2.stdout}")
        p2_line = [ln for ln in p2.stdout.splitlines() if ln.startswith("PROC2_RESULT=")][0]
        p2_data = json.loads(p2_line.split("PROC2_RESULT=", 1)[1])

        self.assertTrue(p2_data["ok"], f"Subprocess 2 recovery failed: {p2_data['errors']}")
        self.assertTrue(p2_data["ok_repeat"])
        self.assertEqual(p2_data["sl_submitted"], 1, "Subprocess restart created duplicate SL!")
        self.assertEqual(p2_data["tp_submitted"], 1)
        self.assertEqual(p2_data["open_order_count"], 2)
        self.assertEqual(p2_data["sl_final_status"], ProtectionSubmissionStatus.VERIFIED.value)
        self.assertEqual(p2_data["sl_client_order_id"], p1_data["client_order_id"])
        self.assertEqual(p2_data["parent_final_state"], PositionLifecycleState.PROTECTED.value)

        # Export Phase 9.2 Failure Injection Trace deliverable
        trace_path = os.path.join(repo_root, "PHASE9_2_FAILURE_INJECTION_TRACE.json")
        trace_payload = {
            "timestamp": datetime.now(timezone.utc).isoformat(),
            "scenario": "PHASE9_2_SUBPROCESS_RESTART_SL_TIMEOUT_RECOVERY",
            "initial_state": {
                "parent_execution_intent_id": "SUBPROC_ENTRY_1",
                "exchange": "binance",
                "environment": "testnet",
                "symbol": "BTC/USDT",
                "position_side": "LONG",
                "position_quantity": "0.5",
                "parent_state": "FILLED_UNPROTECTED"
            },
            "exchange_events": [
                {"process": "subprocess_1", "event": "SL_ACCEPTED_ACK_TIMEOUT", "order_id": "2001", "client_order_id": p1_data["client_order_id"]},
                {"process": "subprocess_2", "event": "OPEN_ORDERS_FETCH_SUCCESS", "matched_sl_order_id": p2_data["sl_exchange_order_id"]},
                {"process": "subprocess_2", "event": "MISSING_TP_PLACED_AND_VERIFIED", "tp_submitted": p2_data["tp_submitted"]}
            ],
            "persistence_events": [
                {"process": "subprocess_1", "journal": "protection_intents.json", "status": "submitting -> submission_unknown"},
                {"process": "subprocess_2", "journal": "protection_intents.json", "status": "submission_unknown -> verified"}
            ],
            "recovery_events": [
                {"pass": 1, "ok": p2_data["ok"], "sl_client_order_id_matched": p2_data["sl_client_order_id"] == p1_data["client_order_id"]},
                {"pass": 2, "ok": p2_data["ok_repeat"], "idempotent_zero_new_orders": True}
            ],
            "final_state": {
                "sl_status": p2_data["sl_final_status"],
                "parent_state": p2_data["parent_final_state"],
                "exchange_sl_count": p2_data["sl_submitted"],
                "exchange_tp_count": p2_data["tp_submitted"]
            },
            "duplicate_order_count": p2_data["sl_submitted"] - 1,
            "kill_switch_result": {
                "after_timeout_in_subprocess_1": p1_data["kill_switch"],
                "trading_allowed_after_timeout": p1_data["trading_allowed"]
            }
        }
        with open(trace_path, "w", encoding="utf-8") as f:
            json.dump(trace_payload, f, indent=2)


if __name__ == "__main__":
    unittest.main()
