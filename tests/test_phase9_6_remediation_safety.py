import copy
import importlib
import json
import os
import sys
import tempfile
import unittest
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from unittest.mock import MagicMock, patch

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import config
import exchange_reconciliation
from exchange_reconciliation import (
    AtomicStateManager,
    CrashRecoveryManager,
    DurableExecutionManager,
    DurableProtectionManager,
    ExchangeFetchResult,
    ExchangeLiveState,
    ExchangeOrder,
    ExchangePosition,
    ExchangeReconciliationEngine,
    FetchStatus,
    GlobalKillSwitch,
    GlobalTradingState,
    IdempotentOrderManager,
    KillSwitchTrigger,
    MarketPrecisionContext,
    OrderIntent,
    OrderPresenceState,
    PositionLifecycleState,
    ProtectionIntent,
    ProtectionReplacementRecord,
    ProtectionSubmissionStatus,
    ReconciliationStatus,
    Severity,
    StaleReplacementVersionError,
    build_complete_snapshot_coverage,
    classify_protective_order_semantics,
    kill_switch,
)
import main as bot_main
import multi_exchange_trader
import paper_trader


def _fresh_pctx(
    exchange="binance",
    symbol="BTC/USDT",
    market_type="futures",
    account_id="primary",
    tick="0.1",
    step="0.001",
    source="exchange_market",
):
    return MarketPrecisionContext(
        tick_size=Decimal(tick),
        step_size=Decimal(step),
        exchange=exchange,
        symbol=symbol,
        market_type=market_type,
        account_id=account_id,
        source=source,
        retrieved_at=datetime.now(timezone.utc).isoformat(),
    )


def _complete_fetch(
    data,
    exchange="binance",
    market_type="futures",
    environment="testnet",
    account_id="primary",
    symbol_scope="BTC/USDT",
    snapshot_kind="open_orders",
    fetched_at=None,
):
    ft = fetched_at or datetime.now(timezone.utc)
    return ExchangeFetchResult(
        success=True,
        status=FetchStatus.SUCCESS,
        data=data,
        exchange=exchange,
        market_type=market_type,
        environment=environment,
        account_id=account_id,
        fetched_at=ft,
        provenance="exchange_api",
        snapshot_coverage=build_complete_snapshot_coverage(
            exchange=exchange,
            market_type=market_type,
            environment=environment,
            account_id=account_id,
            symbol_scope=symbol_scope,
            snapshot_kind=snapshot_kind,
            fetched_at=ft,
        ),
    )


class TestPhase96RemediationSafety(unittest.TestCase):
    def setUp(self):
        kill_switch.resume_trading("Phase 9.6 test reset")
        self._orig_live = getattr(config, "ENABLE_LIVE_TRADING", False)
        self._orig_testnet = getattr(config, "USE_TESTNET", False)
        config.ENABLE_LIVE_TRADING = False
        config.USE_TESTNET = False

    def tearDown(self):
        config.ENABLE_LIVE_TRADING = self._orig_live
        config.USE_TESTNET = self._orig_testnet
        kill_switch.resume_trading("Phase 9.6 test cleanup")

    # ------------------------------------------------------------------
    # P1-A: Bybit One-way vs Hedge positionIdx & integer 0 handling
    # ------------------------------------------------------------------
    def test_p1a_caller_position_index_cannot_override_bybit_one_way_snapshot(self):
        now = datetime.now(timezone.utc)
        pos = ExchangePosition(
            symbol="BTC/USDT",
            side="LONG",
            quantity=1.0,
            entry_price=50000.0,
            exchange="bybit",
            market_type="futures",
            position_idx=0,
            position_mode="one_way",
            fetched_at=now,
            raw_data={"positionIdx": 0},
        )
        hedge_sl = ExchangeOrder(
            id="sl_hedge_1",
            symbol="BTC/USDT",
            type="stop_market",
            side="SELL",
            amount=1.0,
            stop_price=48000.0,
            trigger_price=48000.0,
            status="new",
            exchange="bybit",
            is_reduce_only=True,
            position_index=1,
            trigger_direction=2,
            protection_semantic_type="STOP_LOSS",
        )
        res = multi_exchange_trader.verify_position_protection(
            "bybit",
            "BTC/USDT",
            "LONG",
            1.0,
            expected_leverage=1.0,
            expected_entry_price=50000.0,
            open_orders=[hedge_sl],
            orders_snapshot_complete=True,
            orders_fetched_at=datetime.now(timezone.utc),
            matched_pos=pos,
            require_tp=False,
            position_index=1,
            market_type="futures",
        )
        self.assertEqual(res.status, "FAIL")
        self.assertFalse(res.is_protected)
        self.assertIn("POSITION_INDEX_MISMATCH", res.reason_codes)

    def test_p1a_fetch_exchange_positions_preserves_integer_zero_position_idx(self):
        fake_client = MagicMock()
        fake_client.fetch_positions.return_value = [
            {
                "symbol": "BTC/USDT",
                "side": "LONG",
                "contracts": 0.5,
                "entryPrice": 50000.0,
                "leverage": 5.0,
                "info": {"positionIdx": 0},
            }
        ]
        with patch.object(multi_exchange_trader, "get_exchange_client", return_value=fake_client):
            res = multi_exchange_trader.fetch_exchange_positions("bybit", environment="testnet")
        self.assertTrue(res.success)
        self.assertTrue(res.is_complete)
        self.assertEqual(res.data[0].position_idx, 0)
        self.assertEqual(res.data[0].position_mode, "one_way")

    def test_p1a_resolve_position_mode_rejects_caller_conflict_with_snapshot(self):
        pos = ExchangePosition(
            symbol="BTC/USDT",
            side="LONG",
            quantity=1.0,
            entry_price=50000.0,
            exchange="bybit",
            market_type="futures",
            position_idx=0,
            position_mode="one_way",
            fetched_at=datetime.now(timezone.utc),
            metadata_provenance="exchange_position_snapshot",
        )
        ctx = multi_exchange_trader.resolve_authoritative_position_mode(
            "bybit", market_type="futures", supplied_mode="hedge", matched_pos=pos
        )
        self.assertFalse(ctx.is_authoritative)
        self.assertEqual(ctx.mode, "unknown")
        self.assertIn("POSITION_MODE_CONFLICT", ctx.error or "")

    # ------------------------------------------------------------------
    # P1-B: Binance Futures STOP_MARKET closing semantics & trigger price
    # ------------------------------------------------------------------
    def test_p1b_binance_one_way_stop_market_without_reduce_only_rejected(self):
        now = datetime.now(timezone.utc)
        pos = ExchangePosition(
            symbol="BTC/USDT",
            side="LONG",
            quantity=1.0,
            entry_price=50000.0,
            exchange="binance",
            market_type="futures",
            position_mode="one_way",
            fetched_at=now,
            raw_data={"positionSide": "BOTH"},
        )
        bad_sl = ExchangeOrder(
            id="sl_no_ro",
            symbol="BTC/USDT",
            type="stop_market",
            side="SELL",
            amount=1.0,
            stop_price=48000.0,
            trigger_price=48000.0,
            status="new",
            exchange="binance",
            position_side="BOTH",
            is_reduce_only=False,
            close_position=False,
        )
        res = multi_exchange_trader.verify_position_protection(
            "binance",
            "BTC/USDT",
            "LONG",
            1.0,
            expected_leverage=1.0,
            expected_entry_price=50000.0,
            open_orders=[bad_sl],
            orders_snapshot_complete=True,
            orders_fetched_at=datetime.now(timezone.utc),
            matched_pos=pos,
            require_tp=False,
            market_type="futures",
            position_mode="one_way",
        )
        self.assertEqual(res.status, "FAIL")
        self.assertFalse(res.is_protected)
        self.assertIn("MISSING_CLOSING_OR_REDUCE_ONLY_SEMANTICS", res.reason_codes)

    def test_p1b_binance_one_way_stop_market_missing_trigger_price_rejected(self):
        parsed = multi_exchange_trader._parse_generic_open_order_dict(
            {
                "id": "sl_no_trig",
                "symbol": "BTC/USDT",
                "type": "stop_market",
                "side": "sell",
                "amount": 1.0,
                "status": "new",
                "reduceOnly": True,
                "info": {"positionSide": "BOTH"},
            },
            ex_name="binance",
            environment="testnet",
            account_id="primary",
            fetched_at=datetime.now(timezone.utc),
            market_type="futures",
            position_mode="one_way",
        )
        self.assertFalse(parsed.parse_verified)
        self.assertIn("MISSING_TRIGGER_PRICE", parsed.parse_errors)

        direct_no_trig = ExchangeOrder(
            id="sl_direct_no_trig",
            symbol="BTC/USDT",
            type="stop_market",
            side="SELL",
            amount=1.0,
            stop_price=None,
            trigger_price=None,
            status="new",
            exchange="binance",
            position_side="BOTH",
            is_reduce_only=True,
        )
        pos = ExchangePosition(
            symbol="BTC/USDT",
            side="LONG",
            quantity=1.0,
            entry_price=50000.0,
            exchange="binance",
            market_type="futures",
            position_mode="one_way",
            fetched_at=datetime.now(timezone.utc),
            raw_data={"positionSide": "BOTH"},
        )
        res = multi_exchange_trader.verify_position_protection(
            "binance",
            "BTC/USDT",
            "LONG",
            1.0,
            expected_leverage=1.0,
            expected_entry_price=50000.0,
            open_orders=[direct_no_trig],
            orders_snapshot_complete=True,
            orders_fetched_at=datetime.now(timezone.utc),
            matched_pos=pos,
            require_tp=False,
            market_type="futures",
            position_mode="one_way",
        )
        self.assertEqual(res.status, "UNVERIFIED")
        self.assertFalse(res.is_protected)

    def test_p1b_binance_one_way_valid_reduce_only_stop_market_passes(self):
        pos = ExchangePosition(
            symbol="BTC/USDT",
            side="LONG",
            quantity=1.0,
            entry_price=50000.0,
            exchange="binance",
            market_type="futures",
            position_mode="one_way",
            fetched_at=datetime.now(timezone.utc),
            raw_data={"positionSide": "BOTH"},
        )
        good_sl = ExchangeOrder(
            id="sl_good",
            symbol="BTC/USDT",
            type="stop_market",
            side="SELL",
            amount=1.0,
            stop_price=48000.0,
            trigger_price=48000.0,
            status="new",
            exchange="binance",
            position_side="BOTH",
            is_reduce_only=True,
        )
        res = multi_exchange_trader.verify_position_protection(
            "binance",
            "BTC/USDT",
            "LONG",
            1.0,
            expected_leverage=1.0,
            expected_entry_price=50000.0,
            open_orders=[good_sl],
            orders_snapshot_complete=True,
            orders_fetched_at=datetime.now(timezone.utc),
            matched_pos=pos,
            require_tp=False,
            market_type="futures",
            position_mode="one_way",
        )
        self.assertEqual(res.status, "PASS")
        self.assertTrue(res.is_protected)

    # ------------------------------------------------------------------
    # P1-C: Ordinary LIMIT order not misclassified as TAKE_PROFIT
    # ------------------------------------------------------------------
    def test_p1c_ordinary_limit_is_none_not_take_profit(self):
        ord_limit = ExchangeOrder(
            id="lim_1",
            symbol="BTC/USDT",
            type="limit",
            side="SELL",
            amount=1.0,
            price=60000.0,
            stop_price=None,
            trigger_price=None,
            status="open",
            exchange="binance",
            position_side="BOTH",
            is_reduce_only=False,
        )
        sem, err = classify_protective_order_semantics(ord_limit)
        self.assertEqual(sem, "NONE")
        self.assertIsNone(err)

        pos = ExchangePosition(
            symbol="BTC/USDT",
            side="LONG",
            quantity=1.0,
            entry_price=50000.0,
            exchange="binance",
            market_type="futures",
            position_mode="one_way",
            fetched_at=datetime.now(timezone.utc),
            raw_data={"positionSide": "BOTH"},
        )
        res = multi_exchange_trader.verify_position_protection(
            "binance",
            "BTC/USDT",
            "LONG",
            1.0,
            expected_leverage=1.0,
            expected_entry_price=50000.0,
            open_orders=[ord_limit],
            orders_snapshot_complete=True,
            orders_fetched_at=datetime.now(timezone.utc),
            matched_pos=pos,
            require_sl=False,
            require_tp=True,
            market_type="futures",
            position_mode="one_way",
        )
        self.assertFalse(res.take_profit_verified)
        self.assertEqual(res.status, "FAIL")

    # ------------------------------------------------------------------
    # P1-D: Snapshot completeness requires full proof
    # ------------------------------------------------------------------
    def test_p1d_unproven_is_complete_dict_rejected_never_absent_verified(self):
        unproven_cases = [
            ExchangeFetchResult(
                success=True, status=FetchStatus.SUCCESS, data=[],
                exchange="binance", market_type="futures", fetched_at=None,
                snapshot_coverage={"is_complete": True},
            ),
            ExchangeFetchResult(
                success=True, status=FetchStatus.SUCCESS, data=[],
                exchange="binance", market_type="futures", fetched_at=datetime.now(timezone.utc),
                snapshot_coverage={"is_complete": True, "standard_endpoint_status": "OK"},
            ),
            ExchangeFetchResult(
                success=True, status=FetchStatus.SUCCESS, data=[],
                exchange="binance", market_type="futures", fetched_at=datetime.now(timezone.utc),
                snapshot_coverage={
                    "is_complete": True, "exchange": "binance", "market_type": "futures",
                    "environment": "testnet", "account_id": "primary", "symbol_scope": "BTC/USDT",
                    "standard_endpoint_status": "OK", "pagination_complete": True,
                    "conditional_endpoint_required": False, "conditional_endpoint_status": "NOT_APPLICABLE",
                },
            ),
        ]
        intent = ProtectionIntent(
            protection_intent_id="pi_d",
            parent_execution_intent_id="p_d",
            exchange="binance",
            environment="testnet",
            account_id="primary",
            market_type="futures",
            symbol="BTC/USDT",
            position_side="LONG",
            position_index=None,
            protection_type="STOP_LOSS",
            client_order_id="cid_d",
            exchange_order_id="100",
            expected_quantity=Decimal("1.0"),
            trigger_price=Decimal("48000"),
            limit_price=None,
            status=ProtectionSubmissionStatus.SUBMISSION_UNKNOWN,
        )
        pctx = _fresh_pctx()
        for fr in unproven_cases:
            self.assertFalse(fr.is_complete)
            rec = CrashRecoveryManager._reconcile_protection_intent_against_open_orders(
                intent, fr, Decimal("1.0"), market_precision=pctx
            )
            self.assertEqual(rec.presence_state, OrderPresenceState.SNAPSHOT_UNVERIFIED)

        # Complete authoritative empty fetch DOES verify absence
        good_empty = _complete_fetch([])
        self.assertTrue(good_empty.is_complete)
        rec_ok = CrashRecoveryManager._reconcile_protection_intent_against_open_orders(
            intent, good_empty, Decimal("1.0"), market_precision=pctx
        )
        self.assertEqual(rec_ok.presence_state, OrderPresenceState.ORDER_ABSENT_VERIFIED)

    def test_p1d_unparsed_order_in_snapshot_prevents_absent_verified(self):
        bad_order = ExchangeOrder(
            id="999",
            symbol="BTC/USDT",
            type="stop_market",
            side="SELL",
            amount=1.0,
            status="new",
            exchange="binance",
            client_order_id="other_cid",
            parse_verified=False,
        )
        fr = _complete_fetch([bad_order])
        intent = ProtectionIntent(
            protection_intent_id="pi_d2",
            parent_execution_intent_id="p_d2",
            exchange="binance",
            environment="testnet",
            account_id="primary",
            market_type="futures",
            symbol="BTC/USDT",
            position_side="LONG",
            position_index=None,
            protection_type="STOP_LOSS",
            client_order_id="cid_d2",
            exchange_order_id="100",
            expected_quantity=Decimal("1.0"),
            trigger_price=Decimal("48000"),
            limit_price=None,
            status=ProtectionSubmissionStatus.SUBMISSION_UNKNOWN,
        )
        rec = CrashRecoveryManager._reconcile_protection_intent_against_open_orders(
            intent, fr, Decimal("1.0"), market_precision=_fresh_pctx()
        )
        self.assertEqual(rec.presence_state, OrderPresenceState.SNAPSHOT_UNVERIFIED)
        self.assertIn("UNVERIFIED_ORDER_IN_SNAPSHOT", rec.reason_codes)

    # ------------------------------------------------------------------
    # P1-E: Conflicting exchange_order_id / algo_order_id / client_order_id
    # ------------------------------------------------------------------
    def test_p1e_conflicting_oid_algo_cid_returns_present_unverifiable(self):
        intent = ProtectionIntent(
            protection_intent_id="pi_e",
            parent_execution_intent_id="p_e",
            exchange="binance",
            environment="testnet",
            account_id="primary",
            market_type="futures",
            symbol="BTC/USDT",
            position_side="LONG",
            position_index=None,
            protection_type="STOP_LOSS",
            client_order_id="expected_cid",
            exchange_order_id="123",
            algo_order_id="999",
            expected_quantity=Decimal("1.0"),
            trigger_price=Decimal("48000"),
            limit_price=None,
            status=ProtectionSubmissionStatus.ACCEPTED_UNVERIFIED,
        )
        snap_ord = ExchangeOrder(
            id="123",
            algo_order_id="456",
            client_order_id="unexpected_cid",
            symbol="BTC/USDT",
            type="stop_market",
            side="SELL",
            amount=1.0,
            stop_price=48000.0,
            trigger_price=48000.0,
            status="new",
            exchange="binance",
            position_side="BOTH",
            is_reduce_only=True,
        )
        fr = _complete_fetch([snap_ord])
        rec = CrashRecoveryManager._reconcile_protection_intent_against_open_orders(
            intent, fr, Decimal("1.0"), market_precision=_fresh_pctx()
        )
        self.assertEqual(rec.presence_state, OrderPresenceState.ORDER_PRESENT_UNVERIFIABLE)
        self.assertFalse(rec.is_valid_protection)
        self.assertIn("ORDER_IDENTITY_CONFLICT", rec.reason_codes)

    def test_p1e_query_order_by_client_id_rejects_mismatched_exchange_order_id(self):
        mock_cli = MagicMock()
        mock_cli.fetch_order.return_value = {
            "id": "wrong_oid",
            "clientOrderId": "cid_123",
            "symbol": "BTC/USDT",
            "side": "SELL",
        }
        mock_cli.fetch_open_orders.return_value = []
        mock_cli.fetch_closed_orders.return_value = []
        mock_cli.fetch_orders.return_value = []
        out = IdempotentOrderManager._query_order_by_client_id(
            mock_cli,
            symbol="BTC/USDT",
            client_order_id="cid_123",
            exchange_name="binance",
            persisted_exchange_order_id="expected_oid",
        )
        self.assertIsNone(out)

    # ------------------------------------------------------------------
    # P2-F: MarketPrecisionContext.account_id mandatory & source allowlist
    # ------------------------------------------------------------------
    def test_p2f_precision_context_no_account_wildcard_and_source_allowlist(self):
        ctx_no_acc = _fresh_pctx(account_id=None)
        ok1, msg1 = ctx_no_acc.validate_for("binance", "BTC/USDT", market_type="futures", account_id="secondary")
        self.assertFalse(ok1)
        self.assertIn("PRECISION_ACCOUNT_MISSING", msg1)

        ctx_valid = _fresh_pctx(account_id="primary")
        ok2, msg2 = ctx_valid.validate_for("binance", "BTC/USDT", market_type="futures", account_id=None)
        self.assertFalse(ok2)
        self.assertIn("PRECISION_EXPECTED_ACCOUNT_MISSING", msg2)

        ctx_bad_src = _fresh_pctx(source="default_fallback")
        ok3, msg3 = ctx_bad_src.validate_for("binance", "BTC/USDT", market_type="futures", account_id="primary")
        self.assertFalse(ok3)
        self.assertIn("UNVERIFIED_PRECISION_SOURCE", msg3)

        ctx_from_dict = MarketPrecisionContext.from_dict({"tick_size": "0.1", "step_size": "0.001", "exchange": "binance", "symbol": "BTC/USDT", "account_id": "primary", "retrieved_at": datetime.now(timezone.utc).isoformat()})
        self.assertIsNone(ctx_from_dict.market_type)

        with patch.object(multi_exchange_trader, "resolve_authoritative_market_precision", return_value=(None, "UNAVAILABLE")):
            r_ctx, r_err = paper_trader._resolve_trade_precision_context(
                "binance", "BTC/USDT", market_type="futures", account_id="secondary",
                trade_record={"precision_context": _fresh_pctx(account_id="primary").to_dict()},
            )
            self.assertIsNone(r_ctx)
            self.assertIsNotNone(r_err)

    # ------------------------------------------------------------------
    # ADJ-1: recover_unresolved_execution_intents & periodic kill_switch
    # ------------------------------------------------------------------
    def test_adj1_startup_step0_finds_state_env_order_intents_and_periodic_triggers_ks(self):
        with tempfile.TemporaryDirectory() as tmp:
            trades_file = os.path.join(tmp, "paper_trades.json")
            AtomicStateManager.atomic_save_json(trades_file, [])
            em = DurableExecutionManager(storage_dir=os.path.join(tmp, "state"))
            em.record_intent(OrderIntent(
                client_order_id="adj1_cid_001",
                exchange="binance",
                environment="testnet",
                market_type="futures",
                symbol="BTC/USDT",
                side="BUY",
                quantity=0.1,
                strategy="SNIPER_TREND",
                state=PositionLifecycleState.EXECUTION_UNKNOWN.value,
            ))
            eng = ExchangeReconciliationEngine(auto_kill_switch=False)
            crm = CrashRecoveryManager(eng)
            with patch.object(multi_exchange_trader, "get_exchange_client", side_effect=RuntimeError("offline")):
                ok, errs = crm.recover_unresolved_execution_intents(environment="testnet", local_trades_file=trades_file)
            self.assertFalse(ok)
            self.assertTrue(any("adj1_cid_001" in e for e in errs))

        # Periodic reconciliation unverified/exception triggers kill switch when USE_TESTNET=True
        orig_adj1_tn = getattr(config, "USE_TESTNET", False)
        try:
            config.USE_TESTNET = True
            kill_switch.resume_trading("Reset before ADJ-1")
            unv_state = ExchangeLiveState(pos_map={}, ord_map={}, is_verified=False, unverified_reasons=["TEST_DOWN"])
            with patch.object(bot_main, "fetch_live_exchange_state", return_value=unv_state), \
                 patch.object(bot_main, "send_telegram_alert"):
                bot_main.run_periodic_reconciliation()
            self.assertEqual(kill_switch.state, GlobalTradingState.RECOVERY_REQUIRED)

            # Periodic reconciliation exception triggers kill switch
            kill_switch.resume_trading("Reset before ADJ-1 exception")
            with patch.object(bot_main, "fetch_live_exchange_state", side_effect=RuntimeError("boom")):
                bot_main.run_periodic_reconciliation()
            self.assertEqual(kill_switch.state, GlobalTradingState.RECOVERY_REQUIRED)
        finally:
            config.USE_TESTNET = orig_adj1_tn

    # ------------------------------------------------------------------
    # ADJ-2: record_replacement_intent CAS & submit_new_first unresolved
    # ------------------------------------------------------------------
    def test_adj2_record_replacement_intent_requires_cas_and_blocks_terminal_overwrite(self):
        with tempfile.TemporaryDirectory() as tmp:
            pmgr = DurableProtectionManager(storage_dir=tmp)
            rec = ProtectionReplacementRecord(
                replacement_id="rep_adj2",
                parent_execution_intent_id="p_adj2",
                old_protection_intent_id="old_p",
                new_protection_intent_id="new_p",
                version=2,
                exchange="binance",
                account_id="primary",
                environment="testnet",
                symbol="BTC/USDT",
                market_type="futures",
                position_side="LONG",
                position_index=None,
                position_mode="one_way",
                old_exchange_order_id="1",
                old_client_order_id="c1",
                new_exchange_order_id=None,
                new_client_order_id="c2",
                old_trigger_price=Decimal("48000"),
                new_trigger_price=Decimal("49000"),
                expected_quantity=Decimal("1.0"),
                strategy="submit_new_first",
                recovery_state="COMPLETED",
            )
            pmgr.record_replacement_intent(rec)
            with self.assertRaises(StaleReplacementVersionError):
                pmgr.record_replacement_intent(rec)

    def test_adj2_submit_new_first_accepted_unverified_never_aborted_safe(self):
        with tempfile.TemporaryDirectory() as tmp:
            pmgr = DurableProtectionManager(storage_dir=tmp)
            rep = ProtectionReplacementRecord(
                replacement_id="rep_sub_unv",
                parent_execution_intent_id="p_sub",
                old_protection_intent_id="old_sub",
                new_protection_intent_id="new_sub",
                version=2,
                exchange="binance",
                account_id="primary",
                environment="testnet",
                symbol="BTC/USDT",
                market_type="futures",
                position_side="LONG",
                position_index=None,
                position_mode="one_way",
                old_exchange_order_id="old_oid",
                old_client_order_id="old_cid",
                new_exchange_order_id=None,
                new_client_order_id="new_cid",
                old_trigger_price=Decimal("48000"),
                new_trigger_price=Decimal("49000"),
                expected_quantity=Decimal("1.0"),
                strategy="submit_new_first",
                recovery_state="IN_PROGRESS",
                precision_context=_fresh_pctx().to_dict(),
            )
            pmgr.record_replacement_intent(rep)
            blocked_res = {
                "success": False,
                "status": ProtectionSubmissionStatus.ACCEPTED_UNVERIFIED.value,
                "unknown_state": True,
                "error": "DUPLICATE_PROTECTION_BLOCKED",
            }
            with patch.object(multi_exchange_trader, "place_native_stop_loss", return_value=blocked_res):
                out = multi_exchange_trader.continue_persisted_replacement(
                    rep, protection_manager=pmgr
                )
            self.assertFalse(out["success"])
            reloaded = pmgr.get_replacement_intent("rep_sub_unv", environment="testnet")
            self.assertEqual(reloaded.recovery_state, "NEW_SUBMISSION_UNRESOLVED")

    # ------------------------------------------------------------------
    # ADJ-3: side="LONG"/"SHORT" mapping, paper rejection & quantization
    # ------------------------------------------------------------------
    def test_adj3_legacy_side_long_short_not_inverted_and_paper_blocked(self):
        with tempfile.TemporaryDirectory() as tmp:
            pmgr = DurableProtectionManager(storage_dir=tmp)
            mock_cli = MagicMock()
            mock_cli.create_order.return_value = {"id": "sl_1", "clientOrderId": "c_sl"}
            pctx = _fresh_pctx(tick="0.5", step="0.01")
            with patch.object(multi_exchange_trader, "get_exchange_client", return_value=mock_cli):
                res_sl = multi_exchange_trader.place_native_stop_loss(
                    exchange_name="binance",
                    symbol="BTC/USDT",
                    side="LONG",
                    quantity=0.129,
                    stop_price=48000.3,
                    market_type="futures",
                    environment="testnet",
                    account_id="primary",
                    position_mode="one_way",
                    precision_context=pctx,
                    protection_manager=pmgr,
                )
            self.assertTrue(res_sl["success"])
            call_kw = mock_cli.create_order.call_args.kwargs
            self.assertEqual(call_kw["side"], "sell")
            self.assertEqual(call_kw["amount"], 0.12)
            self.assertEqual(call_kw["params"]["stopPrice"], 48000.5)

            res_paper = multi_exchange_trader.place_native_stop_loss(
                exchange_name="binance", symbol="BTC/USDT", side="LONG", quantity=1.0,
                stop_price=48000.0, environment="paper", position_mode="one_way",
                precision_context=pctx, protection_manager=pmgr,
            )
            self.assertFalse(res_paper["success"])
            self.assertEqual(res_paper["reason_code"], "PAPER_MODE_EXECUTION_BLOCKED")

    # ------------------------------------------------------------------
    # ADJ-4: GlobalKillSwitch persistence & empty-triggers bypass removal
    # ------------------------------------------------------------------
    def test_adj4_kill_switch_persistence_and_no_empty_triggers_bypass(self):
        with tempfile.TemporaryDirectory() as tmp:
            ks_file = os.path.join(tmp, "ks.json")
            ks = GlobalKillSwitch.__new__(GlobalKillSwitch)
            ks._initialized = False
            ks.__init__(state_file=ks_file, auto_persist=True)
            ks.trigger(KillSwitchTrigger.MANUAL_HALT, Severity.CRITICAL, "Halted for test")
            self.assertTrue(os.path.exists(ks_file))

            # Clear triggers in-memory to test bypass block
            ks.triggers.clear()
            ok_no_eng, _ = ks.can_resume_trading(engine=None)
            self.assertFalse(ok_no_eng)

            mock_eng = MagicMock()
            mock_eng.verify_all_healthy_for_resume.return_value = (False, "UNHEALTHY")
            ok_eng, _ = ks.can_resume_trading(engine=mock_eng)
            self.assertFalse(ok_eng)

            # Reload from disk into a fresh instance
            ks2 = GlobalKillSwitch.__new__(GlobalKillSwitch)
            ks2._initialized = False
            ks2.__init__(state_file=ks_file, auto_persist=True)
            self.assertEqual(ks2.state, GlobalTradingState.RECOVERY_REQUIRED)

    # ------------------------------------------------------------------
    # ADJ-5 & ADJ-6 & ADJ-7 & ADJ-8
    # ------------------------------------------------------------------
    def test_adj5_string_false_reduce_only_and_allow_trailing_default_false(self):
        parsed = multi_exchange_trader._parse_generic_open_order_dict(
            {
                "id": "ord_str_false",
                "symbol": "BTC/USDT",
                "type": "stop_market",
                "side": "sell",
                "amount": 1.0,
                "stopPrice": 48000.0,
                "status": "new",
                "reduceOnly": "false",
                "info": {"positionSide": "BOTH"},
            },
            ex_name="binance",
            environment="testnet",
            account_id="primary",
            fetched_at=datetime.now(timezone.utc),
            market_type="futures",
            position_mode="one_way",
        )
        self.assertFalse(parsed.is_reduce_only)

        # allow_trailing_sl defaults False -> SL above entry fails for LONG
        pos = ExchangePosition(
            symbol="BTC/USDT", side="LONG", quantity=1.0, entry_price=50000.0,
            exchange="binance", market_type="futures", position_mode="one_way",
            fetched_at=datetime.now(timezone.utc), raw_data={"positionSide": "BOTH"},
        )
        above_sl = ExchangeOrder(
            id="sl_above", symbol="BTC/USDT", type="stop_market", side="SELL",
            amount=1.0, stop_price=51000.0, trigger_price=51000.0, status="new",
            exchange="binance", position_side="BOTH", is_reduce_only=True,
        )
        res = multi_exchange_trader.verify_position_protection(
            "binance", "BTC/USDT", "LONG", 1.0, expected_leverage=1.0,
            expected_entry_price=50000.0, open_orders=[above_sl], matched_pos=pos,
            orders_snapshot_complete=True, orders_fetched_at=datetime.now(timezone.utc),
            require_tp=False, position_mode="one_way",
        )
        self.assertEqual(res.status, "FAIL")
        self.assertIn("INVALID_SL_PRICE_DIRECTION", res.reason_codes)

    def test_adj6_check_and_update_paper_trades_persists_trailing_sl_when_no_close_event(self):
        sample = [{
            "id": "tr_1",
            "symbol": "BTC/USDT",
            "exchange": "binance",
            "side": "LONG",
            "strategy_type": "SNIPER_TREND",
            "status": "OPEN",
            "entry_price": 50000.0,
            "stop_loss": 50000.0,
            "take_profit_1": 52000.0,
            "take_profit_2": 60000.0,
            "tp1_hit": True,
            "tp1_pct": 4.0,
            "tp1_share": 0.35,
            "tp2_share": 0.65,
            "position_size_usdt": 100.0,
        }]
        saved_snapshots = []
        mock_cli = MagicMock()
        mock_cli.fetch_ticker.return_value = {"last": 55000.0}
        with patch.object(paper_trader, "load_trades", return_value=copy.deepcopy(sample)), \
             patch.object(paper_trader, "save_trades", side_effect=lambda x: saved_snapshots.append(copy.deepcopy(x))), \
             patch.object(paper_trader, "_get_exchange_client", return_value=mock_cli), \
             patch.object(paper_trader.signal_engine, "get_runner_technical_context", return_value={"ema20_4h": 53000.0}), \
             patch.object(paper_trader.gemini_auditor, "audit_runner_position_with_gemini", return_value={"action": "HOLD"}):
            ev = paper_trader.check_and_update_paper_trades()
        self.assertEqual(ev, [])
        self.assertEqual(len(saved_snapshots), 1)
        self.assertEqual(saved_snapshots[0][0]["stop_loss"], 53000.0)

    def test_adj7_reconcile_portfolio_isolates_hedge_sides_and_detects_ghost_symbol(self):
        eng = ExchangeReconciliationEngine(auto_kill_switch=False)
        now = datetime.now(timezone.utc)
        pos_long = ExchangePosition(
            symbol="BTC/USDT:USDT", side="LONG", quantity=1.0, entry_price=50000.0,
            exchange="binance", market_type="futures", position_mode="hedge", fetched_at=now,
            raw_data={"positionSide": "LONG"},
        )
        pos_short = ExchangePosition(
            symbol="BTC/USDT:USDT", side="SHORT", quantity=0.5, entry_price=50000.0,
            exchange="binance", market_type="futures", position_mode="hedge", fetched_at=now,
            raw_data={"positionSide": "SHORT"},
        )
        ghost = ExchangePosition(
            symbol="DOGE/USDT", side="LONG", quantity=100.0, entry_price=0.2,
            exchange="binance", market_type="futures", position_mode="one_way", fetched_at=now,
            raw_data={"positionSide": "BOTH"},
        )
        live = ExchangeLiveState(
            pos_map={"binance": [pos_long, pos_short, ghost]},
            ord_map={"binance": []},
            fetch_results={"binance": {
                "positions": _complete_fetch([pos_long, pos_short, ghost], snapshot_kind="positions"),
                "orders": _complete_fetch([], symbol_scope="ALL_SYMBOLS"),
            }},
            is_verified=True,
        )
        out = eng.reconcile_portfolio(local_positions=[], exchange_positions_map=live, symbols=["BTC/USDT"])
        self.assertIn("BINANCE_BTC/USDT_LONG", out)
        self.assertIn("BINANCE_BTC/USDT_SHORT", out)
        self.assertIn("BINANCE_DOGE/USDT", out)
        self.assertEqual(out["BINANCE_DOGE/USDT"].status, ReconciliationStatus.CRITICAL)

    def test_adj8_import_test_order_safe_and_paper_client_blocked(self):
        with patch("testnet_trader.check_testnet_balance") as m_bal, \
             patch("testnet_trader.place_testnet_market_buy") as m_buy:
            import test_order
            importlib.reload(test_order)
        m_bal.assert_not_called()
        m_buy.assert_not_called()

        with self.assertRaises(PermissionError):
            multi_exchange_trader.get_exchange_client("binance", environment="paper")

        blocked = multi_exchange_trader.place_multi_market_sell("BTC/USDT")
        self.assertTrue(blocked.get("blocked"))

    def test_p1e2_unpersisted_algo_order_id_conflict_unverifiable(self):
        intent = ProtectionIntent(
            protection_intent_id="pi_1e2",
            parent_execution_intent_id="par_1e2",
            exchange="binance",
            environment="testnet",
            account_id="primary",
            market_type="futures",
            symbol="BTC/USDT",
            position_side="LONG",
            position_index=None,
            protection_type="STOP_LOSS",
            client_order_id="expected_cid",
            exchange_order_id="123",
            algo_order_id=None,
            expected_quantity=Decimal("1.0"),
            trigger_price=Decimal("48000"),
            limit_price=None,
            status=ProtectionSubmissionStatus.SUBMISSION_UNKNOWN,
        )
        snap_ord = ExchangeOrder(
            id="123",
            algo_order_id="456",
            client_order_id="expected_cid",
            symbol="BTC/USDT",
            type="stop_market",
            side="SELL",
            amount=1.0,
            stop_price=48000.0,
            trigger_price=48000.0,
            status="new",
            exchange="binance",
            position_side="BOTH",
            is_reduce_only=True,
            is_algo_order=True,
            fetched_at=datetime.now(timezone.utc),
        )
        fetch_res = _complete_fetch([snap_ord])
        rec = CrashRecoveryManager._reconcile_protection_intent_against_open_orders(
            intent, fetch_res, Decimal("1.0"), market_precision=_fresh_pctx(),
        )
        self.assertEqual(rec.presence_state, OrderPresenceState.ORDER_PRESENT_UNVERIFIABLE)
        self.assertFalse(rec.is_valid_protection)
        self.assertIn("ORDER_IDENTITY_CONFLICT_ALGO_ID", rec.reason_codes)

    def test_adj5_2_default_staleness_rejects_old_pos_and_old_orders_snapshot(self):
        old_dt = datetime.now(timezone.utc) - timedelta(seconds=600)
        fresh_dt = datetime.now(timezone.utc)
        stale_pos = ExchangePosition(
            symbol="BTC/USDT", side="LONG", quantity=1.0, entry_price=50000.0,
            exchange="binance", market_type="futures", position_mode="one_way",
            fetched_at=old_dt, raw_data={"positionSide": "BOTH"},
        )
        valid_sl = ExchangeOrder(
            id="sl_fresh", symbol="BTC/USDT", type="stop_market", side="SELL",
            amount=1.0, stop_price=48000.0, trigger_price=48000.0, status="open",
            exchange="binance", position_side="BOTH", is_reduce_only=True, fetched_at=fresh_dt,
        )
        res_pos_stale = multi_exchange_trader.verify_position_protection(
            "binance", "BTC/USDT", "LONG", 1.0, expected_entry_price=50000.0,
            open_orders=[valid_sl], matched_pos=stale_pos,
            orders_snapshot_complete=True, orders_fetched_at=fresh_dt,
            require_tp=False, position_mode="one_way",
        )
        self.assertEqual(res_pos_stale.status, "UNVERIFIED")
        self.assertIn("STALE_POSITION_SNAPSHOT", res_pos_stale.reason_codes)

        fresh_pos = ExchangePosition(
            symbol="BTC/USDT", side="LONG", quantity=1.0, entry_price=50000.0,
            exchange="binance", market_type="futures", position_mode="one_way",
            fetched_at=fresh_dt, raw_data={"positionSide": "BOTH"},
        )
        stale_orders_res = _complete_fetch([valid_sl], fetched_at=old_dt)
        res_ord_stale = multi_exchange_trader.verify_position_protection(
            "binance", "BTC/USDT", "LONG", 1.0, expected_entry_price=50000.0,
            open_orders=stale_orders_res, matched_pos=fresh_pos,
            require_tp=False, position_mode="one_way",
        )
        self.assertEqual(res_ord_stale.status, "UNVERIFIED")
        self.assertIn("STALE_OPEN_ORDERS_SNAPSHOT", res_ord_stale.reason_codes)

    def test_new1_paper_trader_save_and_load_trades_for_environment(self):
        with tempfile.TemporaryDirectory() as tmp:
            orig_data_dir = paper_trader.DATA_DIR
            orig_trades_file = paper_trader.TRADES_FILE
            try:
                paper_trader.DATA_DIR = tmp
                paper_trader.TRADES_FILE = os.path.join(tmp, "env_trades.json")
                sample = [{"id": "t1", "symbol": "BTC/USDT", "status": "OPEN"}]
                paper_trader.save_trades_for_environment(sample, environment="testnet")
                loaded = paper_trader.load_trades_for_environment(environment="testnet")
                self.assertEqual(loaded, sample)
            finally:
                paper_trader.DATA_DIR = orig_data_dir
                paper_trader.TRADES_FILE = orig_trades_file

    def test_adj1_residual_orphan_protection_intents_without_order_intents_blocks_recovery(self):
        with tempfile.TemporaryDirectory() as tmp:
            env_dir = os.path.join(tmp, "testnet")
            os.makedirs(env_dir, exist_ok=True)
            trades_file = os.path.join(env_dir, "paper_trades.json")
            AtomicStateManager.atomic_save_json(trades_file, [], backup=False)

            pmgr = DurableProtectionManager(storage_dir=tmp)
            orphan = ProtectionIntent(
                protection_intent_id="pi_orphan",
                parent_execution_intent_id="par_missing",
                exchange="binance",
                environment="testnet",
                account_id="primary",
                market_type="futures",
                symbol="BTC/USDT",
                position_side="LONG",
                position_index=None,
                protection_type="STOP_LOSS",
                client_order_id="cid_orphan",
                exchange_order_id=None,
                expected_quantity=Decimal("0.5"),
                trigger_price=Decimal("48000"),
                limit_price=None,
                status=ProtectionSubmissionStatus.SUBMISSION_UNKNOWN,
            )
            pmgr.record_intent(orphan)
            # Ensure order_intents.json does NOT exist
            self.assertFalse(os.path.exists(os.path.join(env_dir, "order_intents.json")))

            mgr = CrashRecoveryManager()
            with patch.object(multi_exchange_trader, "fetch_exchange_open_orders", return_value=_complete_fetch([])), \
                 patch.object(multi_exchange_trader, "resolve_authoritative_market_precision", return_value=(_fresh_pctx(), None)):
                ok, errs = mgr.recover_unresolved_execution_intents(
                    environment="testnet", local_trades_file=trades_file,
                )
            self.assertFalse(ok)
            self.assertTrue(len(errs) > 0)

    def test_adj3_positional_legacy_adapter_and_one_way_position_idx_conflict(self):
        with tempfile.TemporaryDirectory() as tmp:
            pmgr = DurableProtectionManager(storage_dir=tmp)
            mock_cli = MagicMock()
            mock_cli.create_order.return_value = {"id": "sl_pos_leg", "clientOrderId": "cid_leg"}
            pctx = _fresh_pctx(tick="0.1", step="0.01")
            with patch.object(multi_exchange_trader, "get_exchange_client", return_value=mock_cli):
                res = multi_exchange_trader.place_native_stop_loss(
                    "BTC/USDT", "LONG", 0.1, 48000.0, "binance",
                    environment="testnet", position_mode="one_way",
                    precision_context=pctx, protection_manager=pmgr,
                )
            self.assertTrue(res["success"])
            call_kw = mock_cli.create_order.call_args.kwargs
            self.assertEqual(call_kw["side"], "sell")
            self.assertEqual(call_kw["amount"], 0.1)
            self.assertEqual(call_kw["params"]["stopPrice"], 48000.0)

        bad_params, bad_err = multi_exchange_trader._build_protection_order_params(
            exchange_name="bybit",
            market_type="futures",
            protection_type="STOP_LOSS",
            position_side="LONG",
            trigger_price=48000.0,
            canonical_cid="cid_bybit_bad_idx",
            policy={"client_id_fields": ("orderLinkId",)},
            position_mode="one_way",
            position_index=1,
        )
        self.assertIsNone(bad_params)
        self.assertIn("BYBIT_ONE_WAY_POSITION_IDX_CONFLICT", bad_err)

    def test_new2_verify_position_protection_strips_usdt_and_picks_matching_hedge_side(self):
        now = datetime.now(timezone.utc)
        pos_short = ExchangePosition(
            symbol="BTC/USDT:USDT", side="SHORT", quantity=0.5, entry_price=50000.0,
            exchange="bybit", market_type="futures", position_mode="hedge", position_idx=2,
            fetched_at=now, raw_data={"positionIdx": 2},
        )
        pos_long = ExchangePosition(
            symbol="BTC/USDT:USDT", side="LONG", quantity=1.0, entry_price=50000.0,
            exchange="bybit", market_type="futures", position_mode="hedge", position_idx=1,
            fetched_at=now, raw_data={"positionIdx": 1},
        )
        sl_long = ExchangeOrder(
            id="sl_long", symbol="BTC/USDT:USDT", type="stop_market", side="SELL",
            amount=1.0, stop_price=48000.0, trigger_price=48000.0, trigger_direction=2,
            status="open", exchange="bybit", position_mode="hedge", position_index=1,
            is_reduce_only=True, protection_semantic_type="STOP_LOSS", fetched_at=now,
        )
        pos_fetch = _complete_fetch([pos_short, pos_long], exchange="bybit", snapshot_kind="positions", fetched_at=now)
        ord_fetch = _complete_fetch([sl_long], exchange="bybit", snapshot_kind="open_orders", fetched_at=now)
        with patch.object(multi_exchange_trader, "fetch_exchange_positions", return_value=pos_fetch), \
             patch.object(multi_exchange_trader, "fetch_exchange_open_orders", return_value=ord_fetch):
            res = multi_exchange_trader.verify_position_protection(
                exchange_name="bybit",
                symbol="BTC/USDT",
                expected_side="LONG",
                expected_quantity=1.0,
                expected_entry_price=50000.0,
                require_sl=True,
                require_tp=False,
                environment="testnet",
                position_mode="hedge",
                position_index=1,
            )
        self.assertEqual(res.status, "PASS")
        self.assertTrue(res.is_protected)

    def test_adj8_minor_paper_replacement_and_disabled_multi_buy_blocked(self):
        rep_blocked = multi_exchange_trader.replace_native_stop_loss(
            exchange_name="binance", symbol="BTC/USDT", position_side="LONG",
            quantity=1.0, new_stop_price=49000.0, environment="paper",
        )
        self.assertFalse(rep_blocked["success"])
        self.assertEqual(rep_blocked["reason_code"], "PAPER_MODE_EXECUTION_BLOCKED")

        buy_blocked = multi_exchange_trader.place_multi_market_buy("BTC/USDT", 50.0)
        self.assertTrue(buy_blocked.get("blocked"))

    def test_p1r2_1_standalone_replacement_intents_blocks_and_temp_dir_isolated_from_global_state(self):
        # 1) Standalone replacement_intents.json without order_intents.json blocks recovery
        with tempfile.TemporaryDirectory() as tmp:
            env_dir = os.path.join(tmp, "testnet")
            os.makedirs(env_dir, exist_ok=True)
            trades_file = os.path.join(env_dir, "paper_trades.json")
            AtomicStateManager.atomic_save_json(trades_file, [], backup=False)

            pmgr = DurableProtectionManager(storage_dir=tmp)
            rep = ProtectionReplacementRecord(
                replacement_id="rep_orphan_r3",
                parent_execution_intent_id="par_orphan_r3",
                old_protection_intent_id="old_pi_r3",
                new_protection_intent_id="new_pi_r3",
                version=2,
                exchange="binance",
                account_id="primary",
                environment="testnet",
                symbol="BTC/USDT",
                market_type="futures",
                position_side="LONG",
                position_index=None,
                position_mode="one_way",
                old_exchange_order_id="old_oid",
                old_client_order_id="old_cid",
                new_exchange_order_id=None,
                new_client_order_id="new_cid",
                old_trigger_price=Decimal("48000"),
                new_trigger_price=Decimal("49000"),
                expected_quantity=Decimal("0.5"),
                strategy="cancel_first",
                recovery_state="IN_PROGRESS",
                precision_context=_fresh_pctx().to_dict(),
            )
            pmgr.record_replacement_intent(rep)
            self.assertFalse(os.path.exists(os.path.join(env_dir, "order_intents.json")))
            self.assertTrue(os.path.exists(os.path.join(env_dir, "replacement_intents.json")))

            mgr = CrashRecoveryManager()
            with patch.object(multi_exchange_trader, "fetch_exchange_open_orders", return_value=_complete_fetch([])), \
                 patch.object(multi_exchange_trader, "fetch_exchange_positions", return_value=_complete_fetch([], snapshot_kind="positions")), \
                 patch.object(multi_exchange_trader, "resolve_authoritative_market_precision", return_value=(_fresh_pctx(), None)):
                ok, errs = mgr.recover_unresolved_execution_intents(
                    environment="testnet", local_trades_file=trades_file,
                )
            self.assertFalse(ok)
            self.assertTrue(len(errs) > 0)

        # 2) Clean isolated temp dir must NOT bleed into global c:\Code\state\testnet (order_intents OR protection_intents)
        global_env = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "state", "testnet")
        global_ord = os.path.join(global_env, "order_intents.json")
        global_prot = os.path.join(global_env, "protection_intents.json")
        created_ord_sentinel = False
        created_prot_sentinel = False
        try:
            os.makedirs(global_env, exist_ok=True)
            if not os.path.exists(global_ord):
                AtomicStateManager.atomic_save_json(
                    global_ord,
                    {"sentinel_bleed": {
                        "client_order_id": "sentinel_bleed",
                        "exchange": "binance",
                        "environment": "testnet",
                        "symbol": "BTC/USDT",
                        "side": "BUY",
                        "quantity": 0.1,
                        "state": "EXECUTION_UNKNOWN",
                    }},
                    backup=False,
                )
                created_ord_sentinel = True
            if not os.path.exists(global_prot):
                AtomicStateManager.atomic_save_json(
                    global_prot,
                    {"prot_sentinel_bleed": {
                        "protection_intent_id": "prot_sentinel_bleed",
                        "parent_execution_intent_id": "sentinel_bleed",
                        "exchange": "binance",
                        "environment": "testnet",
                        "account_id": "primary",
                        "market_type": "futures",
                        "symbol": "BTC/USDT",
                        "position_side": "LONG",
                        "protection_type": "STOP_LOSS",
                        "client_order_id": "cid_prot_bleed",
                        "expected_quantity": "0.1",
                        "trigger_price": "48000",
                        "status": "submission_unknown",
                    }},
                    backup=False,
                )
                created_prot_sentinel = True

            with tempfile.TemporaryDirectory() as clean_tmp:
                c_trades = os.path.join(clean_tmp, "testnet", "paper_trades.json")
                os.makedirs(os.path.dirname(c_trades), exist_ok=True)
                AtomicStateManager.atomic_save_json(c_trades, [], backup=False)
                mgr2 = CrashRecoveryManager()
                ok2, errs2 = mgr2.recover_unresolved_execution_intents(
                    environment="testnet", local_trades_file=c_trades,
                )
                self.assertTrue(ok2, f"Clean temp dir bled into global state: {errs2}")
                self.assertEqual(errs2, [])
        finally:
            if created_ord_sentinel and os.path.exists(global_ord):
                os.remove(global_ord)
            if created_prot_sentinel and os.path.exists(global_prot):
                os.remove(global_prot)

    def test_p1r2_2_bare_open_orders_list_and_stale_orders_rejected_in_verify_position_protection(self):
        now = datetime.now(timezone.utc)
        old_dt = now - timedelta(seconds=600)
        pos = ExchangePosition(
            symbol="BTC/USDT", side="LONG", quantity=1.0, entry_price=50000.0,
            exchange="binance", market_type="futures", position_mode="one_way",
            fetched_at=now, raw_data={"positionSide": "BOTH"},
        )
        # 1) Bare empty list with require_sl=False, require_tp=False must be UNVERIFIED (not PASS)
        r1 = multi_exchange_trader.verify_position_protection(
            "binance", "BTC/USDT", "LONG", 1.0, expected_entry_price=50000.0,
            open_orders=[], matched_pos=pos,
            require_sl=False, require_tp=False, position_mode="one_way",
        )
        self.assertEqual(r1.status, "UNVERIFIED")
        self.assertIn("INCOMPLETE_OPEN_ORDERS_SNAPSHOT", r1.reason_codes)
        self.assertIn("SNAPSHOT_UNVERIFIED", r1.reason_codes)

        # 2) Bare empty list with require_sl=True must be UNVERIFIED (not FAIL MISSING_SL)
        r2 = multi_exchange_trader.verify_position_protection(
            "binance", "BTC/USDT", "LONG", 1.0, expected_entry_price=50000.0,
            open_orders=[], matched_pos=pos,
            require_sl=True, require_tp=False, position_mode="one_way",
        )
        self.assertEqual(r2.status, "UNVERIFIED")
        self.assertIn("SNAPSHOT_UNVERIFIED", r2.reason_codes)

        # 3) Stale ExchangeOrder inside complete bare list must be UNVERIFIED
        stale_sl = ExchangeOrder(
            id="sl_stale_ord", symbol="BTC/USDT", type="stop_market", side="SELL",
            amount=1.0, stop_price=48000.0, trigger_price=48000.0, status="open",
            exchange="binance", position_side="BOTH", is_reduce_only=True, fetched_at=old_dt,
        )
        r3 = multi_exchange_trader.verify_position_protection(
            "binance", "BTC/USDT", "LONG", 1.0, expected_entry_price=50000.0,
            open_orders=[stale_sl], matched_pos=pos,
            orders_snapshot_complete=True,
            require_sl=True, require_tp=False, position_mode="one_way",
        )
        self.assertEqual(r3.status, "UNVERIFIED")
        self.assertIn("STALE_OPEN_ORDERS_SNAPSHOT", r3.reason_codes)

    def test_p2r2_1_fresh_exchange_fetch_result_with_none_pos_fetched_at_passes(self):
        now = datetime.now(timezone.utc)
        pos_no_ts = ExchangePosition(
            symbol="BTC/USDT", side="LONG", quantity=1.0, entry_price=50000.0,
            exchange="binance", market_type="futures", position_mode="one_way",
            fetched_at=None, raw_data={"positionSide": "BOTH"},
        )
        fresh_sl = ExchangeOrder(
            id="sl_ok_r2_1", symbol="BTC/USDT", type="stop_market", side="SELL",
            amount=1.0, stop_price=48000.0, trigger_price=48000.0, status="open",
            exchange="binance", position_side="BOTH", is_reduce_only=True, fetched_at=now,
        )
        pos_res = _complete_fetch([pos_no_ts], snapshot_kind="positions", fetched_at=now)
        ord_res = _complete_fetch([fresh_sl], snapshot_kind="open_orders", fetched_at=now)
        with patch.object(multi_exchange_trader, "fetch_exchange_positions", return_value=pos_res), \
             patch.object(multi_exchange_trader, "fetch_exchange_open_orders", return_value=ord_res):
            res = multi_exchange_trader.verify_position_protection(
                "binance", "BTC/USDT", "LONG", 1.0, expected_entry_price=50000.0,
                require_sl=True, require_tp=False, environment="testnet", position_mode="one_way",
            )
        self.assertEqual(res.status, "PASS")
        self.assertTrue(res.is_protected)

    def test_fr3_2_verified_pos_timestamp_propagated_to_raw_position_during_recovery(self):
        now = datetime.now(timezone.utc)
        with tempfile.TemporaryDirectory() as tmp:
            env_dir = os.path.join(tmp, "testnet")
            os.makedirs(env_dir, exist_ok=True)
            trades_file = os.path.join(env_dir, "paper_trades.json")
            AtomicStateManager.atomic_save_json(trades_file, [], backup=False)

            emgr = DurableExecutionManager(storage_dir=tmp)
            cid = "cid_fr3_2"
            emgr.record_intent(
                client_order_id=cid,
                exchange="binance",
                symbol="BTC/USDT",
                side="BUY",
                quantity=0.5,
                price_hint=50000.0,
                stop_loss=48000.0,
                take_profit=55000.0,
                environment="testnet",
                state=PositionLifecycleState.FILLED_UNPROTECTED,
                filled_quantity=0.5,
                average_price=50000.0,
                exchange_order_id="ex_fr3_2",
            )
            pos_no_ts = ExchangePosition(
                symbol="BTC/USDT", side="LONG", quantity=0.5, entry_price=50000.0,
                exchange="binance", market_type="futures", position_mode="one_way",
                fetched_at=None, raw_data={"positionSide": "BOTH"},
            )
            sl_ord = ExchangeOrder(
                id="sl_fr3_2", symbol="BTC/USDT", type="stop_market", side="SELL",
                amount=0.5, stop_price=48000.0, trigger_price=48000.0, status="open",
                exchange="binance", position_side="BOTH", is_reduce_only=True, fetched_at=now,
            )
            tp_ord = ExchangeOrder(
                id="tp_fr3_2", symbol="BTC/USDT", type="take_profit_market", side="SELL",
                amount=0.5, stop_price=55000.0, trigger_price=55000.0, status="open",
                exchange="binance", position_side="BOTH", is_reduce_only=True,
                protection_semantic_type="TAKE_PROFIT", fetched_at=now,
            )
            pos_res = _complete_fetch([pos_no_ts], snapshot_kind="positions", fetched_at=now)
            ord_res = _complete_fetch([sl_ord, tp_ord], snapshot_kind="open_orders", fetched_at=now)

            mgr = CrashRecoveryManager(execution_manager=emgr)
            with patch.object(multi_exchange_trader, "fetch_exchange_positions", return_value=pos_res), \
                 patch.object(multi_exchange_trader, "fetch_exchange_open_orders", return_value=ord_res), \
                 patch.object(multi_exchange_trader, "resolve_authoritative_market_precision", return_value=(_fresh_pctx(), None)):
                ok, errs = mgr.recover_unresolved_execution_intents(
                    environment="testnet", local_trades_file=trades_file,
                )
            self.assertTrue(ok, f"Expected recovery to propagate verified_at and succeed, got errs={errs}")
            self.assertEqual(errs, [])
            reloaded = emgr.get_intent(cid, environment="testnet")
            self.assertEqual(reloaded.state, PositionLifecycleState.PROTECTED)

    def test_fr4_2_open_paper_trade_testnet_marks_protection_intents_verified_and_allows_replacement(self):
        now = datetime.now(timezone.utc)
        with tempfile.TemporaryDirectory() as tmp:
            env_dir = os.path.join(tmp, "testnet")
            os.makedirs(env_dir, exist_ok=True)
            trades_file = os.path.join(env_dir, "paper_trades.json")
            AtomicStateManager.atomic_save_json(trades_file, [], backup=False)

            orig_exec_dir = exchange_reconciliation.durable_execution_manager.base_dir
            orig_prot_dir = exchange_reconciliation.durable_protection_manager.base_dir
            orig_pt_trades = paper_trader.TRADES_FILE
            orig_pt_data = paper_trader.DATA_DIR
            orig_testnet = getattr(config, "USE_TESTNET", False)
            try:
                exchange_reconciliation.durable_execution_manager.base_dir = tmp
                exchange_reconciliation.durable_protection_manager.base_dir = tmp
                paper_trader.TRADES_FILE = trades_file
                paper_trader.DATA_DIR = tmp
                config.USE_TESTNET = True

                mock_cli = MagicMock()
                mock_cli.position_mode = "one_way"
                mock_cli.markets = {"BTC/USDT": {"symbol": "BTC/USDT", "precision": {"price": 2, "amount": 4}, "limits": {"amount": {"min": 0.0001}}}}
                mock_cli.market.return_value = mock_cli.markets["BTC/USDT"]
                mock_cli.amount_to_precision = lambda sym, amt: str(round(float(amt), 4))
                mock_cli.create_market_buy_order.return_value = {
                    "id": "entry_fr4_2", "status": "closed", "filled": 0.05, "average": 50000.0, "amount": 0.05,
                }
                # Create order side_effect returns different IDs for SL and TP and tracks stateful orders
                call_seq = {"n": 0}
                stateful_orders = {}
                def fake_create_order(symbol, type, side, amount, price=None, params=None):
                    call_seq["n"] += 1
                    params = params or {}
                    cid = params.get("clientAlgoId") or params.get("clientOrderId") or params.get("orderLinkId") or f"cid_{call_seq['n']}"
                    oid = f"ex_prot_{call_seq['n']}"
                    trig = float(params.get("triggerPrice") or params.get("stopPrice") or price or 0.0)
                    stateful_orders[cid] = ExchangeOrder(
                        id=oid, client_order_id=cid, symbol=symbol,
                        type=str(type).lower(), side=str(side).upper(),
                        amount=float(amount), stop_price=trig, trigger_price=trig,
                        status="open", exchange="binance", environment="testnet",
                        account_id="primary", position_side="BOTH",
                        is_reduce_only=True, fetched_at=now,
                        raw_data={"positionSide": "BOTH", "stopPrice": str(trig), "reduceOnly": True},
                    )
                    return {"id": oid, "clientOrderId": cid, "status": "open"}
                mock_cli.create_order.side_effect = fake_create_order

                def fake_cancel_order(order_id=None, symbol=None, params=None, **kwargs):
                    params = params or {}
                    oid = order_id or params.get("algoId") or kwargs.get("algoId") or kwargs.get("id")
                    cid = params.get("clientAlgoId") or params.get("clientOrderId") or kwargs.get("clientOrderId")
                    for k, o in list(stateful_orders.items()):
                        if (oid and str(o.id) == str(oid)) or (cid and o.client_order_id == cid):
                            stateful_orders.pop(k, None)
                    return {"id": oid, "algoId": oid, "status": "canceled", "code": 200, "msg": "success"}
                mock_cli.cancel_order.side_effect = fake_cancel_order
                mock_cli.fapiPrivateDeleteAlgoOrder.side_effect = fake_cancel_order

                pos_live = ExchangePosition(
                    symbol="BTC/USDT", side="LONG", quantity=0.05, entry_price=50000.0,
                    exchange="binance", market_type="futures", position_mode="one_way",
                    fetched_at=now, raw_data={"positionSide": "BOTH"},
                )

                def fake_verify_prot(**kwargs):
                    return multi_exchange_trader.ProtectionVerificationResult(
                        status="PASS",
                        position_verified=True,
                        side_verified=True,
                        quantity_verified=True,
                        stop_loss_verified=True,
                        take_profit_verified=True,
                        coverage_verified=True,
                        association_verified=True,
                        quantity_coverage_verified=True,
                        details={"sl_found": True, "tp_found": True},
                    )

                with patch.object(multi_exchange_trader, "get_exchange_client", return_value=mock_cli), \
                     patch.object(multi_exchange_trader, "fetch_exchange_positions", return_value=_complete_fetch([pos_live], snapshot_kind="positions", fetched_at=now)), \
                     patch.object(multi_exchange_trader, "verify_position_protection", side_effect=fake_verify_prot), \
                     patch.object(paper_trader, "get_live_exchange_price", return_value=50000.0), \
                     patch.object(paper_trader, "load_trades", return_value=[]), \
                     patch.object(paper_trader, "save_trades"), \
                     patch.object(paper_trader, "get_current_paper_balance", return_value=10000.0):
                    trade = paper_trader.open_paper_trade(
                        symbol="BTC/USDT",
                        side="BUY",
                        strategy_type="SNIPER_TREND",
                        entry_price=50000.0,
                        stop_loss=48000.0,
                        take_profit_1=52000.0,
                        take_profit_2=55000.0,
                        tp1_pct=4.0,
                        exchange_name="binance",
                    )

                self.assertEqual(trade["status"], "OPEN")
                self.assertTrue(trade["is_protected"])
                self.assertEqual(trade["protection_status"], "PROTECTED")
                self.assertTrue(trade.get("active_sl_protection_intent_id"))

                # Critical check: protection_manager MUST have VERIFIED status and 0 unresolved intents
                unresolved = exchange_reconciliation.durable_protection_manager.get_unresolved_intents("testnet")
                self.assertEqual(unresolved, [], f"Expected all ProtectionIntents VERIFIED, found: {unresolved}")

                # Subsequent replace_native_stop_loss must NOT be blocked by DUPLICATE_PROTECTION_BLOCKED:ACCEPTED_UNVERIFIED
                with patch.object(multi_exchange_trader, "get_exchange_client", return_value=mock_cli), \
                     patch.object(multi_exchange_trader, "fetch_exchange_positions", return_value=_complete_fetch([pos_live], snapshot_kind="positions", fetched_at=now)), \
                     patch.object(multi_exchange_trader, "fetch_exchange_open_orders", side_effect=lambda *a, **kw: _complete_fetch(list(stateful_orders.values()), snapshot_kind="open_orders", fetched_at=now)):
                    rep_out = multi_exchange_trader.replace_native_stop_loss(
                        exchange_name="binance",
                        symbol="BTC/USDT",
                        position_side="LONG",
                        quantity=0.05,
                        new_stop_price=50000.0,
                        previous_protection_intent_id=trade["active_sl_protection_intent_id"],
                        previous_exchange_order_id=trade.get("active_sl_order_id"),
                        parent_intent_id=trade["client_order_id"],
                        market_type="futures",
                        environment="testnet",
                        position_mode="one_way",
                        precision_context=_fresh_pctx(),
                        require_precision=True,
                    )
                self.assertTrue(rep_out.get("success"), f"Replacement after open_paper_trade failed: {rep_out}")
                self.assertNotIn("ACCEPTED_UNVERIFIED", str(rep_out.get("reason_code", "")))
            finally:
                config.USE_TESTNET = orig_testnet
                exchange_reconciliation.durable_execution_manager.base_dir = orig_exec_dir
                exchange_reconciliation.durable_protection_manager.base_dir = orig_prot_dir
                paper_trader.TRADES_FILE = orig_pt_trades
                paper_trader.DATA_DIR = orig_pt_data

    def test_fr4_1_corrupted_replacement_intents_raises_execution_state_corrupted_and_handled_by_step6(self):
        with tempfile.TemporaryDirectory() as tmp:
            env_dir = os.path.join(tmp, "testnet")
            os.makedirs(env_dir, exist_ok=True)
            trades_file = os.path.join(env_dir, "paper_trades.json")
            AtomicStateManager.atomic_save_json(trades_file, [], backup=False)
            rep_file = os.path.join(env_dir, "replacement_intents.json")
            with open(rep_file, "w", encoding="utf-8") as f:
                f.write("{corrupted_replacement_json")

            pmgr = DurableProtectionManager(storage_dir=tmp)
            with self.assertRaises(exchange_reconciliation.ExecutionStateCorruptedError):
                pmgr.load_replacement_intents("testnet")
            self.assertFalse(kill_switch.is_trading_allowed())

            # Step 6 of perform_startup_recovery catches ExecutionStateCorruptedError cleanly -> returns (False, report)
            mgr = CrashRecoveryManager()
            live_clean = ExchangeLiveState(
                pos_map={"binance": []},
                ord_map={"binance": []},
                fetch_results={"binance": {
                    "positions": _complete_fetch([], snapshot_kind="positions"),
                    "orders": _complete_fetch([], snapshot_kind="open_orders"),
                }},
                is_verified=True,
            )
            with patch.object(multi_exchange_trader, "check_all_testnet_balances", return_value={"binance": {"success": True}}), \
                 patch.object(exchange_reconciliation, "fetch_live_exchange_state", return_value=live_clean), \
                 patch.object(mgr, "recover_unresolved_execution_intents", return_value=(True, [])):
                ok, report = mgr.perform_startup_recovery(
                    local_trades_file=trades_file,
                    active_exchanges=["binance"],
                    environment="testnet",
                )
            self.assertFalse(ok)
            self.assertFalse(report.get("protection_verified"))
            self.assertFalse(report.get("trading_enabled"))

    def test_fr4_3_tp1_replacement_failure_does_not_set_tp1_hit_or_emit_false_zero_risk_alert(self):
        orig_testnet = getattr(config, "USE_TESTNET", False)
        try:
            config.USE_TESTNET = True
            sample_long = {
                "id": "tr_long_fr43",
                "client_order_id": "cid_long_fr43",
                "symbol": "BTC/USDT",
                "exchange": "binance",
                "side": "BUY",
                "strategy_type": "SNIPER_TREND",
                "status": "OPEN",
                "entry_price": 50000.0,
                "stop_loss": 48000.0,
                "take_profit_1": 52000.0,
                "take_profit_2": 58000.0,
                "tp1_hit": False,
                "tp1_pct": 4.0,
                "tp1_share": 0.35,
                "tp2_share": 0.65,
                "position_size_usdt": 100.0,
                "position_mode": "one_way",
                "environment": "testnet",
                "account_id": "primary",
            }
            sample_short = {
                "id": "tr_short_fr43",
                "client_order_id": "cid_short_fr43",
                "symbol": "ETH/USDT",
                "exchange": "binance",
                "side": "SHORT",
                "strategy_type": "FUTURES_SHORT",
                "status": "OPEN",
                "entry_price": 3000.0,
                "stop_loss": 3150.0,
                "take_profit_1": 2900.0,
                "take_profit_2": 2700.0,
                "tp1_hit": False,
                "tp1_pct": 3.3,
                "tp1_share": 0.5,
                "tp2_share": 0.5,
                "position_size_usdt": 100.0,
                "position_mode": "one_way",
                "environment": "testnet",
                "account_id": "primary",
            }
            saved_snapshots = []
            mock_cli = MagicMock()
            mock_cli.fetch_ticker.side_effect = lambda sym: {"last": 52500.0 if "BTC" in sym else 2850.0}
            failed_rep = {"success": False, "error": "REPLACEMENT_TIMEOUT", "reason_code": "PROTECTION_SUBMISSION_UNKNOWN"}

            with patch.object(paper_trader, "load_trades", return_value=[sample_long, sample_short]), \
                 patch.object(paper_trader, "save_trades", side_effect=lambda x: saved_snapshots.append(copy.deepcopy(x))), \
                 patch.object(paper_trader, "_get_exchange_client", return_value=mock_cli), \
                 patch.object(paper_trader, "_resolve_trade_precision_context", return_value=(_fresh_pctx(), None)), \
                 patch.object(multi_exchange_trader, "replace_native_stop_loss", return_value=failed_rep):
                events = paper_trader.check_and_update_paper_trades()

            self.assertEqual(len(saved_snapshots), 1)
            for tr in saved_snapshots[0]:
                self.assertFalse(tr.get("tp1_hit"), f"tp1_hit should stay False on replacement failure: {tr}")
                self.assertFalse(tr.get("is_protected"), f"is_protected should be False on failure: {tr}")
                self.assertEqual(tr.get("protection_status"), "RECOVERY_REQUIRED")
            self.assertEqual(len(events), 2)
            for _, msg in events:
                self.assertNotIn("RỦI RO = 0%", msg)
                self.assertIn("THẤT BẠI", msg)
            self.assertFalse(kill_switch.is_trading_allowed())
        finally:
            config.USE_TESTNET = orig_testnet

    def test_fr5_1_update_intent_status_transition_guard_and_open_paper_trade_fail_closed(self):
        from exchange_reconciliation import InvalidProtectionTransitionError

        with tempfile.TemporaryDirectory() as tmp:
            pm = DurableProtectionManager(storage_dir=tmp)
            p_rej = ProtectionIntent(
                protection_intent_id="pi_rej_1",
                parent_execution_intent_id="exec_1",
                exchange="binance",
                environment="testnet",
                account_id="primary",
                market_type="futures",
                symbol="BTC/USDT",
                position_side="LONG",
                position_index=None,
                protection_type="STOP_LOSS",
                client_order_id="cid_rej_1",
                exchange_order_id=None,
                expected_quantity=Decimal("0.05"),
                trigger_price=Decimal("48000"),
                limit_price=None,
                status=ProtectionSubmissionStatus.SUBMITTING,
            )
            pm.record_intent(p_rej)
            pm.update_intent_status(
                "pi_rej_1", ProtectionSubmissionStatus.CONFIRMED_REJECTED, environment="testnet"
            )
            # 1) CONFIRMED_REJECTED -> VERIFIED MUST be rejected!
            with self.assertRaises(InvalidProtectionTransitionError):
                pm.update_intent_status(
                    "pi_rej_1", ProtectionSubmissionStatus.VERIFIED, environment="testnet"
                )
            # 2) expected_status mismatch MUST be rejected!
            p_acc = ProtectionIntent(
                protection_intent_id="pi_acc_1",
                parent_execution_intent_id="exec_1",
                exchange="binance",
                environment="testnet",
                account_id="primary",
                market_type="futures",
                symbol="BTC/USDT",
                position_side="LONG",
                position_index=None,
                protection_type="TAKE_PROFIT",
                client_order_id="cid_acc_1",
                exchange_order_id=None,
                expected_quantity=Decimal("0.02"),
                trigger_price=Decimal("52000"),
                limit_price=None,
                status=ProtectionSubmissionStatus.SUBMISSION_UNKNOWN,
            )
            pm.record_intent(p_acc)
            with self.assertRaises(InvalidProtectionTransitionError):
                pm.update_intent_status(
                    "pi_acc_1",
                    ProtectionSubmissionStatus.VERIFIED,
                    environment="testnet",
                    expected_status=ProtectionSubmissionStatus.ACCEPTED_UNVERIFIED,
                )

        # 3) open_paper_trade fail-closed if sl_res has success=False OR update_intent_status raises/None
        with tempfile.TemporaryDirectory() as tmp:
            env_dir = os.path.join(tmp, "testnet")
            os.makedirs(env_dir, exist_ok=True)
            trades_file = os.path.join(env_dir, "paper_trades.json")
            AtomicStateManager.atomic_save_json(trades_file, [], backup=False)

            orig_exec_dir = exchange_reconciliation.durable_execution_manager.base_dir
            orig_prot_dir = exchange_reconciliation.durable_protection_manager.base_dir
            orig_pt_trades = paper_trader.TRADES_FILE
            orig_pt_data = paper_trader.DATA_DIR
            orig_testnet = getattr(config, "USE_TESTNET", False)
            now = datetime.now(timezone.utc)
            try:
                exchange_reconciliation.durable_execution_manager.base_dir = tmp
                exchange_reconciliation.durable_protection_manager.base_dir = tmp
                paper_trader.TRADES_FILE = trades_file
                paper_trader.DATA_DIR = tmp
                config.USE_TESTNET = True

                mock_cli = MagicMock()
                mock_cli.position_mode = "one_way"
                mock_cli.markets = {"BTC/USDT": {"symbol": "BTC/USDT", "precision": {"price": 2, "amount": 4}, "limits": {"amount": {"min": 0.0001}}}}
                mock_cli.market.return_value = mock_cli.markets["BTC/USDT"]
                mock_cli.amount_to_precision = lambda sym, amt: str(round(float(amt), 4))
                mock_cli.create_market_buy_order.return_value = {
                    "id": "entry_fr5_1", "status": "closed", "filled": 0.05, "average": 50000.0, "amount": 0.05,
                }
                pos_live = ExchangePosition(
                    symbol="BTC/USDT", side="LONG", quantity=0.05, entry_price=50000.0,
                    exchange="binance", market_type="futures", position_mode="one_way",
                    fetched_at=now, raw_data={"positionSide": "BOTH"},
                )
                fake_pass = multi_exchange_trader.ProtectionVerificationResult(
                    status="PASS", position_verified=True, side_verified=True,
                    quantity_verified=True, stop_loss_verified=True, take_profit_verified=True,
                    coverage_verified=True, association_verified=True, quantity_coverage_verified=True,
                    details={"sl_found": True, "tp_found": True},
                )
                rej_sl = {
                    "success": False, "status": "confirmed_rejected", "protection_intent_id": "pi_sl_rej",
                    "client_order_id": "cid_sl_rej", "unknown_state": False, "error": "EXCHANGE_REJECTED",
                }
                ok_tp = {
                    "success": True, "status": "accepted_unverified", "protection_intent_id": "pi_tp_ok",
                    "client_order_id": "cid_tp_ok", "order_id": "tp_oid_1", "unknown_state": False,
                }
                with patch.object(multi_exchange_trader, "get_exchange_client", return_value=mock_cli), \
                     patch.object(multi_exchange_trader, "fetch_exchange_positions", return_value=_complete_fetch([pos_live], snapshot_kind="positions", fetched_at=now)), \
                     patch.object(multi_exchange_trader, "place_native_stop_loss", return_value=rej_sl), \
                     patch.object(multi_exchange_trader, "place_native_take_profit", return_value=ok_tp), \
                     patch.object(multi_exchange_trader, "verify_position_protection", return_value=fake_pass), \
                     patch.object(paper_trader, "get_live_exchange_price", return_value=50000.0), \
                     patch.object(paper_trader, "load_trades", return_value=[]), \
                     patch.object(paper_trader, "save_trades"), \
                     patch.object(paper_trader, "get_current_paper_balance", return_value=10000.0):
                    tr = paper_trader.open_paper_trade(
                        symbol="BTC/USDT", side="BUY", strategy_type="SNIPER_TREND",
                        entry_price=50000.0, stop_loss=48000.0, take_profit_1=52000.0,
                        take_profit_2=55000.0, tp1_pct=4.0, exchange_name="binance",
                    )
                self.assertEqual(tr["status"], "RECOVERY_REQUIRED")
                self.assertFalse(tr["is_protected"])
                self.assertEqual(tr["protection_status"], "RECOVERY_REQUIRED")
                self.assertFalse(kill_switch.is_trading_allowed())

                # Case B: sl_res says success=True, but promotion returns None -> also RECOVERY_REQUIRED
                kill_switch.resume_trading(reason="Phase 9.6 FR5-1 case B reset")
                ok_sl = {
                    "success": True, "status": "accepted_unverified", "protection_intent_id": "pi_sl_missing",
                    "client_order_id": "cid_sl_missing", "order_id": "sl_oid_x", "unknown_state": False,
                }
                with patch.object(multi_exchange_trader, "get_exchange_client", return_value=mock_cli), \
                     patch.object(multi_exchange_trader, "fetch_exchange_positions", return_value=_complete_fetch([pos_live], snapshot_kind="positions", fetched_at=now)), \
                     patch.object(multi_exchange_trader, "place_native_stop_loss", return_value=ok_sl), \
                     patch.object(multi_exchange_trader, "place_native_take_profit", return_value=ok_tp), \
                     patch.object(multi_exchange_trader, "verify_position_protection", return_value=fake_pass), \
                     patch.object(exchange_reconciliation.durable_protection_manager, "update_intent_status", return_value=None), \
                     patch.object(paper_trader, "get_live_exchange_price", return_value=50000.0), \
                     patch.object(paper_trader, "load_trades", return_value=[]), \
                     patch.object(paper_trader, "save_trades"), \
                     patch.object(paper_trader, "get_current_paper_balance", return_value=10000.0):
                    tr2 = paper_trader.open_paper_trade(
                        symbol="BTC/USDT", side="BUY", strategy_type="SNIPER_TREND",
                        entry_price=50000.0, stop_loss=48000.0, take_profit_1=52000.0,
                        take_profit_2=55000.0, tp1_pct=4.0, exchange_name="binance",
                    )
                self.assertEqual(tr2["status"], "RECOVERY_REQUIRED")
                self.assertFalse(tr2["is_protected"])
                self.assertEqual(tr2["protection_status"], "RECOVERY_REQUIRED")
                self.assertFalse(kill_switch.is_trading_allowed())
            finally:
                config.USE_TESTNET = orig_testnet
                exchange_reconciliation.durable_execution_manager.base_dir = orig_exec_dir
                exchange_reconciliation.durable_protection_manager.base_dir = orig_prot_dir
                paper_trader.TRADES_FILE = orig_pt_trades
                paper_trader.DATA_DIR = orig_pt_data

    def test_fr5_2_run_bot_cycle_alerts_recovery_required_instead_of_success(self):
        import main

        orig_exchanges = list(getattr(config, "PAPER_EXCHANGES", ["binance", "bybit"]))
        orig_symbols = list(getattr(config, "SYMBOLS", ["BTC/USDT"]))
        orig_cb = getattr(kill_switch, "_telegram_callback", None)
        sent_alerts = []
        try:
            config.PAPER_EXCHANGES = ["binance"]
            config.SYMBOLS = ["BTC/USDT"]
            mh = MagicMock(can_open_trades=True, market_regime="BULL", fng_summary="Greed", summary="OK", min_confidence_score=7, min_confidence_score_short=7)
            sig = {
                "symbol": "BTC/USDT", "side": "BUY", "strategy_type": "SNIPER_TREND",
                "entry_price": 50000.0, "stop_loss": 48000.0, "take_profit_1": 52000.0,
                "take_profit_2": 55000.0, "rsi": 55.0, "adx": 28.0, "vol_ratio": 1.5,
                "candles_summary": "ok", "atr": 500.0, "coin_strategy_desc": "Sniper",
            }
            diag = {"step2_trend_4h": {"status": "PASS", "detail": "ok"}, "step3_trigger_1h": {"status": "PASS", "detail": "ok"}}
            ai_ok = MagicMock(decision="APPROVE", confidence_score=8, ai_reasoning="Good")
            risk_ok = MagicMock(allowed=True, new_trade_risk_pct=0.01, projected_risk_pct=0.01, limit_pct=0.04)
            rec_trade = {
                "id": "BINANCE_BTC_USDT_1", "exchange": "binance", "symbol": "BTC/USDT",
                "status": "RECOVERY_REQUIRED", "protection_status": "RECOVERY_REQUIRED",
                "is_protected": False, "entry_price": 50000.0, "stop_loss": 48000.0,
                "protection_details": {"sl_found": False},
            }
            with patch.object(main, "check_market_health", return_value=mh), \
                 patch.object(main, "is_symbol_in_cooldown", return_value={"in_cooldown": False}), \
                 patch.object(main, "analyze_technical_signal", return_value=(sig, diag)), \
                 patch.object(main, "build_global_portfolio_state", return_value={}), \
                 patch.object(main, "can_open_trade", return_value=risk_ok), \
                 patch.object(main, "audit_signal_with_gemini", return_value=ai_ok), \
                 patch.object(main, "open_paper_trade", return_value=rec_trade), \
                 patch.object(main, "send_telegram_alert", side_effect=lambda m: sent_alerts.append(m)), \
                 patch.object(main, "run_periodic_reconciliation") as mock_recon, \
                 patch("time.sleep"):
                main.run_bot_cycle()

            mock_recon.assert_called_once()
            self.assertGreaterEqual(len(sent_alerts), 1)
            combined = "\n".join(sent_alerts)
            self.assertIn("RECOVERY REQUIRED", combined)
            self.assertNotIn("MỞ LỆNH MUA SNIPER TREND", combined)
        finally:
            config.PAPER_EXCHANGES = orig_exchanges
            config.SYMBOLS = orig_symbols
            kill_switch._telegram_callback = orig_cb

    def test_fr5_3_startup_step1_blocks_open_trade_with_recovery_required_or_unprotected(self):
        with tempfile.TemporaryDirectory() as tmp:
            env_dir = os.path.join(tmp, "testnet")
            os.makedirs(env_dir, exist_ok=True)
            trades_file = os.path.join(env_dir, "paper_trades.json")
            AtomicStateManager.atomic_save_json(trades_file, [{
                "id": "t_open_unprot", "exchange": "binance", "symbol": "BTC/USDT",
                "side": "LONG", "status": "OPEN", "protection_status": "RECOVERY_REQUIRED",
                "is_protected": False, "entry_price": 50000.0, "position_size_usdt": 100.0,
            }], backup=False)

            emgr = DurableExecutionManager(storage_dir=tmp)
            mgr = CrashRecoveryManager(execution_manager=emgr)
            with patch.object(exchange_reconciliation, "is_first_time_initialization", return_value=False):
                ok, report = mgr.perform_startup_recovery(
                    environment="testnet", local_trades_file=trades_file,
                )
            self.assertFalse(ok)
            self.assertFalse(kill_switch.is_trading_allowed())
            self.assertTrue(any("RECOVERY_REQUIRED" in e for e in report.get("errors", [])))

    def test_fr5_4_per_record_malformed_protection_and_replacement_json_handled_fail_closed(self):
        from exchange_reconciliation import ExecutionStateCorruptedError, ExchangeLiveState

        with tempfile.TemporaryDirectory() as tmp:
            env_dir = os.path.join(tmp, "testnet")
            os.makedirs(env_dir, exist_ok=True)
            trades_file = os.path.join(env_dir, "paper_trades.json")
            AtomicStateManager.atomic_save_json(trades_file, [], backup=False)
            rep_file = os.path.join(env_dir, "replacement_intents.json")
            # Valid JSON dict, but malformed per-record schema (missing replacement_id / new_protection_intent_id / decimals)
            AtomicStateManager.atomic_save_json(rep_file, {"rep_1": {"recovery_state": "IN_PROGRESS"}}, backup=False)

            pmgr = DurableProtectionManager(storage_dir=tmp)
            with self.assertRaises(ExecutionStateCorruptedError):
                pmgr.load_replacement_intents("testnet")
            self.assertFalse(kill_switch.is_trading_allowed())

            # Step 6 startup recovery must catch ExecutionStateCorruptedError cleanly (no KeyError!)
            kill_switch.resume_trading(reason="Phase 9.6 FR5-4 Step 6 reset")
            emgr = DurableExecutionManager(storage_dir=tmp)
            mgr = CrashRecoveryManager(execution_manager=emgr)
            pos_res = _complete_fetch([], snapshot_kind="positions", fetched_at=datetime.now(timezone.utc))
            ord_res = _complete_fetch([], snapshot_kind="open_orders", fetched_at=datetime.now(timezone.utc))
            empty_live = ExchangeLiveState(
                pos_map={"binance": [], "bybit": []},
                ord_map={"binance": [], "bybit": []},
                fetch_results={
                    "binance": {"positions": pos_res, "orders": ord_res},
                    "bybit": {
                        "positions": _complete_fetch([], snapshot_kind="positions", fetched_at=datetime.now(timezone.utc)),
                        "orders": _complete_fetch([], snapshot_kind="open_orders", fetched_at=datetime.now(timezone.utc)),
                    },
                },
                is_verified=True,
                unverified_reasons=[],
            )
            with patch.object(exchange_reconciliation, "is_first_time_initialization", return_value=False), \
                 patch.object(multi_exchange_trader, "check_all_testnet_balances", return_value={"binance": {"success": True}, "bybit": {"success": True}}), \
                 patch.object(exchange_reconciliation, "fetch_live_exchange_state", return_value=empty_live):
                ok, report = mgr.perform_startup_recovery(
                    environment="testnet", local_trades_file=trades_file,
                )
            self.assertFalse(ok)
            self.assertFalse(kill_switch.is_trading_allowed())
            self.assertTrue(any("Malformed ProtectionReplacementRecord" in e for e in report.get("errors", [])), f"Unexpected errors: {report}")

            # Specifically exercise Step 6 fail-closed catch (bypassing Step 0 load)
            kill_switch.resume_trading(reason="Phase 9.6 FR5-4 Step 6 direct reset")
            with patch.object(exchange_reconciliation, "is_first_time_initialization", return_value=False), \
                 patch.object(mgr, "recover_unresolved_execution_intents", return_value=(True, [])), \
                 patch.object(multi_exchange_trader, "check_all_testnet_balances", return_value={"binance": {"success": True}, "bybit": {"success": True}}), \
                 patch.object(exchange_reconciliation, "fetch_live_exchange_state", return_value=empty_live):
                ok_s6, rep_s6 = mgr.perform_startup_recovery(
                    environment="testnet", local_trades_file=trades_file,
                )
            self.assertFalse(ok_s6)
            self.assertTrue(rep_s6.get("exchanges_verified"))
            self.assertFalse(kill_switch.is_trading_allowed())
            self.assertTrue(any("Malformed ProtectionReplacementRecord" in e for e in rep_s6.get("errors", [])), f"Unexpected Step 6 errors: {rep_s6}")

            # Malformed protection_intents.json record must also fail closed with ExecutionStateCorruptedError
            AtomicStateManager.atomic_save_json(rep_file, {}, backup=False)
            prot_file = os.path.join(env_dir, "protection_intents.json")
            AtomicStateManager.atomic_save_json(prot_file, {"pi_bad": {"status": "submitting"}}, backup=False)
            with self.assertRaises(ExecutionStateCorruptedError):
                pmgr.load_intents("testnet")

    def test_fr5_5_and_fr5_6_ema20_trailing_and_tp1_failure_fail_closed_and_preserve_active_sl_ids(self):
        orig_testnet = getattr(config, "USE_TESTNET", False)
        orig_trail = getattr(config, "ENABLE_EMA20_TRAILING_RUNNER", True)
        try:
            config.USE_TESTNET = True
            config.ENABLE_EMA20_TRAILING_RUNNER = True

            t_long_trail = {
                "id": "T_LONG_TRAIL", "client_order_id": "cid_lt", "exchange": "binance",
                "symbol": "BTC/USDT", "side": "LONG", "strategy_type": "SNIPER_TREND",
                "status": "OPEN", "is_protected": True, "protection_status": "PROTECTED",
                "entry_price": 50000.0, "stop_loss": 50000.0, "take_profit_1": 52000.0, "take_profit_2": 58000.0,
                "tp1_hit": True, "tp1_pct": 4.0, "tp1_share": 0.35, "tp2_share": 0.65,
                "position_size_usdt": 100.0, "position_mode": "one_way", "environment": "testnet", "account_id": "primary",
                "active_sl_protection_intent_id": "orig_sl_pi_long", "active_sl_order_id": "orig_sl_oid_long",
            }
            t_short_trail = {
                "id": "T_SHORT_TRAIL", "client_order_id": "cid_st", "exchange": "binance",
                "symbol": "ETH/USDT", "side": "SHORT", "strategy_type": "FUTURES_SHORT",
                "status": "OPEN", "is_protected": True, "protection_status": "PROTECTED",
                "entry_price": 3000.0, "stop_loss": 3000.0, "take_profit_1": 2900.0, "take_profit_2": 2600.0,
                "tp1_hit": True, "tp1_pct": 3.3, "tp1_share": 0.5, "tp2_share": 0.5,
                "position_size_usdt": 100.0, "position_mode": "one_way", "environment": "testnet", "account_id": "primary",
                "active_sl_protection_intent_id": "orig_sl_pi_short", "active_sl_order_id": "orig_sl_oid_short",
            }
            t_tp1_fail = {
                "id": "T_TP1_FAIL", "client_order_id": "cid_tf", "exchange": "binance",
                "symbol": "SOL/USDT", "side": "LONG", "strategy_type": "SNIPER_TREND",
                "status": "OPEN", "is_protected": True, "protection_status": "PROTECTED",
                "entry_price": 100.0, "stop_loss": 96.0, "take_profit_1": 104.0, "take_profit_2": 112.0,
                "tp1_hit": False, "tp1_pct": 4.0, "tp1_share": 0.35, "tp2_share": 0.65,
                "position_size_usdt": 100.0, "position_mode": "one_way", "environment": "testnet", "account_id": "primary",
                "active_sl_protection_intent_id": "orig_sl_pi_tp1", "active_sl_order_id": "orig_sl_oid_tp1",
            }
            failed_rep = {
                "success": False,
                "error": "TRAIL_TIMEOUT",
                "reason_code": "PROTECTION_SUBMISSION_UNKNOWN",
                "protection_intent_id": "new_failed_pi_id",
                "order_id": "new_failed_oid",
            }
            mock_cli = MagicMock()
            mock_cli.fetch_ticker.side_effect = lambda sym: {"last": 54000.0 if "BTC" in sym else (2800.0 if "ETH" in sym else 105.0)}
            saved_snaps = []

            import signal_engine
            with patch.object(paper_trader, "load_trades", return_value=[t_long_trail, t_short_trail, t_tp1_fail]), \
                 patch.object(paper_trader, "save_trades", side_effect=lambda x: saved_snaps.append(copy.deepcopy(x))), \
                 patch.object(paper_trader, "_get_exchange_client", return_value=mock_cli), \
                 patch.object(paper_trader, "_resolve_trade_precision_context", return_value=(_fresh_pctx(), None)), \
                 patch.object(signal_engine, "get_runner_technical_context", side_effect=lambda s, e: {"ema20_4h": 51000.0 if "BTC" in s else 2900.0}), \
                 patch.object(multi_exchange_trader, "replace_native_stop_loss", return_value=failed_rep):
                events = paper_trader.check_and_update_paper_trades()

            self.assertEqual(len(saved_snaps), 1)
            self.assertEqual(len(events), 3)
            self.assertFalse(kill_switch.is_trading_allowed())
            by_id = {tr["id"]: tr for tr in saved_snaps[0]}
            self.assertEqual(by_id["T_LONG_TRAIL"]["active_sl_protection_intent_id"], "orig_sl_pi_long")
            self.assertEqual(by_id["T_LONG_TRAIL"]["active_sl_order_id"], "orig_sl_oid_long")
            self.assertEqual(by_id["T_LONG_TRAIL"]["stop_loss"], 50000.0)
            self.assertEqual(by_id["T_LONG_TRAIL"]["protection_status"], "RECOVERY_REQUIRED")
            self.assertFalse(by_id["T_LONG_TRAIL"]["is_protected"])

            self.assertEqual(by_id["T_SHORT_TRAIL"]["active_sl_protection_intent_id"], "orig_sl_pi_short")
            self.assertEqual(by_id["T_SHORT_TRAIL"]["active_sl_order_id"], "orig_sl_oid_short")
            self.assertEqual(by_id["T_SHORT_TRAIL"]["stop_loss"], 3000.0)
            self.assertEqual(by_id["T_SHORT_TRAIL"]["protection_status"], "RECOVERY_REQUIRED")
            self.assertFalse(by_id["T_SHORT_TRAIL"]["is_protected"])

            self.assertEqual(by_id["T_TP1_FAIL"]["active_sl_protection_intent_id"], "orig_sl_pi_tp1")
            self.assertEqual(by_id["T_TP1_FAIL"]["active_sl_order_id"], "orig_sl_oid_tp1")
            self.assertFalse(by_id["T_TP1_FAIL"]["tp1_hit"])
        finally:
            config.USE_TESTNET = orig_testnet
            config.ENABLE_EMA20_TRAILING_RUNNER = orig_trail

    def test_fr5_7_monitor_paper_trades_sends_critical_alert_not_zero_risk_on_failure(self):
        import main

        orig_cb = getattr(kill_switch, "_telegram_callback", None)
        sent = []
        failed_trade = {
            "id": "T_MON_1", "exchange": "binance", "symbol": "BTC/USDT", "side": "LONG",
            "strategy_type": "SNIPER_TREND", "status": "OPEN", "is_protected": False,
            "protection_status": "RECOVERY_REQUIRED", "entry_price": 50000.0, "stop_loss": 48000.0,
            "take_profit_2": 55000.0, "tp1_share": 0.35, "sl_replacement_error": "REPLACEMENT_TIMEOUT",
        }
        try:
            with patch.object(main, "check_and_update_paper_trades", return_value=[(failed_trade, "🏦 [BINANCE] 🚨 [SNIPER] CHẠM TP1 NHƯNG THẤT BẠI DỜI STOP LOSS VỀ ENTRY ($50,000.00): REPLACEMENT_TIMEOUT")]), \
                 patch.object(main, "send_telegram_alert", side_effect=lambda m: sent.append(m)), \
                 patch.object(main, "run_periodic_reconciliation"):
                main.monitor_paper_trades()

            self.assertEqual(len(sent), 1)
            self.assertIn("CẢNH BÁO KHẨN CẤP", sent[0])
            self.assertIn("RECOVERY_REQUIRED", sent[0])
            self.assertNotIn("Rủi ro bằng 0%", sent[0])
            self.assertNotIn("Đã chốt", sent[0])
        finally:
            kill_switch._telegram_callback = orig_cb

    def test_fr5_8_check_and_update_paper_trades_skips_recovery_required_trades(self):
        orig_testnet = getattr(config, "USE_TESTNET", False)
        try:
            config.USE_TESTNET = True
            broken_trade = {
                "id": "T_BROKEN_1", "client_order_id": "cid_brk", "exchange": "binance",
                "symbol": "BTC/USDT", "side": "LONG", "strategy_type": "SNIPER_TREND",
                "status": "OPEN", "is_protected": False, "protection_status": "RECOVERY_REQUIRED",
                "entry_price": 50000.0, "stop_loss": 48000.0, "take_profit_1": 52000.0, "take_profit_2": 55000.0,
                "tp1_hit": False, "tp1_share": 0.35, "tp2_share": 0.65, "position_size_usdt": 100.0,
            }
            mock_cli = MagicMock()
            with patch.object(paper_trader, "load_trades", return_value=[broken_trade]), \
                 patch.object(paper_trader, "save_trades"), \
                 patch.object(paper_trader, "_get_exchange_client", return_value=mock_cli), \
                 patch.object(multi_exchange_trader, "replace_native_stop_loss") as mock_rep:
                events = paper_trader.check_and_update_paper_trades()
            mock_rep.assert_not_called()
            mock_cli.fetch_ticker.assert_not_called()
            self.assertEqual(events, [])
        finally:
            config.USE_TESTNET = orig_testnet

    def test_fr5_9_post_tp1_breakeven_and_trailing_sl_reconcile_and_resume_cleanly(self):
        from exchange_reconciliation import ExchangeReconciliationEngine, ExchangeLiveState

        now = datetime.now(timezone.utc)
        with tempfile.TemporaryDirectory() as tmp:
            env_dir = os.path.join(tmp, "testnet")
            os.makedirs(env_dir, exist_ok=True)
            trades_file = os.path.join(env_dir, "paper_trades.json")
            # Opened with $5000 at $50000 (0.10 BTC), TP1 (35%) already hit, remaining 65% = 0.065 BTC, SL at breakeven ($50000)
            local_trade = {
                "id": "BINANCE_BTC_USDT_TP1", "client_order_id": "cid_tp1_done", "exchange": "binance",
                "symbol": "BTC/USDT", "side": "LONG", "strategy_type": "SNIPER_TREND",
                "status": "OPEN", "is_protected": True, "protection_status": "PROTECTED",
                "entry_price": 50000.0, "stop_loss": 50000.0, "take_profit_1": 52000.0, "take_profit_2": 56000.0,
                "tp1_hit": True, "tp1_share": 0.35, "tp2_share": 0.65, "position_size_usdt": 5000.0,
                "position_mode": "one_way", "environment": "testnet", "account_id": "primary",
            }
            AtomicStateManager.atomic_save_json(trades_file, [local_trade], backup=False)

            ex_pos = ExchangePosition(
                symbol="BTC/USDT", side="LONG", quantity=0.065, entry_price=50000.0,
                leverage=int(getattr(config, "FUTURES_LEVERAGE", 1)),
                exchange="binance", market_type="futures", position_mode="one_way",
                fetched_at=now, raw_data={"positionSide": "BOTH"},
            )
            be_sl_order = ExchangeOrder(
                id="sl_be_1", client_order_id="BOT_BI_BTCUSDT_SLV2_1", symbol="BTC/USDT",
                type="stop_market", side="SELL", amount=0.065, stop_price=50000.0, trigger_price=50000.0,
                status="open", exchange="binance", environment="testnet", account_id="primary",
                position_side="BOTH", is_reduce_only=True, fetched_at=now,
                raw_data={"positionSide": "BOTH", "stopPrice": "50000.0", "reduceOnly": True},
            )
            pos_res = _complete_fetch([ex_pos], snapshot_kind="positions", fetched_at=now)
            ord_res = _complete_fetch([be_sl_order], snapshot_kind="open_orders", fetched_at=now)
            live_state = ExchangeLiveState(
                pos_map={"binance": [ex_pos], "bybit": []},
                ord_map={"binance": [be_sl_order], "bybit": []},
                fetch_results={
                    "binance": {"positions": pos_res, "orders": ord_res},
                    "bybit": {
                        "positions": _complete_fetch([], snapshot_kind="positions", fetched_at=now),
                        "orders": _complete_fetch([], snapshot_kind="open_orders", fetched_at=now),
                    },
                },
                is_verified=True,
                unverified_reasons=[],
            )

            orig_exec_dir = exchange_reconciliation.durable_execution_manager.base_dir
            orig_prot_dir = exchange_reconciliation.durable_protection_manager.base_dir
            try:
                exchange_reconciliation.durable_execution_manager.base_dir = tmp
                exchange_reconciliation.durable_protection_manager.base_dir = tmp
                engine = ExchangeReconciliationEngine(auto_kill_switch=False)

                with patch.object(multi_exchange_trader, "check_all_testnet_balances", return_value={"binance": {"success": True}, "bybit": {"success": True}}):
                    ok_resume, reason_resume = engine.verify_all_healthy_for_resume(
                        local_positions=[local_trade],
                        exchange_positions_map=live_state,
                        open_orders_map=live_state.ord_map,
                        require_complete_snapshots=True,
                    )
                self.assertTrue(ok_resume, f"Post-TP1 breakeven resume failed: {reason_resume}")

                # Also verify Step 5 in perform_startup_recovery passes cleanly on post-TP1 breakeven
                emgr = DurableExecutionManager(storage_dir=tmp)
                mgr = CrashRecoveryManager(execution_manager=emgr)
                with patch.object(exchange_reconciliation, "is_first_time_initialization", return_value=False), \
                     patch.object(multi_exchange_trader, "check_all_testnet_balances", return_value={"binance": {"success": True}, "bybit": {"success": True}}), \
                     patch.object(exchange_reconciliation, "fetch_live_exchange_state", return_value=live_state):
                    ok_step5, rep_step5 = mgr.perform_startup_recovery(
                        environment="testnet", local_trades_file=trades_file,
                    )
                self.assertTrue(ok_step5, f"Step 5 startup recovery failed on post-TP1 breakeven: {rep_step5}")

                # Negative 1: pre-TP1 trade (tp1_hit=False) with SL == entry MUST still fail
                pre_tp1_trade = {**local_trade, "tp1_hit": False}
                ex_pos_pre = ExchangePosition(
                    symbol="BTC/USDT", side="LONG", quantity=0.10, entry_price=50000.0,
                    leverage=int(getattr(config, "FUTURES_LEVERAGE", 1)),
                    exchange="binance", market_type="futures", position_mode="one_way",
                    fetched_at=now, raw_data={"positionSide": "BOTH"},
                )
                pre_live = ExchangeLiveState(
                    pos_map={"binance": [ex_pos_pre], "bybit": []},
                    ord_map={"binance": [be_sl_order], "bybit": []},
                    fetch_results={
                        "binance": {
                            "positions": _complete_fetch([ex_pos_pre], snapshot_kind="positions", fetched_at=now),
                            "orders": _complete_fetch([be_sl_order], snapshot_kind="open_orders", fetched_at=now),
                        },
                        "bybit": {
                            "positions": _complete_fetch([], snapshot_kind="positions", fetched_at=now),
                            "orders": _complete_fetch([], snapshot_kind="open_orders", fetched_at=now),
                        },
                    },
                    is_verified=True,
                    unverified_reasons=[],
                )
                with patch.object(multi_exchange_trader, "check_all_testnet_balances", return_value={"binance": {"success": True}, "bybit": {"success": True}}):
                    ok_pre, reason_pre = engine.verify_all_healthy_for_resume(
                        local_positions=[pre_tp1_trade],
                        exchange_positions_map=pre_live,
                        open_orders_map=pre_live.ord_map,
                        require_complete_snapshots=True,
                    )
                self.assertFalse(ok_pre)

                # Negative 2: post-TP1 trade WITHOUT SL MUST still fail
                no_sl_live = ExchangeLiveState(
                    pos_map={"binance": [ex_pos], "bybit": []},
                    ord_map={"binance": [], "bybit": []},
                    fetch_results={
                        "binance": {
                            "positions": pos_res,
                            "orders": _complete_fetch([], snapshot_kind="open_orders", fetched_at=now),
                        },
                        "bybit": {
                            "positions": _complete_fetch([], snapshot_kind="positions", fetched_at=now),
                            "orders": _complete_fetch([], snapshot_kind="open_orders", fetched_at=now),
                        },
                    },
                    is_verified=True,
                    unverified_reasons=[],
                )
                with patch.object(multi_exchange_trader, "check_all_testnet_balances", return_value={"binance": {"success": True}, "bybit": {"success": True}}):
                    ok_no_sl, reason_no_sl = engine.verify_all_healthy_for_resume(
                        local_positions=[local_trade],
                        exchange_positions_map=no_sl_live,
                        open_orders_map=no_sl_live.ord_map,
                        require_complete_snapshots=True,
                    )
                self.assertFalse(ok_no_sl)
            finally:
                exchange_reconciliation.durable_execution_manager.base_dir = orig_exec_dir
                exchange_reconciliation.durable_protection_manager.base_dir = orig_prot_dir

    def test_fr6_1_ema20_trailing_failure_does_not_fall_through_to_closed_tp2_same_tick(self):
        orig_testnet = getattr(config, "USE_TESTNET", False)
        orig_trail = getattr(config, "ENABLE_EMA20_TRAILING_RUNNER", True)
        try:
            config.USE_TESTNET = True
            config.ENABLE_EMA20_TRAILING_RUNNER = True

            # Price hits tp2_target in the same tick as EMA20 trailing SL failure
            t_long = {
                "id": "T61_LONG", "client_order_id": "cid_61l", "exchange": "binance",
                "symbol": "BTC/USDT", "side": "LONG", "strategy_type": "SNIPER_TREND",
                "status": "OPEN", "is_protected": True, "protection_status": "PROTECTED",
                "entry_price": 50000.0, "stop_loss": 50000.0, "take_profit_1": 52000.0, "take_profit_2": 56000.0,
                "tp1_hit": True, "tp1_pct": 4.0, "tp1_share": 0.35, "tp2_share": 0.65,
                "position_size_usdt": 100.0, "position_mode": "one_way", "environment": "testnet", "account_id": "primary",
                "active_sl_protection_intent_id": "orig_61l", "active_sl_order_id": "oid_61l",
            }
            t_short = {
                "id": "T61_SHORT", "client_order_id": "cid_61s", "exchange": "binance",
                "symbol": "ETH/USDT", "side": "SHORT", "strategy_type": "FUTURES_SHORT",
                "status": "OPEN", "is_protected": True, "protection_status": "PROTECTED",
                "entry_price": 3000.0, "stop_loss": 3000.0, "take_profit_1": 2900.0, "take_profit_2": 2700.0,
                "tp1_hit": True, "tp1_pct": 3.3, "tp1_share": 0.5, "tp2_share": 0.5,
                "position_size_usdt": 100.0, "position_mode": "one_way", "environment": "testnet", "account_id": "primary",
                "active_sl_protection_intent_id": "orig_61s", "active_sl_order_id": "oid_61s",
            }
            mock_cli = MagicMock()
            # Same-tick prices exceed tp2_target (56500 >= 56000 for BTC, 2650 <= 2700 for ETH)
            mock_cli.fetch_ticker.side_effect = lambda sym: {"last": 56500.0 if "BTC" in sym else 2650.0}
            saved_snaps = []

            import signal_engine
            with patch.object(paper_trader, "load_trades", return_value=[t_long, t_short]), \
                 patch.object(paper_trader, "save_trades", side_effect=lambda x: saved_snaps.append(copy.deepcopy(x))), \
                 patch.object(paper_trader, "_get_exchange_client", return_value=mock_cli), \
                 patch.object(paper_trader, "_resolve_trade_precision_context", return_value=(_fresh_pctx(), None)), \
                 patch.object(signal_engine, "get_runner_technical_context", side_effect=lambda s, e: {"ema20_4h": 51000.0 if "BTC" in s else 2900.0}), \
                 patch.object(multi_exchange_trader, "replace_native_stop_loss", return_value={"success": False, "error": "TRAIL_FAIL", "reason_code": "TRAIL_FAIL"}):
                events = paper_trader.check_and_update_paper_trades()

            self.assertEqual(len(saved_snaps), 1)
            self.assertEqual(len(events), 2)
            self.assertFalse(kill_switch.is_trading_allowed())
            for tr in saved_snaps[0]:
                self.assertEqual(tr["status"], "OPEN", f"Trade fell through to {tr['status']} after EMA20 failure!")
                self.assertEqual(tr["protection_status"], "RECOVERY_REQUIRED")
                self.assertFalse(tr["is_protected"])
                self.assertNotIn("trailing_ema20", tr)
        finally:
            config.USE_TESTNET = orig_testnet
            config.ENABLE_EMA20_TRAILING_RUNNER = orig_trail

    def test_fr6_2_sl_replacement_none_submissions_and_exception_fail_closed_not_swallowed(self):
        orig_testnet = getattr(config, "USE_TESTNET", False)
        orig_trail = getattr(config, "ENABLE_EMA20_TRAILING_RUNNER", True)
        try:
            config.USE_TESTNET = True
            config.ENABLE_EMA20_TRAILING_RUNNER = True

            # Case 1: protection_submissions=None & exchange_orders=None (must not throw AttributeError swallowed as price error)
            t_none_sub = {
                "id": "T62_NONE", "client_order_id": "cid_62n", "exchange": "binance",
                "symbol": "BTC/USDT", "side": "LONG", "strategy_type": "SNIPER_TREND",
                "status": "OPEN", "is_protected": True, "protection_status": "PROTECTED",
                "entry_price": 50000.0, "stop_loss": 48000.0, "take_profit_1": 52000.0, "take_profit_2": 56000.0,
                "tp1_hit": False, "tp1_pct": 4.0, "tp1_share": 0.35, "tp2_share": 0.65,
                "position_size_usdt": 100.0, "position_mode": "one_way", "environment": "testnet", "account_id": "primary",
                "protection_submissions": None, "exchange_orders": None,
            }
            # Case 2: replace_native_stop_loss raises RuntimeError during EMA20 trailing
            t_exc = {
                "id": "T62_EXC", "client_order_id": "cid_62e", "exchange": "binance",
                "symbol": "ETH/USDT", "side": "SHORT", "strategy_type": "FUTURES_SHORT",
                "status": "OPEN", "is_protected": True, "protection_status": "PROTECTED",
                "entry_price": 3000.0, "stop_loss": 3000.0, "take_profit_1": 2900.0, "take_profit_2": 2600.0,
                "tp1_hit": True, "tp1_pct": 3.3, "tp1_share": 0.5, "tp2_share": 0.5,
                "position_size_usdt": 100.0, "position_mode": "one_way", "environment": "testnet", "account_id": "primary",
                "active_sl_protection_intent_id": "orig_62e", "active_sl_order_id": "oid_62e",
            }
            mock_cli = MagicMock()
            mock_cli.fetch_ticker.side_effect = lambda sym: {"last": 52500.0 if "BTC" in sym else 2850.0}
            saved_snaps = []

            def rep_side_effect(**kwargs):
                if "ETH" in kwargs["symbol"]:
                    raise RuntimeError("unexpected_replace_boom")
                return {"success": True, "protection_intent_id": "new_pi_62n", "order_id": "new_oid_62n"}

            import signal_engine
            with patch.object(paper_trader, "load_trades", return_value=[t_none_sub, t_exc]), \
                 patch.object(paper_trader, "save_trades", side_effect=lambda x: saved_snaps.append(copy.deepcopy(x))), \
                 patch.object(paper_trader, "_get_exchange_client", return_value=mock_cli), \
                 patch.object(paper_trader, "_resolve_trade_precision_context", return_value=(_fresh_pctx(), None)), \
                 patch.object(signal_engine, "get_runner_technical_context", return_value={"ema20_4h": 2900.0}), \
                 patch.object(multi_exchange_trader, "replace_native_stop_loss", side_effect=rep_side_effect):
                events = paper_trader.check_and_update_paper_trades()

            self.assertEqual(len(saved_snaps), 1)
            self.assertEqual(len(events), 2)
            self.assertFalse(kill_switch.is_trading_allowed())
            by_id = {tr["id"]: tr for tr in saved_snaps[0]}
            # Case 1 succeeded cleanly despite protection_submissions=None
            self.assertTrue(by_id["T62_NONE"]["tp1_hit"])
            self.assertTrue(by_id["T62_NONE"]["is_protected"])
            # Case 2 failed closed on RuntimeError instead of being swallowed
            self.assertEqual(by_id["T62_EXC"]["protection_status"], "RECOVERY_REQUIRED")
            self.assertFalse(by_id["T62_EXC"]["is_protected"])
            self.assertIn("unexpected_replace_boom", by_id["T62_EXC"]["sl_replacement_error"])
            self.assertEqual(by_id["T62_EXC"]["active_sl_protection_intent_id"], "orig_62e")
        finally:
            config.USE_TESTNET = orig_testnet
            config.ENABLE_EMA20_TRAILING_RUNNER = orig_trail

    def test_fr6_3_open_paper_trade_returns_recovery_trade_on_unknown_mode_and_handles_sl_verify_exceptions(self):
        now = datetime.now(timezone.utc)
        with tempfile.TemporaryDirectory() as tmp:
            env_dir = os.path.join(tmp, "testnet")
            os.makedirs(env_dir, exist_ok=True)
            trades_file = os.path.join(env_dir, "paper_trades.json")
            AtomicStateManager.atomic_save_json(trades_file, [], backup=False)

            orig_exec_dir = exchange_reconciliation.durable_execution_manager.base_dir
            orig_prot_dir = exchange_reconciliation.durable_protection_manager.base_dir
            orig_pt_trades = paper_trader.TRADES_FILE
            orig_pt_data = paper_trader.DATA_DIR
            orig_testnet = getattr(config, "USE_TESTNET", False)
            try:
                exchange_reconciliation.durable_execution_manager.base_dir = tmp
                exchange_reconciliation.durable_protection_manager.base_dir = tmp
                paper_trader.TRADES_FILE = trades_file
                paper_trader.DATA_DIR = tmp
                config.USE_TESTNET = True

                mock_cli = MagicMock()
                mock_cli.markets = {"BTC/USDT": {"symbol": "BTC/USDT", "precision": {"price": 2, "amount": 4}, "limits": {"amount": {"min": 0.0001}}}}
                mock_cli.market.return_value = mock_cli.markets["BTC/USDT"]
                mock_cli.amount_to_precision = lambda sym, amt: str(round(float(amt), 4))
                mock_cli.create_market_buy_order.return_value = {
                    "id": "entry_fr6_3", "status": "closed", "filled": 0.05, "average": 50000.0, "amount": 0.05,
                }
                unknown_mode = multi_exchange_trader.PositionModeContext(
                    exchange="binance", market_type="futures", environment="testnet", account_id="primary",
                    mode="unknown", is_authoritative=False, provenance="unavailable", error="MODE_TIMEOUT",
                )

                # Case A: UNKNOWN_POSITION_MODE must return new_trade (not None)
                with patch.object(multi_exchange_trader, "get_exchange_client", return_value=mock_cli), \
                     patch.object(multi_exchange_trader, "resolve_authoritative_position_mode", return_value=unknown_mode), \
                     patch.object(paper_trader, "get_live_exchange_price", return_value=50000.0), \
                     patch.object(paper_trader, "load_trades", return_value=[]), \
                     patch.object(paper_trader, "save_trades"), \
                     patch.object(paper_trader, "get_current_paper_balance", return_value=10000.0):
                    tr_mode = paper_trader.open_paper_trade(
                        symbol="BTC/USDT", side="BUY", strategy_type="SNIPER_TREND",
                        entry_price=50000.0, stop_loss=48000.0, take_profit_1=52000.0,
                        take_profit_2=55000.0, tp1_pct=4.0, exchange_name="binance",
                    )
                self.assertIsNotNone(tr_mode)
                self.assertEqual(tr_mode["status"], "RECOVERY_REQUIRED")
                self.assertEqual(tr_mode["protection_status"], "RECOVERY_REQUIRED")
                self.assertFalse(tr_mode["is_protected"])
                self.assertFalse(kill_switch.is_trading_allowed())

                # Case B: place_native_stop_loss raises RuntimeError -> must catch, save RECOVERY_REQUIRED, trigger kill_switch, return trade
                kill_switch.resume_trading(reason="Phase 9.6 FR6-3 case B reset")
                auth_mode = multi_exchange_trader.PositionModeContext(
                    exchange="binance", market_type="futures", environment="testnet", account_id="primary",
                    mode="one_way", is_authoritative=True, provenance="exchange_api",
                )
                pos_live = ExchangePosition(
                    symbol="BTC/USDT", side="LONG", quantity=0.05, entry_price=50000.0,
                    exchange="binance", market_type="futures", position_mode="one_way",
                    fetched_at=now, raw_data={"positionSide": "BOTH"},
                )
                with patch.object(multi_exchange_trader, "get_exchange_client", return_value=mock_cli), \
                     patch.object(multi_exchange_trader, "resolve_authoritative_position_mode", return_value=auth_mode), \
                     patch.object(multi_exchange_trader, "fetch_exchange_positions", return_value=_complete_fetch([pos_live], snapshot_kind="positions", fetched_at=now)), \
                     patch.object(multi_exchange_trader, "place_native_stop_loss", side_effect=RuntimeError("sl_unexpected_boom")), \
                     patch.object(multi_exchange_trader, "place_native_take_profit", return_value={"success": False, "unknown_state": False}), \
                     patch.object(multi_exchange_trader, "verify_position_protection", side_effect=RuntimeError("verify_boom")), \
                     patch.object(paper_trader, "get_live_exchange_price", return_value=50000.0), \
                     patch.object(paper_trader, "load_trades", return_value=[]), \
                     patch.object(paper_trader, "save_trades"), \
                     patch.object(paper_trader, "get_current_paper_balance", return_value=10000.0):
                    tr_exc = paper_trader.open_paper_trade(
                        symbol="BTC/USDT", side="BUY", strategy_type="SNIPER_TREND",
                        entry_price=50000.0, stop_loss=48000.0, take_profit_1=52000.0,
                        take_profit_2=55000.0, tp1_pct=4.0, exchange_name="binance",
                    )
                self.assertIsNotNone(tr_exc)
                self.assertEqual(tr_exc["status"], "RECOVERY_REQUIRED")
                self.assertFalse(tr_exc["is_protected"])
                self.assertFalse(kill_switch.is_trading_allowed())
            finally:
                config.USE_TESTNET = orig_testnet
                exchange_reconciliation.durable_execution_manager.base_dir = orig_exec_dir
                exchange_reconciliation.durable_protection_manager.base_dir = orig_prot_dir
                paper_trader.TRADES_FILE = orig_pt_trades
                paper_trader.DATA_DIR = orig_pt_data

    def test_fr6_4_post_tp1_runner_strict_guard_step1_checks_and_order_intent_schema_validation(self):
        from exchange_reconciliation import (
            ExchangeReconciliationEngine, ExchangeLiveState, ExecutionStateCorruptedError,
            _is_verified_post_tp1_runner, _find_matching_open_local_trade,
        )

        now = datetime.now(timezone.utc)
        # 1) _is_verified_post_tp1_runner must REJECT PROTECTION_PENDING / missing is_protected / paper trades
        pending_tp1 = {
            "id": "t_pend", "exchange": "binance", "symbol": "BTC/USDT", "side": "LONG",
            "status": "OPEN", "protection_status": "PROTECTION_PENDING", "tp1_hit": True,
            "entry_price": 50000.0, "stop_loss": 50000.0, "position_size_usdt": 5000.0, "tp2_share": 0.65,
        }
        self.assertFalse(_is_verified_post_tp1_runner(pending_tp1))
        paper_tp1 = {
            "id": "t_pap", "exchange": "binance", "symbol": "BTC/USDT", "side": "LONG",
            "status": "OPEN", "protection_status": "PROTECTED", "is_protected": True, "tp1_hit": True,
            "is_paper": True, "mode": "PAPER", "environment": "paper",
        }
        self.assertFalse(_is_verified_post_tp1_runner(paper_tp1))
        self.assertIsNone(_find_matching_open_local_trade([paper_tp1], "binance", "BTC/USDT", "LONG"))

        # Symbol normalization: BTCUSDT local matches BTC/USDT:USDT exchange
        verified_noslash = {
            "id": "t_ns", "exchange": "binance", "symbol": "BTCUSDT", "side": "LONG",
            "status": "OPEN", "protection_status": "PROTECTED", "is_protected": True, "tp1_hit": True,
            "quantity": 0.1, "tp2_share": 0.65, "entry_price": 50000.0,
        }
        self.assertIsNotNone(_find_matching_open_local_trade([verified_noslash], "binance", "BTC/USDT:USDT", "LONG"))

        # Resume MUST fail for pending_tp1 (no TP on exchange + SL at entry must not bypass!)
        ex_pos = ExchangePosition(
            symbol="BTC/USDT", side="LONG", quantity=0.065, entry_price=50000.0,
            leverage=int(getattr(config, "FUTURES_LEVERAGE", 1)),
            exchange="binance", market_type="futures", position_mode="one_way",
            fetched_at=now, raw_data={"positionSide": "BOTH"},
        )
        be_sl = ExchangeOrder(
            id="sl_p", client_order_id="cid_p", symbol="BTC/USDT", type="stop_market", side="SELL",
            amount=0.065, stop_price=50000.0, trigger_price=50000.0, status="open",
            exchange="binance", environment="testnet", account_id="primary", position_side="BOTH",
            is_reduce_only=True, fetched_at=now, raw_data={"positionSide": "BOTH", "stopPrice": "50000.0", "reduceOnly": True},
        )
        live_pending = ExchangeLiveState(
            pos_map={"binance": [ex_pos], "bybit": []},
            ord_map={"binance": [be_sl], "bybit": []},
            fetch_results={
                "binance": {"positions": _complete_fetch([ex_pos], snapshot_kind="positions", fetched_at=now), "orders": _complete_fetch([be_sl], snapshot_kind="open_orders", fetched_at=now)},
                "bybit": {"positions": _complete_fetch([], snapshot_kind="positions", fetched_at=now), "orders": _complete_fetch([], snapshot_kind="open_orders", fetched_at=now)},
            },
            is_verified=True, unverified_reasons=[],
        )
        engine = ExchangeReconciliationEngine(auto_kill_switch=False)
        with patch.object(multi_exchange_trader, "check_all_testnet_balances", return_value={"binance": {"success": True}, "bybit": {"success": True}}):
            ok_pend, _ = engine.verify_all_healthy_for_resume(
                local_positions=[pending_tp1], exchange_positions_map=live_pending, open_orders_map=live_pending.ord_map, require_complete_snapshots=True,
            )
        self.assertFalse(ok_pend)

        # CHECK C quantity-only scaling for verified post-TP1 runner (0.1 * 0.65 == 0.065 -> PASS)
        res_qty = engine.reconcile_symbol(
            symbol="BTC/USDT", exchange_name="binance", local_pos=verified_noslash,
            exchange_pos=ex_pos, open_orders=[be_sl],
        )
        self.assertEqual(res_qty.checks.get("quantity"), "PASS", f"Expected PASS on quantity-only post-TP1 runner: {res_qty.message}")

        with tempfile.TemporaryDirectory() as tmp:
            env_dir = os.path.join(tmp, "testnet")
            os.makedirs(env_dir, exist_ok=True)
            trades_file = os.path.join(env_dir, "paper_trades.json")

            # 2) Step 1 rejects PROTECTION_PENDING, lifecycle_state=RECOVERY_REQUIRED, and dict paper_trades.json
            for bad_trades in (
                [{"id": "t1", "symbol": "BTC/USDT", "status": "PROTECTION_PENDING"}],
                [{"id": "t2", "symbol": "BTC/USDT", "status": "CLOSED_SL", "lifecycle_state": "RECOVERY_REQUIRED"}],
                {"unexpected": "dict"},
            ):
                kill_switch.resume_trading(reason="FR6-4 Step 1 subcase")
                AtomicStateManager.atomic_save_json(trades_file, bad_trades, backup=False)
                emgr = DurableExecutionManager(storage_dir=tmp)
                mgr = CrashRecoveryManager(execution_manager=emgr)
                with patch.object(exchange_reconciliation, "is_first_time_initialization", return_value=False):
                    ok_s1, _ = mgr.perform_startup_recovery(environment="testnet", local_trades_file=trades_file)
                self.assertFalse(ok_s1, f"Step 1 must reject {bad_trades!r}")
                self.assertFalse(kill_switch.is_trading_allowed())

            # 3) DurableExecutionManager.load_intents validates OrderIntent.from_dict per record
            kill_switch.resume_trading(reason="FR6-4 OrderIntent schema check")
            intents_file = os.path.join(env_dir, "order_intents.json")
            AtomicStateManager.atomic_save_json(intents_file, {"bad_cid": "not_a_dict"}, backup=False)
            emgr2 = DurableExecutionManager(storage_dir=tmp)
            with self.assertRaises(ExecutionStateCorruptedError):
                emgr2.load_intents("testnet")
            self.assertFalse(kill_switch.is_trading_allowed())

    def test_fr6_5_6_7_env_resolution_strict_promotion_and_from_dict_enum_validation(self):
        from exchange_reconciliation import resolve_exchange_environment, ExecutionStateCorruptedError
        from paper_trader import _promote_verified_protection_intents, _handle_testnet_sl_replacement_result

        orig_live = getattr(config, "ENABLE_LIVE_TRADING", False)
        orig_active = getattr(config, "ACTIVE_ENVIRONMENT", None)
        had_active = hasattr(config, "ACTIVE_ENVIRONMENT")
        try:
            if had_active:
                delattr(config, "ACTIVE_ENVIRONMENT")
            config.ENABLE_LIVE_TRADING = True
            self.assertEqual(resolve_exchange_environment(None), "live")
            self.assertEqual(resolve_exchange_environment("testnet"), "testnet")
            config.ENABLE_LIVE_TRADING = False
            self.assertEqual(resolve_exchange_environment(None), "testnet")
        finally:
            config.ENABLE_LIVE_TRADING = orig_live
            if had_active:
                config.ACTIVE_ENVIRONMENT = orig_active

        # F-R6-6: missing success must fail promotion; order_id=None on replacement success must clear stale ID
        tr_p = {}
        with self.assertRaises(RuntimeError):
            _promote_verified_protection_intents(
                tr_p, sl_res={"protection_intent_id": "pi_1"}, tp_res={}, environment="testnet", stop_loss_verified=True,
            )
        tr_clr = {"active_sl_protection_intent_id": "pi_old", "active_sl_order_id": "old_oid"}
        ok_clr, _ = _handle_testnet_sl_replacement_result(
            tr_clr, {"success": True, "protection_intent_id": "pi_new", "order_id": None}, "binance", "BTC/USDT", "TEST",
        )
        self.assertTrue(ok_clr)
        self.assertNotIn("active_sl_order_id", tr_clr)

        # F-R6-7: invalid recovery_state / position_side in from_dict must raise ExecutionStateCorruptedError
        with self.assertRaises(ExecutionStateCorruptedError):
            ProtectionReplacementRecord.from_dict({
                "replacement_id": "r1", "new_protection_intent_id": "pi1",
                "new_trigger_price": "50000", "expected_quantity": "0.1",
                "recovery_state": "BOGUS_STATE",
            })
        with self.assertRaises(ExecutionStateCorruptedError):
            ProtectionIntent.from_dict({
                "protection_intent_id": "p1", "client_order_id": "c1",
                "expected_quantity": "0.1", "position_side": "BOGUS_SIDE",
            })

    def test_fr7_1_pure_paper_mode_skips_testnet_reconciliation_without_tripping_kill_switch(self):
        orig_testnet = getattr(config, "USE_TESTNET", False)
        orig_live = getattr(config, "ENABLE_LIVE_TRADING", False)
        try:
            config.USE_TESTNET = False
            config.ENABLE_LIVE_TRADING = False
            kill_switch.resume_trading("Phase 9.6 FR7-1 paper reset")
            with patch.object(bot_main, "fetch_live_exchange_state") as mock_fetch:
                bot_main.run_periodic_reconciliation()
            mock_fetch.assert_not_called()
            self.assertTrue(kill_switch.is_trading_allowed())

            # Under USE_TESTNET=True, unverified exchange state STILL triggers kill switch fail-closed
            config.USE_TESTNET = True
            unv = ExchangeLiveState(pos_map={}, ord_map={}, is_verified=False, unverified_reasons=["OFFLINE"])
            with patch.object(bot_main, "fetch_live_exchange_state", return_value=unv), \
                 patch.object(bot_main, "send_telegram_alert"):
                bot_main.run_periodic_reconciliation()
            self.assertFalse(kill_switch.is_trading_allowed())
        finally:
            config.USE_TESTNET = orig_testnet
            config.ENABLE_LIVE_TRADING = orig_live

    def test_fr7_2_from_dict_rejects_bogus_order_state_protection_type_and_non_finite_numbers(self):
        from exchange_reconciliation import ExecutionStateCorruptedError

        # OrderIntent invalid state, nan/inf, bool
        for bad_oi in (
            {"client_order_id": "c1", "state": "BOGUS_STATE", "quantity": 0.1},
            {"client_order_id": "c1", "state": "EXECUTION_UNKNOWN", "quantity": "nan"},
            {"client_order_id": "c1", "state": "EXECUTION_UNKNOWN", "quantity": "inf"},
            {"client_order_id": "c1", "state": "EXECUTION_UNKNOWN", "quantity": 0.1, "price_hint": float("nan")},
            {"client_order_id": "c1", "state": "EXECUTION_UNKNOWN", "quantity": True},
        ):
            with self.assertRaises(ExecutionStateCorruptedError):
                OrderIntent.from_dict(bad_oi)

        # ProtectionReplacementRecord non-finite Decimals
        for bad_rep in (
            {"replacement_id": "r1", "new_protection_intent_id": "p1", "new_trigger_price": "50000", "expected_quantity": "NaN"},
            {"replacement_id": "r1", "new_protection_intent_id": "p1", "new_trigger_price": "Infinity", "expected_quantity": "0.1"},
            {"replacement_id": "r1", "new_protection_intent_id": "p1", "new_trigger_price": "50000", "expected_quantity": "0.1", "old_trigger_price": "-Infinity"},
        ):
            with self.assertRaises(ExecutionStateCorruptedError):
                ProtectionReplacementRecord.from_dict(bad_rep)

        # ProtectionIntent invalid protection_type & non-finite Decimals
        for bad_pi in (
            {"protection_intent_id": "p1", "client_order_id": "c1", "protection_type": "BOGUS_TYPE", "expected_quantity": "0.1"},
            {"protection_intent_id": "p1", "client_order_id": "c1", "protection_type": "STOP_LOSS", "expected_quantity": "NaN"},
            {"protection_intent_id": "p1", "client_order_id": "c1", "protection_type": "STOP_LOSS", "expected_quantity": "0.1", "trigger_price": "Infinity"},
        ):
            with self.assertRaises(ExecutionStateCorruptedError):
                ProtectionIntent.from_dict(bad_pi)

        # Disk loader integration trips kill_switch
        with tempfile.TemporaryDirectory() as tmp:
            env_dir = os.path.join(tmp, "testnet")
            os.makedirs(env_dir, exist_ok=True)
            AtomicStateManager.atomic_save_json(
                os.path.join(env_dir, "order_intents.json"),
                {"c_bogus": {"client_order_id": "c_bogus", "state": "BOGUS_STATE", "quantity": 0.1}},
                backup=False,
            )
            em = DurableExecutionManager(storage_dir=tmp)
            kill_switch.resume_trading("Phase 9.6 FR7-2 loader reset")
            with self.assertRaises(ExecutionStateCorruptedError):
                em.load_intents("testnet")
            self.assertFalse(kill_switch.is_trading_allowed())


if __name__ == "__main__":
    unittest.main()
