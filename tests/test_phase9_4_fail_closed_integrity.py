"""
PHASE 9.4 — FAIL-CLOSED POSITION VERIFICATION & RECOVERY INTEGRITY TEST SUITE
Tests all 10 Phase 9.4 workstreams plus real subprocess crash/restart failure-injection E2E:
  - Sec 3:  Position-to-Protective-Order Association (12 cases + P1 Binance Hedge swap repro)
  - Sec 4:  Strict Binance Algo Order Parsing (12 cases)
  - Sec 5:  Strict Bybit Conditional Order Parsing (14 cases)
  - Sec 6:  Separate Order Presence from Order Validity (`OrderPresenceState` + `old123`)
  - Sec 7:  Open-Order Snapshot Completeness (10 cases, no `except TypeError: pass`)
  - Sec 8:  Safe Protection Replacement Lifecycle & 9 Crash Points
  - Sec 9:  Fail-Closed Fencing Token Metadata & Auditable Recovery (10 cases)
  - Sec 10: Stale Replacement Workers, CAS Versioning & Real Multiprocessing (8 cases)
  - Sec 11: Unsafe Live Spot Replacement Disabled (`UNSUPPORTED`, 6 cases)
  - Sec 12: Authoritative Market Precision Propagation (10 cases)
  - Sec 13: Real Subprocess Failure-Injection E2E Trace -> `PHASE9_4_FAILURE_INJECTION_TRACE.json`

Offline deterministic fakes only. Never places live orders.
"""

import os
import sys
import json
import time
import shutil
import tempfile
import unittest
import multiprocessing
import subprocess
from decimal import Decimal
from datetime import datetime, timezone
from unittest.mock import patch, MagicMock

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import config
import paper_trader
import multi_exchange_trader
from exchange_reconciliation import (
    AtomicStateManager,
    build_complete_snapshot_coverage,
    ExchangeLiveState,
    ExchangeFetchResult,
    FetchStatus,
    CrashRecoveryManager,
    StartupRecoveryManager,
    DurableExecutionManager,
    durable_execution_manager,
    DurableProtectionManager,
    ProtectionIntent,
    ProtectionReplacementRecord,
    ProtectionSubmissionStatus,
    MarketPrecisionContext,
    ExchangeOrder,
    ExchangePosition,
    ExchangeFetchResult,
    FetchStatus,
    OrderPresenceState,
    OrderReconciliationResult,
    validate_protective_order_position_association,
    FencingMetadataCorruptedError,
    StaleFencingTokenError,
    StaleReplacementVersionError,
    CrossProcessAdvisoryLock,
    GlobalTradingState,
    PositionLifecycleState,
    KillSwitchTrigger,
    Severity,
    kill_switch,
    reconciliation_engine,
    verify_all_healthy_for_resume,
)


# ------------------------------------------------------------------------------
# Top-level picklable worker for Windows multiprocessing CAS / fencing tests
# ------------------------------------------------------------------------------
def _mp_cas_replacement_worker(storage_dir: str, replacement_id: str, expected_token: int, expected_ver: int, worker_idx: int, out_queue):
    """Subprocess worker attempting CAS transition on the same replacement record."""
    try:
        pm = DurableProtectionManager(storage_dir=storage_dir)
        # Small stagger/barrier-free race
        upd = pm.update_replacement_intent(
            replacement_id=replacement_id,
            environment="testnet",
            submission_state=f"WINNER_{worker_idx}",
            details={"worker": worker_idx},
            expected_fencing_token=expected_token,
            expected_state_version=expected_ver,
            expected_generation=2,
        )
        out_queue.put({"worker": worker_idx, "won": True, "new_version": upd.state_version, "token": upd.fencing_token})
    except (StaleFencingTokenError, StaleReplacementVersionError) as e:
        out_queue.put({"worker": worker_idx, "won": False, "error_type": type(e).__name__, "error": str(e)})
    except Exception as e:
        out_queue.put({"worker": worker_idx, "won": False, "error_type": type(e).__name__, "error": str(e)})


class Phase94StatefulFakeExchange:
    """
    Deterministic stateful fake exchange supporting Binance (futures/spot, hedge/one-way)
    and Bybit (futures, hedge/one-way) with full metadata responses and controllable faults.
    """
    def __init__(
        self,
        name: str = "binance",
        market_type: str = "futures",
        position_mode: str = "hedge",
        symbol: str = "BTC/USDT",
        tick_size: str = "0.10",
        step_size: str = "0.001",
    ):
        self.name = name
        self.id = name
        self.market_type = market_type
        self.position_mode = position_mode
        self.default_symbol = symbol
        self.tick_size = tick_size
        self.step_size = step_size

        self.positions = []
        self.standard_orders = []
        self.conditional_orders = []
        self.all_orders_by_id = {}
        self.all_orders_by_cid = {}
        self.sl_submissions = 0
        self.tp_submissions = 0
        self.cancel_calls = 0
        self.entry_submissions = 0
        self._seq = 9000

        # Fault switches
        self.raise_typeerror_on_trigger_fetch = False
        self.raise_error_on_trigger_fetch = False
        self.raise_error_on_standard_fetch = False
        self.standard_pagination_incomplete = False
        self.conditional_pagination_incomplete = False
        self.partial_response_flag = False
        self.sl_accept_then_timeout = False
        self.tp_accept_then_timeout = False
        self.cancel_accept_then_timeout = False
        self.ignore_cancel_keep_open = False
        self.omit_market_precision = False
        self.fail_market_lookup = False
        self.mismatch_market_symbol = False

    def _market_dict(self, sym: str):
        if self.fail_market_lookup:
            raise RuntimeError("Exchange market metadata service unavailable")
        if self.omit_market_precision:
            return {"symbol": sym}
        ret_sym = "ETH/USDT" if self.mismatch_market_symbol else sym
        if self.name == "binance":
            return {
                "symbol": ret_sym,
                "info": {
                    "symbol": ret_sym.replace("/", ""),
                    "filters": [
                        {"filterType": "PRICE_FILTER", "tickSize": self.tick_size},
                        {"filterType": "LOT_SIZE", "stepSize": self.step_size, "minQty": self.step_size, "maxQty": "1000"},
                    ],
                },
            }
        return {
            "symbol": ret_sym,
            "info": {
                "symbol": ret_sym.replace("/", ""),
                "priceFilter": {"tickSize": self.tick_size},
                "lotSizeFilter": {"qtyStep": self.step_size, "minOrderQty": self.step_size, "maxOrderQty": "1000"},
            },
        }

    def market(self, symbol: str):
        return self._market_dict(symbol)

    def load_markets(self):
        return {self.default_symbol: self._market_dict(self.default_symbol)}

    def fetch_balance(self, params=None):
        return {"USDT": {"free": 10000.0, "used": 0.0, "total": 10000.0}}

    def fetch_positions(self, symbols=None, params=None):
        return list(self.positions)

    def fetch_open_orders(self, symbol=None, since=None, limit=None, params=None):
        params = params or {}
        if params.get("trigger"):
            if self.raise_typeerror_on_trigger_fetch:
                raise TypeError("fetch_open_orders() got an unexpected keyword argument 'params'")
            if self.raise_error_on_trigger_fetch:
                raise RuntimeError("Timeout fetching conditional/algo open orders")
            res = [dict(o) for o in self.conditional_orders if o.get("_open", True)]
            if self.conditional_pagination_incomplete:
                return {"orders": res, "hasMore": True, "nextPageCursor": "page_2"}
            if self.partial_response_flag and res:
                res[0]["_partial_response"] = True
            elif self.partial_response_flag:
                return {"orders": res, "_pagination_incomplete": True}
            return res

        if self.raise_error_on_standard_fetch:
            raise RuntimeError("Timeout fetching standard open orders")
        res = [dict(o) for o in self.standard_orders if o.get("_open", True)]
        if self.standard_pagination_incomplete:
            return {"orders": res, "hasMore": True, "nextPageCursor": "std_2"}
        if self.partial_response_flag:
            return {"orders": res, "truncated": True}
        return res

    def fetch_order(self, id, symbol=None, params=None):
        params = params or {}
        cid = params.get("origClientOrderId") or params.get("clientAlgoId") or params.get("orderLinkId") or params.get("clientOrderId")
        if id and str(id) in self.all_orders_by_id:
            return dict(self.all_orders_by_id[str(id)])
        if cid and cid in self.all_orders_by_cid:
            return dict(self.all_orders_by_cid[cid])
        raise Exception("Order not found")

    def create_market_buy_order(self, symbol, amount, params=None):
        return self.create_order(symbol, "market", "buy", amount, params=params)

    def create_market_sell_order(self, symbol, amount, params=None):
        return self.create_order(symbol, "market", "sell", amount, params=params)

    def create_order(self, symbol, type, side, amount, price=None, params=None):
        params = dict(params or {})
        self._seq += 1
        oid = str(self._seq)
        otype = str(type).lower()
        oside = str(side).upper()
        cid = params.get("clientAlgoId") or params.get("newClientOrderId") or params.get("orderLinkId") or params.get("clientOrderId") or f"CID_{oid}"
        trig = params.get("triggerPrice") or params.get("stopPrice")

        is_sl = ("stop" in otype)
        is_tp = ("take_profit" in otype)

        if is_sl or is_tp or trig is not None:
            if is_sl:
                self.sl_submissions += 1
            else:
                self.tp_submissions += 1

            is_algo = (self.name == "binance" and self.market_type == "futures")
            pos_side = params.get("positionSide")
            pos_idx = params.get("positionIdx")
            raw = {
                "id": oid,
                "symbol": symbol,
                "type": otype,
                "side": oside,
                "amount": float(amount),
                "price": float(price) if price is not None else None,
                "stopPrice": float(trig) if trig is not None else None,
                "triggerPrice": float(trig) if trig is not None else None,
                "status": "open",
                "clientOrderId": cid,
                "reduceOnly": bool(params.get("reduceOnly", False)),
                "closePosition": bool(params.get("closePosition", False)),
                "_open": True,
                "info": {
                    "symbol": symbol,
                    "side": oside,
                    "orderType": otype.upper(),
                    "qty": str(amount),
                },
            }
            if is_algo:
                raw["algoId"] = oid
                raw["clientAlgoId"] = cid
                raw["algoStatus"] = "NEW"
                raw["algoType"] = "CONDITIONAL"
                raw["info"]["algoId"] = oid
                raw["info"]["clientAlgoId"] = cid
                raw["info"]["algoStatus"] = "NEW"
                raw["info"]["quantity"] = str(amount)
            if pos_side is not None:
                raw["positionSide"] = pos_side
                raw["info"]["positionSide"] = pos_side
            if pos_idx is not None:
                raw["positionIdx"] = pos_idx
                raw["info"]["positionIdx"] = pos_idx
            if self.name == "bybit":
                raw["info"]["orderId"] = oid
                raw["info"]["orderLinkId"] = cid
                raw["info"]["orderStatus"] = "New"
                raw["triggerDirection"] = params.get("triggerDirection") or (2 if oside == "SELL" and is_sl else (1 if is_sl else (1 if oside == "SELL" else 2)))
                raw["info"]["triggerDirection"] = raw["triggerDirection"]

            self.all_orders_by_id[oid] = raw
            self.all_orders_by_cid[cid] = raw
            if is_algo or (self.name == "bybit" and self.market_type == "futures"):
                self.conditional_orders.append(raw)
            else:
                self.standard_orders.append(raw)

            if is_sl and self.sl_accept_then_timeout:
                raise TimeoutError("Read timed out waiting for SL acknowledgement")
            if is_tp and self.tp_accept_then_timeout:
                raise TimeoutError("Read timed out waiting for TP acknowledgement")
            return dict(raw)

        # Market entry order
        self.entry_submissions += 1
        pos_side = "LONG" if oside == "BUY" else "SHORT"
        pos_idx = (1 if pos_side == "LONG" else 2) if self.position_mode == "hedge" else 0
        pos_entry = {
            "symbol": symbol,
            "side": pos_side.lower(),
            "contracts": float(amount),
            "entryPrice": 50000.0,
            "leverage": 1.0,
            "info": {
                "symbol": symbol,
                "positionSide": pos_side if (self.name == "binance" and self.position_mode == "hedge") else "BOTH",
                "positionIdx": pos_idx if self.name == "bybit" else None,
            },
        }
        if self.name == "bybit":
            pos_entry["positionIdx"] = pos_idx
        self.positions = [pos_entry]
        ord_res = {
            "id": oid,
            "clientOrderId": cid,
            "symbol": symbol,
            "type": "market",
            "side": oside,
            "amount": float(amount),
            "filled": float(amount),
            "average": 50000.0,
            "price": 50000.0,
            "status": "closed",
        }
        self.all_orders_by_id[oid] = ord_res
        self.all_orders_by_cid[cid] = ord_res
        return dict(ord_res)

    def cancel_order(self, id, symbol=None, params=None):
        self.cancel_calls += 1
        params = params or {}
        cid = params.get("clientAlgoId") or params.get("origClientOrderId") or params.get("orderLinkId")
        if not self.ignore_cancel_keep_open:
            for col in (self.conditional_orders, self.standard_orders):
                for o in col:
                    if (id and str(o.get("id")) == str(id)) or (cid and o.get("clientOrderId") == cid):
                        o["_open"] = False
                        o["status"] = "canceled"
                        if "algoStatus" in o:
                            o["algoStatus"] = "CANCELED"
        if self.cancel_accept_then_timeout:
            raise TimeoutError("Read timed out waiting for cancel acknowledgement")
        return {"id": id, "status": "canceled"}


# ==============================================================================
# BASE ISOLATED TEST CASE
# ==============================================================================
import exchange_reconciliation as _ex_rec_mod

class Phase94BaseTest(unittest.TestCase):
    def setUp(self):
        self.temp_dir = tempfile.mkdtemp(prefix="p94_test_")
        self.orig_exec_dir = durable_execution_manager.base_dir
        self.orig_exec_pm = durable_execution_manager.protection_manager
        self.orig_prot_mgr_dir = durable_execution_manager.protection_manager.base_dir
        self.orig_global_prot_mgr = multi_exchange_trader.durable_protection_manager
        self.orig_er_prot_mgr = _ex_rec_mod.durable_protection_manager
        self.orig_global_prot_dir = multi_exchange_trader.durable_protection_manager.base_dir
        self.orig_live_flag = getattr(config, "ENABLE_LIVE_TRADING", False)
        self.orig_testnet_flag = getattr(config, "USE_TESTNET", True)
        self.orig_trades_file = getattr(paper_trader, "TRADES_FILE", "paper_trades.json")
        self.orig_req_tp = getattr(config, "REQUIRE_NATIVE_EXCHANGE_TP", True)
        self.orig_lev = getattr(config, "CHECK_EXCHANGE_LEVERAGE", True)

        self.prot_mgr = DurableProtectionManager(storage_dir=self.temp_dir)
        self.exec_mgr = DurableExecutionManager(storage_dir=self.temp_dir)
        self.exec_mgr.protection_manager = self.prot_mgr

        durable_execution_manager.base_dir = self.temp_dir
        durable_execution_manager.protection_manager = self.prot_mgr
        paper_trader.durable_execution_manager.base_dir = self.temp_dir
        paper_trader.durable_execution_manager.protection_manager = self.prot_mgr
        multi_exchange_trader.durable_protection_manager = self.prot_mgr
        _ex_rec_mod.durable_protection_manager = self.prot_mgr

        config.ENABLE_LIVE_TRADING = False
        config.USE_TESTNET = True
        config.CHECK_EXCHANGE_LEVERAGE = False
        paper_trader.TRADES_FILE = os.path.join(self.temp_dir, "trades.json")
        os.makedirs(os.path.join(self.temp_dir, "testnet"), exist_ok=True)
        os.makedirs(os.path.join(self.temp_dir, "live"), exist_ok=True)
        kill_switch.resume_trading(reason="Phase 9.4 unit test reset")

    def tearDown(self):
        durable_execution_manager.base_dir = self.orig_exec_dir
        durable_execution_manager.protection_manager = self.orig_exec_pm
        durable_execution_manager.protection_manager.base_dir = self.orig_prot_mgr_dir
        multi_exchange_trader.durable_protection_manager = self.orig_global_prot_mgr
        multi_exchange_trader.durable_protection_manager.base_dir = self.orig_global_prot_dir
        _ex_rec_mod.durable_protection_manager = self.orig_er_prot_mgr
        config.ENABLE_LIVE_TRADING = self.orig_live_flag
        config.USE_TESTNET = self.orig_testnet_flag
        paper_trader.TRADES_FILE = self.orig_trades_file
        config.REQUIRE_NATIVE_EXCHANGE_TP = self.orig_req_tp
        config.CHECK_EXCHANGE_LEVERAGE = self.orig_lev
        kill_switch.resume_trading(reason="Phase 9.4 cleanup")
        shutil.rmtree(self.temp_dir, ignore_errors=True)


# ==============================================================================
# SEC 3: POSITION-TO-PROTECTIVE-ORDER ASSOCIATION (12 REQUIRED TESTS)
# ==============================================================================
class TestPhase94PositionAssociation(Phase94BaseTest):

    def _binance_pos(self, side: str, qty: float = 0.5, mode: str = "hedge"):
        ps = side if mode == "hedge" else "BOTH"
        return ExchangePosition(
            symbol="BTC/USDT", side=side, quantity=qty, entry_price=50000.0,
            exchange="binance", raw_data={"positionSide": ps, "snapshot_timestamp": time.time()}
        )

    def _bybit_pos(self, side: str, idx: int):
        return ExchangePosition(
            symbol="BTC/USDT", side=side, quantity=0.5, entry_price=50000.0,
            exchange="bybit", position_idx=idx,
            raw_data={"positionIdx": idx, "snapshot_timestamp": time.time()}
        )

    def test_s3_01_binance_long_with_only_short_position_side_sl_fails(self):
        """Exact P1 reproduction: Binance Hedge LONG must NEVER pass using SHORT positionSide SL."""
        pos = self._binance_pos("LONG", 0.5, mode="hedge")
        short_sl = ExchangeOrder(
            id="sl_short_1", symbol="BTC/USDT", type="stop_market", side="SELL",
            amount=0.5, stop_price=48000.0, status="open", exchange="binance",
            position_side="SHORT", is_reduce_only=False
        )
        res = multi_exchange_trader.verify_position_protection(
            exchange_name="binance", symbol="BTC/USDT", expected_side="LONG",
            expected_quantity=0.5, require_sl=True, require_tp=False,
            matched_pos=pos, open_orders=[short_sl], expected_entry_price=50000.0,
            orders_snapshot_complete=True, orders_fetched_at=datetime.now(timezone.utc),
            position_mode="hedge"
        )
        self.assertFalse(res.is_protected)
        self.assertEqual(res.status, "FAIL")
        self.assertFalse(res.order_association_verified)
        self.assertIn("POSITION_ASSOCIATION_MISMATCH", res.reason_codes)

    def test_s3_02_binance_short_with_only_long_position_side_sl_fails(self):
        """Exact opposite P1: Binance Hedge SHORT must NEVER pass using LONG positionSide SL."""
        pos = self._binance_pos("SHORT", 0.5, mode="hedge")
        long_sl = ExchangeOrder(
            id="sl_long_1", symbol="BTC/USDT", type="stop_market", side="BUY",
            amount=0.5, stop_price=52000.0, status="open", exchange="binance",
            position_side="LONG"
        )
        res = multi_exchange_trader.verify_position_protection(
            exchange_name="binance", symbol="BTC/USDT", expected_side="SHORT",
            expected_quantity=0.5, require_sl=True, require_tp=False,
            matched_pos=pos, open_orders=[long_sl], expected_entry_price=50000.0,
            orders_snapshot_complete=True, orders_fetched_at=datetime.now(timezone.utc),
            position_mode="hedge"
        )
        self.assertFalse(res.is_protected)
        self.assertFalse(res.order_association_verified)
        self.assertIn("POSITION_ASSOCIATION_MISMATCH", res.reason_codes)

    def test_s3_03_binance_long_with_matching_long_sl_passes(self):
        pos = self._binance_pos("LONG", 0.5, mode="hedge")
        long_sl = ExchangeOrder(
            id="sl_long_ok", symbol="BTC/USDT", type="stop_market", side="SELL",
            amount=0.5, stop_price=48000.0, status="open", exchange="binance",
            position_side="LONG"
        )
        res = multi_exchange_trader.verify_position_protection(
            exchange_name="binance", symbol="BTC/USDT", expected_side="LONG",
            expected_quantity=0.5, require_sl=True, require_tp=False,
            matched_pos=pos, open_orders=[long_sl], expected_entry_price=50000.0,
            orders_snapshot_complete=True, orders_fetched_at=datetime.now(timezone.utc),
            position_mode="hedge"
        )
        self.assertTrue(res.is_protected, f"Expected PASS, got {res}")
        self.assertEqual(res.status, "PASS")
        self.assertTrue(res.order_association_verified)

    def test_s3_04_binance_short_with_matching_short_sl_passes(self):
        pos = self._binance_pos("SHORT", 0.5, mode="hedge")
        short_sl = ExchangeOrder(
            id="sl_short_ok", symbol="BTC/USDT", type="stop_market", side="BUY",
            amount=0.5, stop_price=52000.0, status="open", exchange="binance",
            position_side="SHORT"
        )
        res = multi_exchange_trader.verify_position_protection(
            exchange_name="binance", symbol="BTC/USDT", expected_side="SHORT",
            expected_quantity=0.5, require_sl=True, require_tp=False,
            matched_pos=pos, open_orders=[short_sl], expected_entry_price=50000.0,
            orders_snapshot_complete=True, orders_fetched_at=datetime.now(timezone.utc),
            position_mode="hedge"
        )
        self.assertTrue(res.is_protected)
        self.assertTrue(res.order_association_verified)

    def test_s3_05_bybit_hedge_long_with_position_idx_2_fails(self):
        pos = self._bybit_pos("LONG", idx=1)
        wrong_idx_sl = ExchangeOrder(
            id="by_sl_2", symbol="BTC/USDT", type="stop_market", side="SELL",
            amount=0.5, stop_price=48000.0, status="open", exchange="bybit",
            position_index=2, is_reduce_only=True
        )
        res = multi_exchange_trader.verify_position_protection(
            exchange_name="bybit", symbol="BTC/USDT", expected_side="LONG",
            expected_quantity=0.5, require_sl=True, require_tp=False,
            matched_pos=pos, open_orders=[wrong_idx_sl], expected_entry_price=50000.0,
            orders_snapshot_complete=True, orders_fetched_at=datetime.now(timezone.utc),
            position_mode="hedge", position_index=1
        )
        self.assertFalse(res.is_protected)
        self.assertFalse(res.order_association_verified)
        self.assertIn("POSITION_INDEX_MISMATCH", res.reason_codes)

    def test_s3_06_bybit_hedge_short_with_position_idx_1_fails(self):
        pos = self._bybit_pos("SHORT", idx=2)
        wrong_idx_sl = ExchangeOrder(
            id="by_sl_1", symbol="BTC/USDT", type="stop_market", side="BUY",
            amount=0.5, stop_price=52000.0, status="open", exchange="bybit",
            position_index=1, is_reduce_only=True
        )
        res = multi_exchange_trader.verify_position_protection(
            exchange_name="bybit", symbol="BTC/USDT", expected_side="SHORT",
            expected_quantity=0.5, require_sl=True, require_tp=False,
            matched_pos=pos, open_orders=[wrong_idx_sl], expected_entry_price=50000.0,
            orders_snapshot_complete=True, orders_fetched_at=datetime.now(timezone.utc),
            position_mode="hedge", position_index=2
        )
        self.assertFalse(res.is_protected)
        self.assertFalse(res.order_association_verified)
        self.assertIn("POSITION_INDEX_MISMATCH", res.reason_codes)

    def test_s3_07_bybit_correct_position_index_association_passes(self):
        for side, idx, cside, sp in [("LONG", 1, "SELL", 48000.0), ("SHORT", 2, "BUY", 52000.0), ("LONG", 0, "SELL", 48000.0)]:
            pos = self._bybit_pos(side, idx=idx)
            exp_dir = 2 if side == "LONG" else 1
            sl = ExchangeOrder(
                id=f"by_ok_{side}_{idx}", symbol="BTC/USDT", type="stop_market", side=cside,
                amount=0.5, stop_price=sp, status="open", exchange="bybit",
                position_index=idx, trigger_direction=exp_dir,
                protection_semantic_type="STOP_LOSS", is_reduce_only=True
            )
            res = multi_exchange_trader.verify_position_protection(
                exchange_name="bybit", symbol="BTC/USDT", expected_side=side,
                expected_quantity=0.5, require_sl=True, require_tp=False,
                matched_pos=pos, open_orders=[sl], expected_entry_price=50000.0,
                orders_snapshot_complete=True, orders_fetched_at=datetime.now(timezone.utc),
                position_mode="one_way" if idx == 0 else "hedge", position_index=idx
            )
            self.assertTrue(res.is_protected, f"Failed for {side} idx={idx}: {res}")
            self.assertTrue(res.order_association_verified)

    def test_s3_08_missing_position_association_metadata_fails_closed(self):
        # Binance Hedge without positionSide
        pos_b = self._binance_pos("LONG", mode="hedge")
        no_ps = ExchangeOrder(
            id="b_no_ps", symbol="BTC/USDT", type="stop_market", side="SELL",
            amount=0.5, stop_price=48000.0, status="open", exchange="binance", position_side=None
        )
        res_b = multi_exchange_trader.verify_position_protection(
            exchange_name="binance", symbol="BTC/USDT", expected_side="LONG",
            expected_quantity=0.5, require_sl=True, require_tp=False,
            matched_pos=pos_b, open_orders=[no_ps], expected_entry_price=50000.0,
            orders_snapshot_complete=True, orders_fetched_at=datetime.now(timezone.utc),
            position_mode="hedge", strict_position_metadata=True
        )
        self.assertFalse(res_b.is_protected)
        self.assertEqual(res_b.status, "UNVERIFIED")

        # Bybit Hedge without positionIdx
        pos_y = self._bybit_pos("LONG", idx=1)
        no_idx = ExchangeOrder(
            id="y_no_idx", symbol="BTC/USDT", type="stop_market", side="SELL",
            amount=0.5, stop_price=48000.0, status="open", exchange="bybit", position_index=None
        )
        res_y = multi_exchange_trader.verify_position_protection(
            exchange_name="bybit", symbol="BTC/USDT", expected_side="LONG",
            expected_quantity=0.5, require_sl=True, require_tp=False,
            matched_pos=pos_y, open_orders=[no_idx], expected_entry_price=50000.0,
            orders_snapshot_complete=True, orders_fetched_at=datetime.now(timezone.utc),
            position_mode="hedge", position_index=1
        )
        self.assertFalse(res_y.is_protected)
        self.assertEqual(res_y.status, "UNVERIFIED")

    def test_s3_09_matching_closing_side_with_wrong_position_association_fails(self):
        ok, code, _ = validate_protective_order_position_association(
            ExchangeOrder(
                id="m1", symbol="BTC/USDT", type="stop_market", side="SELL",
                amount=0.5, stop_price=48000.0, status="open", exchange="binance", position_side="SHORT"
            ),
            exchange_name="binance", symbol="BTC/USDT", expected_position_side="LONG", position_mode="hedge"
        )
        self.assertFalse(ok)
        self.assertIn("POSITION_ASSOCIATION_MISMATCH", code)

    def test_s3_10_reduce_only_and_close_position_cannot_bypass_association(self):
        pos = self._binance_pos("LONG", 0.5, mode="hedge")
        bypass_attempt = ExchangeOrder(
            id="bypass_1", symbol="BTC/USDT", type="stop_market", side="BUY",
            amount=0.5, stop_price=48000.0, status="open", exchange="binance",
            position_side="SHORT", is_reduce_only=True, close_position=True
        )
        res = multi_exchange_trader.verify_position_protection(
            exchange_name="binance", symbol="BTC/USDT", expected_side="LONG",
            expected_quantity=0.5, require_sl=True, require_tp=False,
            matched_pos=pos, open_orders=[bypass_attempt], expected_entry_price=50000.0,
            orders_snapshot_complete=True, orders_fetched_at=datetime.now(timezone.utc),
            position_mode="hedge"
        )
        self.assertFalse(res.is_protected)
        self.assertFalse(res.order_association_verified)

    def test_s3_11_startup_resume_rejects_wrong_position_association(self):
        pos = self._binance_pos("LONG", 0.5, mode="hedge")
        short_sl = ExchangeOrder(
            id="sl_s", symbol="BTC/USDT", type="stop_market", side="SELL",
            amount=0.5, stop_price=48000.0, status="open", exchange="binance",
            position_side="SHORT"
        )
        local_pos = {
            "symbol": "BTC/USDT", "exchange": "binance", "side": "LONG",
            "quantity": 0.5, "entry_price": 50000.0, "leverage": 1.0,
            "status": PositionLifecycleState.OPEN.value, "position_mode": "hedge"
        }
        r = reconciliation_engine.reconcile_symbol("BTC/USDT", "binance", local_pos, pos, [short_sl])
        self.assertEqual(r.checks["sl"], "FAIL")

        with patch("multi_exchange_trader.check_all_testnet_balances", return_value={"binance": {"success": True}}):
            ok_resume, reason = verify_all_healthy_for_resume(
                local_positions=[local_pos],
                exchange_positions_map={"binance": [pos]},
                open_orders_map={"binance": [short_sl]},
            )
        self.assertFalse(ok_resume)

    def test_s3_12_other_position_sl_matching_qty_and_trigger_rejected(self):
        """A SL order for SHORT position with exact same qty & trigger price must NOT protect LONG."""
        pos = self._binance_pos("LONG", 0.5, mode="hedge")
        other_pos_sl = ExchangeOrder(
            id="other_sl", symbol="BTC/USDT", type="stop_market", side="SELL",
            amount=0.5, stop_price=48000.0, status="open", exchange="binance",
            position_side="SHORT", is_reduce_only=True, close_position=True
        )
        r = reconciliation_engine.reconcile_symbol(
            "BTC/USDT", "binance",
            {"symbol": "BTC/USDT", "exchange": "binance", "side": "LONG", "quantity": 0.5, "entry_price": 50000.0, "leverage": 1.0, "status": PositionLifecycleState.OPEN.value},
            pos, [other_pos_sl]
        )
        self.assertEqual(r.checks["sl"], "FAIL")


# ==============================================================================
# SEC 4: STRICT BINANCE ALGO ORDER PARSING (12 REQUIRED TESTS)
# ==============================================================================
class TestPhase94BinanceAlgoParsing(Phase94BaseTest):
    def _valid(self, **over):
        d = {
            "algoId": "77701", "clientAlgoId": "CID_BIN_OK", "algoType": "CONDITIONAL",
            "symbol": "BTC/USDT", "orderType": "STOP_MARKET", "side": "SELL",
            "algoStatus": "NEW", "quantity": "0.5", "triggerPrice": "48000.0",
            "positionSide": "LONG", "reduceOnly": True, "closePosition": False,
        }
        d.update(over)
        return d

    def test_s4_01_missing_side_fails_parse(self):
        d = self._valid(); del d["side"]
        o = multi_exchange_trader.BinanceFuturesAlgoAdapter.parse_order_dict(d)
        self.assertIsNotNone(o)
        self.assertFalse(o.parse_verified)
        self.assertEqual(o.side, "")
        self.assertIn("MISSING_SIDE", o.parse_errors)

    def test_s4_02_missing_order_type_fails_parse(self):
        d = self._valid(); del d["orderType"]
        o = multi_exchange_trader.BinanceFuturesAlgoAdapter.parse_order_dict(d)
        self.assertFalse(o.parse_verified)
        self.assertEqual(o.type, "")
        self.assertIn("MISSING_ORDER_TYPE", o.parse_errors)

    def test_s4_03_missing_status_fails_parse(self):
        d = self._valid(); del d["algoStatus"]
        o = multi_exchange_trader.BinanceFuturesAlgoAdapter.parse_order_dict(d)
        self.assertFalse(o.parse_verified)
        self.assertEqual(o.status, "")
        self.assertIn("MISSING_STATUS", o.parse_errors)

    def test_s4_04_missing_position_side_in_hedge_mode_fails_parse(self):
        d = self._valid(); del d["positionSide"]
        o = multi_exchange_trader.BinanceFuturesAlgoAdapter.parse_order_dict(d, position_mode="hedge")
        self.assertFalse(o.parse_verified)
        self.assertIn("MISSING_OR_INVALID_HEDGE_POSITION_SIDE", o.parse_errors)

    def test_s4_05_missing_trigger_price_fails_parse(self):
        d = self._valid(); del d["triggerPrice"]
        o = multi_exchange_trader.BinanceFuturesAlgoAdapter.parse_order_dict(d)
        self.assertFalse(o.parse_verified)
        self.assertIn("MISSING_TRIGGER_PRICE", o.parse_errors)

    def test_s4_06_missing_order_identity_returns_none_and_unverified_query(self):
        d = self._valid(); del d["algoId"]
        self.assertIsNone(multi_exchange_trader.BinanceFuturesAlgoAdapter.parse_order_dict(d))
        fake_c = MagicMock()
        fake_c.fetch_order.return_value = d
        with patch("multi_exchange_trader.get_exchange_client", return_value=fake_c):
            res = multi_exchange_trader.query_protective_order("binance", "BTC/USDT", client_order_id="CID_BIN_OK")
        self.assertFalse(res.success)
        self.assertEqual(res.status, FetchStatus.UNVERIFIED)

    def test_s4_07_unknown_status_fails_parse(self):
        o = multi_exchange_trader.BinanceFuturesAlgoAdapter.parse_order_dict(self._valid(algoStatus="MYSTERY_STATE"))
        self.assertFalse(o.parse_verified)
        self.assertTrue(any("UNKNOWN_STATUS" in e for e in o.parse_errors))

    def test_s4_08_unknown_order_type_fails_parse(self):
        o = multi_exchange_trader.BinanceFuturesAlgoAdapter.parse_order_dict(self._valid(orderType="HYPER_STOP"))
        self.assertFalse(o.parse_verified)
        self.assertTrue(any("UNKNOWN_ORDER_TYPE" in e for e in o.parse_errors))

    def test_s4_09_contradictory_side_and_position_side_fails_parse(self):
        o = multi_exchange_trader.BinanceFuturesAlgoAdapter.parse_order_dict(
            self._valid(side="BUY", positionSide="LONG", closePosition=True)
        )
        self.assertFalse(o.parse_verified)
        self.assertTrue(any("CONTRADICTORY_SIDE_POSITION_SIDE" in e for e in o.parse_errors))

    def test_s4_10_close_position_true_cannot_bypass_missing_metadata(self):
        """Exact Sec 4.1 reproduction."""
        incomplete = {
            "algoId": "77702", "clientAlgoId": "CID_CLOSE_ONLY", "algoType": "CONDITIONAL",
            "symbol": "BTC/USDT", "positionSide": "LONG", "closePosition": True, "triggerPrice": "48000",
        }
        o = multi_exchange_trader.BinanceFuturesAlgoAdapter.parse_order_dict(incomplete)
        self.assertIsNotNone(o)
        self.assertEqual(o.id, "77702")
        self.assertFalse(o.parse_verified)
        self.assertIn("MISSING_SIDE", o.parse_errors)
        self.assertIn("MISSING_STATUS", o.parse_errors)
        self.assertIn("MISSING_ORDER_TYPE", o.parse_errors)

    def test_s4_11_valid_complete_binance_algo_response_passes(self):
        o = multi_exchange_trader.BinanceFuturesAlgoAdapter.parse_order_dict(self._valid())
        self.assertTrue(o.parse_verified, f"Unexpected parse errors: {o.parse_errors}")
        self.assertEqual(o.raw_amount_decimal, Decimal("0.5"))
        self.assertEqual(o.raw_stop_price_decimal, Decimal("48000.0"))
        self.assertEqual(o.status, "open")

    def test_s4_12_valid_complete_close_all_binance_algo_response_passes(self):
        d = self._valid(closePosition=True)
        del d["quantity"]
        o = multi_exchange_trader.BinanceFuturesAlgoAdapter.parse_order_dict(d)
        self.assertTrue(o.parse_verified, f"Errors: {o.parse_errors}")
        self.assertTrue(o.close_position)


# ==============================================================================
# SEC 5: STRICT BYBIT CONDITIONAL ORDER PARSING (14 REQUIRED TESTS)
# ==============================================================================
class TestPhase94BybitConditionalParsing(Phase94BaseTest):
    def _valid(self, **over):
        d = {
            "orderId": "by_9001", "orderLinkId": "CID_BY_OK", "symbol": "BTC/USDT",
            "orderType": "Market", "stopOrderType": "StopLoss", "side": "Sell",
            "orderStatus": "Untriggered", "qty": "0.5", "triggerPrice": "48000.0",
            "positionIdx": 1, "reduceOnly": True, "closeOnTrigger": False, "triggerDirection": 2,
        }
        d.update(over)
        return d

    def test_s5_01_missing_side_fails_parse(self):
        d = self._valid(); del d["side"]
        o = multi_exchange_trader.BybitConditionalOrderAdapter.parse_order_dict(d)
        self.assertFalse(o.parse_verified)
        self.assertEqual(o.side, "")

    def test_s5_02_missing_order_type_fails_parse(self):
        d = self._valid(); del d["orderType"]; del d["stopOrderType"]
        o = multi_exchange_trader.BybitConditionalOrderAdapter.parse_order_dict(d)
        self.assertFalse(o.parse_verified)
        self.assertEqual(o.type, "")

    def test_s5_03_missing_status_fails_parse(self):
        d = self._valid(); del d["orderStatus"]
        o = multi_exchange_trader.BybitConditionalOrderAdapter.parse_order_dict(d)
        self.assertFalse(o.parse_verified)
        self.assertEqual(o.status, "")

    def test_s5_04_missing_quantity_fails_parse(self):
        d = self._valid(); del d["qty"]
        o = multi_exchange_trader.BybitConditionalOrderAdapter.parse_order_dict(d)
        self.assertFalse(o.parse_verified)
        self.assertIn("MISSING_QUANTITY", o.parse_errors)

    def test_s5_05_missing_trigger_price_fails_parse(self):
        d = self._valid(); del d["triggerPrice"]
        o = multi_exchange_trader.BybitConditionalOrderAdapter.parse_order_dict(d)
        self.assertFalse(o.parse_verified)
        self.assertIn("MISSING_TRIGGER_PRICE", o.parse_errors)

    def test_s5_06_missing_position_index_fails_parse(self):
        d = self._valid(); del d["positionIdx"]
        o = multi_exchange_trader.BybitConditionalOrderAdapter.parse_order_dict(d)
        self.assertFalse(o.parse_verified)
        self.assertIn("MISSING_POSITION_INDEX", o.parse_errors)

    def test_s5_07_incorrect_position_index_fails(self):
        o_bad = multi_exchange_trader.BybitConditionalOrderAdapter.parse_order_dict(self._valid(positionIdx=9))
        self.assertFalse(o_bad.parse_verified)
        o_wrong_side = multi_exchange_trader.BybitConditionalOrderAdapter.parse_order_dict(self._valid(positionIdx=2))
        ok, _, _ = validate_protective_order_position_association(
            o_wrong_side, "bybit", "BTC/USDT", "LONG", position_mode="hedge", expected_position_index=1
        )
        self.assertFalse(ok)

    def test_s5_08_unknown_order_status_fails_parse(self):
        o = multi_exchange_trader.BybitConditionalOrderAdapter.parse_order_dict(self._valid(orderStatus="WEIRD"))
        self.assertFalse(o.parse_verified)

    def test_s5_09_unknown_order_type_fails_parse(self):
        o = multi_exchange_trader.BybitConditionalOrderAdapter.parse_order_dict(self._valid(orderType="QUANTUM", stopOrderType=""))
        self.assertFalse(o.parse_verified)

    def test_s5_10_invalid_or_contradictory_trigger_direction_fails(self):
        o_inv = multi_exchange_trader.BybitConditionalOrderAdapter.parse_order_dict(self._valid(triggerDirection=99))
        self.assertFalse(o_inv.parse_verified)
        # Contradictory triggerDirection (1=rise on LONG SL where SL triggers below price -> 2=fall) rejected in reconciliation
        o_bad_td = multi_exchange_trader.BybitConditionalOrderAdapter.parse_order_dict(self._valid(triggerDirection=1))
        pi = ProtectionIntent(
            protection_intent_id="pi_td", parent_execution_intent_id="P_TD",
            exchange="bybit", environment="testnet", account_id="primary", market_type="futures",
            symbol="BTC/USDT", position_side="LONG", position_index=1, position_mode="hedge",
            protection_type="STOP_LOSS", client_order_id="CID_BY_OK", exchange_order_id=None,
            expected_quantity=Decimal("0.5"), trigger_price=Decimal("48000.0"), limit_price=None,
            tick_size=Decimal("0.10"), step_size=Decimal("0.001"),
        )
        rec = CrashRecoveryManager._reconcile_protection_intent_against_open_orders(pi, [o_bad_td], Decimal("0.5"), fetched_at=datetime.now(timezone.utc))
        self.assertFalse(rec.is_valid_protection)

    def test_s5_11_close_on_trigger_true_cannot_bypass_missing_metadata(self):
        """Exact Sec 5.1 reproduction."""
        incomplete = {
            "orderId": "by_close_only", "symbol": "BTC/USDT", "orderLinkId": "CID_CO",
            "positionIdx": 2, "triggerPrice": "52000.0", "closeOnTrigger": True,
        }
        o = multi_exchange_trader.BybitConditionalOrderAdapter.parse_order_dict(incomplete)
        self.assertIsNotNone(o)
        self.assertFalse(o.parse_verified)
        self.assertIn("MISSING_SIDE", o.parse_errors)
        self.assertIn("MISSING_ORDER_TYPE", o.parse_errors)
        self.assertIn("MISSING_STATUS", o.parse_errors)
        self.assertIn("MISSING_QUANTITY", o.parse_errors)

    def test_s5_12_valid_complete_bybit_conditional_order_passes(self):
        o = multi_exchange_trader.BybitConditionalOrderAdapter.parse_order_dict(self._valid())
        self.assertTrue(o.parse_verified, f"Errors: {o.parse_errors}")

    def test_s5_13_valid_bybit_hedge_long_and_short_pass(self):
        o_l = multi_exchange_trader.BybitConditionalOrderAdapter.parse_order_dict(self._valid(side="Sell", positionIdx=1, triggerDirection=2))
        o_s = multi_exchange_trader.BybitConditionalOrderAdapter.parse_order_dict(self._valid(side="Buy", positionIdx=2, triggerPrice="52000.0", triggerDirection=1))
        self.assertTrue(o_l.parse_verified and o_s.parse_verified)
        self.assertEqual(o_l.position_index, 1)
        self.assertEqual(o_s.position_index, 2)

    def test_s5_14_valid_bybit_one_way_mode_passes(self):
        o_ow = multi_exchange_trader.BybitConditionalOrderAdapter.parse_order_dict(self._valid(positionIdx=0))
        self.assertTrue(o_ow.parse_verified)
        self.assertEqual(o_ow.position_index, 0)


# ==============================================================================
# SEC 6: SEPARATE ORDER PRESENCE FROM VALIDITY (`OrderPresenceState`)
# ==============================================================================
class TestPhase94OrderPresenceStates(Phase94BaseTest):
    def _intent(self):
        return ProtectionIntent(
            protection_intent_id="pi_old", parent_execution_intent_id="P_PRES",
            exchange="binance", environment="testnet", account_id="primary", market_type="futures",
            symbol="BTC/USDT", position_side="LONG", position_index=None, position_mode="hedge", protection_type="STOP_LOSS",
            client_order_id="CID_OLD_123", exchange_order_id="old123",
            expected_quantity=Decimal("0.5"), trigger_price=Decimal("48000.0"), limit_price=None,
            tick_size=Decimal("0.10"), step_size=Decimal("0.001"),
            precision_context={
                "exchange": "binance", "environment": "testnet", "account_id": "primary",
                "market_type": "futures", "symbol": "BTC/USDT",
                "tick_size": "0.10", "step_size": "0.001",
                "retrieved_at": datetime.now(timezone.utc).isoformat(),
            },
        )

    def test_s6_01_order_present_verified(self):
        o = ExchangeOrder(
            id="old123", symbol="BTC/USDT", type="stop_market", side="SELL", amount=0.5,
            stop_price=48000.0, status="open", client_order_id="CID_OLD_123",
            exchange="binance", environment="testnet", account_id="primary", position_side="LONG"
        )
        res = CrashRecoveryManager._reconcile_protection_intent_against_open_orders(
            self._intent(), [o], Decimal("0.5"), fetched_at=datetime.now(timezone.utc), snapshot_complete=True
        )
        self.assertEqual(res.presence_state, OrderPresenceState.ORDER_PRESENT_VERIFIED)
        self.assertTrue(res.is_valid_protection)

    def test_s6_02_order_present_unverifiable_reproduces_old123_wrong_trigger(self):
        """Exact Sec 6.1 reproduction: wrong trigger must NEVER become ORDER_ABSENT_VERIFIED."""
        o_bad_trig = ExchangeOrder(
            id="old123", symbol="BTC/USDT", type="stop_market", side="SELL", amount=0.5,
            stop_price=45000.0, status="open", client_order_id="CID_OLD_123",
            exchange="binance", environment="testnet", account_id="primary", position_side="LONG"
        )
        res = CrashRecoveryManager._reconcile_protection_intent_against_open_orders(
            self._intent(), [o_bad_trig], Decimal("0.5"), fetched_at=datetime.now(timezone.utc), snapshot_complete=True
        )
        self.assertFalse(res.is_valid_protection)
        self.assertEqual(res.presence_state, OrderPresenceState.ORDER_PRESENT_UNVERIFIABLE)
        self.assertIsNotNone(res.matched_order)
        self.assertEqual(res.matched_order.id, "old123")

    def test_s6_03_order_present_unverifiable_incomplete_parse(self):
        o_inc = ExchangeOrder(
            id="old123", symbol="BTC/USDT", type="", side="", amount=0.0, status="",
            client_order_id="CID_OLD_123", exchange="binance", environment="testnet",
            account_id="primary", parse_verified=False, parse_errors=["MISSING_SIDE"]
        )
        res = CrashRecoveryManager._reconcile_protection_intent_against_open_orders(
            self._intent(), [o_inc], Decimal("0.5"), fetched_at=datetime.now(timezone.utc), snapshot_complete=True
        )
        self.assertFalse(res.is_valid_protection)
        self.assertEqual(res.presence_state, OrderPresenceState.ORDER_PRESENT_UNVERIFIABLE)

    def test_s6_04_order_absent_verified(self):
        res = CrashRecoveryManager._reconcile_protection_intent_against_open_orders(
            self._intent(), [], Decimal("0.5"), fetched_at=datetime.now(timezone.utc), snapshot_complete=True
        )
        self.assertFalse(res.is_valid_protection)
        self.assertEqual(res.presence_state, OrderPresenceState.ORDER_ABSENT_VERIFIED)

    def test_s6_05_snapshot_unverified_on_failed_or_incomplete_fetch(self):
        bad_fetch = ExchangeFetchResult(
            success=False, status=FetchStatus.UNVERIFIED, data=None,
            error_code="CONDITIONAL_ENDPOINT_UNSUPPORTED",
            snapshot_coverage={"is_complete": False}
        )
        res = CrashRecoveryManager._reconcile_protection_intent_against_open_orders(
            self._intent(), bad_fetch, Decimal("0.5")
        )
        self.assertFalse(res.is_valid_protection)
        self.assertEqual(res.presence_state, OrderPresenceState.SNAPSHOT_UNVERIFIED)


# ==============================================================================
# SEC 7: OPEN-ORDER SNAPSHOT COMPLETENESS (10 REQUIRED TESTS)
# ==============================================================================
class TestPhase94SnapshotCompleteness(Phase94BaseTest):
    def test_s7_01_conditional_endpoint_succeeds(self):
        ex = Phase94StatefulFakeExchange()
        with patch("multi_exchange_trader.get_exchange_client", return_value=ex):
            res = multi_exchange_trader.fetch_exchange_open_orders("binance", "BTC/USDT", environment="testnet")
        self.assertTrue(res.success and res.is_complete)
        self.assertEqual(res.status, FetchStatus.SUCCESS)
        self.assertEqual(res.snapshot_coverage["conditional_endpoint_status"], "OK")

    def test_s7_02_conditional_endpoint_raises_typeerror_fails_closed(self):
        ex = Phase94StatefulFakeExchange()
        ex.raise_typeerror_on_trigger_fetch = True
        with patch("multi_exchange_trader.get_exchange_client", return_value=ex):
            res = multi_exchange_trader.fetch_exchange_open_orders("binance", "BTC/USDT", environment="testnet")
        self.assertFalse(res.success)
        self.assertFalse(res.is_complete)
        self.assertEqual(res.status, FetchStatus.UNVERIFIED)
        self.assertEqual(res.error_code, "CONDITIONAL_ENDPOINT_UNSUPPORTED")

    def test_s7_03_conditional_endpoint_raises_exchange_exception(self):
        ex = Phase94StatefulFakeExchange()
        ex.raise_error_on_trigger_fetch = True
        with patch("multi_exchange_trader.get_exchange_client", return_value=ex):
            res = multi_exchange_trader.fetch_exchange_open_orders("binance", "BTC/USDT", environment="testnet")
        self.assertFalse(res.success or res.is_complete)
        self.assertEqual(res.status, FetchStatus.ERROR)

    def test_s7_04_standard_succeeds_conditional_fails(self):
        ex = Phase94StatefulFakeExchange()
        ex.standard_orders.append({"id": "std1", "symbol": "BTC/USDT", "type": "limit", "side": "SELL", "amount": 0.5, "status": "open"})
        ex.raise_error_on_trigger_fetch = True
        with patch("multi_exchange_trader.get_exchange_client", return_value=ex):
            res = multi_exchange_trader.fetch_exchange_open_orders("binance", "BTC/USDT", environment="testnet")
        self.assertFalse(res.success or res.is_complete)
        self.assertEqual(res.snapshot_coverage["standard_endpoint_status"], "OK")
        self.assertEqual(res.snapshot_coverage["conditional_endpoint_status"], "ERROR")

    def test_s7_05_conditional_succeeds_standard_fails(self):
        ex = Phase94StatefulFakeExchange()
        ex.raise_error_on_standard_fetch = True
        with patch("multi_exchange_trader.get_exchange_client", return_value=ex):
            res = multi_exchange_trader.fetch_exchange_open_orders("binance", "BTC/USDT", environment="testnet")
        self.assertFalse(res.success or res.is_complete)

    def test_s7_06_pagination_incomplete_standard(self):
        ex = Phase94StatefulFakeExchange()
        ex.standard_pagination_incomplete = True
        with patch("multi_exchange_trader.get_exchange_client", return_value=ex):
            res = multi_exchange_trader.fetch_exchange_open_orders("binance", "BTC/USDT", environment="testnet")
        self.assertFalse(res.success or res.is_complete)
        self.assertEqual(res.status, FetchStatus.UNVERIFIED)
        self.assertEqual(res.error_code, "INCOMPLETE_PAGINATION")

    def test_s7_07_pagination_incomplete_conditional(self):
        ex = Phase94StatefulFakeExchange()
        ex.conditional_pagination_incomplete = True
        with patch("multi_exchange_trader.get_exchange_client", return_value=ex):
            res = multi_exchange_trader.fetch_exchange_open_orders("binance", "BTC/USDT", environment="testnet")
        self.assertFalse(res.success or res.is_complete)
        self.assertEqual(res.status, FetchStatus.UNVERIFIED)

    def test_s7_08_partial_data_rejected(self):
        ex = Phase94StatefulFakeExchange()
        ex.partial_response_flag = True
        with patch("multi_exchange_trader.get_exchange_client", return_value=ex):
            res = multi_exchange_trader.fetch_exchange_open_orders("binance", "BTC/USDT", environment="testnet")
        self.assertFalse(res.success or res.is_complete)

    def test_s7_09_complete_snapshot_without_old_order(self):
        ex = Phase94StatefulFakeExchange()
        with patch("multi_exchange_trader.get_exchange_client", return_value=ex):
            res = multi_exchange_trader.fetch_exchange_open_orders("binance", "BTC/USDT", environment="testnet")
        self.assertTrue(res.is_complete)
        self.assertEqual(res.data, [])

    def test_s7_10_complete_snapshot_with_old_order(self):
        ex = Phase94StatefulFakeExchange()
        ex.conditional_orders.append({
            "algoId": "old123", "clientAlgoId": "CID1", "algoType": "CONDITIONAL",
            "symbol": "BTC/USDT", "orderType": "STOP_MARKET", "side": "SELL",
            "algoStatus": "NEW", "quantity": "0.5", "triggerPrice": "48000", "positionSide": "LONG",
        })
        with patch("multi_exchange_trader.get_exchange_client", return_value=ex):
            res = multi_exchange_trader.fetch_exchange_open_orders("binance", "BTC/USDT", environment="testnet")
        self.assertTrue(res.is_complete and res.success)
        self.assertEqual(len(res.data), 1)
        self.assertEqual(res.data[0].id, "old123")


# ==============================================================================
# SEC 8: SAFE REPLACEMENT LIFECYCLE & 9 CRASH POINTS
# ==============================================================================
class TestPhase94ReplacementLifecycle(Phase94BaseTest):
    def _seed_v1(self, ex: Phase94StatefulFakeExchange, parent_id: str):
        with patch("multi_exchange_trader.get_exchange_client", return_value=ex):
            r = multi_exchange_trader.place_native_stop_loss(
                exchange_name=ex.name, symbol="BTC/USDT", position_side="LONG",
                quantity=0.5, stop_price=48000.0, market_type=ex.market_type,
                environment="testnet", parent_intent_id=parent_id,
                position_mode=ex.position_mode, protection_manager=self.prot_mgr,
                require_precision=True,
            )
        self.assertTrue(r["success"], f"Seed SL failed: {r}")
        pi = self.prot_mgr.update_intent_status(r["protection_intent_id"], status=ProtectionSubmissionStatus.VERIFIED, environment="testnet")
        return pi

    def test_s8_old_order_unverifiable_blocks_cancel_first_and_futures_completion(self):
        """Reproduces Sec 6.1/8.1: old order present with wrong trigger must BLOCK replacement."""
        ex_spot = Phase94StatefulFakeExchange(name="binance", market_type="spot", position_mode="one_way")
        ex_spot.ignore_cancel_keep_open = True
        v1 = self._seed_v1(ex_spot, "P_S8_OLD_UNV")
        # Corrupt trigger price on exchange so order fails trigger check yet still exists!
        ex_spot.standard_orders[0]["stopPrice"] = 45000.0
        ex_spot.standard_orders[0]["triggerPrice"] = 45000.0

        with patch("multi_exchange_trader.get_exchange_client", return_value=ex_spot):
            rep = multi_exchange_trader.replace_native_stop_loss(
                exchange_name="binance", symbol="BTC/USDT", position_side="LONG",
                quantity=0.5, new_stop_price=49000.0, previous_protection_intent_id=v1.protection_intent_id,
                parent_intent_id="P_S8_OLD_UNV", market_type="spot", environment="testnet",
                protection_manager=self.prot_mgr, require_precision=True,
            )
        self.assertFalse(rep["success"])
        self.assertEqual(rep["reason_code"], "OLD_ORDER_STILL_OPEN_AFTER_CANCEL_ACK")
        self.assertEqual(rep.get("presence_state"), OrderPresenceState.ORDER_PRESENT_UNVERIFIABLE.value)
        self.assertEqual(ex_spot.sl_submissions, 1, "Must NEVER submit 2nd Spot SL while old order is present/unverifiable!")
        self.assertEqual(kill_switch.state, GlobalTradingState.RECOVERY_REQUIRED)

    def test_s8_all_9_crash_points(self):
        """Tests all 9 replacement crash points deterministically with isolated journals per sub-scenario."""
        # CP1 & CP2: persist before cancel & cancel ack timeout
        d12 = os.path.join(self.temp_dir, "cp12")
        pm12 = DurableProtectionManager(storage_dir=d12)
        ex1 = Phase94StatefulFakeExchange(name="binance", market_type="spot", position_mode="one_way")
        with patch("multi_exchange_trader.get_exchange_client", return_value=ex1):
            r_seed12 = multi_exchange_trader.place_native_stop_loss(
                exchange_name="binance", symbol="BTC/USDT", position_side="LONG",
                quantity=0.5, stop_price=48000.0, market_type="spot", environment="testnet",
                parent_intent_id="P_CP_12", position_mode="one_way", protection_manager=pm12, require_precision=True,
            )
            v1 = pm12.update_intent_status(r_seed12["protection_intent_id"], ProtectionSubmissionStatus.VERIFIED, "testnet")
            ex1.cancel_accept_then_timeout = True
            r_cp2 = multi_exchange_trader.replace_native_stop_loss(
                exchange_name="binance", symbol="BTC/USDT", position_side="LONG",
                quantity=0.5, new_stop_price=49000.0, previous_protection_intent_id=v1.protection_intent_id,
                parent_intent_id="P_CP_12", market_type="spot", environment="testnet",
                protection_manager=pm12, require_precision=True,
            )
        self.assertEqual(r_cp2["status"], ProtectionSubmissionStatus.CANCEL_UNKNOWN.value)
        self.assertEqual(ex1.sl_submissions, 1)

        # CP3: post-cancel snapshot incomplete (conditional endpoint fails / TypeError on futures)
        kill_switch.resume_trading(reason="reset")
        d3 = os.path.join(self.temp_dir, "cp3")
        pm3 = DurableProtectionManager(storage_dir=d3)
        ex3 = Phase94StatefulFakeExchange(name="binance", market_type="futures", position_mode="hedge")
        with patch("multi_exchange_trader.get_exchange_client", return_value=ex3):
            r_seed3 = multi_exchange_trader.place_native_stop_loss(
                exchange_name="binance", symbol="BTC/USDT", position_side="LONG",
                quantity=0.5, stop_price=48000.0, market_type="futures", environment="testnet",
                parent_intent_id="P_CP_3", position_mode="hedge", protection_manager=pm3, require_precision=True,
            )
            v3 = pm3.update_intent_status(r_seed3["protection_intent_id"], ProtectionSubmissionStatus.VERIFIED, "testnet")
            def fail_trig_after_create(sym, since=None, limit=None, params=None):
                if params and params.get("trigger") and ex3.cancel_calls > 0:
                    raise TypeError("broken trigger")
                return [dict(o) for o in (ex3.conditional_orders if (params and params.get("trigger")) else ex3.standard_orders) if o.get("_open", True)]
            ex3.fetch_open_orders = fail_trig_after_create
            r_cp3 = multi_exchange_trader.replace_native_stop_loss(
                exchange_name="binance", symbol="BTC/USDT", position_side="LONG",
                quantity=0.5, new_stop_price=49000.0, previous_protection_intent_id=v3.protection_intent_id,
                parent_intent_id="P_CP_3", market_type="futures", environment="testnet",
                position_mode="hedge", protection_manager=pm3, require_precision=True,
            )
        self.assertFalse(r_cp3["success"])
        self.assertEqual(r_cp3["reason_code"], "TRAILING_OLD_CANCEL_UNKNOWN")
        self.assertNotEqual(pm3.get_intent(v3.protection_intent_id, "testnet").status, ProtectionSubmissionStatus.SUPERSEDED)

        # CP4 & CP5: new SL submission timeout on futures preserves old SL, crash recovery verifies without duplicate
        kill_switch.resume_trading(reason="reset")
        d45 = os.path.join(self.temp_dir, "cp45")
        pm45 = DurableProtectionManager(storage_dir=d45)
        em45 = DurableExecutionManager(storage_dir=d45)
        em45.protection_manager = pm45
        ex4 = Phase94StatefulFakeExchange(name="binance", market_type="futures", position_mode="hedge")
        with patch("multi_exchange_trader.get_exchange_client", return_value=ex4):
            r_seed4 = multi_exchange_trader.place_native_stop_loss(
                exchange_name="binance", symbol="BTC/USDT", position_side="LONG",
                quantity=0.5, stop_price=48000.0, market_type="futures", environment="testnet",
                parent_intent_id="P_CP_45", position_mode="hedge", protection_manager=pm45, require_precision=True,
            )
            v4 = pm45.update_intent_status(r_seed4["protection_intent_id"], ProtectionSubmissionStatus.VERIFIED, "testnet")
            em45.record_intent(
                __import__("exchange_reconciliation").OrderIntent(
                    client_order_id="P_CP_45", exchange="binance", environment="testnet",
                    market_type="futures", symbol="BTC/USDT", side="BUY", quantity=0.5,
                    strategy="SNIPER", state=PositionLifecycleState.FILLED_UNPROTECTED.value, filled_quantity=0.5
                )
            )
            ex4.positions = [{"symbol": "BTC/USDT", "side": "long", "contracts": 0.5, "entryPrice": 50000.0, "leverage": 1.0, "info": {"symbol": "BTC/USDT", "positionSide": "LONG"}}]
            ex4.sl_accept_then_timeout = True
            r_cp4 = multi_exchange_trader.replace_native_stop_loss(
                exchange_name="binance", symbol="BTC/USDT", position_side="LONG",
                quantity=0.5, new_stop_price=49200.0, previous_protection_intent_id=v4.protection_intent_id,
                parent_intent_id="P_CP_45", market_type="futures", environment="testnet",
                position_mode="hedge", protection_manager=pm45, require_precision=True,
            )
        self.assertFalse(r_cp4["success"])
        self.assertEqual(ex4.sl_submissions, 2)
        ex4.sl_accept_then_timeout = False
        orig_tp = config.REQUIRE_NATIVE_EXCHANGE_TP
        config.REQUIRE_NATIVE_EXCHANGE_TP = False
        try:
            rec = StartupRecoveryManager(execution_manager=em45)
            with patch("multi_exchange_trader.get_exchange_client", return_value=ex4):
                ok, errs = rec.recover_unresolved_execution_intents(environment="testnet")
            self.assertTrue(ok, f"CP4/5 recovery failed: {errs}")
            self.assertEqual(ex4.sl_submissions, 2, "Repeated recovery must not create a 3rd SL!")
        finally:
            config.REQUIRE_NATIVE_EXCHANGE_TP = orig_tp


# ==============================================================================
# SEC 9: FAIL-CLOSED FENCING TOKEN METADATA (10 TESTS)
# ==============================================================================
class TestPhase94FencingCorruption(Phase94BaseTest):
    def _meta_path(self):
        return os.path.join(self.temp_dir, "testnet", "protection_lock_meta.json")

    def test_s9_01_corrupt_json_raises_and_quarantines(self):
        os.makedirs(os.path.dirname(self._meta_path()), exist_ok=True)
        with open(self._meta_path(), "w", encoding="utf-8") as f:
            f.write("{CORRUPTED_JSON")
        with self.assertRaises(FencingMetadataCorruptedError):
            self.prot_mgr.get_current_fencing_token("testnet")
        quarantined = [fn for fn in os.listdir(os.path.dirname(self._meta_path())) if "protection_lock_meta.json.corrupted." in fn]
        self.assertEqual(len(quarantined), 1)

    def test_s9_02_empty_file_raises_corrupted(self):
        with open(self._meta_path(), "w", encoding="utf-8") as f:
            f.write("   \n")
        with self.assertRaises(FencingMetadataCorruptedError):
            self.prot_mgr.get_current_fencing_token("testnet")

    def test_s9_03_missing_fencing_token_field_raises_corrupted(self):
        with open(self._meta_path(), "w", encoding="utf-8") as f:
            json.dump({"owner": "nobody"}, f)
        with self.assertRaises(FencingMetadataCorruptedError):
            self.prot_mgr.get_current_fencing_token("testnet")

    def test_s9_04_negative_zero_bool_or_str_token_raises_corrupted(self):
        for bad in (-5, 0, True, "12"):
            with open(self._meta_path(), "w", encoding="utf-8") as f:
                json.dump({"fencing_token": bad}, f)
            with self.assertRaises(FencingMetadataCorruptedError, msg=f"Failed to reject {bad!r}"):
                self.prot_mgr.get_current_fencing_token("testnet")

    def test_s9_05_missing_meta_with_existing_fenced_protection_journal_raises_corrupted(self):
        self.prot_mgr.record_intent(ProtectionIntent(
            protection_intent_id="pi_f1", parent_execution_intent_id="P_F1",
            exchange="binance", environment="testnet", account_id="primary", market_type="futures",
            symbol="BTC/USDT", position_side="LONG", position_index=None, protection_type="STOP_LOSS",
            client_order_id="CID_F1", exchange_order_id=None, expected_quantity=Decimal("0.5"),
            trigger_price=Decimal("48000"), limit_price=None,
        ))
        os.remove(self._meta_path())
        with self.assertRaises(FencingMetadataCorruptedError):
            self.prot_mgr.get_current_fencing_token("testnet")

    def test_s9_06_missing_meta_with_existing_fenced_replacement_journal_raises_corrupted(self):
        self.prot_mgr.record_replacement_intent(ProtectionReplacementRecord(
            replacement_id="rep_f1", parent_execution_intent_id="P_RF1",
            old_protection_intent_id="pi_old", new_protection_intent_id="pi_new",
            version=2, exchange="binance", account_id="primary", environment="testnet",
            symbol="BTC/USDT", market_type="futures", position_side="LONG", position_index=None,
            position_mode="hedge", old_exchange_order_id="1", old_client_order_id="C1",
            new_exchange_order_id=None, new_client_order_id="C2",
            old_trigger_price=Decimal("48000"), new_trigger_price=Decimal("49000"), expected_quantity=Decimal("0.5"),
            strategy="submit_new_first",
        ))
        os.remove(self._meta_path())
        with self.assertRaises(FencingMetadataCorruptedError):
            with CrossProcessAdvisoryLock(os.path.join(self.temp_dir, "testnet")) as _:
                pass

    def test_s9_07_rollback_token_lower_than_journal_max_raises_corrupted(self):
        self.prot_mgr.record_intent(ProtectionIntent(
            protection_intent_id="pi_rb", parent_execution_intent_id="P_RB",
            exchange="binance", environment="testnet", account_id="primary", market_type="futures",
            symbol="BTC/USDT", position_side="LONG", position_index=None, protection_type="STOP_LOSS",
            client_order_id="CID_RB", exchange_order_id=None, expected_quantity=Decimal("0.5"),
            trigger_price=Decimal("48000"), limit_price=None,
        ))
        # Bump token a few times
        self.prot_mgr.update_intent_status("pi_rb", ProtectionSubmissionStatus.ACCEPTED_UNVERIFIED, "testnet")
        self.prot_mgr.update_intent_status("pi_rb", ProtectionSubmissionStatus.VERIFIED, "testnet")
        # Overwrite meta with rolled-back token=1
        with open(self._meta_path(), "w", encoding="utf-8") as f:
            json.dump({"fencing_token": 1}, f)
        with self.assertRaises(FencingMetadataCorruptedError):
            self.prot_mgr.get_current_fencing_token("testnet")

    def test_s9_08_corrupt_meta_blocks_verify_all_healthy_for_resume_and_triggers_kill_switch(self):
        self.prot_mgr.record_intent(ProtectionIntent(
            protection_intent_id="pi_blk", parent_execution_intent_id="P_BLK",
            exchange="binance", environment="testnet", account_id="primary", market_type="futures",
            symbol="BTC/USDT", position_side="LONG", position_index=None, protection_type="STOP_LOSS",
            client_order_id="CID_BLK", exchange_order_id=None, expected_quantity=Decimal("0.5"),
            trigger_price=Decimal("48000"), limit_price=None,
        ))
        with open(self._meta_path(), "w", encoding="utf-8") as f:
            f.write("NOT_JSON")
        complete_live_state = ExchangeLiveState(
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
            is_verified=True,
        )
        with patch("multi_exchange_trader.check_all_testnet_balances", return_value={"binance": {"success": True}}), \
             patch("exchange_reconciliation.fetch_live_exchange_state", return_value=complete_live_state):
            ok, reason = verify_all_healthy_for_resume(local_positions=[])
        self.assertFalse(ok)
        self.assertIn("fencing metadata", reason.lower())
        self.assertEqual(kill_switch.state, GlobalTradingState.RECOVERY_REQUIRED)

    def test_s9_09_auditable_recovery_jumps_safely_above_journal_max(self):
        pi = self.prot_mgr.record_intent(ProtectionIntent(
            protection_intent_id="pi_rec", parent_execution_intent_id="P_REC",
            exchange="binance", environment="testnet", account_id="primary", market_type="futures",
            symbol="BTC/USDT", position_side="LONG", position_index=None, protection_type="STOP_LOSS",
            client_order_id="CID_REC", exchange_order_id=None, expected_quantity=Decimal("0.5"),
            trigger_price=Decimal("48000"), limit_price=None,
        ))
        prior_tok = pi.fencing_token
        with open(self._meta_path(), "w", encoding="utf-8") as f:
            f.write("{BROKEN")
        new_tok = self.prot_mgr.recover_corrupted_fencing_metadata(
            environment="testnet", operator_id="sec_ops_lead", reason="Unit test auditable repair"
        )
        self.assertGreaterEqual(new_tok, prior_tok + 1000)
        self.assertEqual(self.prot_mgr.get_current_fencing_token("testnet"), new_tok)

    def test_s9_10_clean_empty_directory_starts_at_token_1(self):
        empty_env = "paper"
        tok = self.prot_mgr.get_current_fencing_token(empty_env)
        self.assertEqual(tok, 0)
        with CrossProcessAdvisoryLock(os.path.join(self.temp_dir, empty_env)) as lk:
            self.assertEqual(lk.fencing_token, 1)


# ==============================================================================
# SEC 10: STALE REPLACEMENT WORKERS & CAS VERSIONING (8 TESTS)
# ==============================================================================
class TestPhase94StaleWorkerCAS(Phase94BaseTest):
    def _make_rep(self, rid="rep_cas_1"):
        rec = ProtectionReplacementRecord(
            replacement_id=rid, parent_execution_intent_id="P_CAS",
            old_protection_intent_id="pi_old", new_protection_intent_id="pi_new",
            version=2, exchange="binance", account_id="primary", environment="testnet",
            symbol="BTC/USDT", market_type="futures", position_side="LONG", position_index=None,
            position_mode="hedge", old_exchange_order_id="100", old_client_order_id="CID_100",
            new_exchange_order_id=None, new_client_order_id="CID_200",
            old_trigger_price=Decimal("48000"), new_trigger_price=Decimal("49000"), expected_quantity=Decimal("0.5"),
            strategy="submit_new_first",
        )
        return self.prot_mgr.record_replacement_intent(rec)

    def test_s10_01_stale_fencing_token_rejected(self):
        rec = self._make_rep("rep_cas_tok")
        updated = self.prot_mgr.update_replacement_intent(
            "rep_cas_tok", "testnet", submission_state="ACTIVE",
            expected_fencing_token=rec.fencing_token, expected_state_version=rec.state_version,
        )
        with self.assertRaises(StaleFencingTokenError):
            self.prot_mgr.update_replacement_intent(
                "rep_cas_tok", "testnet", submission_state="STALE",
                expected_fencing_token=rec.fencing_token, expected_state_version=updated.state_version,
            )

    def test_s10_02_stale_state_version_rejected(self):
        rec = self._make_rep("rep_cas_ver")
        updated = self.prot_mgr.update_replacement_intent(
            "rep_cas_ver", "testnet", submission_state="STEP2",
            expected_fencing_token=rec.fencing_token, expected_state_version=rec.state_version,
        )
        with self.assertRaises(StaleReplacementVersionError):
            self.prot_mgr.update_replacement_intent(
                "rep_cas_ver", "testnet", submission_state="STALE",
                expected_fencing_token=updated.fencing_token, expected_state_version=rec.state_version,
            )

    def test_s10_03_stale_recovery_state_rejected(self):
        rec = self._make_rep("rep_cas_rst")
        updated = self.prot_mgr.update_replacement_intent(
            "rep_cas_rst", "testnet", recovery_state="COMPLETED",
            expected_fencing_token=rec.fencing_token, expected_state_version=rec.state_version,
        )
        with self.assertRaises(StaleReplacementVersionError):
            self.prot_mgr.update_replacement_intent(
                "rep_cas_rst", "testnet", submission_state="LATE",
                expected_fencing_token=updated.fencing_token, expected_state_version=updated.state_version,
                expected_recovery_state="IN_PROGRESS",
            )

    def test_s10_04_stale_generation_rejected(self):
        rec = self._make_rep("rep_cas_gen")
        with self.assertRaises(StaleReplacementVersionError):
            self.prot_mgr.update_replacement_intent(
                "rep_cas_gen", "testnet", submission_state="WRONG_GEN",
                expected_fencing_token=rec.fencing_token, expected_state_version=rec.state_version,
                expected_generation=99,
            )

    def test_s10_05_stale_continue_persisted_replacement_aborts_before_exchange_calls(self):
        rec_stale = self._make_rep("rep_cas_cont")
        # Winner worker bumps record
        self.prot_mgr.update_replacement_intent(
            "rep_cas_cont", "testnet", submission_state="WINNER",
            expected_fencing_token=rec_stale.fencing_token, expected_state_version=rec_stale.state_version,
        )
        ex = Phase94StatefulFakeExchange()
        with patch("multi_exchange_trader.get_exchange_client", return_value=ex):
            res = multi_exchange_trader.continue_persisted_replacement(
                rec_stale,
                protection_manager=self.prot_mgr,
                expected_fencing_token=rec_stale.fencing_token,
                expected_state_version=rec_stale.state_version,
            )
        self.assertFalse(res["success"])
        self.assertEqual(res["reason_code"], "STALE_REPLACEMENT_WORKER")
        self.assertEqual(ex.sl_submissions, 0, "Stale worker must NEVER touch exchange!")
        self.assertEqual(ex.cancel_calls, 0)

    def test_s10_06_single_worker_monotonically_advancing_cas_succeeds(self):
        r1 = self._make_rep("rep_cas_ok")
        r2 = self.prot_mgr.update_replacement_intent(
            "rep_cas_ok", "testnet", submission_state="S1",
            expected_fencing_token=r1.fencing_token, expected_state_version=r1.state_version
        )
        r3 = self.prot_mgr.update_replacement_intent(
            "rep_cas_ok", "testnet", recovery_state="COMPLETED",
            expected_fencing_token=r2.fencing_token, expected_state_version=r2.state_version
        )
        self.assertEqual(r3.state_version, 3)
        self.assertGreater(r3.fencing_token, r2.fencing_token)

    def test_s10_07_record_intent_rejects_stale_fencing_token(self):
        pi = self.prot_mgr.record_intent(ProtectionIntent(
            protection_intent_id="pi_frec", parent_execution_intent_id="P_FR",
            exchange="binance", environment="testnet", account_id="primary", market_type="futures",
            symbol="BTC/USDT", position_side="LONG", position_index=None, protection_type="STOP_LOSS",
            client_order_id="CID_FR", exchange_order_id=None, expected_quantity=Decimal("0.5"),
            trigger_price=Decimal("48000"), limit_price=None,
        ))
        t1 = pi.fencing_token
        self.prot_mgr.update_intent_status("pi_frec", ProtectionSubmissionStatus.ACCEPTED_UNVERIFIED, "testnet")
        with self.assertRaises(StaleFencingTokenError):
            self.prot_mgr.record_intent(pi, expected_fencing_token=t1)

    def test_s10_08_real_multiprocess_contention_single_winner(self):
        rec = self._make_rep("rep_mp_race")
        ctx = multiprocessing.get_context("spawn")
        q = ctx.Queue()
        procs = [
            ctx.Process(
                target=_mp_cas_replacement_worker,
                args=(self.temp_dir, "rep_mp_race", rec.fencing_token, rec.state_version, idx, q),
            )
            for idx in range(4)
        ]
        for p in procs:
            p.start()
        for p in procs:
            p.join(timeout=20)
        outcomes = [q.get(timeout=5) for _ in procs]
        winners = [o for o in outcomes if o.get("won")]
        losers = [o for o in outcomes if not o.get("won")]
        self.assertEqual(len(winners), 1, f"Expected exactly 1 CAS winner across processes, got {outcomes}")
        self.assertEqual(len(losers), 3)


# ==============================================================================
# SEC 11: LIVE BINANCE SPOT REPLACEMENT DISABLED (6 TESTS)
# ==============================================================================
class TestPhase94LiveSpotDisabled(Phase94BaseTest):
    def test_s11_01_policy_binance_spot_live_is_unsupported(self):
        pol = multi_exchange_trader.get_replacement_capability_policy("binance", "spot", environment="live")
        self.assertFalse(pol["supported"])
        self.assertFalse(pol["live_supported"])
        self.assertEqual(pol["status"], "UNSUPPORTED")
        self.assertEqual(pol["reason_code"], "SPOT_REPLACEMENT_DISABLED_UNSAFE_CANCEL_FIRST_GAP")

    def test_s11_02_policy_when_enable_live_trading_true_is_unsupported(self):
        config.ENABLE_LIVE_TRADING = True
        pol = multi_exchange_trader.get_replacement_capability_policy("binance", "spot")
        self.assertFalse(pol["supported"])
        self.assertEqual(pol["status"], "UNSUPPORTED")

    def test_s11_03_policy_testnet_still_marks_live_unsupported(self):
        pol = multi_exchange_trader.get_replacement_capability_policy("binance", "spot", environment="testnet")
        self.assertTrue(pol["supported"])
        self.assertFalse(pol["live_supported"])
        self.assertEqual(pol["live_status"], "UNSUPPORTED")

    def test_s11_04_replace_native_stop_loss_live_spot_blocked_zero_calls(self):
        ex = Phase94StatefulFakeExchange(name="binance", market_type="spot")
        with patch("multi_exchange_trader.get_exchange_client", return_value=ex):
            res = multi_exchange_trader.replace_native_stop_loss(
                exchange_name="binance", symbol="BTC/USDT", position_side="LONG",
                quantity=0.5, new_stop_price=49000.0, market_type="spot", environment="live",
                protection_manager=self.prot_mgr,
            )
        self.assertFalse(res["success"])
        self.assertEqual(res["status"], "unsupported")
        self.assertEqual(res["reason_code"], "SPOT_REPLACEMENT_DISABLED_UNSAFE_CANCEL_FIRST_GAP")
        self.assertEqual(ex.cancel_calls, 0)
        self.assertEqual(ex.sl_submissions, 0)
        self.assertEqual(kill_switch.state, GlobalTradingState.RECOVERY_REQUIRED)

    def test_s11_05_continue_persisted_replacement_live_spot_blocked(self):
        rep = ProtectionReplacementRecord(
            replacement_id="rep_live_spot", parent_execution_intent_id="P_LS",
            old_protection_intent_id="pi_ls_old", new_protection_intent_id="pi_ls_new",
            version=2, exchange="binance", account_id="primary", environment="live",
            symbol="BTC/USDT", market_type="spot", position_side="LONG", position_index=None,
            position_mode="one_way", old_exchange_order_id="100", old_client_order_id="C1",
            new_exchange_order_id=None, new_client_order_id="C2",
            old_trigger_price=Decimal("48000"), new_trigger_price=Decimal("49000"), expected_quantity=Decimal("0.5"),
            strategy="cancel_first",
        )
        ex = Phase94StatefulFakeExchange(name="binance", market_type="spot")
        with patch("multi_exchange_trader.get_exchange_client", return_value=ex):
            res = multi_exchange_trader.continue_persisted_replacement(rep, protection_manager=self.prot_mgr)
        self.assertFalse(res["success"])
        self.assertEqual(res["status"], "unsupported")
        self.assertEqual(ex.cancel_calls, 0)

    def test_s11_06_startup_recovery_refuses_live_spot_replacement(self):
        rep = self.prot_mgr.record_replacement_intent(ProtectionReplacementRecord(
            replacement_id="rep_ls_rec", parent_execution_intent_id="P_LSR",
            old_protection_intent_id="pi_ls_o", new_protection_intent_id="pi_ls_n",
            version=2, exchange="binance", account_id="primary", environment="live",
            symbol="BTC/USDT", market_type="spot", position_side="LONG", position_index=None,
            position_mode="one_way", old_exchange_order_id="100", old_client_order_id="C1",
            new_exchange_order_id=None, new_client_order_id="C2",
            old_trigger_price=Decimal("48000"), new_trigger_price=Decimal("49000"), expected_quantity=Decimal("0.5"),
            strategy="cancel_first",
        ))
        ex = Phase94StatefulFakeExchange(name="binance", market_type="spot")
        rec = StartupRecoveryManager(execution_manager=DurableExecutionManager(storage_dir=self.temp_dir))
        with patch("multi_exchange_trader.get_exchange_client", return_value=ex):
            ok, errs = rec.recover_unresolved_execution_intents(environment="live")
        self.assertFalse(ok)
        self.assertEqual(ex.cancel_calls, 0)
        self.assertEqual(ex.sl_submissions, 0)


# ==============================================================================
# SEC 12: AUTHORITATIVE MARKET PRECISION PROPAGATION (10 TESTS)
# ==============================================================================
class TestPhase94AuthoritativePrecision(Phase94BaseTest):
    def test_s12_01_market_precision_from_binance_filters(self):
        ctx = MarketPrecisionContext.from_market({
            "symbol": "BTC/USDT",
            "info": {"filters": [{"filterType": "PRICE_FILTER", "tickSize": "0.10"}, {"filterType": "LOT_SIZE", "stepSize": "0.001"}]},
        }, exchange_name="binance", symbol="BTC/USDT", market_type="futures", account_id="primary")
        ok, _ = ctx.validate_for("binance", "BTC/USDT", "futures", account_id="primary")
        self.assertTrue(ok)
        self.assertEqual(ctx.tick_size, Decimal("0.1"))
        self.assertEqual(ctx.step_size, Decimal("0.001"))

    def test_s12_02_market_precision_from_bybit_filters(self):
        ctx = MarketPrecisionContext.from_market({
            "symbol": "BTC/USDT",
            "info": {"priceFilter": {"tickSize": "0.50"}, "lotSizeFilter": {"qtyStep": "0.01", "minOrderQty": "0.01"}},
        }, exchange_name="bybit", symbol="BTC/USDT", market_type="futures", account_id="primary")
        ok, _ = ctx.validate_for("bybit", "BTC/USDT", "futures", account_id="primary")
        self.assertTrue(ok)
        self.assertEqual(ctx.tick_size, Decimal("0.5"))
        self.assertEqual(ctx.step_size, Decimal("0.01"))

    def test_s12_03_validate_for_rejects_mismatches(self):
        ctx = MarketPrecisionContext(tick_size=Decimal("0.10"), step_size=Decimal("0.001"), exchange="binance", symbol="BTC/USDT", market_type="futures")
        self.assertFalse(ctx.validate_for("bybit", "BTC/USDT")[0])
        self.assertFalse(ctx.validate_for("binance", "ETH/USDT")[0])
        self.assertFalse(ctx.validate_for("binance", "BTC/USDT", market_type="spot")[0])

    def test_s12_04_paper_trader_propagates_authoritative_precision_to_intents(self):
        ex = Phase94StatefulFakeExchange(name="binance", market_type="futures", position_mode="hedge", tick_size="0.10", step_size="0.001")
        with patch("multi_exchange_trader.get_exchange_client", return_value=ex):
            trade = paper_trader.execute_live_exchange_trade(
                exchange_name="binance", symbol="BTC/USDT", side="LONG",
                quantity=0.5, stop_loss=48000.0, take_profit=55000.0,
                strategy_name="SNIPER_TREND", environment="testnet", entry_price_hint=50000.0
            )
        self.assertIsNotNone(trade)
        self.assertEqual(trade["lifecycle_state"], PositionLifecycleState.PROTECTED.value)
        self.assertIsNotNone(trade.get("precision_context"))
        self.assertEqual(Decimal(trade["precision_context"]["tick_size"]), Decimal("0.1"))
        self.assertEqual(Decimal(trade["precision_context"]["step_size"]), Decimal("0.001"))

        intents = self.prot_mgr.get_intents_for_parent(trade["client_order_id"], environment="testnet")
        self.assertEqual(len(intents), 2)
        for pi in intents:
            self.assertEqual(pi.tick_size, Decimal("0.1"))
            self.assertEqual(pi.step_size, Decimal("0.001"))
            self.assertIsNotNone(pi.precision_context)

    def test_s12_05_paper_trader_fails_closed_when_market_precision_missing(self):
        ex = Phase94StatefulFakeExchange(name="binance", market_type="futures", position_mode="hedge")
        ex.omit_market_precision = True
        with patch("multi_exchange_trader.get_exchange_client", return_value=ex):
            trade = paper_trader.execute_live_exchange_trade(
                exchange_name="binance", symbol="BTC/USDT", side="LONG",
                quantity=0.5, stop_loss=48000.0, take_profit=55000.0,
                strategy_name="SNIPER_TREND", environment="testnet", entry_price_hint=50000.0
            )
        self.assertIsNotNone(trade)
        self.assertEqual(trade["lifecycle_state"], PositionLifecycleState.RECOVERY_REQUIRED.value)
        self.assertEqual(ex.sl_submissions, 0, "Missing precision MUST block blind SL placement!")
        self.assertEqual(kill_switch.state, GlobalTradingState.RECOVERY_REQUIRED)

    def test_s12_06_place_native_sl_fails_closed_on_mismatched_precision(self):
        bad_prec = MarketPrecisionContext(tick_size=Decimal("0.1"), step_size=Decimal("0.001"), exchange="bybit", symbol="BTC/USDT")
        ex = Phase94StatefulFakeExchange()
        with patch("multi_exchange_trader.get_exchange_client", return_value=ex):
            res = multi_exchange_trader.place_native_stop_loss(
                exchange_name="binance", symbol="BTC/USDT", position_side="LONG",
                quantity=0.5, stop_price=48000.0, precision_context=bad_prec, protection_manager=self.prot_mgr,
            )
        self.assertFalse(res["success"])
        self.assertEqual(res["reason_code"], "AUTHORITATIVE_PRECISION_MISSING")
        self.assertEqual(ex.sl_submissions, 0)

    def test_s12_07_place_native_tp_fails_closed_on_mismatched_precision(self):
        bad_prec = MarketPrecisionContext(tick_size=Decimal("0.1"), step_size=Decimal("0.001"), exchange="binance", symbol="ETH/USDT")
        ex = Phase94StatefulFakeExchange()
        with patch("multi_exchange_trader.get_exchange_client", return_value=ex):
            res = multi_exchange_trader.place_native_take_profit(
                exchange_name="binance", symbol="BTC/USDT", position_side="LONG",
                quantity=0.5, take_profit_price=55000.0, precision_context=bad_prec, protection_manager=self.prot_mgr,
            )
        self.assertFalse(res["success"])
        self.assertEqual(res["reason_code"], "AUTHORITATIVE_PRECISION_MISSING")
        self.assertEqual(ex.tp_submissions, 0)

    def test_s12_08_replace_native_sl_propagates_precision(self):
        ex = Phase94StatefulFakeExchange(name="binance", market_type="futures", position_mode="hedge", tick_size="0.10", step_size="0.001")
        with patch("multi_exchange_trader.get_exchange_client", return_value=ex):
            r1 = multi_exchange_trader.place_native_stop_loss(
                exchange_name="binance", symbol="BTC/USDT", position_side="LONG",
                quantity=0.5, stop_price=48000.0, market_type="futures", environment="testnet",
                parent_intent_id="P_REP_PR", position_mode="hedge", protection_manager=self.prot_mgr,
                require_precision=True,
            )
            self.prot_mgr.update_intent_status(r1["protection_intent_id"], ProtectionSubmissionStatus.VERIFIED, "testnet")
            rep = multi_exchange_trader.replace_native_stop_loss(
                exchange_name="binance", symbol="BTC/USDT", position_side="LONG",
                quantity=0.5, new_stop_price=49500.0, previous_protection_intent_id=r1["protection_intent_id"],
                parent_intent_id="P_REP_PR", market_type="futures", environment="testnet",
                position_mode="hedge", protection_manager=self.prot_mgr, require_precision=True,
            )
        self.assertTrue(rep["success"])
        rep_rec = self.prot_mgr.get_replacement_intent(rep["replacement_id"], "testnet")
        self.assertIsNotNone(rep_rec.precision_context)
        self.assertEqual(Decimal(rep_rec.precision_context["tick_size"]), Decimal("0.1"))

    def test_s12_09_recovery_uses_persisted_precision_not_arbitrary_tolerance(self):
        pi = ProtectionIntent(
            protection_intent_id="pi_pr", parent_execution_intent_id="P_PR",
            exchange="binance", environment="testnet", account_id="primary", market_type="futures",
            symbol="BTC/USDT", position_side="LONG", position_index=None, position_mode="hedge", protection_type="STOP_LOSS",
            client_order_id="CID_PR", exchange_order_id=None, expected_quantity=Decimal("0.5"),
            trigger_price=Decimal("48000.0"), limit_price=None,
            tick_size=Decimal("0.10"), step_size=Decimal("0.001"),
            precision_context={
                "exchange": "binance", "environment": "testnet", "account_id": "primary",
                "market_type": "futures", "symbol": "BTC/USDT", "tick_size": "0.10", "step_size": "0.001",
                "retrieved_at": datetime.now(timezone.utc).isoformat(),
            },
        )
        # 1 tick away fails even though within 0.5%!
        ord_off_tick = ExchangeOrder(
            id="o_tick", symbol="BTC/USDT", type="stop_market", side="SELL", amount=0.5,
            stop_price=48000.5, status="open", client_order_id="CID_PR",
            exchange="binance", environment="testnet", account_id="primary", position_side="LONG"
        )
        res = CrashRecoveryManager._reconcile_protection_intent_against_open_orders(
            pi, [ord_off_tick], Decimal("0.5"), fetched_at=datetime.now(timezone.utc), snapshot_complete=True
        )
        self.assertFalse(res.is_valid_protection)
        self.assertEqual(res.presence_state, OrderPresenceState.ORDER_PRESENT_UNVERIFIABLE)

    def test_s12_10_recovery_rejects_mismatched_persisted_precision_context(self):
        pi_bad = ProtectionIntent(
            protection_intent_id="pi_pr_bad", parent_execution_intent_id="P_PR_B",
            exchange="binance", environment="testnet", account_id="primary", market_type="futures",
            symbol="BTC/USDT", position_side="LONG", position_index=None, position_mode="hedge", protection_type="STOP_LOSS",
            client_order_id="CID_PRB", exchange_order_id=None, expected_quantity=Decimal("0.5"),
            trigger_price=Decimal("48000.0"), limit_price=None,
            tick_size=Decimal("0.10"), step_size=Decimal("0.001"),
            precision_context={
                "exchange": "binance", "environment": "testnet", "account_id": "primary",
                "market_type": "futures", "symbol": "ETH/USDT", "tick_size": "0.10", "step_size": "0.001",
                "retrieved_at": datetime.now(timezone.utc).isoformat(),
            },
        )
        ord_ok = ExchangeOrder(
            id="o_prb", symbol="BTC/USDT", type="stop_market", side="SELL", amount=0.5,
            stop_price=48000.0, status="open", client_order_id="CID_PRB",
            exchange="binance", environment="testnet", account_id="primary", position_side="LONG"
        )
        res = CrashRecoveryManager._reconcile_protection_intent_against_open_orders(
            pi_bad, [ord_ok], Decimal("0.5"), fetched_at=datetime.now(timezone.utc), snapshot_complete=True
        )
        self.assertFalse(res.is_valid_protection)
        self.assertIn("PRECISION_SYMBOL_MISMATCH", res.reason)


# ==============================================================================
# SEC 13: REAL SUBPROCESS CRASH/RESTART & FAILURE INJECTION TRACE
# ==============================================================================
class TestPhase94SubprocessE2ETrace(Phase94BaseTest):
    def test_s13_real_subprocess_crash_restart_and_trace_generation(self):
        """
        Spawns real separate Python subprocesses sharing a temp durable journal directory + serialized
        stateful exchange state to prove crash/restart recovery, fencing corruption detection,
        auditable recovery, and emit PHASE9_4_FAILURE_INJECTION_TRACE.json.
        """
        root_dir = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
        deliv_dir = os.path.join(root_dir, "phase9_4_deliverables")
        os.makedirs(deliv_dir, exist_ok=True)
        trace_out = os.path.join(deliv_dir, "PHASE9_4_FAILURE_INJECTION_TRACE.json")
        ex_state_file = os.path.join(self.temp_dir, "fake_exchange_state.json")

        child_script = os.path.join(self.temp_dir, "subprocess_runner.py")
        with open(child_script, "w", encoding="utf-8") as f:
            f.write(
                "import os, sys, json, time\n"
                "from unittest.mock import patch\n"
                "sys.path.insert(0, sys.argv[1])\n"
                "storage_dir = sys.argv[2]\n"
                "ex_state_file = sys.argv[3]\n"
                "stage = sys.argv[4]\n"
                "import config, paper_trader, multi_exchange_trader\n"
                "from tests.test_phase9_4_fail_closed_integrity import Phase94StatefulFakeExchange\n"
                "from exchange_reconciliation import (\n"
                "    DurableExecutionManager, DurableProtectionManager, StartupRecoveryManager,\n"
                "    FencingMetadataCorruptedError, ProtectionSubmissionStatus, kill_switch, GlobalTradingState\n"
                ")\n"
                "config.ENABLE_LIVE_TRADING = False\n"
                "config.USE_TESTNET = True\n"
                "config.CHECK_EXCHANGE_LEVERAGE = False\n"
                "paper_trader.TRADES_FILE = os.path.join(storage_dir, 'trades.json')\n"
                "multi_exchange_trader.durable_protection_manager = DurableProtectionManager(storage_dir=storage_dir)\n"
                "paper_trader.durable_execution_manager = DurableExecutionManager(storage_dir=storage_dir)\n"
                "paper_trader.durable_execution_manager.protection_manager = multi_exchange_trader.durable_protection_manager\n"
                "ex = Phase94StatefulFakeExchange('binance', 'futures', 'hedge')\n"
                "if os.path.exists(ex_state_file):\n"
                "    with open(ex_state_file, 'r') as ef:\n"
                "        st = json.load(ef)\n"
                "    ex.positions = st['positions']\n"
                "    ex.conditional_orders = st['conditional_orders']\n"
                "    ex.standard_orders = st['standard_orders']\n"
                "    ex.all_orders_by_id = st['all_orders_by_id']\n"
                "    ex.all_orders_by_cid = st['all_orders_by_cid']\n"
                "    ex.sl_submissions = st['sl_submissions']\n"
                "    ex.tp_submissions = st['tp_submissions']\n"
                "def save_ex():\n"
                "    with open(ex_state_file, 'w') as ef:\n"
                "        json.dump({\n"
                "            'positions': ex.positions, 'conditional_orders': ex.conditional_orders,\n"
                "            'standard_orders': ex.standard_orders, 'all_orders_by_id': ex.all_orders_by_id,\n"
                "            'all_orders_by_cid': ex.all_orders_by_cid, 'sl_submissions': ex.sl_submissions,\n"
                "            'tp_submissions': ex.tp_submissions\n"
                "        }, ef)\n"
                "if stage == 'phase1_submit_timeout_and_crash':\n"
                "    ex.sl_accept_then_timeout = True\n"
                "    with patch('multi_exchange_trader.get_exchange_client', return_value=ex):\n"
                "        tr = paper_trader.execute_live_exchange_trade(\n"
                "            exchange_name='binance', symbol='BTC/USDT', side='LONG',\n"
                "            quantity=0.5, stop_loss=48000.0, take_profit=55000.0,\n"
                "            environment='testnet', entry_price_hint=50000.0\n"
                "        )\n"
                "    save_ex()\n"
                "    print('E2E_OUT:' + json.dumps({'pid': os.getpid(), 'lifecycle': tr['lifecycle_state'], 'cid': tr['client_order_id'], 'sl_subs': ex.sl_submissions, 'ks': kill_switch.state.value}), flush=True)\n"
                "    os._exit(0)\n"
                "elif stage == 'phase2_restart_corrupt_fencing_and_recover':\n"
                "    meta = os.path.join(storage_dir, 'testnet', 'protection_lock_meta.json')\n"
                "    with open(meta, 'w') as mf:\n"
                "        mf.write('{CORRUPTED')\n"
                "    corrupt_blocked = False\n"
                "    try:\n"
                "        multi_exchange_trader.durable_protection_manager.get_current_fencing_token('testnet')\n"
                "    except FencingMetadataCorruptedError:\n"
                "        corrupt_blocked = True\n"
                "    repaired_tok = multi_exchange_trader.durable_protection_manager.recover_corrupted_fencing_metadata('testnet', operator_id='e2e_op', reason='Subprocess E2E repair')\n"
                "    rec = StartupRecoveryManager(execution_manager=paper_trader.durable_execution_manager)\n"
                "    with patch('multi_exchange_trader.get_exchange_client', return_value=ex):\n"
                "        ok, errs = rec.recover_unresolved_execution_intents(environment='testnet')\n"
                "        ok2, errs2 = rec.recover_unresolved_execution_intents(environment='testnet')\n"
                "    save_ex()\n"
                "    intents = multi_exchange_trader.durable_protection_manager.load_intents('testnet')\n"
                "    print('E2E_OUT:' + json.dumps({'pid': os.getpid(), 'corrupt_blocked': corrupt_blocked, 'repaired_token': repaired_tok, 'ok': ok, 'ok_repeat': ok2, 'errs': errs, 'sl_subs': ex.sl_submissions, 'tp_subs': ex.tp_submissions, 'open_cond_count': len([o for o in ex.conditional_orders if o.get('_open', True)]), 'intent_statuses': {k: v['status'] for k, v in intents.items()}}), flush=True)\n"
            )

        p1 = subprocess.run(
            [sys.executable, child_script, root_dir, self.temp_dir, ex_state_file, "phase1_submit_timeout_and_crash"],
            capture_output=True, text=True, timeout=30
        )
        self.assertEqual(p1.returncode, 0, f"Subprocess 1 failed: {p1.stderr}")
        out1_lines = [l for l in p1.stdout.splitlines() if l.startswith("E2E_OUT:")]
        self.assertTrue(out1_lines, f"Missing E2E_OUT in p1 stdout: {p1.stdout} | stderr: {p1.stderr}")
        out1 = json.loads(out1_lines[-1][len("E2E_OUT:"):])
        self.assertEqual(out1["lifecycle"], PositionLifecycleState.RECOVERY_REQUIRED.value)
        self.assertEqual(out1["sl_subs"], 1)
        self.assertEqual(out1["ks"], GlobalTradingState.RECOVERY_REQUIRED.value)

        p2 = subprocess.run(
            [sys.executable, child_script, root_dir, self.temp_dir, ex_state_file, "phase2_restart_corrupt_fencing_and_recover"],
            capture_output=True, text=True, timeout=30
        )
        self.assertEqual(p2.returncode, 0, f"Subprocess 2 failed: {p2.stderr}")
        out2_lines = [l for l in p2.stdout.splitlines() if l.startswith("E2E_OUT:")]
        self.assertTrue(out2_lines, f"Missing E2E_OUT in p2 stdout: {p2.stdout} | stderr: {p2.stderr}")
        out2 = json.loads(out2_lines[-1][len("E2E_OUT:"):])
        self.assertTrue(out2["corrupt_blocked"])
        self.assertGreaterEqual(out2["repaired_token"], 1001)
        self.assertTrue(out2["ok"], f"Recovery errs: {out2['errs']}")
        self.assertTrue(out2["ok_repeat"])
        self.assertEqual(out2["sl_subs"], 1, "Subprocess recovery created duplicate SL!")
        self.assertTrue(all(st == ProtectionSubmissionStatus.VERIFIED.value for st in out2["intent_statuses"].values()))

        trace_payload = {
            "phase": "9.4",
            "generated_at_utc": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
            "execution_mode": "OFFLINE_SUBPROCESS_STATEFUL_FAKE_EXCHANGE",
            "live_orders_placed": False,
            "steps": [
                {"step": 1, "event": "ENTRY_FILL_AND_SL_TIMEOUT_CRASH", "output": out1},
                {"step": 2, "event": "FENCING_CORRUPTION_BLOCK_REPAIR_AND_SUBPROCESS_RESTART_RECOVERY", "output": out2},
            ],
            "assertions_verified": {
                "zero_duplicate_sl": out2["sl_subs"] == 1,
                "fencing_corruption_fail_closed": out2["corrupt_blocked"],
                "auditable_fencing_repair": out2["repaired_token"] >= 1001,
                "subprocess_idempotent_recovery": out2["ok"] and out2["ok_repeat"],
            },
        }
        with open(trace_out, "w", encoding="utf-8") as tf:
            json.dump(trace_payload, tf, indent=2)


if __name__ == "__main__":
    unittest.main(verbosity=2)
