"""
PHASE 9.5 — PROTECTION SEMANTICS, SNAPSHOT TRUST & RECOVERY CONSISTENCY TEST SUITE
================================================================================
Permanent regression, unit, concurrency (multiprocessing spawn), full production
E2E, and failure-injection tests for all 8 Phase 9.5 safety hardening workstreams:
  - Sec 4.3:  Bybit closeOnTrigger vs close-all semantics (10 tests + P1 repro)
  - Sec 5.3:  Authoritative Binance & Bybit position mode resolution (12 tests + P1 repro)
  - Sec 6.3:  Bybit SL vs TP semantic classification (10 tests + P1 repro)
  - Sec 7.3:  Bybit triggerDirection enforcement (12 tests)
  - Sec 8.3:  Exchange Order ID vs Client Order ID conflict handling (10 tests)
  - Sec 9.3:  Exchange snapshot completeness propagation (14 tests)
  - Sec 10.3: Mandatory CAS / Fencing on every replacement mutation + multiprocessing race (12 tests)
  - Sec 11.3: Mandatory authoritative MarketPrecisionContext during recovery (12 tests)
  - Sec 13:   Full production-path E2E & all 14 failure-injection scenarios ->
              `phase9_5_deliverables/PHASE9_5_FAILURE_INJECTION_TRACE.json`

Offline deterministic fakes only. Never places live orders.
Never weakens assertions or mocks internal verification/reconciliation functions.
"""

import os
import sys
import json
import time
import shutil
import tempfile
import unittest
import multiprocessing
from decimal import Decimal
from datetime import datetime, timezone, timedelta
from unittest.mock import patch

import ccxt

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import config
import paper_trader
import multi_exchange_trader
from exchange_reconciliation import (
    CrashRecoveryManager,
    build_complete_snapshot_coverage,
    StartupRecoveryManager,
    DurableExecutionManager,
    DurableProtectionManager,
    ProtectionIntent,
    ProtectionReplacementRecord,
    ProtectionSubmissionStatus,
    PositionLifecycleState,
    OrderIntent,
    ExchangePosition,
    ExchangeOrder,
    ExchangeFetchResult,
    ExchangeLiveState,
    FetchStatus,
    OrderPresenceState,
    MarketPrecisionContext,
    PositionModeContext,
    GlobalTradingState,
    KillSwitchTrigger,
    Severity,
    kill_switch,
    durable_execution_manager,
    durable_protection_manager,
    verify_all_healthy_for_resume,
    ExchangeReconciliationEngine,
    StaleFencingTokenError,
    StaleReplacementVersionError,
    classify_protective_order_semantics,
    validate_bybit_trigger_direction,
    is_verified_close_all_order,
    validate_protective_order_position_association,
)


# ==============================================================================
# DETERMINISTIC OFFLINE STATEFUL FAKE EXCHANGES
# ==============================================================================
class Phase95BinanceFakeExchange:
    """Stateful offline Binance USD-M Futures fake supporting Algo conditional orders & position mode."""
    def __init__(self, position_mode="hedge", tick_size="0.10", step_size="0.001"):
        self.id = "binance"
        self.name = "binance"
        self.position_mode = position_mode
        self.position_mode_unavailable = False
        self.tick_size = tick_size
        self.step_size = step_size
        self.algo_open_orders = {}
        self.standard_open_orders = {}
        self.positions = {}
        self.orders_by_cid = {}
        self.orders_by_id = {}
        self._next_id = 7000
        self.entry_submissions = 0
        self.sl_submissions = 0
        self.tp_submissions = 0
        self.cancel_calls = 0
        self.fail_open_orders = False
        self.fail_algo_open_orders = False
        self.markets = {
            "BTC/USDT": {
                "id": "BTCUSDT",
                "symbol": "BTC/USDT",
                "precision": {"price": 2, "amount": 3},
                "limits": {"amount": {"min": 0.001, "max": 1000.0}},
                "info": {
                    "filters": [
                        {"filterType": "PRICE_FILTER", "tickSize": tick_size},
                        {"filterType": "LOT_SIZE", "stepSize": step_size, "minQty": "0.001", "maxQty": "1000.0"},
                    ]
                },
            }
        }

    def market(self, symbol):
        return self.markets["BTC/USDT"]

    def price_to_precision(self, symbol, price):
        return str(CrashRecoveryManager._quantize_to_tick(Decimal(str(price)), Decimal(self.tick_size)))

    def amount_to_precision(self, symbol, amount):
        return str(CrashRecoveryManager._quantize_to_step(Decimal(str(amount)), Decimal(self.step_size)))

    def fetch_position_mode(self, symbol=None, params=None):
        if self.position_mode_unavailable:
            raise ccxt.NetworkError("Position mode query unavailable")
        return {"dualSidePosition": (self.position_mode == "hedge")}

    def seed_position(self, symbol="BTC/USDT", side="LONG", quantity="0.500", entry_price="50000.00"):
        pm = getattr(self, "position_mode", "one_way")
        p_side = side.upper() if pm == "hedge" else "BOTH"
        self.positions[f"{symbol}:{side}"] = {
            "symbol": symbol,
            "side": side.lower(),
            "contracts": float(quantity),
            "contractSize": 1.0,
            "entryPrice": float(entry_price),
            "leverage": 1.0,
            "timestamp": int(time.time() * 1000),
            "info": {
                "symbol": "BTCUSDT",
                "positionSide": p_side,
                "positionAmt": str(quantity if side.upper() == "LONG" else f"-{quantity}"),
                "entryPrice": str(entry_price),
            },
        }

    def fetch_positions(self, symbols=None, params=None):
        return list(self.positions.values())

    def create_market_buy_order(self, symbol, amount, params=None):
        return self.create_order(symbol, "market", "buy", amount, None, params)

    def create_market_sell_order(self, symbol, amount, params=None):
        return self.create_order(symbol, "market", "sell", amount, None, params)

    def create_order(self, symbol, type, side, amount, price=None, params=None):
        p = dict(params or {})
        self._next_id += 1
        oid = str(self._next_id)
        t_low = str(type).lower()
        cid = p.get("clientAlgoId") or p.get("newClientOrderId") or p.get("clientOrderId") or f"cid_{oid}"
        pm = getattr(self, "position_mode", "one_way")

        if t_low == "market":
            self.entry_submissions += 1
            pos_side = "LONG" if str(side).lower() == "buy" else "SHORT"
            self.seed_position(symbol=symbol, side=pos_side, quantity=str(amount), entry_price="50000.00")
            ord_d = {
                "id": oid,
                "clientOrderId": cid,
                "symbol": symbol,
                "type": "market",
                "side": str(side).lower(),
                "amount": float(amount),
                "filled": float(amount),
                "remaining": 0.0,
                "average": 50000.0,
                "price": 50000.0,
                "status": "closed",
                "timestamp": int(time.time() * 1000),
                "info": {"orderId": oid, "clientOrderId": cid, "status": "FILLED"},
            }
            self.orders_by_id[oid] = ord_d
            self.orders_by_cid[cid] = ord_d
            return ord_d

        trig = p.get("triggerPrice") or p.get("stopPrice")
        pos_side = p.get("positionSide") or ("BOTH" if pm == "one_way" else None)
        if "stop" in t_low:
            self.sl_submissions += 1
        else:
            self.tp_submissions += 1
        ord_d = {
            "id": oid,
            "algoId": oid,
            "clientOrderId": cid,
            "clientAlgoId": cid,
            "symbol": symbol,
            "type": t_low,
            "side": str(side).lower(),
            "amount": float(amount),
            "filled": 0.0,
            "remaining": float(amount),
            "stopPrice": float(trig) if trig is not None else None,
            "triggerPrice": float(trig) if trig is not None else None,
            "status": "open",
            "reduceOnly": bool(p.get("reduceOnly", False)),
            "closePosition": bool(p.get("closePosition", False)),
            "positionSide": pos_side,
            "timestamp": int(time.time() * 1000),
            "info": {
                "algoId": oid,
                "clientAlgoId": cid,
                "algoType": "CONDITIONAL",
                "algoStatus": "NEW",
                "orderType": t_low.upper(),
                "symbol": "BTCUSDT",
                "side": str(side).upper(),
                "positionSide": pos_side,
                "origQty": str(amount),
                "triggerPrice": str(trig) if trig is not None else None,
                "reduceOnly": bool(p.get("reduceOnly", False)),
                "closePosition": bool(p.get("closePosition", False)),
            },
        }
        self.algo_open_orders[oid] = ord_d
        self.orders_by_id[oid] = ord_d
        self.orders_by_cid[cid] = ord_d
        return ord_d

    def fetch_order(self, id=None, symbol=None, params=None):
        p = dict(params or {})
        cid = p.get("clientAlgoId") or p.get("origClientOrderId") or p.get("clientOrderId")
        if cid and cid in self.orders_by_cid:
            return self.orders_by_cid[cid]
        if id is not None and str(id) in self.orders_by_id:
            return self.orders_by_id[str(id)]
        raise ccxt.OrderNotFound(f"Order {id}/{cid} not found")

    def fetch_open_orders(self, symbol=None, since=None, limit=None, params=None):
        p = dict(params or {})
        if p.get("trigger"):
            if self.fail_algo_open_orders:
                raise ccxt.NetworkError("Algo openOrders timeout")
            return list(self.algo_open_orders.values())
        if self.fail_open_orders:
            raise ccxt.NetworkError("Standard openOrders timeout")
        return list(self.standard_open_orders.values())

    def cancel_order(self, id, symbol=None, params=None):
        self.cancel_calls += 1
        oid = str(id)
        if oid in self.algo_open_orders:
            o = self.algo_open_orders.pop(oid)
            o["status"] = "canceled"
            o["info"]["algoStatus"] = "CANCELED"
            return o
        raise ccxt.OrderNotFound(f"Order {oid} not found")


class Phase95BybitFakeExchange:
    """Stateful offline Bybit V5 Futures fake supporting conditional StopLoss / TakeProfit & positionIdx."""
    def __init__(self, position_mode="hedge", tick_size="0.10", step_size="0.001"):
        self.id = "bybit"
        self.name = "bybit"
        self.position_mode = position_mode
        self.tick_size = tick_size
        self.step_size = step_size
        self.regular_open_orders = {}
        self.stop_open_orders = {}
        self.positions = {}
        self.orders_by_cid = {}
        self.orders_by_id = {}
        self._next_id = 9000
        self.sl_submissions = 0
        self.tp_submissions = 0
        self.cancel_calls = 0
        self.markets = {
            "BTC/USDT": {
                "id": "BTCUSDT",
                "symbol": "BTC/USDT",
                "precision": {"price": 2, "amount": 3},
                "limits": {"amount": {"min": 0.001, "max": 1000.0}},
                "info": {
                    "priceFilter": {"tickSize": tick_size},
                    "lotSizeFilter": {"qtyStep": step_size, "minOrderQty": "0.001", "maxOrderQty": "1000.0"},
                },
            }
        }

    def market(self, symbol):
        return self.markets["BTC/USDT"]

    def price_to_precision(self, symbol, price):
        return str(CrashRecoveryManager._quantize_to_tick(Decimal(str(price)), Decimal(self.tick_size)))

    def amount_to_precision(self, symbol, amount):
        return str(CrashRecoveryManager._quantize_to_step(Decimal(str(amount)), Decimal(self.step_size)))

    def seed_position(self, symbol="BTC/USDT", side="LONG", quantity="0.500", entry_price="50000.00", position_idx=1):
        self.positions[f"{symbol}:{side}"] = {
            "symbol": symbol,
            "side": side.lower(),
            "contracts": float(quantity),
            "contractSize": 1.0,
            "entryPrice": float(entry_price),
            "leverage": 1.0,
            "timestamp": int(time.time() * 1000),
            "info": {
                "symbol": "BTCUSDT",
                "side": "Buy" if side.upper() == "LONG" else "Sell",
                "size": str(quantity),
                "avgPrice": str(entry_price),
                "positionIdx": position_idx,
            },
        }

    def fetch_positions(self, symbols=None, params=None):
        return list(self.positions.values())

    def create_order(self, symbol, type, side, amount, price=None, params=None):
        p = dict(params or {})
        self._next_id += 1
        oid = str(self._next_id)
        cid = p.get("orderLinkId") or p.get("clientOrderId") or f"by_{oid}"
        trig = p.get("triggerPrice") or p.get("stopPrice")
        pos_idx = p.get("positionIdx", 0)
        trig_dir = p.get("triggerDirection")
        is_tp = "take_profit" in str(type).lower()
        sot = "TakeProfit" if is_tp else "StopLoss"
        if is_tp:
            self.tp_submissions += 1
        else:
            self.sl_submissions += 1
        ord_d = {
            "id": oid,
            "orderId": oid,
            "clientOrderId": cid,
            "orderLinkId": cid,
            "symbol": symbol,
            "type": "market",
            "orderType": "Market",
            "side": str(side).lower(),
            "amount": float(amount),
            "qty": str(amount),
            "filled": 0.0,
            "remaining": float(amount),
            "triggerPrice": float(trig) if trig is not None else None,
            "stopPrice": float(trig) if trig is not None else None,
            "status": "open",
            "orderStatus": "Untriggered",
            "reduceOnly": bool(p.get("reduceOnly", True)),
            "closeOnTrigger": bool(p.get("closeOnTrigger", False)),
            "positionIdx": pos_idx,
            "triggerDirection": trig_dir,
            "timestamp": int(time.time() * 1000),
            "info": {
                "orderId": oid,
                "orderLinkId": cid,
                "orderType": "Market",
                "stopOrderType": sot,
                "positionIdx": pos_idx,
                "triggerPrice": str(trig) if trig is not None else None,
                "triggerDirection": trig_dir,
                "reduceOnly": bool(p.get("reduceOnly", True)),
                "closeOnTrigger": bool(p.get("closeOnTrigger", False)),
                "orderStatus": "Untriggered",
                "qty": str(amount),
            },
        }
        self.stop_open_orders[oid] = ord_d
        self.orders_by_id[oid] = ord_d
        self.orders_by_cid[cid] = ord_d
        return ord_d

    def fetch_order(self, id=None, symbol=None, params=None):
        p = dict(params or {})
        cid = p.get("orderLinkId") or p.get("clientOrderId")
        if cid and cid in self.orders_by_cid:
            return self.orders_by_cid[cid]
        if id is not None and str(id) in self.orders_by_id:
            return self.orders_by_id[str(id)]
        raise ccxt.OrderNotFound(f"Bybit order {id}/{cid} not found")

    def fetch_open_orders(self, symbol=None, since=None, limit=None, params=None):
        p = dict(params or {})
        if p.get("trigger") or p.get("orderFilter") == "StopOrder":
            return list(self.stop_open_orders.values())
        return list(self.regular_open_orders.values())

    def cancel_order(self, id, symbol=None, params=None):
        self.cancel_calls += 1
        oid = str(id)
        if oid in self.stop_open_orders:
            o = self.stop_open_orders.pop(oid)
            o["status"] = "canceled"
            return o
        raise ccxt.OrderNotFound(f"Bybit stop {oid} not found")


# ==============================================================================
# TOP-LEVEL MULTIPROCESSING SPAWN WORKER FOR SEC 10 CONTENTION TEST
# ==============================================================================
def _mp_cas_replacement_worker(temp_dir, rep_id, expected_token, expected_ver, state_file_path, worker_label, barrier_delay, q):
    """Real OS child process (spawn-safe) competing to execute CAS mutation and exchange replacement."""
    import multi_exchange_trader as met
    from exchange_reconciliation import (
        durable_execution_manager as g_exec,
        durable_protection_manager as g_prot,
        DurableProtectionManager,
        kill_switch as g_ks,
        GlobalTradingState as GTS,
    )

    class SharedFileFakeBinance(Phase95BinanceFakeExchange):
        def __init__(self, fpath):
            super().__init__(position_mode="hedge")
            self.fpath = fpath
        def _load(self):
            with open(self.fpath, "r", encoding="utf-8") as f:
                return json.load(f)
        def _save(self, d):
            tmp = self.fpath + f".tmp.{os.getpid()}"
            with open(tmp, "w", encoding="utf-8") as f:
                json.dump(d, f)
            os.replace(tmp, self.fpath)
        def fetch_positions(self, symbols=None, params=None):
            return list(self._load()["positions"].values())
        def fetch_open_orders(self, symbol=None, since=None, limit=None, params=None):
            d = self._load()
            if (params or {}).get("trigger"):
                return list(d["algo_orders"].values())
            return []
        def create_order(self, symbol, type, side, amount, price=None, params=None):
            d = self._load()
            d["next_id"] += 1
            oid = str(d["next_id"])
            p = dict(params or {})
            cid = p.get("clientAlgoId") or p.get("newClientOrderId") or f"cid_{oid}"
            trig = p.get("triggerPrice") or p.get("stopPrice")
            ord_d = {
                "id": oid, "algoId": oid, "clientOrderId": cid, "clientAlgoId": cid,
                "symbol": symbol, "type": str(type).lower(), "side": str(side).lower(),
                "amount": float(amount), "filled": 0.0, "remaining": float(amount),
                "stopPrice": float(trig), "triggerPrice": float(trig), "status": "open",
                "positionSide": p.get("positionSide", "LONG"),
                "info": {
                    "algoId": oid, "clientAlgoId": cid, "algoType": "CONDITIONAL",
                    "algoStatus": "NEW", "orderType": "STOP_MARKET", "symbol": "BTCUSDT",
                    "side": str(side).upper(), "positionSide": p.get("positionSide", "LONG"),
                    "origQty": str(amount), "triggerPrice": str(trig),
                },
            }
            d["algo_orders"][oid] = ord_d
            d["sl_submits"] += 1
            self._save(d)
            return ord_d
        def cancel_order(self, id, symbol=None, params=None):
            d = self._load()
            d["cancels"] += 1
            o = d["algo_orders"].pop(str(id), None)
            self._save(d)
            return o or {"id": str(id), "status": "canceled"}

    g_exec.base_dir = temp_dir
    g_prot.base_dir = temp_dir
    g_ks.state = GTS.RUNNING
    pm = DurableProtectionManager(storage_dir=temp_dir)
    if barrier_delay > 0:
        time.sleep(barrier_delay)
    rec = pm.get_replacement_intent(rep_id, environment="testnet")
    ex = SharedFileFakeBinance(state_file_path)
    with patch("multi_exchange_trader.get_exchange_client", return_value=ex):
        res = met.continue_persisted_replacement(
            rec,
            protection_manager=pm,
            expected_fencing_token=expected_token,
            expected_state_version=expected_ver,
        )
    q.put({"worker": worker_label, "pid": os.getpid(), "result": res})


# ==============================================================================
# BASE TEST MIXIN
# ==============================================================================
class Phase95BaseTest(unittest.TestCase):
    def setUp(self):
        self.temp_dir = tempfile.mkdtemp(prefix="p95_test_")
        os.makedirs(os.path.join(self.temp_dir, "testnet"), exist_ok=True)
        os.makedirs(os.path.join(self.temp_dir, "live"), exist_ok=True)
        self.orig_exec_dir = durable_execution_manager.base_dir
        self.orig_prot_dir = durable_protection_manager.base_dir
        self._had_data_dir = hasattr(paper_trader, "DATA_DIR")
        self.orig_data_dir = getattr(paper_trader, "DATA_DIR", None)
        durable_execution_manager.base_dir = self.temp_dir
        durable_protection_manager.base_dir = self.temp_dir
        paper_trader.DATA_DIR = self.temp_dir
        self.exec_mgr = DurableExecutionManager(storage_dir=self.temp_dir)
        self.prot_mgr = self.exec_mgr.protection_manager
        kill_switch.state = GlobalTradingState.RUNNING
        kill_switch.triggers.clear()

    def tearDown(self):
        kill_switch.state = GlobalTradingState.RUNNING
        kill_switch.triggers.clear()
        durable_execution_manager.base_dir = self.orig_exec_dir
        durable_protection_manager.base_dir = self.orig_prot_dir
        if self._had_data_dir:
            paper_trader.DATA_DIR = self.orig_data_dir
        elif hasattr(paper_trader, "DATA_DIR"):
            delattr(paper_trader, "DATA_DIR")
        shutil.rmtree(self.temp_dir, ignore_errors=True)

    @staticmethod
    def _fresh_pctx(exchange="binance", symbol="BTC/USDT", market_type="futures", account_id="primary", tick="0.10", step="0.001"):
        return MarketPrecisionContext(
            exchange=exchange,
            symbol=symbol,
            market_type=market_type,
            account_id=account_id,
            tick_size=Decimal(tick),
            step_size=Decimal(step),
            retrieved_at=datetime.now(timezone.utc).isoformat(),
            metadata_version="p9_5_v1",
        )

    @staticmethod
    def _complete_live_state(ex_name, positions, orders, environment="testnet"):
        now = datetime.now(timezone.utc)
        p_res = ExchangeFetchResult(
            success=True, status=FetchStatus.SUCCESS, data=positions,
            exchange=ex_name, environment=environment, market_type="futures", account_id="primary",
            snapshot_coverage=build_complete_snapshot_coverage(
                ex_name, "futures", environment, "primary", snapshot_kind="positions", fetched_at=now
            ),
            fetched_at=now,
        )
        o_res = ExchangeFetchResult(
            success=True, status=FetchStatus.SUCCESS, data=orders,
            exchange=ex_name, environment=environment, market_type="futures", account_id="primary",
            snapshot_coverage=build_complete_snapshot_coverage(
                ex_name, "futures", environment, "primary", snapshot_kind="open_orders", fetched_at=now
            ),
            fetched_at=now,
        )
        return ExchangeLiveState(
            pos_map={ex_name: positions},
            ord_map={ex_name: orders},
            fetch_results={ex_name: {"positions": p_res, "orders": o_res}},
            is_verified=True,
        )


# ==============================================================================
# SEC 4.3 — BYBIT closeOnTrigger MUST NOT MEAN FULL POSITION PROTECTION (10 TESTS)
# ==============================================================================
class TestPhase95BybitCloseOnTrigger(Phase95BaseTest):
    def _bybit_pos(self, side="LONG", qty=0.5, idx=1):
        return ExchangePosition(
            symbol="BTC/USDT", side=side, quantity=qty, entry_price=50000.0,
            exchange="bybit", environment="testnet", account_id="primary",
            market_type="futures", position_idx=idx, position_mode="hedge",
            metadata_provenance="exchange_api", fetched_at=datetime.now(timezone.utc),
        )

    def _raw_bybit_order(self, side="Sell", qty="0.1", stop_order_type="StopLoss", trig="48000", idx=1, tdir=2, cot=True, tpsl_mode=None):
        info = {
            "orderId": "by_101", "orderLinkId": "CID_BY_COT", "orderType": "Market",
            "stopOrderType": stop_order_type, "positionIdx": idx, "triggerPrice": trig,
            "triggerDirection": tdir, "reduceOnly": True, "closeOnTrigger": cot,
            "orderStatus": "Untriggered", "qty": qty,
        }
        if tpsl_mode is not None:
            info["tpslMode"] = tpsl_mode
        return {
            "id": "by_101", "symbol": "BTC/USDT", "type": "market", "side": side.lower(),
            "amount": float(qty), "triggerPrice": float(trig), "status": "open",
            "clientOrderId": "CID_BY_COT", "info": info,
        }

    def test_s4_01_reproduction_long_partial_sl_with_close_on_trigger_fails(self):
        raw = self._raw_bybit_order(side="Sell", qty="0.1", idx=1, tdir=2, cot=True)
        parsed = multi_exchange_trader.BybitConditionalOrderAdapter.parse_order_dict(raw)
        self.assertFalse(parsed.close_position)
        self.assertFalse(parsed.close_all_verified)
        self.assertTrue(parsed.close_on_trigger)
        res = multi_exchange_trader.verify_position_protection(
            exchange_name="bybit", symbol="BTC/USDT", expected_side="LONG",
            expected_quantity=0.5, require_sl=True, require_tp=False,
            matched_pos=self._bybit_pos("LONG", 0.5, 1), open_orders=[parsed],
            orders_snapshot_complete=True, orders_fetched_at=datetime.now(timezone.utc),
            position_mode="hedge", position_index=1, step_size="0.001",
        )
        self.assertEqual(res.status, "FAIL")
        self.assertIn("QUANTITY_UNDERCOVERED", res.reason_codes)

    def test_s4_02_reproduction_short_partial_sl_with_close_on_trigger_fails(self):
        raw = self._raw_bybit_order(side="Buy", qty="0.1", trig="52000", idx=2, tdir=1, cot=True)
        parsed = multi_exchange_trader.BybitConditionalOrderAdapter.parse_order_dict(raw)
        res = multi_exchange_trader.verify_position_protection(
            exchange_name="bybit", symbol="BTC/USDT", expected_side="SHORT",
            expected_quantity=0.5, require_sl=True, require_tp=False,
            matched_pos=self._bybit_pos("SHORT", 0.5, 2), open_orders=[parsed],
            orders_snapshot_complete=True, orders_fetched_at=datetime.now(timezone.utc),
            position_mode="hedge", position_index=2, step_size="0.001",
        )
        self.assertEqual(res.status, "FAIL")
        self.assertIn("QUANTITY_UNDERCOVERED", res.reason_codes)

    def test_s4_03_full_quantity_sl_with_close_on_trigger_passes(self):
        raw = self._raw_bybit_order(side="Sell", qty="0.5", idx=1, tdir=2, cot=True)
        parsed = multi_exchange_trader.BybitConditionalOrderAdapter.parse_order_dict(raw)
        res = multi_exchange_trader.verify_position_protection(
            exchange_name="bybit", symbol="BTC/USDT", expected_side="LONG",
            expected_quantity=0.5, require_sl=True, require_tp=False,
            matched_pos=self._bybit_pos("LONG", 0.5, 1), open_orders=[parsed],
            orders_snapshot_complete=True, orders_fetched_at=datetime.now(timezone.utc),
            position_mode="hedge", position_index=1, step_size="0.001",
        )
        self.assertEqual(res.status, "PASS")
        self.assertTrue(res.is_protected)

    def test_s4_04_close_on_trigger_flag_alone_never_bypasses_quantity_verification(self):
        ord_cot = ExchangeOrder(
            id="by_cot", symbol="BTC/USDT", type="stop_market", side="SELL", amount=0.25,
            stop_price=48000.0, trigger_price=48000.0, status="open", exchange="bybit",
            environment="testnet", account_id="primary", position_index=1, position_mode="hedge",
            trigger_direction=2, protection_semantic_type="STOP_LOSS",
            close_on_trigger=True, close_position=False, close_all_verified=False,
        )
        is_ca, _ = is_verified_close_all_order(ord_cot)
        self.assertFalse(is_ca)
        res = multi_exchange_trader.verify_position_protection(
            exchange_name="bybit", symbol="BTC/USDT", expected_side="LONG",
            expected_quantity=0.5, require_sl=True, require_tp=False,
            matched_pos=self._bybit_pos("LONG", 0.5, 1), open_orders=[ord_cot],
            orders_snapshot_complete=True, orders_fetched_at=datetime.now(timezone.utc),
            position_mode="hedge", position_index=1, step_size="0.001",
        )
        self.assertEqual(res.status, "FAIL")

    def test_s4_05_reduce_only_flag_alone_never_bypasses_quantity_verification(self):
        raw = self._raw_bybit_order(side="Sell", qty="0.2", idx=1, tdir=2, cot=False)
        parsed = multi_exchange_trader.BybitConditionalOrderAdapter.parse_order_dict(raw)
        res = multi_exchange_trader.verify_position_protection(
            exchange_name="bybit", symbol="BTC/USDT", expected_side="LONG",
            expected_quantity=0.5, require_sl=True, require_tp=False,
            matched_pos=self._bybit_pos("LONG", 0.5, 1), open_orders=[parsed],
            orders_snapshot_complete=True, orders_fetched_at=datetime.now(timezone.utc),
            position_mode="hedge", position_index=1, step_size="0.001",
        )
        self.assertEqual(res.status, "FAIL")
        self.assertIn("QUANTITY_UNDERCOVERED", res.reason_codes)

    def test_s4_06_verified_binance_close_all_semantics_passes_only_with_complete_fields(self):
        raw_bin = {
            "algoId": "bin_ca_1", "clientAlgoId": "CID_BIN_CA", "algoType": "CONDITIONAL",
            "orderType": "STOP_MARKET", "algoStatus": "NEW", "symbol": "BTC/USDT",
            "side": "SELL", "positionSide": "LONG", "triggerPrice": "48000",
            "closePosition": True, "reduceOnly": False,
        }
        parsed = multi_exchange_trader.BinanceFuturesAlgoAdapter.parse_order_dict(
            raw_bin, position_mode="hedge"
        )
        self.assertTrue(parsed.parse_verified)
        self.assertTrue(parsed.close_position)
        self.assertTrue(parsed.close_all_verified)
        res = multi_exchange_trader.verify_position_protection(
            exchange_name="binance", symbol="BTC/USDT", expected_side="LONG",
            expected_quantity=0.5, require_sl=True, require_tp=False,
            matched_pos=ExchangePosition(
                symbol="BTC/USDT", side="LONG", quantity=0.5, entry_price=50000.0,
                exchange="binance", position_mode="hedge", fetched_at=datetime.now(timezone.utc),
            ),
            open_orders=[parsed], position_mode="hedge",
            orders_snapshot_complete=True, orders_fetched_at=datetime.now(timezone.utc),
        )
        self.assertEqual(res.status, "PASS")

    def test_s4_07_missing_quantity_with_close_on_trigger_unverified(self):
        raw = self._raw_bybit_order(side="Sell", qty="0.1", idx=1, tdir=2, cot=True)
        del raw["amount"]
        del raw["info"]["qty"]
        parsed = multi_exchange_trader.BybitConditionalOrderAdapter.parse_order_dict(raw)
        self.assertFalse(parsed.parse_verified)
        self.assertIn("MISSING_QUANTITY", parsed.parse_errors)
        res = multi_exchange_trader.verify_position_protection(
            exchange_name="bybit", symbol="BTC/USDT", expected_side="LONG",
            expected_quantity=0.5, require_sl=True, require_tp=False,
            matched_pos=self._bybit_pos("LONG", 0.5, 1), open_orders=[parsed],
            orders_snapshot_complete=True, orders_fetched_at=datetime.now(timezone.utc),
            position_mode="hedge", position_index=1,
        )
        self.assertEqual(res.status, "UNVERIFIED")

    def test_s4_08_contradictory_close_all_metadata_unverified(self):
        ord_bad = ExchangeOrder(
            id="bad_ca", symbol="BTC/USDT", type="stop_market", side="SELL", amount=0.1,
            stop_price=48000.0, trigger_price=48000.0, status="open", exchange="bybit",
            position_index=1, trigger_direction=2, protection_semantic_type="STOP_LOSS",
            close_position=True, close_on_trigger=False, close_all_verified=True,
            raw_data={"info": {"tpslMode": "Partial"}},
        )
        is_ca, reason = is_verified_close_all_order(ord_bad)
        self.assertFalse(is_ca)
        self.assertIn("INVALID_BYBIT_CLOSE_ALL_SEMANTICS", reason)

    def test_s4_09_reconciliation_and_verifier_share_close_on_trigger_semantics(self):
        raw = self._raw_bybit_order(side="Sell", qty="0.1", idx=1, tdir=2, cot=True)
        parsed = multi_exchange_trader.BybitConditionalOrderAdapter.parse_order_dict(raw)
        pi = ProtectionIntent(
            protection_intent_id="pi_cot", parent_execution_intent_id="P_COT",
            exchange="bybit", environment="testnet", account_id="primary", market_type="futures",
            symbol="BTC/USDT", position_side="LONG", position_index=1, position_mode="hedge",
            protection_type="STOP_LOSS", client_order_id="CID_BY_COT", exchange_order_id="by_101",
            expected_quantity=Decimal("0.5"), trigger_price=Decimal("48000"), limit_price=None,
            tick_size=Decimal("0.10"), step_size=Decimal("0.001"),
            precision_context=self._fresh_pctx("bybit").to_dict(),
        )
        rec = CrashRecoveryManager._reconcile_protection_intent_against_open_orders(
            pi, [parsed], Decimal("0.5"), fetched_at=datetime.now(timezone.utc), snapshot_complete=True
        )
        self.assertEqual(rec.presence_state, OrderPresenceState.ORDER_PRESENT_UNVERIFIABLE)
        self.assertFalse(rec.is_valid_protection)

    def test_s4_10_startup_resume_rejects_under_covered_close_on_trigger(self):
        raw = self._raw_bybit_order(side="Sell", qty="0.1", idx=1, tdir=2, cot=True)
        parsed = multi_exchange_trader.BybitConditionalOrderAdapter.parse_order_dict(raw)
        pos = self._bybit_pos("LONG", 0.5, 1)
        local_p = [{"symbol": "BTC/USDT", "exchange": "bybit", "side": "LONG", "quantity": 0.5, "entry_price": 50000.0, "status": "OPEN", "stop_loss": 48000.0}]
        state = self._complete_live_state("bybit", [pos], [parsed])
        with patch("exchange_reconciliation.fetch_live_exchange_state", return_value=state), \
             patch("multi_exchange_trader.check_all_testnet_balances", return_value={"bybit": {"success": True}}):
            ok, reason = verify_all_healthy_for_resume(local_positions=local_p)
        self.assertFalse(ok)
        self.assertTrue("QUANTITY_UNDERCOVERED" in reason or "FAIL" in reason or "Stop Loss" in reason or "bảo vệ" in reason, reason)


# ==============================================================================
# SEC 5.3 — AUTHORITATIVE BINANCE / BYBIT POSITION MODE (12 TESTS)
# ==============================================================================
class TestPhase95PositionModeAuthority(Phase95BaseTest):
    def test_s5_01_binance_hedge_long_matching_passes(self):
        pos = ExchangePosition(symbol="BTC/USDT", side="LONG", quantity=0.5, exchange="binance", position_mode="hedge", fetched_at=datetime.now(timezone.utc))
        ord_l = ExchangeOrder(id="b1", symbol="BTC/USDT", type="stop_market", side="SELL", amount=0.5, stop_price=48000.0, status="open", exchange="binance", position_side="LONG")
        res = multi_exchange_trader.verify_position_protection(
            "binance", "BTC/USDT", "LONG", 0.5, require_sl=True, require_tp=False,
            matched_pos=pos, open_orders=[ord_l], position_mode="hedge",
            orders_snapshot_complete=True, orders_fetched_at=datetime.now(timezone.utc),
        )
        self.assertEqual(res.status, "PASS")

    def test_s5_02_binance_hedge_short_matching_passes(self):
        pos = ExchangePosition(symbol="BTC/USDT", side="SHORT", quantity=0.5, exchange="binance", position_mode="hedge", fetched_at=datetime.now(timezone.utc))
        ord_s = ExchangeOrder(id="b2", symbol="BTC/USDT", type="stop_market", side="BUY", amount=0.5, stop_price=52000.0, status="open", exchange="binance", position_side="SHORT")
        res = multi_exchange_trader.verify_position_protection(
            "binance", "BTC/USDT", "SHORT", 0.5, require_sl=True, require_tp=False,
            matched_pos=pos, open_orders=[ord_s], position_mode="hedge",
            orders_snapshot_complete=True, orders_fetched_at=datetime.now(timezone.utc),
        )
        self.assertEqual(res.status, "PASS")

    def test_s5_03_binance_hedge_long_with_short_order_fails(self):
        pos = ExchangePosition(symbol="BTC/USDT", side="LONG", quantity=0.5, exchange="binance", position_mode="hedge", fetched_at=datetime.now(timezone.utc))
        ord_s = ExchangeOrder(id="b3", symbol="BTC/USDT", type="stop_market", side="SELL", amount=0.5, stop_price=48000.0, status="open", exchange="binance", position_side="SHORT")
        res = multi_exchange_trader.verify_position_protection(
            "binance", "BTC/USDT", "LONG", 0.5, require_sl=True, require_tp=False,
            matched_pos=pos, open_orders=[ord_s], position_mode="hedge",
            orders_snapshot_complete=True, orders_fetched_at=datetime.now(timezone.utc),
        )
        self.assertEqual(res.status, "FAIL")

    def test_s5_04_binance_hedge_short_with_long_order_fails(self):
        pos = ExchangePosition(symbol="BTC/USDT", side="SHORT", quantity=0.5, exchange="binance", position_mode="hedge", fetched_at=datetime.now(timezone.utc))
        ord_l = ExchangeOrder(id="b4", symbol="BTC/USDT", type="stop_market", side="BUY", amount=0.5, stop_price=52000.0, status="open", exchange="binance", position_side="LONG")
        res = multi_exchange_trader.verify_position_protection(
            "binance", "BTC/USDT", "SHORT", 0.5, require_sl=True, require_tp=False,
            matched_pos=pos, open_orders=[ord_l], position_mode="hedge",
            orders_snapshot_complete=True, orders_fetched_at=datetime.now(timezone.utc),
        )
        self.assertEqual(res.status, "FAIL")

    def test_s5_05_binance_hedge_missing_position_side_fails(self):
        pos = ExchangePosition(symbol="BTC/USDT", side="LONG", quantity=0.5, exchange="binance", position_mode="hedge")
        ord_none = ExchangeOrder(id="b5", symbol="BTC/USDT", type="stop_market", side="SELL", amount=0.5, stop_price=48000.0, status="open", exchange="binance", position_side=None)
        res = multi_exchange_trader.verify_position_protection(
            "binance", "BTC/USDT", "LONG", 0.5, require_sl=True, require_tp=False,
            matched_pos=pos, open_orders=[ord_none], position_mode="hedge",
            orders_snapshot_complete=True, orders_fetched_at=datetime.now(timezone.utc),
        )
        self.assertFalse(res.is_protected)

    def test_s5_06_binance_algo_complete_except_unknown_position_mode_unverified(self):
        raw = {
            "algoId": "a_pm1", "clientAlgoId": "CID_PM1", "algoType": "CONDITIONAL",
            "orderType": "STOP_MARKET", "algoStatus": "NEW", "symbol": "BTC/USDT",
            "side": "SELL", "origQty": "0.5", "triggerPrice": "48000", "reduceOnly": True,
        }
        parsed = multi_exchange_trader.BinanceFuturesAlgoAdapter.parse_order_dict(raw, position_mode="unknown")
        self.assertFalse(parsed.parse_verified)
        self.assertIn("UNKNOWN_POSITION_MODE", parsed.parse_errors)

    def test_s5_07_reproduction_missing_position_mode_never_defaults_one_way(self):
        pos = ExchangePosition(symbol="BTC/USDT", side="LONG", quantity=0.5, entry_price=50000.0, exchange="binance", fetched_at=datetime.now(timezone.utc))
        sl_no_ps = ExchangeOrder(id="b_no_ps", symbol="BTC/USDT", type="stop_market", side="SELL", amount=0.5, stop_price=48000.0, status="open", exchange="binance", position_side=None)
        res = multi_exchange_trader.verify_position_protection(
            "binance", "BTC/USDT", "LONG", 0.5, require_sl=True, require_tp=False,
            matched_pos=pos, open_orders=[sl_no_ps],
            orders_snapshot_complete=True, orders_fetched_at=datetime.now(timezone.utc),
        )
        self.assertEqual(res.status, "UNVERIFIED")
        self.assertIn("UNKNOWN_POSITION_MODE", res.reason_codes)

    def test_s5_08_binance_one_way_validated_both_passes(self):
        raw = {
            "algoId": "a_ow", "clientAlgoId": "CID_OW", "algoType": "CONDITIONAL",
            "orderType": "STOP_MARKET", "algoStatus": "NEW", "symbol": "BTC/USDT",
            "side": "SELL", "positionSide": "BOTH", "origQty": "0.5", "triggerPrice": "48000", "reduceOnly": True,
        }
        parsed = multi_exchange_trader.BinanceFuturesAlgoAdapter.parse_order_dict(raw, position_mode="one_way")
        self.assertTrue(parsed.parse_verified)
        pos = ExchangePosition(symbol="BTC/USDT", side="LONG", quantity=0.5, exchange="binance", position_mode="one_way", fetched_at=datetime.now(timezone.utc))
        res = multi_exchange_trader.verify_position_protection(
            "binance", "BTC/USDT", "LONG", 0.5, require_sl=True, require_tp=False,
            matched_pos=pos, open_orders=[parsed], position_mode="one_way",
            orders_snapshot_complete=True, orders_fetched_at=datetime.now(timezone.utc),
        )
        self.assertEqual(res.status, "PASS")

    def test_s5_09_binance_one_way_contradictory_position_side_fails(self):
        raw = {
            "algoId": "a_ow_bad", "clientAlgoId": "CID_OW_B", "algoType": "CONDITIONAL",
            "orderType": "STOP_MARKET", "algoStatus": "NEW", "symbol": "BTC/USDT",
            "side": "SELL", "positionSide": "SHORT", "origQty": "0.5", "triggerPrice": "48000", "reduceOnly": True,
        }
        parsed = multi_exchange_trader.BinanceFuturesAlgoAdapter.parse_order_dict(raw, position_mode="one_way")
        self.assertFalse(parsed.parse_verified)
        self.assertTrue(any("ONE_WAY_MODE_REJECTS_HEDGE_POSITION_SIDE" in e for e in parsed.parse_errors))

    def test_s5_10_execute_live_exchange_trade_fails_closed_when_mode_unavailable(self):
        fake_bin = Phase95BinanceFakeExchange(position_mode="hedge")
        del fake_bin.position_mode
        fake_bin.position_mode_unavailable = True
        with patch("multi_exchange_trader.get_exchange_client", return_value=fake_bin):
            trade = paper_trader.execute_live_exchange_trade(
                exchange_name="binance", symbol="BTC/USDT", side="LONG",
                quantity=0.1, stop_loss=48000.0, take_profit=54000.0,
                environment="testnet", entry_price_hint=50000.0,
            )
        self.assertIsNotNone(trade)
        self.assertEqual(trade["status"], PositionLifecycleState.RECOVERY_REQUIRED.value)
        self.assertFalse(trade["is_protected"])
        self.assertEqual(fake_bin.sl_submissions, 0)
        self.assertEqual(kill_switch.state, GlobalTradingState.RECOVERY_REQUIRED)

    def test_s5_11_startup_resume_rejects_unknown_position_mode(self):
        pos = ExchangePosition(symbol="BTC/USDT", side="LONG", quantity=0.5, entry_price=50000.0, exchange="binance", position_mode=None, stop_loss=48000.0, take_profit=54000.0)
        sl = ExchangeOrder(id="s5_11", symbol="BTC/USDT", type="stop_market", side="SELL", amount=0.5, stop_price=48000.0, status="open", exchange="binance", position_side=None)
        local_p = [{"symbol": "BTC/USDT", "exchange": "binance", "side": "LONG", "quantity": 0.5, "entry_price": 50000.0, "status": "OPEN", "stop_loss": 48000.0}]
        state = self._complete_live_state("binance", [pos], [sl])
        with patch("exchange_reconciliation.fetch_live_exchange_state", return_value=state), \
             patch("multi_exchange_trader.check_all_testnet_balances", return_value={"binance": {"success": True}}):
            ok, reason = verify_all_healthy_for_resume(local_positions=local_p)
        self.assertFalse(ok)
        self.assertTrue("UNKNOWN_POSITION_MODE" in reason or "UNKNOWN_OR_MISSING_BINANCE_POSITION_MODE" in reason, reason)

    def test_s5_12_fetch_exchange_open_orders_propagates_authoritative_mode(self):
        fake_bin = Phase95BinanceFakeExchange(position_mode="hedge")
        fake_bin.seed_position("BTC/USDT", "LONG", "0.5")
        fake_bin.algo_open_orders["a_no_ps"] = {
            "algoId": "a_no_ps", "clientAlgoId": "CID_NPS", "algoType": "CONDITIONAL",
            "orderType": "STOP_MARKET", "algoStatus": "NEW", "symbol": "BTC/USDT",
            "side": "SELL", "origQty": "0.5", "triggerPrice": "48000", "reduceOnly": True,
        }
        with patch("multi_exchange_trader.get_exchange_client", return_value=fake_bin):
            ord_res = multi_exchange_trader.fetch_exchange_open_orders("binance", "BTC/USDT", environment="testnet")
            self.assertTrue(ord_res.success)
            self.assertEqual(len(ord_res.data), 1)
            self.assertFalse(ord_res.data[0].parse_verified)
            self.assertIn("MISSING_OR_INVALID_HEDGE_POSITION_SIDE", ord_res.data[0].parse_errors)
            vp = multi_exchange_trader.verify_position_protection(
                "binance", "BTC/USDT", "LONG", 0.5, require_sl=True, require_tp=False,
                open_orders=ord_res.data,
                matched_pos=ExchangePosition(symbol="BTC/USDT", side="LONG", quantity=0.5, exchange="binance", position_mode="hedge"),
                position_mode="hedge",
            )
            self.assertEqual(vp.status, "UNVERIFIED")


# ==============================================================================
# SEC 6.3 — BYBIT SL VS TP SEMANTIC CLASSIFICATION (10 TESTS)
# ==============================================================================
class TestPhase95BybitProtectionSemantics(Phase95BaseTest):
    def _bybit_pos(self, side="LONG"):
        return ExchangePosition(
            symbol="BTC/USDT", side=side, quantity=0.5, entry_price=50000.0,
            exchange="bybit", environment="testnet", account_id="primary",
            market_type="futures", position_idx=1 if side == "LONG" else 2,
            position_mode="hedge", fetched_at=datetime.now(timezone.utc),
        )

    def _raw(self, side="Sell", sot="TakeProfit", otype="market", trig="55000", tdir=1, idx=1):
        return {
            "id": "by_sem_1", "symbol": "BTC/USDT", "type": otype, "side": side.lower(),
            "amount": 0.5, "triggerPrice": float(trig), "status": "open",
            "clientOrderId": "CID_SEM",
            "info": {
                "orderId": "by_sem_1", "orderLinkId": "CID_SEM", "orderType": otype.capitalize(),
                "stopOrderType": sot, "positionIdx": idx, "triggerPrice": trig,
                "triggerDirection": tdir, "reduceOnly": True, "orderStatus": "Untriggered", "qty": "0.5",
            },
        }

    def test_s6_01_reproduction_tp_with_type_market_cannot_satisfy_sl(self):
        parsed = multi_exchange_trader.BybitConditionalOrderAdapter.parse_order_dict(
            self._raw(side="Sell", sot="TakeProfit", otype="market", trig="55000", tdir=1, idx=1)
        )
        self.assertTrue(parsed.parse_verified)
        self.assertEqual(parsed.execution_type, "market")
        self.assertEqual(parsed.protection_semantic_type, "TAKE_PROFIT")
        res = multi_exchange_trader.verify_position_protection(
            "bybit", "BTC/USDT", "LONG", 0.5, require_sl=True, require_tp=False,
            matched_pos=self._bybit_pos("LONG"), open_orders=[parsed],
            orders_snapshot_complete=True, orders_fetched_at=datetime.now(timezone.utc),
            position_mode="hedge", position_index=1,
        )
        self.assertEqual(res.status, "FAIL")
        self.assertIn("MISSING_SL", res.reason_codes)

    def test_s6_02_stoploss_with_type_market_satisfies_sl(self):
        parsed = multi_exchange_trader.BybitConditionalOrderAdapter.parse_order_dict(
            self._raw(side="Sell", sot="StopLoss", otype="market", trig="48000", tdir=2, idx=1)
        )
        self.assertEqual(parsed.protection_semantic_type, "STOP_LOSS")
        res = multi_exchange_trader.verify_position_protection(
            "bybit", "BTC/USDT", "LONG", 0.5, require_sl=True, require_tp=False,
            matched_pos=self._bybit_pos("LONG"), open_orders=[parsed],
            orders_snapshot_complete=True, orders_fetched_at=datetime.now(timezone.utc),
            position_mode="hedge", position_index=1,
        )
        self.assertEqual(res.status, "PASS")

    def test_s6_03_tp_only_position_fails_require_sl(self):
        tp = multi_exchange_trader.BybitConditionalOrderAdapter.parse_order_dict(
            self._raw(side="Sell", sot="TakeProfit", otype="limit", trig="55000", tdir=1, idx=1)
        )
        res = multi_exchange_trader.verify_position_protection(
            "bybit", "BTC/USDT", "LONG", 0.5, require_sl=True, require_tp=True,
            matched_pos=self._bybit_pos("LONG"), open_orders=[tp],
            orders_snapshot_complete=True, orders_fetched_at=datetime.now(timezone.utc),
            position_mode="hedge", position_index=1,
        )
        self.assertEqual(res.status, "FAIL")
        self.assertTrue(res.take_profit_verified)
        self.assertFalse(res.stop_loss_verified)

    def test_s6_04_sl_only_position_fails_require_tp(self):
        sl = multi_exchange_trader.BybitConditionalOrderAdapter.parse_order_dict(
            self._raw(side="Sell", sot="StopLoss", otype="market", trig="48000", tdir=2, idx=1)
        )
        res = multi_exchange_trader.verify_position_protection(
            "bybit", "BTC/USDT", "LONG", 0.5, require_sl=True, require_tp=True,
            matched_pos=self._bybit_pos("LONG"), open_orders=[sl],
            orders_snapshot_complete=True, orders_fetched_at=datetime.now(timezone.utc),
            position_mode="hedge", position_index=1,
        )
        self.assertEqual(res.status, "FAIL")
        self.assertTrue(res.stop_loss_verified)
        self.assertFalse(res.take_profit_verified)

    def test_s6_05_missing_stop_order_type_with_market_is_unverified(self):
        raw = self._raw(side="Sell", sot="StopLoss", otype="market", trig="48000", tdir=2, idx=1)
        del raw["info"]["stopOrderType"]
        parsed = multi_exchange_trader.BybitConditionalOrderAdapter.parse_order_dict(raw)
        self.assertFalse(parsed.parse_verified)
        self.assertEqual(parsed.protection_semantic_type, "UNVERIFIED")
        self.assertIn("MISSING_BYBIT_STOP_ORDER_TYPE", parsed.parse_errors)

    def test_s6_06_unknown_stop_order_type_is_unverified(self):
        raw = self._raw(side="Sell", sot="BidirectionalAlienTrigger", otype="market", trig="48000", tdir=2, idx=1)
        parsed = multi_exchange_trader.BybitConditionalOrderAdapter.parse_order_dict(raw)
        self.assertFalse(parsed.parse_verified)
        self.assertEqual(parsed.protection_semantic_type, "UNVERIFIED")
        self.assertTrue(any("UNKNOWN_STOP_ORDER_TYPE" in e for e in parsed.parse_errors))

    def test_s6_07_conflicting_normalized_and_stop_order_type_unverified(self):
        raw = self._raw(side="Sell", sot="TakeProfit", otype="stop_market", trig="55000", tdir=1, idx=1)
        parsed = multi_exchange_trader.BybitConditionalOrderAdapter.parse_order_dict(raw)
        self.assertFalse(parsed.parse_verified)
        self.assertEqual(parsed.protection_semantic_type, "UNVERIFIED")
        self.assertTrue(any("CONFLICTING_PROTECTION_SEMANTIC_TYPE" in e for e in parsed.parse_errors))

    def test_s6_08_correct_sl_and_tp_classified_independently(self):
        sl = multi_exchange_trader.BybitConditionalOrderAdapter.parse_order_dict(
            self._raw(side="Sell", sot="StopLoss", otype="market", trig="48000", tdir=2, idx=1)
        )
        r_tp = self._raw(side="Sell", sot="TakeProfit", otype="market", trig="55000", tdir=1, idx=1)
        r_tp["id"] = "by_sem_2"
        r_tp["info"]["orderId"] = "by_sem_2"
        tp = multi_exchange_trader.BybitConditionalOrderAdapter.parse_order_dict(r_tp)
        res = multi_exchange_trader.verify_position_protection(
            "bybit", "BTC/USDT", "LONG", 0.5, require_sl=True, require_tp=True,
            matched_pos=self._bybit_pos("LONG"), open_orders=[sl, tp],
            orders_snapshot_complete=True, orders_fetched_at=datetime.now(timezone.utc),
            position_mode="hedge", position_index=1,
        )
        self.assertEqual(res.status, "PASS")
        self.assertTrue(res.stop_loss_verified)
        self.assertTrue(res.take_profit_verified)

    def test_s6_09_execution_type_does_not_overwrite_protection_semantic_type(self):
        ord_amb = ExchangeOrder(
            id="amb_1", symbol="BTC/USDT", type="market", execution_type="market",
            side="SELL", amount=0.5, stop_price=48000.0, trigger_price=48000.0, status="open",
            exchange="bybit", position_index=1, trigger_direction=2,
        )
        sem, err = classify_protective_order_semantics(ord_amb)
        self.assertEqual(sem, "UNVERIFIED")
        self.assertIsNotNone(err)

    def test_s6_10_startup_verification_uses_semantic_type_not_trigger_presence(self):
        tp_only = multi_exchange_trader.BybitConditionalOrderAdapter.parse_order_dict(
            self._raw(side="Sell", sot="TakeProfit", otype="market", trig="55000", tdir=1, idx=1)
        )
        state = self._complete_live_state("bybit", [self._bybit_pos("LONG")], [tp_only])
        with patch("exchange_reconciliation.fetch_live_exchange_state", return_value=state), \
             patch("multi_exchange_trader.check_all_testnet_balances", return_value={"bybit": {"success": True}}):
            ok, reason = verify_all_healthy_for_resume(local_positions=[])
        self.assertFalse(ok)


# ==============================================================================
# SEC 7.3 — BYBIT triggerDirection VERIFICATION (12 TESTS)
# ==============================================================================
class TestPhase95BybitTriggerDirection(Phase95BaseTest):
    def _by_ord(self, pos_side, prot_type, tdir, trig=48000.0):
        idx = 1 if pos_side == "LONG" else 2
        side = "SELL" if pos_side == "LONG" else "BUY"
        return ExchangeOrder(
            id="by_td", symbol="BTC/USDT",
            type="stop_market" if prot_type == "STOP_LOSS" else "take_profit_market",
            protection_semantic_type=prot_type,
            side=side, amount=0.5, stop_price=trig, trigger_price=trig,
            status="open", exchange="bybit", environment="testnet", account_id="primary",
            position_index=idx, position_mode="hedge", trigger_direction=tdir,
            is_reduce_only=True,
        )

    def test_s7_01_long_sl_dir_2_passes(self):
        pos = ExchangePosition(symbol="BTC/USDT", side="LONG", quantity=0.5, exchange="bybit", position_idx=1, position_mode="hedge", fetched_at=datetime.now(timezone.utc))
        res = multi_exchange_trader.verify_position_protection("bybit", "BTC/USDT", "LONG", 0.5, True, False, open_orders=[self._by_ord("LONG", "STOP_LOSS", 2)], orders_snapshot_complete=True, orders_fetched_at=datetime.now(timezone.utc), matched_pos=pos, position_mode="hedge", position_index=1)
        self.assertEqual(res.status, "PASS")

    def test_s7_02_long_sl_dir_1_fails(self):
        ok, code, _ = validate_bybit_trigger_direction(self._by_ord("LONG", "STOP_LOSS", 1), "LONG", "STOP_LOSS", require_direction=True)
        self.assertFalse(ok)
        self.assertTrue(code.startswith("TRIGGER_DIRECTION_MISMATCH"), code)

    def test_s7_03_short_sl_dir_1_passes(self):
        pos = ExchangePosition(symbol="BTC/USDT", side="SHORT", quantity=0.5, exchange="bybit", position_idx=2, position_mode="hedge", fetched_at=datetime.now(timezone.utc))
        res = multi_exchange_trader.verify_position_protection("bybit", "BTC/USDT", "SHORT", 0.5, True, False, open_orders=[self._by_ord("SHORT", "STOP_LOSS", 1, 52000.0)], orders_snapshot_complete=True, orders_fetched_at=datetime.now(timezone.utc), matched_pos=pos, position_mode="hedge", position_index=2)
        self.assertEqual(res.status, "PASS")

    def test_s7_04_short_sl_dir_2_fails(self):
        ok, code, _ = validate_bybit_trigger_direction(self._by_ord("SHORT", "STOP_LOSS", 2, 52000.0), "SHORT", "STOP_LOSS", require_direction=True)
        self.assertFalse(ok)
        self.assertTrue(code.startswith("TRIGGER_DIRECTION_MISMATCH"), code)

    def test_s7_05_long_tp_dir_1_passes(self):
        pos = ExchangePosition(symbol="BTC/USDT", side="LONG", quantity=0.5, exchange="bybit", position_idx=1, position_mode="hedge", fetched_at=datetime.now(timezone.utc))
        res = multi_exchange_trader.verify_position_protection("bybit", "BTC/USDT", "LONG", 0.5, False, True, open_orders=[self._by_ord("LONG", "TAKE_PROFIT", 1, 55000.0)], orders_snapshot_complete=True, orders_fetched_at=datetime.now(timezone.utc), matched_pos=pos, position_mode="hedge", position_index=1)
        self.assertEqual(res.status, "PASS")

    def test_s7_06_long_tp_dir_2_fails(self):
        ok, code, _ = validate_bybit_trigger_direction(self._by_ord("LONG", "TAKE_PROFIT", 2, 55000.0), "LONG", "TAKE_PROFIT", require_direction=True)
        self.assertFalse(ok)
        self.assertTrue(code.startswith("TRIGGER_DIRECTION_MISMATCH"), code)

    def test_s7_07_short_tp_dir_2_passes(self):
        pos = ExchangePosition(symbol="BTC/USDT", side="SHORT", quantity=0.5, exchange="bybit", position_idx=2, position_mode="hedge", fetched_at=datetime.now(timezone.utc))
        res = multi_exchange_trader.verify_position_protection("bybit", "BTC/USDT", "SHORT", 0.5, False, True, open_orders=[self._by_ord("SHORT", "TAKE_PROFIT", 2, 45000.0)], orders_snapshot_complete=True, orders_fetched_at=datetime.now(timezone.utc), matched_pos=pos, position_mode="hedge", position_index=2)
        self.assertEqual(res.status, "PASS")

    def test_s7_08_short_tp_dir_1_fails(self):
        ok, code, _ = validate_bybit_trigger_direction(self._by_ord("SHORT", "TAKE_PROFIT", 1, 45000.0), "SHORT", "TAKE_PROFIT", require_direction=True)
        self.assertFalse(ok)
        self.assertTrue(code.startswith("TRIGGER_DIRECTION_MISMATCH"), code)

    def test_s7_09_missing_trigger_direction_is_unverified_in_parser_and_verifier(self):
        raw = {
            "id": "by_notd", "symbol": "BTC/USDT", "type": "market", "side": "sell",
            "amount": 0.5, "triggerPrice": 48000.0, "status": "open",
            "info": {"orderId": "by_notd", "orderLinkId": "CID_NTD", "orderType": "Market", "stopOrderType": "StopLoss", "positionIdx": 1, "triggerPrice": "48000", "orderStatus": "Untriggered", "qty": "0.5"},
        }
        parsed = multi_exchange_trader.BybitConditionalOrderAdapter.parse_order_dict(raw)
        self.assertFalse(parsed.parse_verified)
        self.assertIn("MISSING_BYBIT_TRIGGER_DIRECTION", parsed.parse_errors)
        ok, code, is_unv = validate_bybit_trigger_direction(self._by_ord("LONG", "STOP_LOSS", None), "LONG", "STOP_LOSS", require_direction=True)
        self.assertFalse(ok)
        self.assertTrue(is_unv)
        self.assertEqual(code, "MISSING_BYBIT_TRIGGER_DIRECTION")

    def test_s7_10_invalid_trigger_direction_unverified(self):
        ok, code, is_unv = validate_bybit_trigger_direction(self._by_ord("LONG", "STOP_LOSS", 9), "LONG", "STOP_LOSS", require_direction=True)
        self.assertFalse(ok)
        self.assertTrue(is_unv)
        self.assertTrue(code.startswith("INVALID_BYBIT_TRIGGER_DIRECTION"), code)

    def test_s7_11_reconciliation_enforces_trigger_direction(self):
        pi = ProtectionIntent(
            protection_intent_id="pi_td", parent_execution_intent_id="P_TD",
            exchange="bybit", environment="testnet", account_id="primary", market_type="futures",
            symbol="BTC/USDT", position_side="LONG", position_index=1, position_mode="hedge",
            protection_type="STOP_LOSS", client_order_id="CID_TD", exchange_order_id="by_td",
            expected_quantity=Decimal("0.5"), trigger_price=Decimal("48000"), limit_price=None,
            precision_context=self._fresh_pctx("bybit").to_dict(),
        )
        o_miss = ExchangeOrder(
            id="by_td", client_order_id="CID_TD", symbol="BTC/USDT", type="stop_market",
            protection_semantic_type="STOP_LOSS", side="SELL", amount=0.5,
            stop_price=48000.0, trigger_price=48000.0, status="open", exchange="bybit",
            environment="testnet", account_id="primary", position_index=1, trigger_direction=None,
            is_reduce_only=True,
        )
        rec = CrashRecoveryManager._reconcile_protection_intent_against_open_orders(
            pi, [o_miss], Decimal("0.5"), fetched_at=datetime.now(timezone.utc), snapshot_complete=True
        )
        self.assertEqual(rec.presence_state, OrderPresenceState.ORDER_PRESENT_UNVERIFIABLE)
        self.assertIn("MISSING_BYBIT_TRIGGER_DIRECTION", rec.reason)

    def test_s7_12_startup_resume_rejects_missing_trigger_direction(self):
        pos = ExchangePosition(symbol="BTC/USDT", side="LONG", quantity=0.5, exchange="bybit", position_idx=1, position_mode="hedge")
        o_miss = ExchangeOrder(
            id="by_td", symbol="BTC/USDT", type="stop_market", protection_semantic_type="STOP_LOSS",
            side="SELL", amount=0.5, stop_price=48000.0, trigger_price=48000.0, status="open",
            exchange="bybit", position_index=1, trigger_direction=None,
        )
        state = self._complete_live_state("bybit", [pos], [o_miss])
        with patch("exchange_reconciliation.fetch_live_exchange_state", return_value=state), \
             patch("multi_exchange_trader.check_all_testnet_balances", return_value={"bybit": {"success": True}}):
            ok, _ = verify_all_healthy_for_resume(local_positions=[])
        self.assertFalse(ok)


# ==============================================================================
# SEC 8.3 — EXCHANGE ORDER ID VS CLIENT ORDER ID CONFLICT HANDLING (10 TESTS)
# ==============================================================================
class TestPhase95OrderIdentityConflict(Phase95BaseTest):
    def _intent(self, oid="123", cid="expected-cid"):
        return ProtectionIntent(
            protection_intent_id="pi_id_1", parent_execution_intent_id="P_ID",
            exchange="binance", environment="testnet", account_id="primary", market_type="futures",
            symbol="BTC/USDT", position_side="LONG", position_index=None, position_mode="hedge",
            protection_type="STOP_LOSS", client_order_id=cid, exchange_order_id=oid,
            expected_quantity=Decimal("0.5"), trigger_price=Decimal("48000"), limit_price=None,
            precision_context=self._fresh_pctx("binance").to_dict(),
        )

    def test_s8_01_reproduction_oid_match_cid_mismatch_is_present_unverifiable(self):
        ord_c = ExchangeOrder(
            id="123", client_order_id="different-cid", symbol="BTC/USDT", type="stop_market",
            side="SELL", amount=0.5, stop_price=48000.0, trigger_price=48000.0, status="open",
            exchange="binance", environment="testnet", account_id="primary", position_side="LONG",
        )
        res = CrashRecoveryManager._reconcile_protection_intent_against_open_orders(
            self._intent("123", "expected-cid"), [ord_c], Decimal("0.5"),
            fetched_at=datetime.now(timezone.utc), snapshot_complete=True,
        )
        self.assertEqual(res.presence_state, OrderPresenceState.ORDER_PRESENT_UNVERIFIABLE)
        self.assertIn("ORDER_IDENTITY_CONFLICT_CLIENT_ID", res.reason)
        self.assertNotEqual(res.presence_state, OrderPresenceState.ORDER_ABSENT_VERIFIED)

    def test_s8_02_cid_match_oid_mismatch_is_present_unverifiable(self):
        ord_c = ExchangeOrder(
            id="999", client_order_id="expected-cid", symbol="BTC/USDT", type="stop_market",
            side="SELL", amount=0.5, stop_price=48000.0, trigger_price=48000.0, status="open",
            exchange="binance", environment="testnet", account_id="primary", position_side="LONG",
        )
        res = CrashRecoveryManager._reconcile_protection_intent_against_open_orders(
            self._intent("123", "expected-cid"), [ord_c], Decimal("0.5"),
            fetched_at=datetime.now(timezone.utc), snapshot_complete=True,
        )
        self.assertEqual(res.presence_state, OrderPresenceState.ORDER_PRESENT_UNVERIFIABLE)
        self.assertIn("ORDER_IDENTITY_CONFLICT_EXCHANGE_ID", res.reason)

    def test_s8_03_oid_match_missing_cid_rejected_no_verification(self):
        ord_no_cid = ExchangeOrder(
            id="123", client_order_id=None, symbol="BTC/USDT", type="stop_market",
            side="SELL", amount=0.5, stop_price=48000.0, trigger_price=48000.0, status="open",
            exchange="binance", environment="testnet", account_id="primary", position_side="LONG",
        )
        res = CrashRecoveryManager._reconcile_protection_intent_against_open_orders(
            self._intent("123", "expected-cid"), [ord_no_cid], Decimal("0.5"),
            fetched_at=datetime.now(timezone.utc), snapshot_complete=True,
        )
        self.assertFalse(res.is_valid_protection)

    def test_s8_04_both_oid_and_cid_match_is_present_verified(self):
        ord_ok = ExchangeOrder(
            id="123", client_order_id="expected-cid", symbol="BTC/USDT", type="stop_market",
            side="SELL", amount=0.5, stop_price=48000.0, trigger_price=48000.0, status="open",
            exchange="binance", environment="testnet", account_id="primary", position_side="LONG",
        )
        res = CrashRecoveryManager._reconcile_protection_intent_against_open_orders(
            self._intent("123", "expected-cid"), [ord_ok], Decimal("0.5"),
            fetched_at=datetime.now(timezone.utc), snapshot_complete=True,
        )
        self.assertEqual(res.presence_state, OrderPresenceState.ORDER_PRESENT_VERIFIED)
        self.assertTrue(res.is_valid_protection)

    def test_s8_05_duplicate_matching_orders_unverifiable_and_triggers_kill_switch(self):
        o1 = ExchangeOrder(id="123", client_order_id="expected-cid", symbol="BTC/USDT", type="stop_market", side="SELL", amount=0.5, stop_price=48000.0, trigger_price=48000.0, status="open", exchange="binance", environment="testnet", account_id="primary", position_side="LONG")
        o2 = ExchangeOrder(id="124", client_order_id="expected-cid", symbol="BTC/USDT", type="stop_market", side="SELL", amount=0.5, stop_price=48000.0, trigger_price=48000.0, status="open", exchange="binance", environment="testnet", account_id="primary", position_side="LONG")
        res = CrashRecoveryManager._reconcile_protection_intent_against_open_orders(
            self._intent(None, "expected-cid"), [o1, o2], Decimal("0.5"),
            fetched_at=datetime.now(timezone.utc), snapshot_complete=True,
        )
        self.assertEqual(res.presence_state, OrderPresenceState.ORDER_PRESENT_UNVERIFIABLE)
        self.assertEqual(kill_switch.state, GlobalTradingState.RECOVERY_REQUIRED)

    def test_s8_06_conflict_plus_clean_order_still_fails_closed(self):
        bad = ExchangeOrder(id="123", client_order_id="different-cid", symbol="BTC/USDT", type="stop_market", side="SELL", amount=0.5, stop_price=48000.0, trigger_price=48000.0, status="open", exchange="binance", environment="testnet", account_id="primary", position_side="LONG")
        good = ExchangeOrder(id="124", client_order_id="expected-cid", symbol="BTC/USDT", type="stop_market", side="SELL", amount=0.5, stop_price=48000.0, trigger_price=48000.0, status="open", exchange="binance", environment="testnet", account_id="primary", position_side="LONG")
        res = CrashRecoveryManager._reconcile_protection_intent_against_open_orders(
            self._intent("123", "expected-cid"), [bad, good], Decimal("0.5"),
            fetched_at=datetime.now(timezone.utc), snapshot_complete=True,
        )
        self.assertEqual(res.presence_state, OrderPresenceState.ORDER_PRESENT_UNVERIFIABLE)

    def test_s8_07_complete_snapshot_without_match_is_absent_verified(self):
        res = CrashRecoveryManager._reconcile_protection_intent_against_open_orders(
            self._intent("123", "expected-cid"), [], Decimal("0.5"),
            fetched_at=datetime.now(timezone.utc), snapshot_complete=True,
        )
        self.assertEqual(res.presence_state, OrderPresenceState.ORDER_ABSENT_VERIFIED)

    def test_s8_08_incomplete_snapshot_never_absent_verified(self):
        res = CrashRecoveryManager._reconcile_protection_intent_against_open_orders(
            self._intent("123", "expected-cid"), [], Decimal("0.5"),
            fetched_at=datetime.now(timezone.utc), snapshot_complete=False,
        )
        self.assertEqual(res.presence_state, OrderPresenceState.SNAPSHOT_UNVERIFIED)

    def test_s8_09_replacement_blocks_cancel_and_resubmit_on_identity_conflict(self):
        fake_bin = Phase95BinanceFakeExchange(position_mode="hedge")
        fake_bin.seed_position("BTC/USDT", "LONG", "0.5")
        fake_bin.algo_open_orders["123"] = {
            "id": "123", "algoId": "123", "clientOrderId": "different-cid", "clientAlgoId": "different-cid",
            "symbol": "BTC/USDT", "type": "stop_market", "side": "sell", "amount": 0.5,
            "stopPrice": 48000.0, "triggerPrice": 48000.0, "status": "open", "positionSide": "LONG",
            "info": {"algoId": "123", "clientAlgoId": "different-cid", "algoType": "CONDITIONAL", "algoStatus": "NEW", "orderType": "STOP_MARKET", "symbol": "BTCUSDT", "side": "SELL", "positionSide": "LONG", "origQty": "0.5", "triggerPrice": "48000"},
        }
        old_pi = self.prot_mgr.record_intent(self._intent("123", "expected-cid"))
        new_pi = self.prot_mgr.record_intent(ProtectionIntent(
            protection_intent_id="pi_new_89", parent_execution_intent_id="P_ID",
            exchange="binance", environment="testnet", account_id="primary", market_type="futures",
            symbol="BTC/USDT", position_side="LONG", position_index=None, position_mode="hedge",
            protection_type="TRAILING_STOP", client_order_id="NEW_CID_89", exchange_order_id=None,
            expected_quantity=Decimal("0.5"), trigger_price=Decimal("49000"), limit_price=None,
            precision_context=self._fresh_pctx("binance").to_dict(),
        ))
        rep = self.prot_mgr.record_replacement_intent(ProtectionReplacementRecord(
            replacement_id="rep_s8_09", parent_execution_intent_id="P_ID",
            old_protection_intent_id=old_pi.protection_intent_id,
            new_protection_intent_id=new_pi.protection_intent_id,
            version=2, exchange="binance", account_id="primary", environment="testnet",
            symbol="BTC/USDT", market_type="futures", position_side="LONG", position_index=None,
            position_mode="hedge", old_exchange_order_id="123", old_client_order_id="expected-cid",
            new_exchange_order_id=None, new_client_order_id="NEW_CID_89",
            old_trigger_price=Decimal("48000"), new_trigger_price=Decimal("49000"),
            expected_quantity=Decimal("0.5"), strategy="cancel_first",
        ))
        with patch("multi_exchange_trader.get_exchange_client", return_value=fake_bin):
            res = multi_exchange_trader.continue_persisted_replacement(
                rep, protection_manager=self.prot_mgr,
                expected_fencing_token=rep.fencing_token, expected_state_version=rep.state_version,
            )
        self.assertFalse(res["success"])
        self.assertEqual(fake_bin.sl_submissions, 0)
        self.assertEqual(fake_bin.cancel_calls, 0)

    def test_s8_10_algo_order_id_conflict_detected_on_algo_id(self):
        pi = self._intent("5001", "CID_EXP")
        ord_algo_diff = ExchangeOrder(
            id="9001", algo_order_id="9002", client_order_id="CID_EXP",
            symbol="BTC/USDT", type="stop_market", side="SELL", amount=0.5,
            stop_price=48000.0, trigger_price=48000.0, status="open",
            exchange="binance", environment="testnet", account_id="primary", position_side="LONG",
        )
        res = CrashRecoveryManager._reconcile_protection_intent_against_open_orders(
            pi, [ord_algo_diff], Decimal("0.5"), fetched_at=datetime.now(timezone.utc), snapshot_complete=True
        )
        self.assertEqual(res.presence_state, OrderPresenceState.ORDER_PRESENT_UNVERIFIABLE)
        self.assertIn("ORDER_IDENTITY_CONFLICT_EXCHANGE_ID", res.reason)


# ==============================================================================
# SEC 9.3 — EXCHANGE SNAPSHOT COMPLETENESS PROPAGATION (14 TESTS)
# ==============================================================================
class TestPhase95SnapshotIntegrity(Phase95BaseTest):
    def test_s9_01_reproduction_missing_snapshot_coverage_is_incomplete(self):
        res = ExchangeFetchResult(success=True, status=FetchStatus.SUCCESS, data=[])
        self.assertFalse(res.is_complete)

    def test_s9_02_incomplete_pagination_marked_incomplete(self):
        res = ExchangeFetchResult(
            success=True, status=FetchStatus.SUCCESS, data=[],
            snapshot_coverage={"is_complete": True, "pagination_complete": False},
        )
        self.assertFalse(res.is_complete)

    def test_s9_03_conditional_endpoint_required_failed_marked_incomplete(self):
        res = ExchangeFetchResult(
            success=True, status=FetchStatus.SUCCESS, data=[],
            snapshot_coverage={"is_complete": True, "conditional_endpoint_required": True, "conditional_endpoint_status": "FAILED"},
        )
        self.assertFalse(res.is_complete)

    def test_s9_04_standard_endpoint_error_marked_incomplete(self):
        res = ExchangeFetchResult(
            success=True, status=FetchStatus.SUCCESS, data=[],
            snapshot_coverage={"is_complete": True, "standard_endpoint_status": "ERROR"},
        )
        self.assertFalse(res.is_complete)

    def test_s9_05_untrusted_result_marked_incomplete(self):
        res = ExchangeFetchResult(
            success=True, status=FetchStatus.SUCCESS, data=[], untrusted=True,
            snapshot_coverage={"is_complete": True},
        )
        self.assertFalse(res.is_complete)

    def test_s9_06_fetch_live_exchange_state_fails_closed_on_incomplete_coverage(self):
        inc_res = ExchangeFetchResult(
            success=True, status=FetchStatus.SUCCESS, data=[], exchange="binance",
            fetched_at=datetime.now(timezone.utc), snapshot_coverage=None,
        )
        with patch("multi_exchange_trader.fetch_exchange_positions", return_value=inc_res), \
             patch("multi_exchange_trader.fetch_exchange_open_orders", return_value=inc_res):
            from exchange_reconciliation import fetch_live_exchange_state
            live = fetch_live_exchange_state(["binance"])
        self.assertFalse(live.is_verified)
        ExchangeReconciliationEngine(auto_kill_switch=True).reconcile_portfolio([], exchange_positions_map=live)
        self.assertEqual(kill_switch.state, GlobalTradingState.RECOVERY_REQUIRED)

    def test_s9_07_fetch_live_exchange_state_fails_closed_on_stale_snapshot(self):
        stale_dt = datetime.now(timezone.utc) - timedelta(seconds=300)
        stale_res = ExchangeFetchResult(
            success=True, status=FetchStatus.SUCCESS, data=[], exchange="binance",
            fetched_at=stale_dt, snapshot_coverage={"is_complete": True},
        )
        with patch("multi_exchange_trader.fetch_exchange_positions", return_value=stale_res), \
             patch("multi_exchange_trader.fetch_exchange_open_orders", return_value=stale_res):
            from exchange_reconciliation import fetch_live_exchange_state
            live = fetch_live_exchange_state(["binance"], max_snapshot_age_seconds=60.0)
        self.assertFalse(live.is_verified)

    def test_s9_08_reconcile_portfolio_rejects_incomplete_live_state(self):
        inc_pos = ExchangeFetchResult(success=True, status=FetchStatus.SUCCESS, data=[], snapshot_coverage=None, fetched_at=datetime.now(timezone.utc))
        live = ExchangeLiveState(pos_map={"binance": []}, ord_map={"binance": []}, fetch_results={"binance": {"positions": inc_pos, "orders": inc_pos}}, is_verified=True)
        eng = ExchangeReconciliationEngine(auto_kill_switch=False)
        res = eng.reconcile_portfolio([], exchange_positions_map=live)
        self.assertEqual(res["BINANCE_GLOBAL"].status, "CRITICAL" if False else res["BINANCE_GLOBAL"].status)
        self.assertEqual(res["BINANCE_GLOBAL"].status.value, "CRITICAL")

    def test_s9_09_verify_all_healthy_for_resume_rejects_bare_dicts_without_completeness_proof(self):
        with patch("exchange_reconciliation.fetch_live_exchange_state", return_value=({"binance": []}, {"binance": []})), \
             patch("multi_exchange_trader.check_all_testnet_balances", return_value={"binance": {"success": True}}):
            ok, reason = verify_all_healthy_for_resume(local_positions=[])
        self.assertFalse(ok)
        self.assertIn("SNAPSHOT_COMPLETENESS_UNVERIFIED", reason)

    def test_s9_10_verify_all_healthy_for_resume_rejects_incomplete_orders_snapshot(self):
        now = datetime.now(timezone.utc)
        p_ok = ExchangeFetchResult(success=True, status=FetchStatus.SUCCESS, data=[], exchange="binance", snapshot_coverage={"is_complete": True}, fetched_at=now)
        o_bad = ExchangeFetchResult(success=True, status=FetchStatus.SUCCESS, data=[], exchange="binance", snapshot_coverage=None, fetched_at=now)
        live = ExchangeLiveState(pos_map={"binance": []}, ord_map={"binance": []}, fetch_results={"binance": {"positions": p_ok, "orders": o_bad}}, is_verified=True)
        with patch("exchange_reconciliation.fetch_live_exchange_state", return_value=live), \
             patch("multi_exchange_trader.check_all_testnet_balances", return_value={"binance": {"success": True}}):
            ok, reason = verify_all_healthy_for_resume(local_positions=[])
        self.assertFalse(ok)
        self.assertIn("SNAPSHOT_COMPLETENESS_UNVERIFIED", reason)

    def test_s9_11_verify_position_protection_rejects_incomplete_orders_fetch(self):
        incomplete = ExchangeFetchResult(
            success=True, status=FetchStatus.SUCCESS, data=[], exchange="binance",
            fetched_at=datetime.now(timezone.utc), snapshot_coverage={"is_complete": False},
        )
        with patch("multi_exchange_trader.fetch_exchange_open_orders", return_value=incomplete):
            res = multi_exchange_trader.verify_position_protection("binance", "BTC/USDT", "LONG", 0.5)
        self.assertEqual(res.status, "UNVERIFIED")
        self.assertIn("INCOMPLETE_OPEN_ORDERS_SNAPSHOT", res.reason_codes)

    def test_s9_12_reconciliation_rejects_bare_list_without_snapshot_complete_flag(self):
        pi = ProtectionIntent(
            protection_intent_id="pi_s9", parent_execution_intent_id="P_S9",
            exchange="binance", environment="testnet", account_id="primary", market_type="futures",
            symbol="BTC/USDT", position_side="LONG", position_index=None, position_mode="hedge",
            protection_type="STOP_LOSS", client_order_id="CID_S9", exchange_order_id=None,
            expected_quantity=Decimal("0.5"), trigger_price=Decimal("48000"), limit_price=None,
            precision_context=self._fresh_pctx("binance").to_dict(),
        )
        rec = CrashRecoveryManager._reconcile_protection_intent_against_open_orders(
            pi, [], Decimal("0.5"), fetched_at=datetime.now(timezone.utc)
        )
        self.assertEqual(rec.presence_state, OrderPresenceState.SNAPSHOT_UNVERIFIED)

    def test_s9_13_reconciliation_accepts_complete_fetch_result_directly(self):
        pi = ProtectionIntent(
            protection_intent_id="pi_s9_ok", parent_execution_intent_id="P_S9OK",
            exchange="binance", environment="testnet", account_id="primary", market_type="futures",
            symbol="BTC/USDT", position_side="LONG", position_index=None, position_mode="hedge",
            protection_type="STOP_LOSS", client_order_id="CID_S9OK", exchange_order_id="5001",
            expected_quantity=Decimal("0.5"), trigger_price=Decimal("48000"), limit_price=None,
            precision_context=self._fresh_pctx("binance").to_dict(),
        )
        ord_ok = ExchangeOrder(id="5001", client_order_id="CID_S9OK", symbol="BTC/USDT", type="stop_market", side="SELL", amount=0.5, stop_price=48000.0, trigger_price=48000.0, status="open", exchange="binance", environment="testnet", account_id="primary", position_side="LONG")
        now = datetime.now(timezone.utc)
        fr = ExchangeFetchResult(
            success=True, status=FetchStatus.SUCCESS, data=[ord_ok], exchange="binance",
            market_type="futures", environment="testnet", account_id="primary",
            fetched_at=now,
            snapshot_coverage=build_complete_snapshot_coverage("binance", "futures", "testnet", "primary", snapshot_kind="open_orders", fetched_at=now),
        )
        rec = CrashRecoveryManager._reconcile_protection_intent_against_open_orders(pi, fr, Decimal("0.5"))
        self.assertEqual(rec.presence_state, OrderPresenceState.ORDER_PRESENT_VERIFIED)

    def test_s9_14_complete_empty_live_state_allows_clean_resume(self):
        live = self._complete_live_state("binance", [], [])
        kill_switch.trigger(KillSwitchTrigger.MANUAL_HALT, Severity.HIGH, "test halt")
        with patch("exchange_reconciliation.fetch_live_exchange_state", return_value=live), \
             patch("multi_exchange_trader.check_all_testnet_balances", return_value={"binance": {"success": True}}), \
             patch("paper_trader.load_trades", return_value=[]):
            ok, _ = verify_all_healthy_for_resume(local_positions=[])
        self.assertTrue(ok)
        self.assertEqual(kill_switch.state, GlobalTradingState.RUNNING)


# ==============================================================================
# SEC 10.3 — MANDATORY CAS / FENCING & REAL MULTIPROCESS CONTENTION (12 TESTS)
# ==============================================================================
class TestPhase95RecoveryCASAndFencing(Phase95BaseTest):
    def _rep(self, rid="rep_95_1"):
        rec = ProtectionReplacementRecord(
            replacement_id=rid, parent_execution_intent_id="P_CAS95",
            old_protection_intent_id="pi_old_95", new_protection_intent_id="pi_new_95",
            version=2, exchange="binance", account_id="primary", environment="testnet",
            symbol="BTC/USDT", market_type="futures", position_side="LONG", position_index=None,
            position_mode="hedge", old_exchange_order_id="7001", old_client_order_id="CID_OLD_95",
            new_exchange_order_id=None, new_client_order_id="CID_NEW_95",
            old_trigger_price=Decimal("48000"), new_trigger_price=Decimal("49000"),
            expected_quantity=Decimal("0.5"), strategy="cancel_first",
        )
        return self.prot_mgr.record_replacement_intent(rec)

    def test_s10_01_reproduction_omitted_fencing_token_raises(self):
        self._rep("rep_no_tok")
        with self.assertRaises(StaleFencingTokenError):
            self.prot_mgr.update_replacement_intent("rep_no_tok", "testnet", submission_state="X")

    def test_s10_02_omitted_state_version_raises(self):
        rec = self._rep("rep_no_ver")
        with self.assertRaises(StaleReplacementVersionError):
            self.prot_mgr.update_replacement_intent("rep_no_ver", "testnet", expected_fencing_token=rec.fencing_token, submission_state="X")

    def test_s10_03_stale_fencing_token_rejected(self):
        rec = self._rep("rep_stale_tok")
        upd = self.prot_mgr.update_replacement_intent("rep_stale_tok", "testnet", expected_fencing_token=rec.fencing_token, expected_state_version=rec.state_version, submission_state="ACTIVE")
        with self.assertRaises(StaleFencingTokenError):
            self.prot_mgr.update_replacement_intent("rep_stale_tok", "testnet", expected_fencing_token=rec.fencing_token, expected_state_version=upd.state_version, submission_state="STALE")

    def test_s10_04_stale_state_version_rejected(self):
        rec = self._rep("rep_stale_ver")
        upd = self.prot_mgr.update_replacement_intent("rep_stale_ver", "testnet", expected_fencing_token=rec.fencing_token, expected_state_version=rec.state_version, submission_state="STEP2")
        with self.assertRaises(StaleReplacementVersionError):
            self.prot_mgr.update_replacement_intent("rep_stale_ver", "testnet", expected_fencing_token=upd.fencing_token, expected_state_version=rec.state_version, submission_state="STALE")

    def test_s10_05_stale_recovery_state_rejected(self):
        rec = self._rep("rep_stale_rs")
        upd = self.prot_mgr.update_replacement_intent("rep_stale_rs", "testnet", expected_fencing_token=rec.fencing_token, expected_state_version=rec.state_version, recovery_state="OLD_CANCEL_UNKNOWN")
        with self.assertRaises(StaleReplacementVersionError):
            self.prot_mgr.update_replacement_intent("rep_stale_rs", "testnet", expected_fencing_token=upd.fencing_token, expected_state_version=upd.state_version, expected_recovery_state="IN_PROGRESS", submission_state="LATE")

    def test_s10_06_stale_generation_rejected(self):
        rec = self._rep("rep_stale_gen")
        with self.assertRaises(StaleReplacementVersionError):
            self.prot_mgr.update_replacement_intent("rep_stale_gen", "testnet", expected_fencing_token=rec.fencing_token, expected_state_version=rec.state_version, expected_generation=99)

    def test_s10_07_terminal_completed_state_cannot_be_mutated(self):
        rec = self._rep("rep_term_comp")
        upd = self.prot_mgr.update_replacement_intent("rep_term_comp", "testnet", expected_fencing_token=rec.fencing_token, expected_state_version=rec.state_version, recovery_state="COMPLETED")
        with self.assertRaises(StaleReplacementVersionError):
            self.prot_mgr.update_replacement_intent("rep_term_comp", "testnet", expected_fencing_token=upd.fencing_token, expected_state_version=upd.state_version, recovery_state="IN_PROGRESS")

    def test_s10_08_invalid_non_terminal_transition_rejected(self):
        rec = self._rep("rep_bad_trans")
        upd = self.prot_mgr.update_replacement_intent("rep_bad_trans", "testnet", expected_fencing_token=rec.fencing_token, expected_state_version=rec.state_version, recovery_state="NEW_SUBMISSION_UNRESOLVED")
        with self.assertRaises(StaleReplacementVersionError):
            self.prot_mgr.update_replacement_intent("rep_bad_trans", "testnet", expected_fencing_token=upd.fencing_token, expected_state_version=upd.state_version, recovery_state="IN_PROGRESS")

    def test_s10_09_exchange_order_id_conflict_in_replacement_rejected(self):
        rec = self._rep("rep_oid_conf")
        upd = self.prot_mgr.update_replacement_intent("rep_oid_conf", "testnet", expected_fencing_token=rec.fencing_token, expected_state_version=rec.state_version, new_exchange_order_id="8001")
        with self.assertRaises(StaleReplacementVersionError):
            self.prot_mgr.update_replacement_intent("rep_oid_conf", "testnet", expected_fencing_token=upd.fencing_token, expected_state_version=upd.state_version, new_exchange_order_id="8999")

    def test_s10_10_continue_persisted_replacement_pre_exchange_stale_worker_aborts(self):
        rec_a = self._rep("rep_pre_ex")
        self.prot_mgr.update_replacement_intent("rep_pre_ex", "testnet", expected_fencing_token=rec_a.fencing_token, expected_state_version=rec_a.state_version, submission_state="WINNER")
        fake_bin = Phase95BinanceFakeExchange(position_mode="hedge")
        with patch("multi_exchange_trader.get_exchange_client", return_value=fake_bin):
            res = multi_exchange_trader.continue_persisted_replacement(
                rec_a, protection_manager=self.prot_mgr,
                expected_fencing_token=rec_a.fencing_token, expected_state_version=rec_a.state_version,
            )
        self.assertFalse(res["success"])
        self.assertEqual(res["reason_code"], "STALE_REPLACEMENT_WORKER")
        self.assertEqual(fake_bin.sl_submissions, 0)
        self.assertEqual(fake_bin.cancel_calls, 0)

    def test_s10_11_standalone_recovery_callsites_enforce_cas(self):
        pctx = self._fresh_pctx("binance").to_dict()
        old_pi = self.prot_mgr.record_intent(ProtectionIntent(
            protection_intent_id="pi_sa_old", parent_execution_intent_id="P_SA",
            exchange="binance", environment="testnet", account_id="primary", market_type="futures",
            symbol="BTC/USDT", position_side="LONG", position_index=None, position_mode="hedge",
            protection_type="STOP_LOSS", client_order_id="CID_SA_OLD", exchange_order_id="7001",
            expected_quantity=Decimal("0.5"), trigger_price=Decimal("48000"), limit_price=None,
            status=ProtectionSubmissionStatus.VERIFIED, precision_context=pctx,
        ))
        new_pi = self.prot_mgr.record_intent(ProtectionIntent(
            protection_intent_id="pi_sa_new", parent_execution_intent_id="P_SA",
            exchange="binance", environment="testnet", account_id="primary", market_type="futures",
            symbol="BTC/USDT", position_side="LONG", position_index=None, position_mode="hedge",
            protection_type="TRAILING_STOP", client_order_id="CID_SA_NEW", exchange_order_id="7002",
            expected_quantity=Decimal("0.5"), trigger_price=Decimal("49000"), limit_price=None,
            previous_protection_intent_id="pi_sa_old", version=2,
            status=ProtectionSubmissionStatus.ACCEPTED_UNVERIFIED, precision_context=pctx,
        ))
        rep = self.prot_mgr.record_replacement_intent(ProtectionReplacementRecord(
            replacement_id="rep_sa_95", parent_execution_intent_id="P_SA",
            old_protection_intent_id="pi_sa_old", new_protection_intent_id="pi_sa_new",
            version=2, exchange="binance", account_id="primary", environment="testnet",
            symbol="BTC/USDT", market_type="futures", position_side="LONG", position_index=None,
            position_mode="hedge", old_exchange_order_id="7001", old_client_order_id="CID_SA_OLD",
            new_exchange_order_id="7002", new_client_order_id="CID_SA_NEW",
            old_trigger_price=Decimal("48000"), new_trigger_price=Decimal("49000"),
            expected_quantity=Decimal("0.5"), strategy="submit_new_first",
        ))
        fake_bin = Phase95BinanceFakeExchange(position_mode="hedge")
        fake_bin.seed_position("BTC/USDT", "LONG", "0.5")
        fake_bin.algo_open_orders["7002"] = {
            "id": "7002", "algoId": "7002", "clientOrderId": "CID_SA_NEW", "clientAlgoId": "CID_SA_NEW",
            "symbol": "BTC/USDT", "type": "stop_market", "side": "sell", "amount": 0.5,
            "stopPrice": 49000.0, "triggerPrice": 49000.0, "status": "open", "positionSide": "LONG",
            "info": {"algoId": "7002", "clientAlgoId": "CID_SA_NEW", "algoType": "CONDITIONAL", "algoStatus": "NEW", "orderType": "STOP_MARKET", "symbol": "BTCUSDT", "side": "SELL", "positionSide": "LONG", "origQty": "0.5", "triggerPrice": "49000"},
        }
        rec = StartupRecoveryManager(execution_manager=self.exec_mgr)
        with patch("multi_exchange_trader.get_exchange_client", return_value=fake_bin):
            ok, errs = rec.recover_unresolved_execution_intents(environment="testnet")
        self.assertTrue(ok, f"errs={errs}")
        after = self.prot_mgr.get_replacement_intent("rep_sa_95", environment="testnet")
        self.assertEqual(after.recovery_state, "COMPLETED")
        self.assertGreater(after.state_version, rep.state_version)

    def test_s10_12_real_multiprocessing_spawn_contention_single_winner(self):
        pctx = self._fresh_pctx("binance").to_dict()
        old_pi = self.prot_mgr.record_intent(ProtectionIntent(
            protection_intent_id="pi_mp_old", parent_execution_intent_id="P_MP",
            exchange="binance", environment="testnet", account_id="primary", market_type="futures",
            symbol="BTC/USDT", position_side="LONG", position_index=None, position_mode="hedge",
            protection_type="STOP_LOSS", client_order_id="CID_MP_OLD", exchange_order_id="7001",
            expected_quantity=Decimal("0.5"), trigger_price=Decimal("48000"), limit_price=None,
            status=ProtectionSubmissionStatus.VERIFIED, precision_context=pctx,
        ))
        new_pi = self.prot_mgr.record_intent(ProtectionIntent(
            protection_intent_id="pi_mp_new", parent_execution_intent_id="P_MP",
            exchange="binance", environment="testnet", account_id="primary", market_type="futures",
            symbol="BTC/USDT", position_side="LONG", position_index=None, position_mode="hedge",
            protection_type="TRAILING_STOP", client_order_id="CID_MP_NEW", exchange_order_id=None,
            expected_quantity=Decimal("0.5"), trigger_price=Decimal("49000"), limit_price=None,
            previous_protection_intent_id="pi_mp_old", version=2,
            status=ProtectionSubmissionStatus.INTENT_CREATED, precision_context=pctx,
        ))
        rep = self.prot_mgr.record_replacement_intent(ProtectionReplacementRecord(
            replacement_id="rep_mp_95", parent_execution_intent_id="P_MP",
            old_protection_intent_id="pi_mp_old", new_protection_intent_id="pi_mp_new",
            version=2, exchange="binance", account_id="primary", environment="testnet",
            symbol="BTC/USDT", market_type="futures", position_side="LONG", position_index=None,
            position_mode="hedge", old_exchange_order_id="7001", old_client_order_id="CID_MP_OLD",
            new_exchange_order_id=None, new_client_order_id="CID_MP_NEW",
            old_trigger_price=Decimal("48000"), new_trigger_price=Decimal("49000"),
            expected_quantity=Decimal("0.5"), strategy="cancel_first",
        ))
        ex_file = os.path.join(self.temp_dir, "mp_exchange_state.json")
        with open(ex_file, "w", encoding="utf-8") as f:
            json.dump({
                "next_id": 7001, "sl_submits": 0, "cancels": 0,
                "positions": {"BTC/USDT:LONG": {"symbol": "BTC/USDT", "side": "long", "contracts": 0.5, "info": {"positionSide": "LONG"}}},
                "algo_orders": {"7001": {
                    "id": "7001", "algoId": "7001", "clientOrderId": "CID_MP_OLD", "clientAlgoId": "CID_MP_OLD",
                    "symbol": "BTC/USDT", "type": "stop_market", "side": "sell", "amount": 0.5,
                    "stopPrice": 48000.0, "triggerPrice": 48000.0, "status": "open", "positionSide": "LONG",
                    "info": {"algoId": "7001", "clientAlgoId": "CID_MP_OLD", "algoType": "CONDITIONAL", "algoStatus": "NEW", "orderType": "STOP_MARKET", "symbol": "BTCUSDT", "side": "SELL", "positionSide": "LONG", "origQty": "0.5", "triggerPrice": "48000"},
                }},
            }, f)

        ctx = multiprocessing.get_context("spawn")
        q = ctx.Queue()
        p1 = ctx.Process(target=_mp_cas_replacement_worker, args=(self.temp_dir, rep.replacement_id, rep.fencing_token, rep.state_version, ex_file, "W1", 0.0, q))
        p2 = ctx.Process(target=_mp_cas_replacement_worker, args=(self.temp_dir, rep.replacement_id, rep.fencing_token, rep.state_version, ex_file, "W2", 0.15, q))
        p1.start()
        p2.start()
        p1.join(timeout=30)
        p2.join(timeout=30)
        self.assertEqual(p1.exitcode, 0)
        self.assertEqual(p2.exitcode, 0)
        outcomes = [q.get(timeout=5), q.get(timeout=5)]
        successes = [o for o in outcomes if o["result"].get("success")]
        fenced = [o for o in outcomes if not o["result"].get("success")]
        self.assertEqual(len(successes), 1)
        self.assertEqual(len(fenced), 1)
        self.assertEqual(fenced[0]["result"].get("reason_code"), "STALE_REPLACEMENT_WORKER")
        with open(ex_file, "r", encoding="utf-8") as f:
            final_ex = json.load(f)
        self.assertEqual(final_ex["sl_submits"], 1)


# ==============================================================================
# SEC 11.3 — MANDATORY AUTHORITATIVE PRECISION CONTEXT IN RECOVERY (12 TESTS)
# ==============================================================================
class TestPhase95PrecisionContext(Phase95BaseTest):
    def _intent(self, pctx_dict, trig="48000.0", qty="0.500"):
        return ProtectionIntent(
            protection_intent_id="pi_pc", parent_execution_intent_id="P_PC",
            exchange="binance", environment="testnet", account_id="primary", market_type="futures",
            symbol="BTC/USDT", position_side="LONG", position_index=None, position_mode="hedge",
            protection_type="STOP_LOSS", client_order_id="CID_PC", exchange_order_id="5001",
            expected_quantity=Decimal(qty), trigger_price=Decimal(trig), limit_price=None,
            tick_size=Decimal("0.10"), step_size=Decimal("0.001"), precision_context=pctx_dict,
        )

    def _ord(self, trig=48000.0, qty=0.500):
        return ExchangeOrder(
            id="5001", client_order_id="CID_PC", symbol="BTC/USDT", type="stop_market",
            side="SELL", amount=qty, stop_price=trig, trigger_price=trig, status="open",
            exchange="binance", environment="testnet", account_id="primary", position_side="LONG",
        )

    def test_s11_01_reproduction_missing_precision_context_rejected(self):
        res = CrashRecoveryManager._reconcile_protection_intent_against_open_orders(
            self._intent(None), [self._ord()], Decimal("0.500"),
            fetched_at=datetime.now(timezone.utc), snapshot_complete=True,
        )
        self.assertEqual(res.presence_state, OrderPresenceState.ORDER_PRESENT_UNVERIFIABLE)
        self.assertIn("MISSING_AUTHORITATIVE_PRECISION_CONTEXT", res.reason)

    def test_s11_02_missing_precision_on_absent_order_returns_snapshot_unverified(self):
        res = CrashRecoveryManager._reconcile_protection_intent_against_open_orders(
            self._intent(None), [], Decimal("0.500"),
            fetched_at=datetime.now(timezone.utc), snapshot_complete=True,
        )
        self.assertEqual(res.presence_state, OrderPresenceState.SNAPSHOT_UNVERIFIED)
        self.assertIn("MISSING_AUTHORITATIVE_PRECISION_CONTEXT", res.reason)

    def test_s11_03_stale_persisted_precision_context_rejected(self):
        old_ts = (datetime.now(timezone.utc) - timedelta(hours=48)).isoformat()
        stale_pctx = {"exchange": "binance", "symbol": "BTC/USDT", "market_type": "futures", "account_id": "primary", "tick_size": "0.10", "step_size": "0.001", "retrieved_at": old_ts}
        res = CrashRecoveryManager._reconcile_protection_intent_against_open_orders(
            self._intent(stale_pctx), [self._ord()], Decimal("0.500"),
            fetched_at=datetime.now(timezone.utc), snapshot_complete=True,
        )
        self.assertEqual(res.presence_state, OrderPresenceState.ORDER_PRESENT_UNVERIFIABLE)
        self.assertIn("STALE_PRECISION_CONTEXT", res.reason)

    def test_s11_04_missing_retrieved_at_rejected(self):
        no_ts = {"exchange": "binance", "symbol": "BTC/USDT", "market_type": "futures", "account_id": "primary", "tick_size": "0.10", "step_size": "0.001"}
        res = CrashRecoveryManager._reconcile_protection_intent_against_open_orders(
            self._intent(no_ts), [self._ord()], Decimal("0.500"),
            fetched_at=datetime.now(timezone.utc), snapshot_complete=True,
        )
        self.assertEqual(res.presence_state, OrderPresenceState.ORDER_PRESENT_UNVERIFIABLE)
        self.assertIn("MISSING_PRECISION_TIMESTAMP", res.reason)

    def test_s11_05_exchange_mismatch_rejected(self):
        pctx = self._fresh_pctx("bybit").to_dict()
        res = CrashRecoveryManager._reconcile_protection_intent_against_open_orders(
            self._intent(pctx), [self._ord()], Decimal("0.500"),
            fetched_at=datetime.now(timezone.utc), snapshot_complete=True,
        )
        self.assertIn("PRECISION_EXCHANGE_MISMATCH", res.reason)

    def test_s11_06_symbol_mismatch_rejected(self):
        pctx = self._fresh_pctx("binance", symbol="ETH/USDT").to_dict()
        res = CrashRecoveryManager._reconcile_protection_intent_against_open_orders(
            self._intent(pctx), [self._ord()], Decimal("0.500"),
            fetched_at=datetime.now(timezone.utc), snapshot_complete=True,
        )
        self.assertIn("PRECISION_SYMBOL_MISMATCH", res.reason)

    def test_s11_07_market_type_mismatch_rejected(self):
        pctx = self._fresh_pctx("binance", market_type="spot").to_dict()
        res = CrashRecoveryManager._reconcile_protection_intent_against_open_orders(
            self._intent(pctx), [self._ord()], Decimal("0.500"),
            fetched_at=datetime.now(timezone.utc), snapshot_complete=True,
        )
        self.assertIn("PRECISION_MARKET_TYPE_MISMATCH", res.reason)

    def test_s11_08_account_id_mismatch_rejected(self):
        pctx = self._fresh_pctx("binance", account_id="sub_acct").to_dict()
        res = CrashRecoveryManager._reconcile_protection_intent_against_open_orders(
            self._intent(pctx), [self._ord()], Decimal("0.500"),
            fetched_at=datetime.now(timezone.utc), snapshot_complete=True,
        )
        self.assertIn("PRECISION_ACCOUNT_MISMATCH", res.reason)

    def test_s11_09_zero_or_negative_tick_step_rejected(self):
        bad = self._fresh_pctx("binance", tick="0", step="0.001").to_dict()
        res = CrashRecoveryManager._reconcile_protection_intent_against_open_orders(
            self._intent(bad), [self._ord()], Decimal("0.500"),
            fetched_at=datetime.now(timezone.utc), snapshot_complete=True,
        )
        self.assertEqual(res.presence_state, OrderPresenceState.ORDER_PRESENT_UNVERIFIABLE)

    def test_s11_10_valid_live_market_precision_parameter_passes(self):
        pctx = self._fresh_pctx("binance")
        res = CrashRecoveryManager._reconcile_protection_intent_against_open_orders(
            self._intent(None), [self._ord()], Decimal("0.500"),
            fetched_at=datetime.now(timezone.utc), market_precision=pctx, snapshot_complete=True,
        )
        self.assertEqual(res.presence_state, OrderPresenceState.ORDER_PRESENT_VERIFIED)
        self.assertTrue(res.is_valid_protection)

    def test_s11_11_strict_one_tick_rejection_uses_precision_not_percentage(self):
        pctx = self._fresh_pctx("binance", tick="0.10", step="0.001")
        res = CrashRecoveryManager._reconcile_protection_intent_against_open_orders(
            self._intent(None, trig="48000.0"), [self._ord(trig=48000.1)], Decimal("0.500"),
            fetched_at=datetime.now(timezone.utc), market_precision=pctx, snapshot_complete=True,
        )
        self.assertEqual(res.presence_state, OrderPresenceState.ORDER_PRESENT_UNVERIFIABLE)
        self.assertIn("PROTECTION_TRIGGER_MISMATCH", res.reason)

    def test_s11_12_resolve_authoritative_market_precision_includes_retrieved_at(self):
        fake_bin = Phase95BinanceFakeExchange(position_mode="hedge")
        with patch("multi_exchange_trader.get_exchange_client", return_value=fake_bin):
            pctx, err = multi_exchange_trader.resolve_authoritative_market_precision(
                "binance", "BTC/USDT", market_type="futures", environment="testnet", account_id="primary"
            )
        self.assertIsNone(err)
        self.assertIsNotNone(pctx.retrieved_at)
        ok, r = pctx.validate_for("binance", "BTC/USDT", "futures", account_id="primary", require_freshness=True)
        self.assertTrue(ok, r)


# ==============================================================================
# SEC 13 — FULL E2E & ALL 14 MANDATORY FAILURE-INJECTION SCENARIOS + TRACE JSON
# ==============================================================================
class TestPhase95E2EAndFailureInjectionTrace(Phase95BaseTest):
    def test_s13_all_14_failure_injection_scenarios_and_e2e_trace(self):
        scenarios = []

        # 1. Bybit Hedge LONG with partial closeOnTrigger=True (0.1 / 0.5)
        fake_by = Phase95BybitFakeExchange(position_mode="hedge")
        fake_by.seed_position("BTC/USDT", "LONG", "0.500", "50000.00", position_idx=1)
        fake_by.create_order("BTC/USDT", "stop_market", "sell", 0.1, params={"triggerPrice": 48000.0, "positionIdx": 1, "triggerDirection": 2, "closeOnTrigger": True, "orderLinkId": "CID_FI1"})
        with patch("multi_exchange_trader.get_exchange_client", return_value=fake_by):
            r1 = multi_exchange_trader.verify_position_protection("bybit", "BTC/USDT", "LONG", 0.5, require_sl=True, require_tp=False, environment="testnet", position_mode="hedge", position_index=1)
        self.assertEqual(r1.status, "FAIL")
        scenarios.append({"id": 1, "scenario": "bybit_hedge_long_partial_closeOnTrigger", "status": r1.status, "reason_codes": r1.reason_codes, "safe": not r1.is_protected})

        # 2. Bybit Hedge SHORT with partial closeOnTrigger=True
        fake_by2 = Phase95BybitFakeExchange(position_mode="hedge")
        fake_by2.seed_position("BTC/USDT", "SHORT", "0.500", "50000.00", position_idx=2)
        fake_by2.create_order("BTC/USDT", "stop_market", "buy", 0.1, params={"triggerPrice": 52000.0, "positionIdx": 2, "triggerDirection": 1, "closeOnTrigger": True, "orderLinkId": "CID_FI2"})
        with patch("multi_exchange_trader.get_exchange_client", return_value=fake_by2):
            r2 = multi_exchange_trader.verify_position_protection("bybit", "BTC/USDT", "SHORT", 0.5, require_sl=True, require_tp=False, environment="testnet", position_mode="hedge", position_index=2)
        self.assertEqual(r2.status, "FAIL")
        scenarios.append({"id": 2, "scenario": "bybit_hedge_short_partial_closeOnTrigger", "status": r2.status, "reason_codes": r2.reason_codes, "safe": not r2.is_protected})

        # 3. Binance Hedge LONG with Algo response missing positionSide
        raw_bin3 = {"algoId": "a3", "clientAlgoId": "C3", "algoType": "CONDITIONAL", "orderType": "STOP_MARKET", "algoStatus": "NEW", "symbol": "BTC/USDT", "side": "SELL", "origQty": "0.5", "triggerPrice": "48000", "reduceOnly": True}
        p3 = multi_exchange_trader.BinanceFuturesAlgoAdapter.parse_order_dict(raw_bin3, position_mode="hedge")
        self.assertFalse(p3.parse_verified)
        scenarios.append({"id": 3, "scenario": "binance_hedge_missing_positionSide", "parse_verified": p3.parse_verified, "parse_errors": p3.parse_errors, "safe": not p3.parse_verified})

        # 4. Binance unknown position_mode -> UNVERIFIED (never defaults one_way)
        pos4 = ExchangePosition(symbol="BTC/USDT", side="LONG", quantity=0.5, exchange="binance", position_mode=None, fetched_at=datetime.now(timezone.utc))
        sl4 = ExchangeOrder(id="s4", symbol="BTC/USDT", type="stop_market", side="SELL", amount=0.5, stop_price=48000.0, status="open", exchange="binance", position_side=None)
        r4 = multi_exchange_trader.verify_position_protection("binance", "BTC/USDT", "LONG", 0.5, True, False, open_orders=[sl4], orders_snapshot_complete=True, orders_fetched_at=datetime.now(timezone.utc), matched_pos=pos4)
        self.assertEqual(r4.status, "UNVERIFIED")
        self.assertIn("UNKNOWN_POSITION_MODE", r4.reason_codes)
        scenarios.append({"id": 4, "scenario": "binance_unknown_position_mode", "status": r4.status, "reason_codes": r4.reason_codes, "safe": not r4.is_protected})

        # 5. Bybit TP-as-SL with type=market, stopOrderType=TakeProfit
        fake_by5 = Phase95BybitFakeExchange(position_mode="hedge")
        fake_by5.seed_position("BTC/USDT", "LONG", "0.500", "50000.00", position_idx=1)
        fake_by5.create_order("BTC/USDT", "take_profit_market", "sell", 0.5, params={"triggerPrice": 55000.0, "positionIdx": 1, "triggerDirection": 1, "orderLinkId": "CID_FI5"})
        with patch("multi_exchange_trader.get_exchange_client", return_value=fake_by5):
            r5 = multi_exchange_trader.verify_position_protection("bybit", "BTC/USDT", "LONG", 0.5, require_sl=True, require_tp=False, environment="testnet", position_mode="hedge", position_index=1)
        self.assertEqual(r5.status, "FAIL")
        self.assertIn("MISSING_SL", r5.reason_codes)
        scenarios.append({"id": 5, "scenario": "bybit_tp_market_cannot_satisfy_sl", "status": r5.status, "reason_codes": r5.reason_codes, "safe": not r5.is_protected})

        # 6. Bybit missing stopOrderType on conditional order
        raw_by6 = {"id": "b6", "symbol": "BTC/USDT", "type": "market", "side": "sell", "amount": 0.5, "triggerPrice": 48000.0, "status": "open", "info": {"orderId": "b6", "orderLinkId": "C6", "orderType": "Market", "positionIdx": 1, "triggerPrice": "48000", "triggerDirection": 2, "orderStatus": "Untriggered", "qty": "0.5"}}
        p6 = multi_exchange_trader.BybitConditionalOrderAdapter.parse_order_dict(raw_by6)
        self.assertFalse(p6.parse_verified)
        scenarios.append({"id": 6, "scenario": "bybit_missing_stopOrderType", "parse_verified": p6.parse_verified, "parse_errors": p6.parse_errors, "safe": not p6.parse_verified})

        # 7. Bybit missing triggerDirection
        raw_by7 = {"id": "b7", "symbol": "BTC/USDT", "type": "market", "side": "sell", "amount": 0.5, "triggerPrice": 48000.0, "status": "open", "info": {"orderId": "b7", "orderLinkId": "C7", "orderType": "Market", "stopOrderType": "StopLoss", "positionIdx": 1, "triggerPrice": "48000", "orderStatus": "Untriggered", "qty": "0.5"}}
        p7 = multi_exchange_trader.BybitConditionalOrderAdapter.parse_order_dict(raw_by7)
        self.assertFalse(p7.parse_verified)
        scenarios.append({"id": 7, "scenario": "bybit_missing_triggerDirection", "parse_verified": p7.parse_verified, "parse_errors": p7.parse_errors, "safe": not p7.parse_verified})

        # 8. Bybit wrong triggerDirection (dir=1 on LONG SL)
        fake_by8 = Phase95BybitFakeExchange(position_mode="hedge")
        fake_by8.seed_position("BTC/USDT", "LONG", "0.500", "50000.00", position_idx=1)
        fake_by8.create_order("BTC/USDT", "stop_market", "sell", 0.5, params={"triggerPrice": 48000.0, "positionIdx": 1, "triggerDirection": 1, "orderLinkId": "CID_FI8"})
        with patch("multi_exchange_trader.get_exchange_client", return_value=fake_by8):
            r8 = multi_exchange_trader.verify_position_protection("bybit", "BTC/USDT", "LONG", 0.5, require_sl=True, require_tp=False, environment="testnet", position_mode="hedge", position_index=1)
        self.assertIn(r8.status, ("FAIL", "UNVERIFIED"))
        self.assertFalse(r8.is_protected)
        scenarios.append({"id": 8, "scenario": "bybit_wrong_triggerDirection", "status": r8.status, "reason_codes": r8.reason_codes, "safe": not r8.is_protected})

        # 9. Exchange order ID matches but client order ID differs
        pi9 = ProtectionIntent(protection_intent_id="pi9", parent_execution_intent_id="P9", exchange="binance", environment="testnet", account_id="primary", market_type="futures", symbol="BTC/USDT", position_side="LONG", position_index=None, position_mode="hedge", protection_type="STOP_LOSS", client_order_id="expected-cid", exchange_order_id="123", expected_quantity=Decimal("0.5"), trigger_price=Decimal("48000"), limit_price=None, precision_context=self._fresh_pctx("binance").to_dict())
        o9 = ExchangeOrder(id="123", client_order_id="different-cid", symbol="BTC/USDT", type="stop_market", side="SELL", amount=0.5, stop_price=48000.0, trigger_price=48000.0, status="open", exchange="binance", environment="testnet", account_id="primary", position_side="LONG")
        r9 = CrashRecoveryManager._reconcile_protection_intent_against_open_orders(pi9, [o9], Decimal("0.5"), fetched_at=datetime.now(timezone.utc), snapshot_complete=True)
        self.assertEqual(r9.presence_state, OrderPresenceState.ORDER_PRESENT_UNVERIFIABLE)
        scenarios.append({"id": 9, "scenario": "oid_match_cid_mismatch_conflict", "presence_state": r9.presence_state.value, "reason_codes": r9.reason_codes, "safe": r9.presence_state != OrderPresenceState.ORDER_ABSENT_VERIFIED})

        # 10. Algo openOrders failed while regular openOrders succeeded -> incomplete snapshot fail-closed
        fake_bin10 = Phase95BinanceFakeExchange(position_mode="hedge")
        fake_bin10.seed_position("BTC/USDT", "LONG", "0.5")
        fake_bin10.fail_algo_open_orders = True
        with patch("multi_exchange_trader.get_exchange_client", return_value=fake_bin10):
            ord_res10 = multi_exchange_trader.fetch_exchange_open_orders("binance", "BTC/USDT", environment="testnet")
        self.assertFalse(ord_res10.is_complete)
        scenarios.append({"id": 10, "scenario": "binance_algo_openOrders_failed_regular_ok", "success": ord_res10.success, "is_complete": ord_res10.is_complete, "status": ord_res10.status.value, "safe": not ord_res10.is_complete})

        # 11. ExchangeFetchResult without snapshot_coverage -> incomplete / resume rejected
        inc11 = ExchangeFetchResult(success=True, status=FetchStatus.SUCCESS, data=[], exchange="binance", fetched_at=datetime.now(timezone.utc), snapshot_coverage=None)
        self.assertFalse(inc11.is_complete)
        scenarios.append({"id": 11, "scenario": "missing_snapshot_coverage_fail_closed", "is_complete": inc11.is_complete, "safe": not inc11.is_complete})

        # 12. Recovery reconciliation without authoritative MarketPrecisionContext
        pi12 = ProtectionIntent(protection_intent_id="pi12", parent_execution_intent_id="P12", exchange="binance", environment="testnet", account_id="primary", market_type="futures", symbol="BTC/USDT", position_side="LONG", position_index=None, position_mode="hedge", protection_type="STOP_LOSS", client_order_id="CID_12", exchange_order_id="5001", expected_quantity=Decimal("0.5"), trigger_price=Decimal("48000"), limit_price=None, precision_context=None)
        o12 = ExchangeOrder(id="5001", client_order_id="CID_12", symbol="BTC/USDT", type="stop_market", side="SELL", amount=0.5, stop_price=48000.0, trigger_price=48000.0, status="open", exchange="binance", environment="testnet", account_id="primary", position_side="LONG")
        r12 = CrashRecoveryManager._reconcile_protection_intent_against_open_orders(pi12, [o12], Decimal("0.5"), fetched_at=datetime.now(timezone.utc), snapshot_complete=True)
        self.assertEqual(r12.presence_state, OrderPresenceState.ORDER_PRESENT_UNVERIFIABLE)
        scenarios.append({"id": 12, "scenario": "recovery_without_precision_context", "presence_state": r12.presence_state.value, "reason_codes": r12.reason_codes, "safe": not r12.is_valid_protection})

        # 13. Stale replacement worker calling update_replacement_intent without/with old fencing/version
        rep13 = self.prot_mgr.record_replacement_intent(ProtectionReplacementRecord(
            replacement_id="rep_fi_13", parent_execution_intent_id="P_FI13",
            old_protection_intent_id="pi_13_o", new_protection_intent_id="pi_13_n",
            version=2, exchange="binance", account_id="primary", environment="testnet",
            symbol="BTC/USDT", market_type="futures", position_side="LONG", position_index=None,
            position_mode="hedge", old_exchange_order_id="7001", old_client_order_id="CID13O",
            new_exchange_order_id=None, new_client_order_id="CID13N",
            old_trigger_price=Decimal("48000"), new_trigger_price=Decimal("49000"), expected_quantity=Decimal("0.5"),
            strategy="cancel_first",
        ))
        cas_missing_blocked = False
        try:
            self.prot_mgr.update_replacement_intent("rep_fi_13", "testnet", submission_state="NO_CAS")
        except StaleFencingTokenError:
            cas_missing_blocked = True
        self.assertTrue(cas_missing_blocked)
        self.prot_mgr.update_replacement_intent("rep_fi_13", "testnet", expected_fencing_token=rep13.fencing_token, expected_state_version=rep13.state_version, submission_state="WINNER")
        res13 = multi_exchange_trader.continue_persisted_replacement(rep13, protection_manager=self.prot_mgr, expected_fencing_token=rep13.fencing_token, expected_state_version=rep13.state_version)
        self.assertFalse(res13["success"])
        scenarios.append({"id": 13, "scenario": "stale_replacement_worker_cas_blocked", "cas_missing_blocked": cas_missing_blocked, "stale_worker_reason": res13["reason_code"], "safe": True})

        # 14. Binance Futures E2E happy path: entry -> native SL & TP -> verification PASS -> replacement -> restart recovery idempotent
        e2e_dir = tempfile.mkdtemp(prefix="p95_s14_")
        try:
            os.makedirs(os.path.join(e2e_dir, "testnet"), exist_ok=True)
            durable_execution_manager.base_dir = e2e_dir
            durable_protection_manager.base_dir = e2e_dir
            paper_trader.DATA_DIR = e2e_dir
            e2e_exec = DurableExecutionManager(storage_dir=e2e_dir)
            e2e_prot = e2e_exec.protection_manager
            kill_switch.resume_trading("Scenario 14 clean E2E start")
            fake_bin14 = Phase95BinanceFakeExchange(position_mode="hedge")
            with patch("multi_exchange_trader.get_exchange_client", return_value=fake_bin14):
                trade = paper_trader.execute_live_exchange_trade(
                    exchange_name="binance", symbol="BTC/USDT", side="LONG",
                    quantity=0.5, stop_loss=48000.0, take_profit=54000.0,
                    environment="testnet", position_mode="hedge", entry_price_hint=50000.0,
                )
                self.assertIsNotNone(trade)
                self.assertTrue(trade["is_protected"])
                self.assertEqual(trade["lifecycle_state"], PositionLifecycleState.PROTECTED.value)
                parent_cid = trade["client_order_id"]
                sl_list = e2e_prot.get_intents_for_parent(parent_cid, environment="testnet", protection_type="STOP_LOSS")
                self.assertEqual(len(sl_list), 1)
                self.assertEqual(sl_list[0].status, ProtectionSubmissionStatus.VERIFIED)
                rep_e2e = multi_exchange_trader.replace_native_stop_loss(
                    exchange_name="binance", symbol="BTC/USDT", position_side="LONG",
                    quantity=0.5, new_stop_price=49200.0,
                    previous_protection_intent_id=sl_list[0].protection_intent_id,
                    previous_exchange_order_id=sl_list[0].exchange_order_id,
                    parent_intent_id=parent_cid, market_type="futures", environment="testnet",
                    position_mode="hedge", protection_manager=e2e_prot,
                )
                self.assertTrue(rep_e2e["success"], f"rep_e2e failed: {rep_e2e}")
                # Restart recovery from durable disk
                reloaded_exec = DurableExecutionManager(storage_dir=e2e_dir)
                rec_mgr = StartupRecoveryManager(execution_manager=reloaded_exec)
                ok_rec, errs_rec = rec_mgr.recover_unresolved_execution_intents(environment="testnet")
                self.assertTrue(ok_rec, f"Restart recovery errors: {errs_rec}")
                self.assertEqual(fake_bin14.entry_submissions, 1)
                self.assertEqual(len(fake_bin14.algo_open_orders), 2)
        finally:
            shutil.rmtree(e2e_dir, ignore_errors=True)

        scenarios.append({
            "id": 14,
            "scenario": "full_e2e_binance_hedge_entry_protection_replacement_restart_recovery",
            "entry_submissions": fake_bin14.entry_submissions,
            "sl_submissions": fake_bin14.sl_submissions,
            "tp_submissions": fake_bin14.tp_submissions,
            "open_algo_orders_after_recovery": len(fake_bin14.algo_open_orders),
            "safe": ok_rec and len(fake_bin14.algo_open_orders) == 2,
        })

        # Write PHASE9_5_FAILURE_INJECTION_TRACE.json deliverable
        repo_root = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
        deliv_dir = os.path.join(repo_root, "phase9_5_deliverables")
        os.makedirs(deliv_dir, exist_ok=True)
        trace_path = os.path.join(deliv_dir, "PHASE9_5_FAILURE_INJECTION_TRACE.json")
        payload = {
            "phase": "9.5",
            "timestamp": datetime.now(timezone.utc).isoformat(),
            "total_scenarios": len(scenarios),
            "all_safe": all(s["safe"] for s in scenarios),
            "scenarios": scenarios,
        }
        with open(trace_path, "w", encoding="utf-8") as f:
            json.dump(payload, f, indent=2)


if __name__ == "__main__":
    unittest.main()
