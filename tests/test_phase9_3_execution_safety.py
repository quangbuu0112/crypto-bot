"""
==============================================================================
🛡️ PHASE 9.3 TEST SUITE: EXECUTION SAFETY HARDENING, PROTECTION VERIFICATION,
   DURABLE SPOT/FUTURES REPLACEMENT, OS KERNEL LOCKING & ALGO ORDER ADAPTERS
==============================================================================
Real internal production functions are executed without mocking internal logic:
  - exchange_reconciliation.PROTECTION_STATE_POLICY
  - exchange_reconciliation.DurableProtectionManager (evaluate_submission_policy,
    authorize_retry, acquire_submission_slot, fencing tokens, replacement journal)
  - exchange_reconciliation.CrossProcessAdvisoryLock (msvcrt.locking / fcntl.flock)
  - exchange_reconciliation.CrashRecoveryManager._reconcile_protection_intent_against_open_orders
  - exchange_reconciliation.StartupRecoveryManager / verify_all_healthy_for_resume
  - multi_exchange_trader.BinanceFuturesAlgoAdapter
  - multi_exchange_trader.place_native_stop_loss / place_native_take_profit
  - multi_exchange_trader.replace_native_stop_loss / continue_persisted_replacement
  - multi_exchange_trader.fetch_exchange_open_orders / query_protective_order / cancel_protective_order
Only the external CCXT exchange client boundary (get_exchange_client) is faked.
==============================================================================
"""

import os
import sys
import json
import time
import shutil
import tempfile
import subprocess
import unittest
from decimal import Decimal
from datetime import datetime, timezone, timedelta
from unittest.mock import patch

import ccxt
import config
import paper_trader
import multi_exchange_trader
from exchange_reconciliation import (
    ProtectionSubmissionStatus,
    PROTECTION_STATE_POLICY,
    NON_TERMINAL_PROTECTION_STATES,
    BLOCK_RESUBMISSION_PROTECTION_STATES,
    TERMINAL_PROTECTION_STATES,
    ProtectionIntent,
    ProtectionReplacementRecord,
    DurableProtectionManager,
    DurableExecutionManager,
    StartupRecoveryManager,
    CrashRecoveryManager,
    CrossProcessAdvisoryLock,
    StaleFencingTokenError,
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
)

REPO_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))


class BinanceAlgoFakeExchange:
    """
    Stateful fake exchange modeling the official Binance USDⓈ-M Futures Algo Order API
    (/fapi/v1/algoOrder, /fapi/v1/openAlgoOrders) vs standard /fapi/v1/openOrders,
    AND Binance Spot cancel-first orders.
    """
    def __init__(
        self,
        environment: str = "testnet",
        market_type: str = "futures",
        account_id: str = "primary",
        position_mode: str = "one_way",
        tick_size: str = "0.10",
        step_size: str = "0.001",
    ):
        self.id = "binanceusdm" if market_type == "futures" else "binance"
        self.name = "binance"
        self.environment = environment
        self.market_type = market_type
        self.account_id = account_id
        self.position_mode = position_mode
        self.tick_size = tick_size
        self.step_size = step_size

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

        self.standard_open_orders = {}   # /fapi/v1/openOrders or /api/v3/openOrders
        self.algo_open_orders = {}       # /fapi/v1/openAlgoOrders (ONLY visible with params={'trigger': True})
        self.all_orders = {}
        self.positions = {}
        self._next_id = 5000

        self.create_calls = []
        self.fetch_open_calls = []
        self.fetch_order_calls = []
        self.cancel_calls = []
        self.sl_submissions = 0
        self.tp_submissions = 0

        # Failure injection flags
        self.fail_create_confirmed_reject = False
        self.accept_create_then_timeout = False
        self.omit_algo_id_in_response = False
        self.return_duplicate_algo_orders = False
        self.return_malformed_open_orders = False
        self.accept_cancel_then_timeout = False
        self.fail_cancel_before_accept = False
        self.ignore_cancel_leave_order_open = False

    def market(self, symbol):
        return self.markets.get(symbol, self.markets["BTC/USDT"])

    def price_to_precision(self, symbol, price):
        q = CrashRecoveryManager._quantize_to_tick(Decimal(str(price)), Decimal(self.tick_size))
        return str(q)

    def amount_to_precision(self, symbol, amount):
        q = CrashRecoveryManager._quantize_to_step(Decimal(str(amount)), Decimal(self.step_size))
        return str(q)

    def seed_position(self, symbol="BTC/USDT", side="LONG", quantity="0.500", entry_price="50000.00"):
        pos_side = side.upper() if self.position_mode == "hedge" else "BOTH"
        signed_amt = str(quantity) if side.upper() == "LONG" else f"-{quantity}"
        self.positions[f"{symbol}:{side.upper()}"] = {
            "symbol": symbol,
            "side": side.lower(),
            "contracts": float(quantity),
            "contractSize": 1.0,
            "entryPrice": float(entry_price),
            "leverage": 1.0,
            "timestamp": int(time.time() * 1000),
            "info": {
                "symbol": symbol.replace("/", ""),
                "positionAmt": signed_amt,
                "entryPrice": str(entry_price),
                "positionSide": pos_side,
                "updateTime": str(int(time.time() * 1000)),
            },
        }

    def fetch_positions(self, symbols=None, params=None):
        return list(self.positions.values())

    def fetch_balance(self, params=None):
        return {
            "free": {"BTC": 0.5, "USDT": 25000.0},
            "used": {"BTC": 0.0, "USDT": 0.0},
            "total": {"BTC": 0.5, "USDT": 25000.0},
        }

    def create_order(self, symbol, type, side, amount, price=None, params=None):
        p = dict(params or {})
        self.create_calls.append({
            "symbol": symbol,
            "type": type,
            "side": side,
            "amount": amount,
            "price": price,
            "params": p,
        })

        if self.fail_create_confirmed_reject:
            raise ccxt.InvalidOrder("binance {\"code\":-2021,\"msg\":\"Order would immediately trigger.\"}")

        self._next_id += 1
        oid = str(self._next_id)
        t_upper = str(type).upper()

        is_futures_conditional = (
            self.market_type == "futures"
            and (t_upper in ("STOP_MARKET", "TAKE_PROFIT_MARKET", "STOP", "TAKE_PROFIT")
                 or "triggerPrice" in p or "stopPrice" in p)
        )

        if "TAKE_PROFIT" in t_upper:
            self.tp_submissions += 1
        else:
            self.sl_submissions += 1

        if is_futures_conditional:
            pos_side = p.get("positionSide", "BOTH")
            if self.position_mode == "hedge" and pos_side not in ("LONG", "SHORT"):
                raise ccxt.InvalidOrder(f"Binance Hedge Mode requires positionSide LONG or SHORT, got {pos_side}")
            if self.position_mode == "hedge" and p.get("closePosition") and "reduceOnly" in p:
                raise ccxt.InvalidOrder("Binance Hedge Mode rejects reduceOnly combined with closePosition")

            trig_val = p.get("triggerPrice", p.get("stopPrice"))
            client_algo_id = p.get("clientAlgoId") or p.get("newClientOrderId") or p.get("clientOrderId") or f"auto_{oid}"
            info_dict = {
                "algoId": oid,
                "clientAlgoId": client_algo_id,
                "algoType": "CONDITIONAL",
                "orderType": t_upper,
                "symbol": symbol.replace("/", ""),
                "side": side.upper(),
                "positionSide": pos_side,
                "quantity": str(amount),
                "algoStatus": "NEW",
                "triggerPrice": str(trig_val) if trig_val is not None else None,
                "workingType": p.get("workingType", "CONTRACT_PRICE"),
                "closePosition": bool(p.get("closePosition", False)),
                "reduceOnly": bool(p.get("reduceOnly", True)) if self.position_mode != "hedge" else True,
                "createTime": int(time.time() * 1000),
            }
            order_obj = {
                "id": None if self.omit_algo_id_in_response else oid,
                "clientOrderId": client_algo_id,
                "symbol": symbol,
                "type": type.lower(),
                "side": side.lower(),
                "amount": float(amount),
                "filled": 0.0,
                "remaining": float(amount),
                "price": float(price) if price else None,
                "stopPrice": float(trig_val) if trig_val is not None else None,
                "triggerPrice": float(trig_val) if trig_val is not None else None,
                "status": "open",
                "reduceOnly": info_dict["reduceOnly"],
                "positionSide": pos_side,
                "timestamp": int(time.time() * 1000),
                "info": {} if self.omit_algo_id_in_response else info_dict,
            }
            # Stored ONLY in algo_open_orders (NOT standard_open_orders!) to verify trigger=True routing!
            stored = dict(order_obj)
            stored["id"] = oid
            stored["info"] = info_dict
            self.algo_open_orders[oid] = stored
            self.all_orders[oid] = stored
        else:
            trig_val = p.get("stopPrice", p.get("triggerPrice"))
            cid = p.get("newClientOrderId") or p.get("clientOrderId") or f"spot_{oid}"
            info_dict = {
                "orderId": oid,
                "clientOrderId": cid,
                "symbol": symbol.replace("/", ""),
                "side": side.upper(),
                "type": t_upper,
                "origQty": str(amount),
                "executedQty": "0.000",
                "price": str(price) if price else "0",
                "stopPrice": str(trig_val) if trig_val is not None else None,
                "status": "NEW",
            }
            order_obj = {
                "id": oid,
                "clientOrderId": cid,
                "symbol": symbol,
                "type": type.lower(),
                "side": side.lower(),
                "amount": float(amount),
                "filled": 0.0,
                "remaining": float(amount),
                "price": float(price) if price else None,
                "stopPrice": float(trig_val) if trig_val is not None else None,
                "status": "open",
                "reduceOnly": False,
                "timestamp": int(time.time() * 1000),
                "info": info_dict,
            }
            self.standard_open_orders[oid] = order_obj
            self.all_orders[oid] = order_obj

        if self.accept_create_then_timeout:
            raise ccxt.RequestTimeout("Read timed out after exchange accepted order")

        return order_obj

    def fetch_open_orders(self, symbol=None, since=None, limit=None, params=None):
        p = dict(params or {})
        self.fetch_open_calls.append({"symbol": symbol, "params": p})
        if self.return_malformed_open_orders:
            return ["MALFORMED_PAYLOAD"]
        is_trigger = bool(p.get("trigger") or p.get("stop"))
        pool = self.algo_open_orders if (self.market_type == "futures" and is_trigger) else self.standard_open_orders
        res = list(pool.values())
        if is_trigger and self.return_duplicate_algo_orders and res:
            dup = dict(res[0])
            dup["id"] = str(int(res[0]["id"]) + 999)
            dup["info"] = dict(res[0]["info"], algoId=dup["id"])
            res.append(dup)
        return res

    def fetch_order(self, id, symbol=None, params=None):
        p = dict(params or {})
        self.fetch_order_calls.append({"id": id, "symbol": symbol, "params": p})
        is_trigger = bool(p.get("trigger"))
        if self.market_type == "futures" and is_trigger:
            client_algo = p.get("clientAlgoId")
            if client_algo:
                for o in self.all_orders.values():
                    if o.get("clientOrderId") == client_algo or o.get("info", {}).get("clientAlgoId") == client_algo:
                        return o
                raise ccxt.OrderNotFound(f"Algo order clientAlgoId={client_algo} not found")
            if id and str(id) in self.all_orders:
                return self.all_orders[str(id)]
            raise ccxt.OrderNotFound(f"Algo order id={id} not found")
        if id and str(id) in self.all_orders:
            return self.all_orders[str(id)]
        raise ccxt.OrderNotFound(f"Standard order id={id} not found")

    def cancel_order(self, id, symbol=None, params=None):
        p = dict(params or {})
        self.cancel_calls.append({"id": id, "symbol": symbol, "params": p})
        if self.fail_cancel_before_accept:
            raise ccxt.NetworkError("Connection refused before cancel reached exchange")

        oid = str(id) if id is not None else None
        is_trigger = bool(p.get("trigger"))
        pool = self.algo_open_orders if (self.market_type == "futures" and is_trigger) else self.standard_open_orders

        target_key = None
        if oid and oid in pool:
            target_key = oid
        elif p.get("clientAlgoId"):
            for k, v in pool.items():
                if v.get("clientOrderId") == p["clientAlgoId"]:
                    target_key = k
                    break

        if target_key is None:
            raise ccxt.OrderNotFound(f"Order {id} not found in {'algo' if is_trigger else 'standard'} pool")

        if not self.ignore_cancel_leave_order_open:
            cancelled = pool.pop(target_key)
            cancelled["status"] = "canceled"
            if "algoStatus" in cancelled.get("info", {}):
                cancelled["info"]["algoStatus"] = "CANCELED"
        else:
            cancelled = dict(pool[target_key])

        if self.accept_cancel_then_timeout:
            raise ccxt.RequestTimeout("Cancel accepted by exchange, acknowledgement lost")

        return cancelled


class BybitV5FakeExchange:
    """Stateful fake Bybit V5 Linear Futures exchange separating regular vs StopOrder open orders."""
    def __init__(self, position_mode="hedge", tick_size="0.10", step_size="0.001"):
        self.id = "bybit"
        self.name = "bybit"
        self.position_mode = position_mode
        self.tick_size = tick_size
        self.step_size = step_size
        self.regular_open_orders = {}
        self.stop_open_orders = {}
        self.positions = {}
        self._next_id = 8000
        self.create_calls = []
        self.fetch_open_calls = []
        self.sl_submissions = 0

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
                "updatedTime": str(int(time.time() * 1000)),
            },
        }

    def fetch_positions(self, symbols=None, params=None):
        return list(self.positions.values())

    def create_order(self, symbol, type, side, amount, price=None, params=None):
        p = dict(params or {})
        self.create_calls.append({"symbol": symbol, "type": type, "side": side, "amount": amount, "params": p})
        self._next_id += 1
        oid = str(self._next_id)
        cid = p.get("orderLinkId") or p.get("clientOrderId") or f"by_{oid}"
        trig = p.get("triggerPrice") or p.get("stopPrice")
        pos_idx = p.get("positionIdx", 0)
        trig_dir = p.get("triggerDirection")
        self.sl_submissions += 1
        order_obj = {
            "id": oid,
            "clientOrderId": cid,
            "symbol": symbol,
            "type": type,
            "side": side,
            "amount": float(amount),
            "filled": 0.0,
            "remaining": float(amount),
            "stopPrice": float(trig) if trig is not None else None,
            "triggerPrice": float(trig) if trig is not None else None,
            "status": "open",
            "reduceOnly": bool(p.get("reduceOnly", True)),
            "positionIdx": pos_idx,
            "timestamp": int(time.time() * 1000),
            "info": {
                "orderId": oid,
                "orderLinkId": cid,
                "positionIdx": pos_idx,
                "triggerPrice": str(trig) if trig is not None else None,
                "triggerDirection": trig_dir,
                "reduceOnly": bool(p.get("reduceOnly", True)),
                "stopOrderType": "TakeProfit" if "take_profit" in str(type).lower() else "StopLoss",
                "orderStatus": "Untriggered",
            },
        }
        self.stop_open_orders[oid] = order_obj
        return order_obj

    def fetch_open_orders(self, symbol=None, since=None, limit=None, params=None):
        p = dict(params or {})
        self.fetch_open_calls.append({"symbol": symbol, "params": p})
        if p.get("trigger") or p.get("orderFilter") == "StopOrder":
            return list(self.stop_open_orders.values())
        return list(self.regular_open_orders.values())

    def cancel_order(self, id, symbol=None, params=None):
        oid = str(id)
        if oid in self.stop_open_orders:
            o = self.stop_open_orders.pop(oid)
            o["status"] = "canceled"
            return o
        raise ccxt.OrderNotFound(f"Bybit stop order {oid} not found")


# ==============================================================================
# SUBPROCESS WORKERS FOR MULTIPROCESS LOCKING, CONTENTION & RESTART E2E TESTS
# ==============================================================================
SUBPROCESS_WORKER_CODE = r"""
import os, sys, json, time
sys.path.insert(0, sys.argv[1])
from decimal import Decimal
from unittest.mock import patch
import multi_exchange_trader
from exchange_reconciliation import (
    DurableProtectionManager,
    DurableExecutionManager,
    StartupRecoveryManager,
    CrossProcessAdvisoryLock,
    ProtectionIntent,
    ProtectionSubmissionStatus,
    PositionLifecycleState,
    OrderIntent,
    kill_switch,
    GlobalTradingState,
)
from tests.test_phase9_3_execution_safety import BinanceAlgoFakeExchange

mode = sys.argv[2]
state_dir = sys.argv[3]
extra_arg = sys.argv[4] if len(sys.argv) > 4 else ""

if mode == "hold_lock_and_sleep":
    env_dir = os.path.join(state_dir, "testnet")
    ready_file = os.path.join(state_dir, "holder_ready.json")
    with CrossProcessAdvisoryLock(env_dir, timeout_sec=5.0) as guard:
        with open(ready_file, "w", encoding="utf-8") as f:
            json.dump({"pid": os.getpid(), "fencing_token": guard.fencing_token}, f)
        time.sleep(float(extra_arg))
    sys.exit(0)

elif mode == "hold_lock_and_crash":
    env_dir = os.path.join(state_dir, "testnet")
    ready_file = os.path.join(state_dir, "crash_ready.json")
    guard = CrossProcessAdvisoryLock(env_dir, timeout_sec=5.0)
    guard.__enter__()
    with open(ready_file, "w", encoding="utf-8") as f:
        json.dump({"pid": os.getpid(), "fencing_token": guard.fencing_token}, f)
    # Hard abrupt OS process exit WITHOUT calling __exit__! Kernel must auto-release lock!
    os._exit(137)

elif mode == "compete_submit_sl":
    shared_ex_file = extra_arg
    prot_mgr = DurableProtectionManager(storage_dir=state_dir)
    fake_ex = BinanceAlgoFakeExchange(market_type="futures", position_mode="hedge")

    orig_create = fake_ex.create_order
    def tracked_create(*a, **kw):
        res = orig_create(*a, **kw)
        with open(shared_ex_file, "a", encoding="utf-8") as af:
            af.write(json.dumps({"pid": os.getpid(), "algo_id": res["id"], "cid": res["clientOrderId"]}) + "\n")
        return res
    fake_ex.create_order = tracked_create

    with patch("multi_exchange_trader.get_exchange_client", return_value=fake_ex):
        res = multi_exchange_trader.place_native_stop_loss(
            exchange_name="binance",
            symbol="BTC/USDT",
            position_side="LONG",
            quantity=0.5,
            stop_price=48000.0,
            market_type="futures",
            environment="testnet",
            parent_intent_id="MP_PARENT_01",
            client_order_id="BOT_BN_MP_SL_V1",
            position_mode="hedge",
            protection_manager=prot_mgr,
        )
    print(json.dumps({"pid": os.getpid(), "success": res.get("success"), "reason_code": res.get("reason_code"), "status": res.get("status")}))
    sys.exit(0)

elif mode == "e2e_phase1_submit_timeout_crash":
    wire_file = extra_arg
    exec_mgr = DurableExecutionManager(storage_dir=state_dir)
    prot_mgr = exec_mgr.protection_manager
    fake_ex = BinanceAlgoFakeExchange(market_type="futures", position_mode="hedge")
    fake_ex.seed_position(symbol="BTC/USDT", side="LONG", quantity="0.500", entry_price="50000.00")

    entry_intent = OrderIntent(
        client_order_id="ENTRY_P93_E2E",
        symbol="BTC/USDT",
        exchange="binance",
        market_type="futures",
        side="LONG",
        quantity=0.5,
        filled_quantity=0.5,
        average_price=50000.0,
        stop_loss=48000.0,
        take_profit=54000.0,
        environment="testnet",
        account_id="primary",
        state=PositionLifecycleState.FILLED_UNPROTECTED.value,
    )
    exec_mgr.record_intent(entry_intent)

    fake_ex.accept_create_then_timeout = True
    with patch("multi_exchange_trader.get_exchange_client", return_value=fake_ex):
        sl_res = multi_exchange_trader.place_native_stop_loss(
            exchange_name="binance",
            symbol="BTC/USDT",
            position_side="LONG",
            quantity=0.5,
            stop_price=48000.0,
            market_type="futures",
            environment="testnet",
            parent_intent_id="ENTRY_P93_E2E",
            client_order_id="BOT_BN_P93_E2E_SL1",
            position_mode="hedge",
            protection_manager=prot_mgr,
        )

    with open(wire_file, "w", encoding="utf-8") as wf:
        json.dump({
            "algo_open_orders": fake_ex.algo_open_orders,
            "positions": fake_ex.positions,
            "next_id": fake_ex._next_id,
            "create_calls": fake_ex.create_calls,
            "phase1_sl_res": sl_res,
            "phase1_kill_switch": kill_switch.state.value,
        }, wf)
    os._exit(99)

elif mode == "e2e_phase2_restart_recover":
    wire_file = extra_arg
    with open(wire_file, "r", encoding="utf-8") as wf:
        wire = json.load(wf)
    fake_ex = BinanceAlgoFakeExchange(market_type="futures", position_mode="hedge")
    fake_ex.algo_open_orders = wire["algo_open_orders"]
    fake_ex.all_orders = dict(wire["algo_open_orders"])
    fake_ex.positions = wire["positions"]
    fake_ex._next_id = max([int(wire.get("next_id", 5000))] + [int(k) for k in fake_ex.algo_open_orders.keys() if str(k).isdigit()])

    exec_mgr = DurableExecutionManager(storage_dir=state_dir)
    rec_mgr = StartupRecoveryManager(execution_manager=exec_mgr)
    kill_switch.state = GlobalTradingState.RECOVERY_REQUIRED

    with patch("multi_exchange_trader.get_exchange_client", return_value=fake_ex):
        ok1, err1 = rec_mgr.recover_unresolved_execution_intents(environment="testnet")
        ok2, err2 = rec_mgr.recover_unresolved_execution_intents(environment="testnet")

    intents = exec_mgr.protection_manager.get_intents_for_parent("ENTRY_P93_E2E", environment="testnet")
    parent_intent = exec_mgr.get_intent("ENTRY_P93_E2E", environment="testnet")
    out = {
        "ok1": ok1,
        "err1": err1,
        "ok2": ok2,
        "err2": err2,
        "sl_submissions_during_recovery": fake_ex.sl_submissions,
        "tp_submissions_during_recovery": fake_ex.tp_submissions,
        "final_algo_order_count": len(fake_ex.algo_open_orders),
        "fetch_open_calls": fake_ex.fetch_open_calls,
        "create_calls_during_recovery": fake_ex.create_calls,
        "kill_switch_after": kill_switch.state.value,
        "parent_state": parent_intent.state if parent_intent else None,
        "intents": {p.protection_type: {"protection_intent_id": p.protection_intent_id, "generation_id": p.generation_id, "status": p.status.value, "algo_id": p.algo_order_id, "cid": p.client_order_id, "attempts": p.attempt_count, "fencing_token": p.fencing_token} for p in intents},
    }
    print(json.dumps(out))
    sys.exit(0)
"""


class TestPhase93ExecutionSafety(unittest.TestCase):
    def setUp(self):
        self.temp_dir = tempfile.mkdtemp(prefix="phase9_3_test_")
        os.makedirs(os.path.join(self.temp_dir, "testnet"), exist_ok=True)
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
    # TASK 1: PROTECTION SUBMISSION STATE POLICY (9 MANDATORY TESTS)
    # ==========================================================================
    def test_t1_00_centralized_state_policy_covers_all_12_states(self):
        all_states = set(ProtectionSubmissionStatus)
        self.assertEqual(set(PROTECTION_STATE_POLICY.keys()), all_states)
        self.assertEqual(len(PROTECTION_STATE_POLICY), 12)
        for st, rule in PROTECTION_STATE_POLICY.items():
            if not rule.is_terminal and not rule.counts_as_protected:
                self.assertIn(st, NON_TERMINAL_PROTECTION_STATES)
            if rule.is_terminal:
                self.assertIn(st, TERMINAL_PROTECTION_STATES)
            if not rule.allow_new_submission and not rule.allow_authorized_retry:
                self.assertIn(st, BLOCK_RESUBMISSION_PROTECTION_STATES)

    def test_t1_01_intent_created_blocks_new_generation(self):
        """Finding A.1: Existing INTENT_CREATED intent MUST block a new generation under same parent/group."""
        fake_ex = BinanceAlgoFakeExchange(market_type="futures", position_mode="one_way")
        self.prot_mgr.record_intent(ProtectionIntent(
            protection_intent_id="prot_sl_gen1",
            parent_execution_intent_id="PARENT_A1",
            exchange="binance", environment="testnet", account_id="primary",
            market_type="futures", symbol="BTC/USDT", position_side="LONG",
            position_index=None, protection_type="STOP_LOSS",
            client_order_id="CID_GEN1_SL", exchange_order_id=None,
            expected_quantity=Decimal("0.500"), trigger_price=Decimal("48000.00"),
            limit_price=None, status=ProtectionSubmissionStatus.INTENT_CREATED,
            version=1, attempt_count=0,
        ))

        with patch("multi_exchange_trader.get_exchange_client", return_value=fake_ex):
            res = multi_exchange_trader.place_native_stop_loss(
                exchange_name="binance", symbol="BTC/USDT", position_side="LONG",
                quantity=0.5, stop_price=48100.0, market_type="futures",
                environment="testnet", parent_intent_id="PARENT_A1",
                client_order_id="CID_GEN2_BYPASS_ATTEMPT",
                protection_manager=self.prot_mgr,
            )
        self.assertFalse(res["success"])
        self.assertEqual(res["reason_code"], "DUPLICATE_PROTECTION_BLOCKED")
        self.assertIn("DUPLICATE_PROTECTION_BLOCKED:INTENT_CREATED", res["error"])
        self.assertEqual(fake_ex.sl_submissions, 0)
        self.assertEqual(len(fake_ex.algo_open_orders), 0)

    def test_t1_02_confirmed_rejected_blocks_different_client_id_without_retry_auth(self):
        """Finding A.2: CONFIRMED_REJECTED MUST block retry or new client ID unless explicitly authorized."""
        fake_ex = BinanceAlgoFakeExchange(market_type="futures", position_mode="one_way")
        fake_ex.fail_create_confirmed_reject = True

        with patch("multi_exchange_trader.get_exchange_client", return_value=fake_ex):
            res1 = multi_exchange_trader.place_native_stop_loss(
                exchange_name="binance", symbol="BTC/USDT", position_side="LONG",
                quantity=0.5, stop_price=48000.0, market_type="futures",
                environment="testnet", parent_intent_id="PARENT_A2",
                client_order_id="CID_A2_ORIG",
                protection_manager=self.prot_mgr,
            )
        self.assertFalse(res1["success"])
        self.assertEqual(res1["status"], ProtectionSubmissionStatus.CONFIRMED_REJECTED.value)

        # Try bypassing with a DIFFERENT client order ID without authorize_retry()
        fake_ex.fail_create_confirmed_reject = False
        with patch("multi_exchange_trader.get_exchange_client", return_value=fake_ex):
            res2 = multi_exchange_trader.place_native_stop_loss(
                exchange_name="binance", symbol="BTC/USDT", position_side="LONG",
                quantity=0.5, stop_price=48000.0, market_type="futures",
                environment="testnet", parent_intent_id="PARENT_A2",
                client_order_id="CID_A2_NEW_BYPASS",
                protection_manager=self.prot_mgr,
            )
        self.assertFalse(res2["success"])
        self.assertEqual(res2["reason_code"], "DUPLICATE_PROTECTION_BLOCKED")
        self.assertIn("BYPASS_REJECTED_WITH_NEW_ID_BLOCKED:CONFIRMED_REJECTED", res2["error"])

        # Also try SAME client order ID without authorize_retry() -> blocked!
        with patch("multi_exchange_trader.get_exchange_client", return_value=fake_ex):
            res3 = multi_exchange_trader.place_native_stop_loss(
                exchange_name="binance", symbol="BTC/USDT", position_side="LONG",
                quantity=0.5, stop_price=48000.0, market_type="futures",
                environment="testnet", parent_intent_id="PARENT_A2",
                client_order_id="CID_A2_ORIG",
                protection_manager=self.prot_mgr,
            )
        self.assertFalse(res3["success"])
        self.assertEqual(len(fake_ex.algo_open_orders), 0)

    def test_t1_03_confirmed_rejected_with_explicit_retry_authorization_preserves_generation(self):
        """Task 1.6 #3: Explicit authorize_retry() permits retry on SAME generation and records attempt history."""
        fake_ex = BinanceAlgoFakeExchange(market_type="futures", position_mode="one_way")
        fake_ex.fail_create_confirmed_reject = True

        with patch("multi_exchange_trader.get_exchange_client", return_value=fake_ex):
            res1 = multi_exchange_trader.place_native_stop_loss(
                exchange_name="binance", symbol="BTC/USDT", position_side="LONG",
                quantity=0.5, stop_price=48000.0, market_type="futures",
                environment="testnet", parent_intent_id="PARENT_A3",
                client_order_id="CID_A3_STABLE",
                protection_manager=self.prot_mgr,
            )
        pid = res1["protection_intent_id"]
        pi_before = self.prot_mgr.get_intent(pid, environment="testnet")
        self.assertEqual(pi_before.status, ProtectionSubmissionStatus.CONFIRMED_REJECTED)
        self.assertEqual(pi_before.attempt_count, 1)
        orig_gen_id = pi_before.generation_id

        auth_res = self.prot_mgr.authorize_retry(
            protection_intent_id=pid,
            reason="Operator confirmed trigger price valid after mark price stabilized",
            environment="testnet",
        )
        self.assertIsNotNone(auth_res)

        fake_ex.fail_create_confirmed_reject = False
        with patch("multi_exchange_trader.get_exchange_client", return_value=fake_ex):
            res2 = multi_exchange_trader.place_native_stop_loss(
                exchange_name="binance", symbol="BTC/USDT", position_side="LONG",
                quantity=0.5, stop_price=48000.0, market_type="futures",
                environment="testnet", parent_intent_id="PARENT_A3",
                protection_intent_id=pid,
                client_order_id="CID_A3_STABLE",
                protection_manager=self.prot_mgr,
            )
        self.assertTrue(res2["success"])
        self.assertEqual(len(fake_ex.algo_open_orders), 1)
        pi_after = self.prot_mgr.get_intent(pid, environment="testnet")
        self.assertEqual(pi_after.generation_id, orig_gen_id)
        self.assertEqual(pi_after.version, 1)
        self.assertEqual(pi_after.attempt_count, 2)
        self.assertEqual(len(pi_after.attempts), 2)
        self.assertFalse(pi_after.retry_authorized, "One-shot retry authorization must be consumed!")

    def test_t1_04_05_06_accepted_unverified_submission_unknown_recovery_required_block_retry_and_new_gen(self):
        fake_ex = BinanceAlgoFakeExchange(market_type="futures")
        for idx, st in enumerate([
            ProtectionSubmissionStatus.ACCEPTED_UNVERIFIED,
            ProtectionSubmissionStatus.SUBMISSION_UNKNOWN,
            ProtectionSubmissionStatus.RECOVERY_REQUIRED,
        ]):
            parent_id = f"PARENT_BLOCK_{idx}"
            self.prot_mgr.record_intent(ProtectionIntent(
                protection_intent_id=f"prot_sl_blk_{idx}",
                parent_execution_intent_id=parent_id,
                exchange="binance", environment="testnet", account_id="primary",
                market_type="futures", symbol="BTC/USDT", position_side="LONG",
                position_index=None, protection_type="STOP_LOSS",
                client_order_id=f"CID_BLK_{idx}", exchange_order_id=None,
                expected_quantity=Decimal("0.5"), trigger_price=Decimal("48000"),
                limit_price=None, status=st, version=1, attempt_count=1,
            ))
            with patch("multi_exchange_trader.get_exchange_client", return_value=fake_ex):
                r_same = multi_exchange_trader.place_native_stop_loss(
                    exchange_name="binance", symbol="BTC/USDT", position_side="LONG",
                    quantity=0.5, stop_price=48000.0, market_type="futures",
                    environment="testnet", parent_intent_id=parent_id,
                    client_order_id=f"CID_BLK_{idx}", protection_manager=self.prot_mgr,
                )
                r_new = multi_exchange_trader.place_native_stop_loss(
                    exchange_name="binance", symbol="BTC/USDT", position_side="LONG",
                    quantity=0.5, stop_price=48500.0, market_type="futures",
                    environment="testnet", parent_intent_id=parent_id,
                    client_order_id=f"CID_NEW_GEN_{idx}", protection_manager=self.prot_mgr,
                )
            self.assertFalse(r_same["success"])
            self.assertFalse(r_new["success"])
        self.assertEqual(fake_ex.sl_submissions, 0)
        self.assertEqual(len(fake_ex.algo_open_orders), 0)

    def test_t1_07_concurrent_separate_processes_submitting_same_generation(self):
        """Task 1.6 #7 & Task 4.3: Separate OS Python processes competing for the same generation -> 1 order."""
        worker_script = os.path.join(self.temp_dir, "mp_worker.py")
        with open(worker_script, "w", encoding="utf-8") as f:
            f.write(SUBPROCESS_WORKER_CODE)
        shared_net_log = os.path.join(self.temp_dir, "network_submissions.jsonl")

        procs = [
            subprocess.Popen(
                [sys.executable, worker_script, REPO_ROOT, "compete_submit_sl", self.temp_dir, shared_net_log],
                stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True,
            )
            for _ in range(4)
        ]
        results = []
        for p in procs:
            out, err = p.communicate(timeout=25)
            self.assertEqual(p.returncode, 0, f"Worker failed: {err}")
            last_line = [ln for ln in out.strip().splitlines() if ln.strip().startswith("{")][-1]
            results.append(json.loads(last_line))

        successes = [r for r in results if r["success"]]
        blocked = [r for r in results if not r["success"]]
        self.assertEqual(len(successes), 1, f"Expected exactly 1 winning process, got: {results}")
        self.assertEqual(len(blocked), 3)

        with open(shared_net_log, "r", encoding="utf-8") as nf:
            net_lines = [ln for ln in nf.read().splitlines() if ln.strip()]
        self.assertEqual(len(net_lines), 1, "More than 1 network submission occurred across processes!")

    def test_t1_08_09_repeated_recovery_and_legitimate_new_generation_after_verified(self):
        """Task 1.6 #8 & #9: Repeated recovery creates 0 duplicates; legitimate v2 replacement succeeds after v1 VERIFIED."""
        fake_ex = BinanceAlgoFakeExchange(market_type="futures", position_mode="hedge")
        fake_ex.seed_position(symbol="BTC/USDT", side="LONG", quantity="0.500", entry_price="50000.00")

        self.exec_mgr.record_intent(OrderIntent(
            client_order_id="PARENT_T1_89",
            symbol="BTC/USDT", exchange="binance", market_type="futures",
            side="LONG", quantity=0.5, filled_quantity=0.5,
            average_price=50000.0, stop_loss=48000.0, take_profit=0.0,
            environment="testnet", account_id="primary",
            state=PositionLifecycleState.FILLED_UNPROTECTED.value,
        ))
        orig_tp_req = config.REQUIRE_NATIVE_EXCHANGE_TP
        config.REQUIRE_NATIVE_EXCHANGE_TP = False
        try:
            with patch("multi_exchange_trader.get_exchange_client", return_value=fake_ex):
                sl1 = multi_exchange_trader.place_native_stop_loss(
                    exchange_name="binance", symbol="BTC/USDT", position_side="LONG",
                    quantity=0.5, stop_price=48000.0, market_type="futures",
                    environment="testnet", parent_intent_id="PARENT_T1_89",
                    position_mode="hedge", protection_manager=self.prot_mgr,
                )
                rec = StartupRecoveryManager(execution_manager=self.exec_mgr)
                ok1, err1 = rec.recover_unresolved_execution_intents(environment="testnet")
                ok2, err2 = rec.recover_unresolved_execution_intents(environment="testnet")
                self.assertTrue(ok1, f"err1={err1}")
                self.assertTrue(ok2, f"err2={err2}")
                self.assertEqual(fake_ex.sl_submissions, 1)
                self.assertEqual(len(fake_ex.algo_open_orders), 1)

                # Now v1 is VERIFIED -> legitimate v2 trailing replacement is allowed
                rep = multi_exchange_trader.replace_native_stop_loss(
                    exchange_name="binance", symbol="BTC/USDT", position_side="LONG",
                    quantity=0.5, new_stop_price=49500.0,
                    previous_protection_intent_id=sl1["protection_intent_id"],
                    parent_intent_id="PARENT_T1_89",
                    market_type="futures", environment="testnet",
                    position_mode="hedge", protection_manager=self.prot_mgr,
                )
                self.assertTrue(rep["success"], f"Legitimate v2 failed: {rep}")
                self.assertEqual(rep["version"], 2)
                self.assertEqual(len(fake_ex.algo_open_orders), 1)
                v1_pi = self.prot_mgr.get_intent(sl1["protection_intent_id"], environment="testnet")
                v2_pi = self.prot_mgr.get_intent(rep["protection_intent_id"], environment="testnet")
                self.assertEqual(v1_pi.status, ProtectionSubmissionStatus.SUPERSEDED)
                self.assertEqual(v2_pi.status, ProtectionSubmissionStatus.VERIFIED)
        finally:
            config.REQUIRE_NATIVE_EXCHANGE_TP = orig_tp_req

    # ==========================================================================
    # TASK 2: STRICT POSITION & PROTECTIVE ORDER VERIFICATION (18 CASES)
    # ==========================================================================
    def _make_base_sl_intent(self, **overrides) -> ProtectionIntent:
        tick_val = overrides.get("tick_size", Decimal("0.10"))
        step_val = overrides.get("step_size", Decimal("0.001"))
        ex_val = overrides.get("exchange", "binance")
        env_val = overrides.get("environment", "testnet")
        acc_val = overrides.get("account_id", "primary")
        mkt_val = overrides.get("market_type", "futures")
        sym_val = overrides.get("symbol", "BTC/USDT")
        params = dict(
            protection_intent_id="prot_sl_verify",
            parent_execution_intent_id="PARENT_VERIFY",
            exchange=ex_val,
            environment=env_val,
            account_id=acc_val,
            market_type=mkt_val,
            symbol=sym_val,
            position_side="LONG",
            position_index=None,
            position_mode="hedge",
            protection_type="STOP_LOSS",
            client_order_id="CID_VERIFY_SL",
            exchange_order_id="5001",
            expected_quantity=Decimal("0.500"),
            trigger_price=Decimal("48000.10"),
            limit_price=None,
            status=ProtectionSubmissionStatus.ACCEPTED_UNVERIFIED,
            tick_size=tick_val,
            step_size=step_val,
            precision_context={
                "exchange": ex_val,
                "environment": env_val,
                "account_id": acc_val,
                "market_type": mkt_val,
                "symbol": sym_val,
                "tick_size": str(tick_val),
                "step_size": str(step_val),
                "retrieved_at": datetime.now(timezone.utc).isoformat(),
                "metadata_version": "p9_3_fixture_v1",
            },
        )
        params.update(overrides)
        return ProtectionIntent(**params)

    def _make_base_exchange_order(self, **overrides) -> ExchangeOrder:
        now_dt = datetime.now(timezone.utc)
        params = dict(
            id="5001",
            symbol="BTC/USDT",
            type="stop_market",
            side="sell",
            amount=0.500,
            price=None,
            stop_price=48000.10,
            trigger_price=48000.10,
            status="open",
            is_reduce_only=True,
            client_order_id="CID_VERIFY_SL",
            exchange="binance",
            environment="testnet",
            account_id="primary",
            position_side="LONG",
            position_index=None,
            fetched_at=now_dt,
            is_algo_order=True,
            algo_order_id="5001",
            close_position=False,
            raw_data={"algoId": "5001", "clientAlgoId": "CID_VERIFY_SL", "positionSide": "LONG", "triggerPrice": "48000.10"},
        )
        params.update(overrides)
        return ExchangeOrder(**params)

    def test_t2_01_02_03_04_binance_hedge_rejects_both_and_accepts_exact_long_short_and_oneway_both(self):
        now_dt = datetime.now(timezone.utc)

        # 1. Binance Hedge LONG with positionSide="BOTH" -> REJECTED! (Finding B.1)
        pi_long = self._make_base_sl_intent(position_side="LONG", position_mode="hedge")
        ord_both = self._make_base_exchange_order(position_side="BOTH")
        ok, _, reason = CrashRecoveryManager._reconcile_protection_intent_against_open_orders(
            pi_long, [ord_both], Decimal("0.500"), fetched_at=now_dt, snapshot_complete=True
        )
        self.assertFalse(ok)
        self.assertIn("HEDGE_MODE_REJECTS_BOTH_POSITION_SIDE", reason)

        # 2. Binance Hedge SHORT with positionSide="BOTH" -> REJECTED!
        pi_short = self._make_base_sl_intent(position_side="SHORT", position_mode="hedge")
        ord_short_both = self._make_base_exchange_order(side="buy", position_side="BOTH")
        ok, _, reason = CrashRecoveryManager._reconcile_protection_intent_against_open_orders(
            pi_short, [ord_short_both], Decimal("0.500"), fetched_at=now_dt, snapshot_complete=True
        )
        self.assertFalse(ok)
        self.assertIn("HEDGE_MODE_REJECTS_BOTH_POSITION_SIDE", reason)

        # 3. Correct Binance Hedge LONG & SHORT -> ACCEPTED!
        ord_long_ok = self._make_base_exchange_order(position_side="LONG")
        ok_l, _, reason_l = CrashRecoveryManager._reconcile_protection_intent_against_open_orders(
            pi_long, [ord_long_ok], Decimal("0.500"), fetched_at=now_dt, snapshot_complete=True
        )
        self.assertTrue(ok_l, reason_l)

        ord_short_ok = self._make_base_exchange_order(side="buy", position_side="SHORT")
        ok_s, _, reason_s = CrashRecoveryManager._reconcile_protection_intent_against_open_orders(
            pi_short, [ord_short_ok], Decimal("0.500"), fetched_at=now_dt, snapshot_complete=True
        )
        self.assertTrue(ok_s, reason_s)

        # 4. Binance One-way BOTH -> ACCEPTED (and LONG in One-way -> REJECTED)
        pi_ow = self._make_base_sl_intent(position_side="LONG", position_mode="one_way")
        ok_ow, _, reason_ow = CrashRecoveryManager._reconcile_protection_intent_against_open_orders(
            pi_ow, [ord_both], Decimal("0.500"), fetched_at=now_dt, snapshot_complete=True
        )
        self.assertTrue(ok_ow, reason_ow)
        ok_ow_bad, _, reason_ow_bad = CrashRecoveryManager._reconcile_protection_intent_against_open_orders(
            pi_ow, [ord_long_ok], Decimal("0.500"), fetched_at=now_dt, snapshot_complete=True
        )
        self.assertFalse(ok_ow_bad)
        self.assertIn("ONE_WAY_MODE_REJECTS_HEDGE_POSITION_SIDE", reason_ow_bad)

    def test_t2_05_06_bybit_incorrect_and_missing_position_idx_and_trigger_direction(self):
        now_dt = datetime.now(timezone.utc)
        pi_by = self._make_base_sl_intent(
            exchange="bybit", position_side="LONG", position_mode="hedge", position_index=1
        )
        # Wrong positionIdx=2 for LONG
        ord_wrong_idx = self._make_base_exchange_order(
            exchange="bybit", position_side=None, position_index=2, trigger_direction=2, raw_data={}
        )
        ok, _, reason = CrashRecoveryManager._reconcile_protection_intent_against_open_orders(
            pi_by, [ord_wrong_idx], Decimal("0.500"), fetched_at=now_dt, snapshot_complete=True
        )
        self.assertFalse(ok)
        self.assertIn("POSITION_INDEX_MISMATCH", reason)

        # Missing positionIdx
        ord_missing_idx = self._make_base_exchange_order(
            exchange="bybit", position_side=None, position_index=None, raw_data={}
        )
        ok, _, reason = CrashRecoveryManager._reconcile_protection_intent_against_open_orders(
            pi_by, [ord_missing_idx], Decimal("0.500"), fetched_at=now_dt, snapshot_complete=True
        )
        self.assertFalse(ok)
        self.assertIn("MISSING_POSITION_INDEX", reason)

        # Wrong triggerDirection (LONG SL must fall -> triggerDirection=2, not 1)
        ord_wrong_dir = self._make_base_exchange_order(
            exchange="bybit", position_side=None, position_index=1, trigger_direction=1, raw_data={}
        )
        ok, _, reason = CrashRecoveryManager._reconcile_protection_intent_against_open_orders(
            pi_by, [ord_wrong_dir], Decimal("0.500"), fetched_at=now_dt, snapshot_complete=True
        )
        self.assertFalse(ok)
        self.assertIn("TRIGGER_DIRECTION_MISMATCH", reason)

    def test_t2_07_08_09_trigger_price_tick_size_strictness_no_half_percent_tolerance(self):
        """Finding B.2: Even 1 tick away (0.10 on 48000.10 = 0.0002%) MUST be rejected!"""
        now_dt = datetime.now(timezone.utc)
        pi = self._make_base_sl_intent(trigger_price=Decimal("48000.10"), tick_size=Decimal("0.10"))

        # Exact tick match (including unrounded persisted trigger 48000.104 quantized to 48000.10)
        pi_unrounded = self._make_base_sl_intent(trigger_price=Decimal("48000.104"), tick_size=Decimal("0.10"))
        ord_exact = self._make_base_exchange_order(stop_price=48000.10, trigger_price=48000.10)
        ok_eq, _, r_eq = CrashRecoveryManager._reconcile_protection_intent_against_open_orders(
            pi_unrounded, [ord_exact], Decimal("0.500"), fetched_at=now_dt, snapshot_complete=True
        )
        self.assertTrue(ok_eq, r_eq)

        # 1 tick away (48000.20 vs 48000.10) -> REJECTED! (Previously 0.5% allowed ±240 USDT!)
        ord_1tick = self._make_base_exchange_order(stop_price=48000.20, trigger_price=48000.20)
        ok_1, _, r_1 = CrashRecoveryManager._reconcile_protection_intent_against_open_orders(
            pi, [ord_1tick], Decimal("0.500"), fetched_at=now_dt, snapshot_complete=True
        )
        self.assertFalse(ok_1)
        self.assertIn("PROTECTION_TRIGGER_MISMATCH", r_1)

        # Multiple ticks away (48050.00 — only 0.1% diff, well inside old 0.5% tolerance) -> REJECTED!
        ord_multi = self._make_base_exchange_order(stop_price=48050.00, trigger_price=48050.00)
        ok_m, _, r_m = CrashRecoveryManager._reconcile_protection_intent_against_open_orders(
            pi, [ord_multi], Decimal("0.500"), fetched_at=now_dt, snapshot_complete=True
        )
        self.assertFalse(ok_m)
        self.assertIn("PROTECTION_TRIGGER_MISMATCH", r_m)

        # Missing trigger price -> REJECTED!
        ord_no_trig = self._make_base_exchange_order(type="stop_market", stop_price=None, trigger_price=None)
        ok_nt, _, r_nt = CrashRecoveryManager._reconcile_protection_intent_against_open_orders(
            pi, [ord_no_trig], Decimal("0.500"), fetched_at=now_dt, snapshot_complete=True
        )
        self.assertFalse(ok_nt)
        self.assertIn("MISSING_TRIGGER_PRICE", r_nt)

    def test_t2_10_11_12_13_quantity_step_size_strictness_no_two_percent_shortfall_and_partial_tp(self):
        """Finding B.3: Even 1 step (0.001 on 0.500 = 0.2% shortfall) MUST fail SL coverage!"""
        now_dt = datetime.now(timezone.utc)
        pi = self._make_base_sl_intent(expected_quantity=Decimal("0.500"), step_size=Decimal("0.001"))

        # Exact coverage 0.500 -> PASS
        ord_exact = self._make_base_exchange_order(amount=0.500)
        ok, _, r = CrashRecoveryManager._reconcile_protection_intent_against_open_orders(
            pi, [ord_exact], Decimal("0.500"), fetched_at=now_dt, snapshot_complete=True
        )
        self.assertTrue(ok, r)

        # 1 step below (0.499 vs 0.500 -> 0.2% shortfall, previously accepted by 0.98!) -> REJECTED!
        ord_1step_short = self._make_base_exchange_order(amount=0.499)
        ok_1s, _, r_1s = CrashRecoveryManager._reconcile_protection_intent_against_open_orders(
            pi, [ord_1step_short], Decimal("0.500"), fetched_at=now_dt, snapshot_complete=True
        )
        self.assertFalse(ok_1s)
        self.assertIn("SL_QUANTITY_UNDERCOVERED", r_1s)

        # Multiple steps below (0.495 -> 1% shortfall) -> REJECTED!
        ord_mult_short = self._make_base_exchange_order(amount=0.495)
        ok_ms, _, r_ms = CrashRecoveryManager._reconcile_protection_intent_against_open_orders(
            pi, [ord_mult_short], Decimal("0.500"), fetched_at=now_dt, snapshot_complete=True
        )
        self.assertFalse(ok_ms)

        pos = ExchangePosition(
            symbol="BTC/USDT", side="LONG", quantity=0.500, entry_price=50000.0,
            exchange="binance", position_mode="hedge",
            raw_data={"snapshot_timestamp": time.time(), "positionSide": "LONG"},
        )
        vp_short = multi_exchange_trader.verify_position_protection(
            exchange_name="binance", symbol="BTC/USDT", expected_side="LONG",
            expected_quantity=0.500, require_sl=True, require_tp=False,
            open_orders=[ord_1step_short], matched_pos=pos, step_size="0.001", position_mode="hedge",
            orders_snapshot_complete=True, orders_fetched_at=datetime.now(timezone.utc),
        )
        self.assertEqual(vp_short.status, "FAIL")
        self.assertIn("QUANTITY_UNDERCOVERED", vp_short.reason_codes)

        # Partial TP coverage (TP1 = 0.175 of 0.500 = 35%): TP intent for 0.175 passes, while partial_tp_coverage=True & remaining=0.325!
        pi_tp1 = self._make_base_sl_intent(
            protection_intent_id="prot_tp1", protection_type="TP1",
            client_order_id="CID_TP1", exchange_order_id="5002", algo_order_id="5002",
            expected_quantity=Decimal("0.175"), trigger_price=Decimal("53000.00"),
            partial_coverage_allowed=True,
        )
        ord_tp1 = self._make_base_exchange_order(
            id="5002", algo_order_id="5002", client_order_id="CID_TP1", type="take_profit_market",
            amount=0.175, stop_price=53000.00, trigger_price=53000.00,
        )
        ok_tp1, _, r_tp1 = CrashRecoveryManager._reconcile_protection_intent_against_open_orders(
            pi_tp1, [ord_tp1], Decimal("0.500"), fetched_at=now_dt, snapshot_complete=True
        )
        self.assertTrue(ok_tp1, r_tp1)

        vp_full = multi_exchange_trader.verify_position_protection(
            exchange_name="binance", symbol="BTC/USDT", expected_side="LONG",
            expected_quantity=0.500, expected_entry_price=50000.0,
            require_sl=True, require_tp=True,
            open_orders=[ord_exact, ord_tp1], matched_pos=pos, step_size="0.001", position_mode="hedge",
            orders_snapshot_complete=True, orders_fetched_at=datetime.now(timezone.utc),
        )
        self.assertEqual(vp_full.status, "PASS")
        self.assertTrue(vp_full.details["partial_tp_coverage"])
        self.assertEqual(Decimal(vp_full.details["remaining_unprotected_tp_qty"]), Decimal("0.325"))

    def test_t2_14_15_16_17_18_missing_metadata_duplicates_and_stale_snapshots(self):
        now_dt = datetime.now(timezone.utc)
        pi = self._make_base_sl_intent()

        # Missing mandatory metadata (environment=None)
        ord_no_env = self._make_base_exchange_order(environment=None)
        ok, _, r = CrashRecoveryManager._reconcile_protection_intent_against_open_orders(
            pi, [ord_no_env], Decimal("0.500"), fetched_at=now_dt, snapshot_complete=True
        )
        self.assertFalse(ok)
        self.assertIn("MISSING_ORDER_ENVIRONMENT", r)

        # Multiple matching protective orders -> raises KillSwitch DUPLICATE_ORDER & preserves both IDs! (Task 2.5)
        pi_no_oid = self._make_base_sl_intent(exchange_order_id=None, algo_order_id=None)
        ord_dup1 = self._make_base_exchange_order(id="5001", algo_order_id="5001")
        ord_dup2 = self._make_base_exchange_order(id="5002", algo_order_id="5002")
        ok_d, _, r_d = CrashRecoveryManager._reconcile_protection_intent_against_open_orders(
            pi_no_oid, [ord_dup1, ord_dup2], Decimal("0.500"), fetched_at=now_dt, snapshot_complete=True
        )
        self.assertFalse(ok_d)
        self.assertIn("AMBIGUOUS_PROTECTION_MATCH", r_d)
        self.assertIn("5001", r_d)
        self.assertIn("5002", r_d)
        self.assertEqual(kill_switch.state, GlobalTradingState.RECOVERY_REQUIRED)

        # Stale open-order data (>60s old)
        kill_switch.state = GlobalTradingState.RUNNING
        stale_dt = datetime.now(timezone.utc) - timedelta(seconds=300)
        ok_st, _, r_st = CrashRecoveryManager._reconcile_protection_intent_against_open_orders(
            pi, [ord_dup1], Decimal("0.500"), fetched_at=stale_dt, snapshot_complete=True
        )
        self.assertFalse(ok_st)
        self.assertIn("STALE_EXCHANGE_RESPONSE", r_st)

        # Stale position snapshot
        stale_pos = ExchangePosition(
            symbol="BTC/USDT", side="LONG", quantity=0.5, entry_price=50000.0,
            exchange="binance", raw_data={"snapshot_timestamp": time.time() - 600}
        )
        stale_pos.is_stale = True
        vp_stale = multi_exchange_trader.verify_position_protection(
            exchange_name="binance", symbol="BTC/USDT", expected_side="LONG",
            expected_quantity=0.5, open_orders=[ord_dup1], matched_pos=stale_pos,
            orders_snapshot_complete=True, orders_fetched_at=datetime.now(timezone.utc),
            max_snapshot_age_seconds=60.0
        )
        self.assertEqual(vp_stale.status, "UNVERIFIED")
        self.assertIn("STALE_POSITION_SNAPSHOT", vp_stale.reason_codes)

    # ==========================================================================
    # TASK 3: DURABLE SPOT & FUTURES TRAILING REPLACEMENT (15 CRASH POINTS)
    # ==========================================================================
    def _setup_spot_position_and_v1_sl(self, parent_id: str):
        fake_spot = BinanceAlgoFakeExchange(market_type="spot", position_mode="one_way")
        self.exec_mgr.record_intent(OrderIntent(
            client_order_id=parent_id,
            symbol="BTC/USDT", exchange="binance", market_type="spot",
            side="LONG", quantity=0.5, filled_quantity=0.5,
            average_price=50000.0, stop_loss=48000.0, take_profit=0.0,
            environment="testnet", account_id="primary",
            state=PositionLifecycleState.PROTECTED.value,
        ))
        with patch("multi_exchange_trader.get_exchange_client", return_value=fake_spot):
            sl1 = multi_exchange_trader.place_native_stop_loss(
                exchange_name="binance", symbol="BTC/USDT", position_side="LONG",
                quantity=0.5, stop_price=48000.0, market_type="spot",
                environment="testnet", parent_intent_id=parent_id,
                protection_manager=self.prot_mgr,
            )
        self.prot_mgr.update_intent_status(sl1["protection_intent_id"], ProtectionSubmissionStatus.VERIFIED, environment="testnet")
        return fake_spot, sl1

    def test_t3_spot_persist_before_cancel_and_crash_points_1_to_6(self):
        """
        Finding C & Crash Points 1–6:
          1. Crash immediately after replacement intent persistence (before cancel).
          2. Crash before cancellation request -> old SL still open; recovery completes replacement cleanly.
          3. Cancellation accepted, acknowledgement lost -> CANCEL_UNKNOWN + KillSwitch; recovery sees old SL gone & submits pre-persisted new SL!
          4/5/6. Crash after cancel confirmation / before new order submission -> recovery submits pre-persisted new SL without gap loss!
        """
        orig_tp_req = config.REQUIRE_NATIVE_EXCHANGE_TP
        config.REQUIRE_NATIVE_EXCHANGE_TP = False
        try:
            # --- Crash Point 1 & 2: Crash right after replacement + pre-new-intent persistence, BEFORE cancel_order ---
            fake_spot, sl1 = self._setup_spot_position_and_v1_sl("SPOT_CP_1_2")
            events_order = []
            orig_record_rep = self.prot_mgr.record_replacement_intent
            def spy_record_rep(rep):
                events_order.append("PERSIST_REPLACEMENT")
                return orig_record_rep(rep)
            orig_cancel = fake_spot.cancel_order
            def crash_before_cancel(*a, **kw):
                events_order.append("EXCHANGE_CANCEL_ATTEMPT")
                raise RuntimeError("SIMULATED_PROCESS_CRASH_BEFORE_CANCEL_NETWORK")

            fake_spot.cancel_order = crash_before_cancel
            with patch.object(self.prot_mgr, "record_replacement_intent", side_effect=spy_record_rep):
                with patch("multi_exchange_trader.get_exchange_client", return_value=fake_spot):
                    rep_crash = multi_exchange_trader.replace_native_stop_loss(
                        exchange_name="binance", symbol="BTC/USDT", position_side="LONG",
                        quantity=0.5, new_stop_price=49200.0,
                        previous_protection_intent_id=sl1["protection_intent_id"],
                        parent_intent_id="SPOT_CP_1_2", market_type="spot",
                        environment="testnet", protection_manager=self.prot_mgr,
                    )
            self.assertEqual(events_order[0], "PERSIST_REPLACEMENT", "Replacement record was NOT persisted before cancel!")
            self.assertFalse(rep_crash["success"])
            self.assertEqual(len(fake_spot.standard_open_orders), 1)
            rep_rec = self.prot_mgr.get_replacement_intent(rep_crash["replacement_id"], environment="testnet")
            self.assertIsNotNone(rep_rec)
            pre_new = self.prot_mgr.get_intent(rep_rec.new_protection_intent_id, environment="testnet")
            self.assertIsNotNone(pre_new)
            self.assertEqual(pre_new.status, ProtectionSubmissionStatus.INTENT_CREATED)

            # Reset to simulate pure crash-after-persistence (cancellation_state="PENDING") and run startup recovery
            self.prot_mgr.update_replacement_intent(
                rep_rec.replacement_id, environment="testnet", cancellation_state="PENDING",
                expected_fencing_token=rep_rec.fencing_token, expected_state_version=rep_rec.state_version,
            )
            self.prot_mgr.update_intent_status(sl1["protection_intent_id"], ProtectionSubmissionStatus.VERIFIED, environment="testnet")
            fake_spot.cancel_order = orig_cancel
            rec = StartupRecoveryManager(execution_manager=self.exec_mgr)
            with patch("multi_exchange_trader.get_exchange_client", return_value=fake_spot):
                ok, errs = rec.recover_unresolved_execution_intents(environment="testnet")
            self.assertTrue(ok, f"errs={errs}")
            self.assertEqual(len(fake_spot.standard_open_orders), 1)
            new_after = self.prot_mgr.get_intent(rep_rec.new_protection_intent_id, environment="testnet")
            self.assertEqual(new_after.status, ProtectionSubmissionStatus.VERIFIED)

            # --- Crash Point 3, 4, 5, 6: Cancel accepted by exchange, ack lost (or crash before new SL submit) ---
            fake_spot2, sl2 = self._setup_spot_position_and_v1_sl("SPOT_CP_3_6")
            fake_spot2.accept_cancel_then_timeout = True
            with patch("multi_exchange_trader.get_exchange_client", return_value=fake_spot2):
                rep_c3 = multi_exchange_trader.replace_native_stop_loss(
                    exchange_name="binance", symbol="BTC/USDT", position_side="LONG",
                    quantity=0.5, new_stop_price=49400.0,
                    previous_protection_intent_id=sl2["protection_intent_id"],
                    parent_intent_id="SPOT_CP_3_6", market_type="spot",
                    environment="testnet", protection_manager=self.prot_mgr,
                )
            self.assertFalse(rep_c3["success"])
            self.assertEqual(rep_c3["status"], ProtectionSubmissionStatus.CANCEL_UNKNOWN.value)
            self.assertEqual(kill_switch.state, GlobalTradingState.RECOVERY_REQUIRED)
            self.assertEqual(len(fake_spot2.standard_open_orders), 0)

            # Startup recovery queries exchange, confirms old SL is gone, activates pre-persisted new SL intent, and verifies it!
            fake_spot2.accept_cancel_then_timeout = False
            with patch("multi_exchange_trader.get_exchange_client", return_value=fake_spot2):
                ok3, errs3 = rec.recover_unresolved_execution_intents(environment="testnet")
            self.assertTrue(ok3, f"errs3={errs3}")
            self.assertEqual(len(fake_spot2.standard_open_orders), 1)
            old2_pi = self.prot_mgr.get_intent(sl2["protection_intent_id"], environment="testnet")
            new2_pi = self.prot_mgr.get_intent(rep_c3["protection_intent_id"], environment="testnet")
            self.assertEqual(old2_pi.status, ProtectionSubmissionStatus.SUPERSEDED)
            self.assertEqual(new2_pi.status, ProtectionSubmissionStatus.VERIFIED)
        finally:
            config.REQUIRE_NATIVE_EXCHANGE_TP = orig_tp_req

    def test_t3_spot_old_order_still_open_after_cancel_ack_blocks_new_sl(self):
        """Finding C.2 & Crash Point 11: Old order still visible after cancel ack MUST fail closed (never mark SUPERSEDED!)."""
        fake_spot, sl1 = self._setup_spot_position_and_v1_sl("SPOT_CP_11")
        fake_spot.ignore_cancel_leave_order_open = True

        with patch("multi_exchange_trader.get_exchange_client", return_value=fake_spot):
            rep = multi_exchange_trader.replace_native_stop_loss(
                exchange_name="binance", symbol="BTC/USDT", position_side="LONG",
                quantity=0.5, new_stop_price=49100.0,
                previous_protection_intent_id=sl1["protection_intent_id"],
                parent_intent_id="SPOT_CP_11", market_type="spot",
                environment="testnet", protection_manager=self.prot_mgr,
            )
        self.assertFalse(rep["success"])
        self.assertEqual(rep["reason_code"], "OLD_ORDER_STILL_OPEN_AFTER_CANCEL_ACK")
        old_pi = self.prot_mgr.get_intent(sl1["protection_intent_id"], environment="testnet")
        self.assertNotEqual(old_pi.status, ProtectionSubmissionStatus.SUPERSEDED)
        self.assertEqual(old_pi.status, ProtectionSubmissionStatus.CANCEL_UNKNOWN)
        self.assertEqual(fake_spot.sl_submissions, 1, "Must NOT submit 2nd Spot SL while old Spot SL still locks asset balance!")
        self.assertEqual(kill_switch.state, GlobalTradingState.RECOVERY_REQUIRED)

    def test_t3_futures_crash_points_7_to_15_and_partial_fill(self):
        """
        Crash Points 7–15 on Futures submit_new_first:
          7/8: New SL accepted, ack lost -> recovery finds both old & new (Point 12), cancels old, verifies new!
          9/10: New SL verified, old cancel fails -> OLD_CANCEL_UNKNOWN; next recovery finishes cancelling old!
          13: Neither old nor new visible -> fails closed with RECOVERY_REQUIRED + KillSwitch!
          14: Repeated replacement recovery is 100% idempotent.
          15: Partial fill during replacement adjusts coverage verification to actual remaining position quantity.
        """
        orig_tp_req = config.REQUIRE_NATIVE_EXCHANGE_TP
        config.REQUIRE_NATIVE_EXCHANGE_TP = False
        try:
            fake_fut = BinanceAlgoFakeExchange(market_type="futures", position_mode="hedge")
            fake_fut.seed_position(symbol="BTC/USDT", side="LONG", quantity="0.500", entry_price="50000.00")
            self.exec_mgr.record_intent(OrderIntent(
                client_order_id="FUT_CP_7_15",
                symbol="BTC/USDT", exchange="binance", market_type="futures",
                side="LONG", quantity=0.5, filled_quantity=0.5,
                average_price=50000.0, stop_loss=48000.0, take_profit=0.0,
                environment="testnet", account_id="primary",
                state=PositionLifecycleState.PROTECTED.value,
            ))
            with patch("multi_exchange_trader.get_exchange_client", return_value=fake_fut):
                sl1 = multi_exchange_trader.place_native_stop_loss(
                    exchange_name="binance", symbol="BTC/USDT", position_side="LONG",
                    quantity=0.5, stop_price=48000.0, market_type="futures",
                    environment="testnet", parent_intent_id="FUT_CP_7_15",
                    position_mode="hedge", protection_manager=self.prot_mgr,
                )
            self.prot_mgr.update_intent_status(sl1["protection_intent_id"], ProtectionSubmissionStatus.VERIFIED, environment="testnet")

            # Point 7 & 12: New SL accepted by exchange, ack times out -> BOTH old and new Algo SLs sit open on exchange!
            fake_fut.accept_create_then_timeout = True
            with patch("multi_exchange_trader.get_exchange_client", return_value=fake_fut):
                rep7 = multi_exchange_trader.replace_native_stop_loss(
                    exchange_name="binance", symbol="BTC/USDT", position_side="LONG",
                    quantity=0.5, new_stop_price=49500.0,
                    previous_protection_intent_id=sl1["protection_intent_id"],
                    parent_intent_id="FUT_CP_7_15", market_type="futures",
                    environment="testnet", position_mode="hedge",
                    protection_manager=self.prot_mgr,
                )
            self.assertFalse(rep7["success"])
            self.assertEqual(len(fake_fut.algo_open_orders), 2, "Both old and new SL must be open before recovery")
            self.assertEqual(kill_switch.state, GlobalTradingState.RECOVERY_REQUIRED)

            # Point 10: During first recovery attempt, make old cancel fail!
            fake_fut.accept_create_then_timeout = False
            fake_fut.fail_cancel_before_accept = True
            rec = StartupRecoveryManager(execution_manager=self.exec_mgr)
            with patch("multi_exchange_trader.get_exchange_client", return_value=fake_fut):
                ok_fail_c, errs_fail_c = rec.recover_unresolved_execution_intents(environment="testnet")
            self.assertFalse(ok_fail_c)
            self.assertTrue(any("old SL cancel unresolved" in e for e in errs_fail_c))

            # Point 14: Now cancel succeeds; run recovery TWICE to prove convergence + idempotency
            fake_fut.fail_cancel_before_accept = False
            with patch("multi_exchange_trader.get_exchange_client", return_value=fake_fut):
                ok_r1, errs_r1 = rec.recover_unresolved_execution_intents(environment="testnet")
                ok_r2, errs_r2 = rec.recover_unresolved_execution_intents(environment="testnet")
            self.assertTrue(ok_r1, f"errs_r1={errs_r1}")
            self.assertTrue(ok_r2, f"errs_r2={errs_r2}")
            self.assertEqual(len(fake_fut.algo_open_orders), 1)
            self.assertEqual(fake_fut.sl_submissions, 2)

            # Point 15: Partial fill reduces position to 0.325 while v3 replacement runs
            fake_fut.seed_position(symbol="BTC/USDT", side="LONG", quantity="0.325", entry_price="50000.00")
            with patch("multi_exchange_trader.get_exchange_client", return_value=fake_fut):
                rep_pf = multi_exchange_trader.replace_native_stop_loss(
                    exchange_name="binance", symbol="BTC/USDT", position_side="LONG",
                    quantity=0.325, new_stop_price=50100.0,
                    previous_protection_intent_id=rep7["protection_intent_id"],
                    parent_intent_id="FUT_CP_7_15", market_type="futures",
                    environment="testnet", position_mode="hedge",
                    protection_manager=self.prot_mgr,
                )
            self.assertTrue(rep_pf["success"])
            self.assertEqual(len(fake_fut.algo_open_orders), 1)

            # Point 13: Neither old nor new order visible during unresolved replacement -> Fail closed!
            fake_fut.accept_create_then_timeout = True
            with patch("multi_exchange_trader.get_exchange_client", return_value=fake_fut):
                rep_vanish = multi_exchange_trader.replace_native_stop_loss(
                    exchange_name="binance", symbol="BTC/USDT", position_side="LONG",
                    quantity=0.325, new_stop_price=50200.0,
                    previous_protection_intent_id=rep_pf["protection_intent_id"],
                    parent_intent_id="FUT_CP_7_15", market_type="futures",
                    environment="testnet", position_mode="hedge",
                    protection_manager=self.prot_mgr,
                )
            fake_fut.algo_open_orders.clear()
            fake_fut.accept_create_then_timeout = False
            with patch("multi_exchange_trader.get_exchange_client", return_value=fake_fut):
                ok_van, errs_van = rec.recover_unresolved_execution_intents(environment="testnet")
            self.assertFalse(ok_van)
            self.assertEqual(kill_switch.state, GlobalTradingState.RECOVERY_REQUIRED)
            self.assertEqual(len(fake_fut.algo_open_orders), 0, "Must NOT blindly resubmit when replacement state is ambiguous!")
        finally:
            config.REQUIRE_NATIVE_EXCHANGE_TP = orig_tp_req

    # ==========================================================================
    # TASK 4: OS-LEVEL CROSS-PROCESS LOCKING & FENCING TOKENS
    # ==========================================================================
    def test_t4_01_lock_held_past_30s_mtime_cannot_be_stolen_or_deleted_and_timeout_works(self):
        """
        Finding D: Backdate lock file mtime by 120 seconds (> 30s) while Process A holds the OS kernel lock.
        Process B MUST NOT delete or steal Process A's lock, and must raise TimeoutError!
        """
        worker_script = os.path.join(self.temp_dir, "lock_worker.py")
        with open(worker_script, "w", encoding="utf-8") as f:
            f.write(SUBPROCESS_WORKER_CODE)

        env_dir = os.path.join(self.temp_dir, "testnet")
        lock_file = os.path.join(env_dir, "protection_intents.lock")
        ready_file = os.path.join(self.temp_dir, "holder_ready.json")

        proc_a = subprocess.Popen(
            [sys.executable, worker_script, REPO_ROOT, "hold_lock_and_sleep", self.temp_dir, "3.5"],
            stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True,
        )
        try:
            deadline = time.time() + 10.0
            while not os.path.exists(ready_file) and time.time() < deadline:
                if proc_a.poll() is not None:
                    _, err_a = proc_a.communicate()
                    self.fail(f"Process A exited early ({proc_a.returncode}): {err_a}")
                time.sleep(0.05)
            self.assertTrue(os.path.exists(ready_file), "Process A did not acquire lock in time")
            with open(ready_file, "r", encoding="utf-8") as rf:
                info_a = json.load(rf)

            # Backdate lock file mtime by 120s to simulate lock held > 30 seconds!
            old_ts = time.time() - 120.0
            try:
                os.utime(lock_file, (old_ts, old_ts))
            except OSError:
                pass

            # Process B (current process) tries to acquire lock with 0.4s timeout -> MUST time out, NOT steal!
            with self.assertRaises(TimeoutError):
                with CrossProcessAdvisoryLock(env_dir, timeout_sec=0.4):
                    self.fail("Process B illegally stole Process A's active OS lock!")

            out_a, err_a = proc_a.communicate(timeout=10)
            self.assertEqual(proc_a.returncode, 0, err_a)

            # After Process A exits cleanly, Process B acquires lock with monotonic fencing_token > token_A
            with CrossProcessAdvisoryLock(env_dir, timeout_sec=3.0) as guard_b:
                self.assertGreater(guard_b.fencing_token, info_a["fencing_token"])
        finally:
            if proc_a.poll() is None:
                proc_a.kill()
                proc_a.communicate()

    def test_t4_02_abrupt_process_crash_releases_os_lock_and_stale_fencing_token_is_rejected(self):
        """
        Task 4.2 & 4.3:
          - Process A acquires lock and crashes via os._exit(137) without releasing.
          - OS kernel automatically releases lock so Process B acquires higher fencing_token.
          - If Process A (or a paused thread/process) resumes with stale fencing_token, journal rejects write!
        """
        worker_script = os.path.join(self.temp_dir, "crash_worker.py")
        with open(worker_script, "w", encoding="utf-8") as f:
            f.write(SUBPROCESS_WORKER_CODE)

        env_dir = os.path.join(self.temp_dir, "testnet")
        ready_file = os.path.join(self.temp_dir, "crash_ready.json")

        proc_crash = subprocess.Popen(
            [sys.executable, worker_script, REPO_ROOT, "hold_lock_and_crash", self.temp_dir],
            stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True,
        )
        _, crash_err = proc_crash.communicate(timeout=10)
        self.assertEqual(proc_crash.returncode, 137, f"Crash worker failed: {crash_err}")
        with open(ready_file, "r", encoding="utf-8") as rf:
            crashed_info = json.load(rf)
        stale_token = crashed_info["fencing_token"]

        # Process B immediately acquires lock released by OS kernel with higher fencing token
        pi = ProtectionIntent(
            protection_intent_id="prot_sl_fence",
            parent_execution_intent_id="PARENT_FENCE",
            exchange="binance", environment="testnet", account_id="primary",
            market_type="futures", symbol="BTC/USDT", position_side="LONG",
            position_index=None, protection_type="STOP_LOSS",
            client_order_id="CID_FENCE_SL", exchange_order_id=None,
            expected_quantity=Decimal("0.5"), trigger_price=Decimal("48000"),
            limit_price=None, status=ProtectionSubmissionStatus.SUBMITTING,
        )
        self.prot_mgr.record_intent(pi)
        pi_fresh = self.prot_mgr.get_intent("prot_sl_fence", environment="testnet")
        self.assertGreater(pi_fresh.fencing_token, stale_token)

        # Simulated resumed Process A attempting to overwrite using stale fencing_token -> REJECTED!
        with self.assertRaises(StaleFencingTokenError):
            self.prot_mgr.update_intent_status(
                protection_intent_id="prot_sl_fence",
                status=ProtectionSubmissionStatus.VERIFIED,
                environment="testnet",
                expected_fencing_token=stale_token,
            )

        # Also verify lock is released cleanly on exception inside context manager
        try:
            with CrossProcessAdvisoryLock(env_dir, timeout_sec=2.0):
                raise ValueError("boom inside lock")
        except ValueError:
            pass
        with CrossProcessAdvisoryLock(env_dir, timeout_sec=1.0) as g_after:
            self.assertGreater(g_after.fencing_token, pi_fresh.fencing_token)

    # ==========================================================================
    # TASK 5 & 6: BINANCE FUTURES ALGO ADAPTER, BYBIT V5 ADAPTER & SUBPROCESS E2E
    # ==========================================================================
    def test_t5_binance_futures_algo_order_adapter_full_contract(self):
        """
        Task 5.5: Request mapping (triggerPrice, clientAlgoId), response parsing (algoId, algoStatus),
        open Algo retrieval (params={'trigger': True}), query by clientAlgoId & algoId, cancel (trigger=True),
        missing algoId fail-closed, duplicate & malformed response fail-closed.
        """
        fake_bn = BinanceAlgoFakeExchange(market_type="futures", position_mode="hedge")
        fake_bn.seed_position(symbol="BTC/USDT", side="SHORT", quantity="0.250", entry_price="50000.00")

        with patch("multi_exchange_trader.get_exchange_client", return_value=fake_bn):
            sl_res = multi_exchange_trader.place_native_stop_loss(
                exchange_name="binance", symbol="BTC/USDT", position_side="SHORT",
                quantity=0.250, stop_price=51500.10, market_type="futures",
                environment="testnet", parent_intent_id="BN_ALGO_P1",
                client_order_id="BOT_BN_ALGO_SL_S1", position_mode="hedge",
                protection_manager=self.prot_mgr,
            )
            tp_res = multi_exchange_trader.place_native_take_profit(
                exchange_name="binance", symbol="BTC/USDT", position_side="SHORT",
                quantity=0.250, take_profit_price=47500.20, market_type="futures",
                environment="testnet", parent_intent_id="BN_ALGO_P1",
                client_order_id="BOT_BN_ALGO_TP_S1", position_mode="hedge",
                protection_manager=self.prot_mgr,
            )

            self.assertTrue(sl_res["success"])
            self.assertTrue(tp_res["success"])
            self.assertIsNotNone(sl_res["algo_order_id"])

            sl_call = fake_bn.create_calls[0]
            self.assertEqual(sl_call["type"].upper(), "STOP_MARKET")
            self.assertEqual(sl_call["side"], "buy")
            self.assertEqual(sl_call["params"]["positionSide"], "SHORT")
            self.assertEqual(sl_call["params"]["clientAlgoId"], "BOT_BN_ALGO_SL_S1")
            self.assertIn("triggerPrice", sl_call["params"])
            self.assertNotIn("reduceOnly", sl_call["params"], "Binance Hedge Mode must not send incompatible reduceOnly with positionSide")

            # Verify standard openOrders is empty while openAlgoOrders (trigger=True) has 2 orders
            self.assertEqual(len(fake_bn.standard_open_orders), 0)
            open_res = multi_exchange_trader.fetch_exchange_open_orders(
                exchange_name="binance", symbol="BTC/USDT", environment="testnet", market_type="futures"
            )
            self.assertTrue(open_res.success)
            self.assertEqual(len(open_res.data), 2)
            self.assertTrue(all(o.is_algo_order for o in open_res.data))
            self.assertTrue(any(c["params"].get("trigger") is True for c in fake_bn.fetch_open_calls))

            # Query by clientAlgoId and by exchange algoId
            q_by_cid = multi_exchange_trader.query_protective_order(
                exchange_name="binance", symbol="BTC/USDT",
                client_order_id="BOT_BN_ALGO_SL_S1", market_type="futures",
                environment="testnet", is_algo_order=True,
            )
            self.assertTrue(q_by_cid.success)
            self.assertEqual(q_by_cid.data.algo_order_id, sl_res["algo_order_id"])

            q_by_aid = multi_exchange_trader.query_protective_order(
                exchange_name="binance", symbol="BTC/USDT",
                order_id=tp_res["algo_order_id"], market_type="futures",
                environment="testnet", is_algo_order=True,
            )
            self.assertTrue(q_by_aid.success)
            self.assertEqual(q_by_aid.data.client_order_id, "BOT_BN_ALGO_TP_S1")

            # Cancel Algo order via params={'trigger': True}
            multi_exchange_trader.cancel_protective_order(
                exchange_name="binance", symbol="BTC/USDT",
                order_id=tp_res["algo_order_id"], client_order_id="BOT_BN_ALGO_TP_S1",
                market_type="futures", environment="testnet", is_algo_order=True,
            )
            self.assertTrue(fake_bn.cancel_calls[-1]["params"].get("trigger"))
            self.assertEqual(len(fake_bn.algo_open_orders), 1)

            # Missing algoId in response -> MUST fail closed as SUBMISSION_UNKNOWN + KillSwitch!
            fake_bn.omit_algo_id_in_response = True
            miss_res = multi_exchange_trader.place_native_stop_loss(
                exchange_name="binance", symbol="BTC/USDT", position_side="LONG",
                quantity=0.250, stop_price=48000.0, market_type="futures",
                environment="testnet", parent_intent_id="BN_ALGO_MISSING_ID",
                position_mode="hedge", protection_manager=self.prot_mgr,
            )
            self.assertFalse(miss_res["success"])
            self.assertEqual(miss_res["status"], ProtectionSubmissionStatus.SUBMISSION_UNKNOWN.value)
            self.assertEqual(kill_switch.state, GlobalTradingState.RECOVERY_REQUIRED)

            # Malformed open orders response -> FetchResult.success == False (never empty list!)
            fake_bn.return_malformed_open_orders = True
            bad_open = multi_exchange_trader.fetch_exchange_open_orders(
                exchange_name="binance", symbol="BTC/USDT", environment="testnet", market_type="futures"
            )
            self.assertFalse(bad_open.success)

    def test_t6_bybit_v5_stop_order_adapter_hedge_and_oneway(self):
        """Task 6: Bybit V5 StopOrder discovery (params={'trigger': True}), positionIdx, orderLinkId, triggerDirection."""
        fake_by = BybitV5FakeExchange(position_mode="hedge")
        fake_by.seed_position(symbol="BTC/USDT", side="LONG", quantity="0.500", entry_price="50000.00", position_idx=1)

        with patch("multi_exchange_trader.get_exchange_client", return_value=fake_by):
            sl_by = multi_exchange_trader.place_native_stop_loss(
                exchange_name="bybit", symbol="BTC/USDT", position_side="LONG",
                quantity=0.500, stop_price=48500.0, market_type="futures",
                environment="testnet", parent_intent_id="BY_V5_P1",
                client_order_id="BOT_BY_V5_SL1", position_mode="hedge",
                position_index=1, protection_manager=self.prot_mgr,
            )
            self.assertTrue(sl_by["success"])
            call_p = fake_by.create_calls[0]["params"]
            self.assertEqual(call_p["positionIdx"], 1)
            self.assertEqual(call_p["orderLinkId"], "BOT_BY_V5_SL1")
            self.assertEqual(call_p["triggerDirection"], 2)

            # Open orders fetch MUST query trigger=True to discover Bybit V5 StopOrders
            ord_res = multi_exchange_trader.fetch_exchange_open_orders(
                exchange_name="bybit", symbol="BTC/USDT", environment="testnet", market_type="futures"
            )
            self.assertTrue(ord_res.success)
            self.assertEqual(len(ord_res.data), 1)
            self.assertEqual(ord_res.data[0].position_index, 1)
            self.assertEqual(ord_res.data[0].trigger_direction, 2)

            pi = self.prot_mgr.get_intent(sl_by["protection_intent_id"], environment="testnet")
            ok, matched, reason = CrashRecoveryManager._reconcile_protection_intent_against_open_orders(
                pi, ord_res, Decimal("0.500")
            )
            self.assertTrue(ok, reason)
            self.assertEqual(matched.client_order_id, "BOT_BY_V5_SL1")

    def test_t6b_bybit_oneway_timeout_recovery_partial_tp_and_sl_replacement(self):
        """Task 6: Bybit One-way Mode (positionIdx=0), timeout recovery, partial TP, and SL replacement."""
        fake_by = BybitV5FakeExchange(position_mode="one_way")
        fake_by.seed_position(symbol="BTC/USDT", side="LONG", quantity="0.500", entry_price="50000.00", position_idx=0)
        self.exec_mgr.record_intent(OrderIntent(
            client_order_id="BY_OW_E2E",
            symbol="BTC/USDT", exchange="bybit", market_type="futures",
            side="LONG", quantity=0.5, filled_quantity=0.5,
            average_price=50000.0, stop_loss=48000.0, take_profit=54000.0,
            environment="testnet", account_id="primary",
            state=PositionLifecycleState.FILLED_UNPROTECTED.value,
        ))
        orig_tp_req = config.REQUIRE_NATIVE_EXCHANGE_TP
        config.REQUIRE_NATIVE_EXCHANGE_TP = True
        try:
            with patch("multi_exchange_trader.get_exchange_client", return_value=fake_by):
                # 1. Place partial TP1 (0.175 = 35% of 0.500) cleanly
                tp_by = multi_exchange_trader.place_native_take_profit(
                    exchange_name="bybit", symbol="BTC/USDT", position_side="LONG",
                    quantity=0.175, take_profit_price=54000.0, market_type="futures",
                    environment="testnet", parent_intent_id="BY_OW_E2E",
                    client_order_id="BOT_BY_OW_TP1", position_mode="one_way",
                    position_index=0, protection_manager=self.prot_mgr,
                )
                self.assertTrue(tp_by["success"])
                self.prot_mgr.update_intent_status(tp_by["protection_intent_id"], ProtectionSubmissionStatus.VERIFIED, environment="testnet")

                # 2. Simulate Bybit SL accepted then timeout -> SUBMISSION_UNKNOWN
                orig_create = fake_by.create_order
                def create_then_timeout(*a, **kw):
                    orig_create(*a, **kw)
                    raise ccxt.RequestTimeout("Bybit SL timeout after accept")
                fake_by.create_order = create_then_timeout

                sl_res = multi_exchange_trader.place_native_stop_loss(
                    exchange_name="bybit", symbol="BTC/USDT", position_side="LONG",
                    quantity=0.500, stop_price=48000.0, market_type="futures",
                    environment="testnet", parent_intent_id="BY_OW_E2E",
                    client_order_id="BOT_BY_OW_SL1", position_mode="one_way",
                    position_index=0, protection_manager=self.prot_mgr,
                )
                self.assertFalse(sl_res["success"])
                self.assertEqual(sl_res["status"], ProtectionSubmissionStatus.SUBMISSION_UNKNOWN.value)
                fake_by.create_order = orig_create

                # 3. Startup recovery discovers existing Bybit SL & partial TP without duplicating!
                rec = StartupRecoveryManager(execution_manager=self.exec_mgr)
                ok_rec, errs_rec = rec.recover_unresolved_execution_intents(environment="testnet")
                self.assertTrue(ok_rec, f"Bybit recovery failed: {errs_rec}")
                self.assertEqual(fake_by.sl_submissions, 2)  # 1 TP + 1 SL
                self.assertEqual(len(fake_by.stop_open_orders), 2)

                # 4. Trailing SL replacement on Bybit One-way (positionIdx=0)
                rep_by = multi_exchange_trader.replace_native_stop_loss(
                    exchange_name="bybit", symbol="BTC/USDT", position_side="LONG",
                    quantity=0.500, new_stop_price=49500.0,
                    previous_protection_intent_id=sl_res["protection_intent_id"],
                    parent_intent_id="BY_OW_E2E", market_type="futures",
                    environment="testnet", position_mode="one_way",
                    position_index=0, protection_manager=self.prot_mgr,
                )
                self.assertTrue(rep_by["success"], f"Bybit replacement failed: {rep_by}")
                self.assertEqual(fake_by.create_calls[-1]["params"]["positionIdx"], 0)
                self.assertEqual(len(fake_by.stop_open_orders), 2)  # 1 TP1 + 1 v2 SL
        finally:
            config.REQUIRE_NATIVE_EXCHANGE_TP = orig_tp_req

    def test_t7_real_subprocess_crash_restart_recovery_and_trace_generation(self):
        """
        Task 5.5 & Task 7: Real subprocess executes Binance Algo SL submission -> exchange accepts ->
        timeout -> SUBMISSION_UNKNOWN + KillSwitch -> abrupt process termination (os._exit(99)) ->
        second subprocess reconstructs durable journal -> queries openAlgoOrders -> recovers existing Algo SL
        without duplicate -> places missing Algo TP -> second recovery pass is idempotent.
        Writes PHASE9_3_FAILURE_INJECTION_TRACE.json.
        """
        worker_script = os.path.join(self.temp_dir, "e2e_worker.py")
        with open(worker_script, "w", encoding="utf-8") as f:
            f.write(SUBPROCESS_WORKER_CODE)
        wire_file = os.path.join(self.temp_dir, "exchange_wire_state.json")

        t0 = datetime.now(timezone.utc).isoformat()
        p1 = subprocess.Popen(
            [sys.executable, worker_script, REPO_ROOT, "e2e_phase1_submit_timeout_crash", self.temp_dir, wire_file],
            stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True,
        )
        _, err1 = p1.communicate(timeout=25)
        self.assertEqual(p1.returncode, 99, f"Expected exit 99 crash, got {p1.returncode}: {err1}")

        with open(wire_file, "r", encoding="utf-8") as wf:
            wire_after_p1 = json.load(wf)
        self.assertEqual(wire_after_p1["phase1_sl_res"]["status"], "submission_unknown")
        self.assertEqual(wire_after_p1["phase1_kill_switch"], "RECOVERY_REQUIRED")
        self.assertEqual(len(wire_after_p1["algo_open_orders"]), 1)

        t1 = datetime.now(timezone.utc).isoformat()
        p2 = subprocess.Popen(
            [sys.executable, worker_script, REPO_ROOT, "e2e_phase2_restart_recover", self.temp_dir, wire_file],
            stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True,
        )
        out2, err2 = p2.communicate(timeout=25)
        self.assertEqual(p2.returncode, 0, f"Phase 2 subprocess failed: {err2}")
        last_json = [ln for ln in out2.strip().splitlines() if ln.strip().startswith("{")][-1]
        rec_out = json.loads(last_json)

        self.assertTrue(rec_out["ok1"], f"err1={rec_out['err1']}")
        self.assertTrue(rec_out["ok2"], f"err2={rec_out['err2']}")
        self.assertEqual(rec_out["sl_submissions_during_recovery"], 0, "Recovery duplicated existing Algo SL!")
        self.assertEqual(rec_out["tp_submissions_during_recovery"], 1, "Recovery should place missing Algo TP once")
        self.assertEqual(rec_out["final_algo_order_count"], 2)
        self.assertEqual(rec_out["intents"]["STOP_LOSS"]["status"], "verified")
        self.assertEqual(rec_out["intents"]["TAKE_PROFIT"]["status"], "verified")
        self.assertEqual(rec_out["parent_state"], PositionLifecycleState.PROTECTED.value)

        t2 = datetime.now(timezone.utc).isoformat()
        trace_doc = {
            "phase": "9.3",
            "scenario_id": "P93_E2E_SUBPROCESS_ALGO_TIMEOUT_CRASH_RESTART",
            "scenario": "Subprocess Binance USD-M Futures Algo Order Timeout, Abrupt Process Crash (exit 99), OS Lock Release, Restart Reconciliation & Idempotent Repeat Recovery",
            "ccxt_version": ccxt.__version__,
            "python_version": sys.version.split()[0],
            "initial_state": {
                "execution_intent_id": "ENTRY_P93_E2E",
                "symbol": "BTC/USDT",
                "exchange": "binance",
                "market_type": "futures",
                "position_mode": "hedge",
                "side": "LONG",
                "quantity": "0.500",
                "lifecycle_state": PositionLifecycleState.FILLED_UNPROTECTED.value,
                "open_algo_orders": 0,
            },
            "persistence_events": [
                {"timestamp": t0, "event": "ORDER_INTENT_PERSISTED", "intent_id": "ENTRY_P93_E2E"},
                {"timestamp": t0, "event": "ALGO_SL_INTENT_PERSISTED_PRE_SUBMIT", "client_algo_id": "BOT_BN_P93_E2E_SL1", "generation_id": "ENTRY_P93_E2E:SL:v1", "attempt": 1},
                {"timestamp": t0, "event": "SUBMISSION_UNKNOWN_PERSISTED", "client_algo_id": "BOT_BN_P93_E2E_SL1"},
            ],
            "exchange_requests": {
                "phase1_create": wire_after_p1.get("create_calls", []),
                "phase2_recovery_fetch_open": rec_out.get("fetch_open_calls", []),
                "phase2_recovery_create": rec_out.get("create_calls_during_recovery", []),
            },
            "exchange_responses": {
                "phase1_server_algo_orders": {k: {"algoId": v.get("id"), "clientAlgoId": v.get("clientOrderId"), "status": v.get("status")} for k, v in wire_after_p1["algo_open_orders"].items()},
                "phase1_client_outcome": wire_after_p1["phase1_sl_res"],
            },
            "process_crash_restart_events": [
                {"timestamp": t0, "event": "SUBPROCESS_1_ABRUPT_TERMINATION", "exit_code": 99, "os_advisory_lock_released_by_kernel": True},
                {"timestamp": t1, "event": "SUBPROCESS_2_RECONSTRUCTED_FROM_DISK"},
            ],
            "recovery_events": [
                {"timestamp": t1, "event": "STARTUP_RECOVERY_PASS_1", "success": rec_out["ok1"], "errors": rec_out["err1"], "sl_submissions": rec_out["sl_submissions_during_recovery"], "tp_submissions": rec_out["tp_submissions_during_recovery"]},
                {"timestamp": t2, "event": "STARTUP_RECOVERY_PASS_2_IDEMPOTENT", "success": rec_out["ok2"], "errors": rec_out["err2"]},
            ],
            "final_state": {
                "parent_execution_intent_state": rec_out["parent_state"],
                "final_algo_orders_on_exchange": rec_out["final_algo_order_count"],
                "intents": rec_out["intents"],
            },
            "actual_duplicate_order_count": 0,
            "verified_sl_coverage": True,
            "kill_switch_result": {
                "after_phase1_timeout": wire_after_p1["phase1_kill_switch"],
                "after_phase2_recovery": rec_out["kill_switch_after"],
            },
            "events": [
                {"step": 1, "timestamp": t0, "event": "ENTRY_INTENT_PERSISTED", "intent_id": "ENTRY_P93_E2E", "symbol": "BTC/USDT", "position_mode": "hedge", "side": "LONG", "quantity": "0.500"},
                {"step": 2, "timestamp": t0, "event": "ALGO_SL_INTENT_PERSISTED_WITH_FENCING_TOKEN", "client_algo_id": "BOT_BN_P93_E2E_SL1", "generation_id": "ENTRY_P93_E2E:SL:v1", "attempt_count": 1},
                {"step": 3, "timestamp": t0, "event": "EXCHANGE_ALGO_ORDER_ACCEPTED_ACK_TIMEOUT", "endpoint": "POST /fapi/v1/algoOrder", "persisted_status": "submission_unknown", "kill_switch": "RECOVERY_REQUIRED"},
                {"step": 4, "timestamp": t0, "event": "SUBPROCESS_1_ABRUPT_TERMINATION", "exit_code": 99, "os_advisory_lock_released_by_kernel": True},
                {"step": 5, "timestamp": t1, "event": "SUBPROCESS_2_STARTUP_RECOVERY", "queried_endpoint": "GET /fapi/v1/openAlgoOrders (trigger=True)", "sl_recovered_without_resubmit": True, "sl_submissions_during_recovery": 0, "missing_tp_submitted": 1},
                {"step": 6, "timestamp": t2, "event": "FINAL_STATE_VERIFIED_AND_SECOND_PASS_IDEMPOTENT", "final_algo_orders_on_exchange": 2, "intents": rec_out["intents"]},
            ],
        }
        trace_path = os.path.join(REPO_ROOT, "PHASE9_3_FAILURE_INJECTION_TRACE.json")
        with open(trace_path, "w", encoding="utf-8") as tf:
            json.dump(trace_doc, tf, indent=2)


if __name__ == "__main__":
    unittest.main()
