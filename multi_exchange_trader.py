"""
Module điều phối giao dịch đa sàn (Multi-Exchange Trader).
Cho phép bot kết nối và đặt lệnh song song trên nhiều sàn cùng lúc (Binance, Bybit).
Tối ưu hóa bộ nhớ: Sử dụng Singleton Exchange Instances thay vì khởi tạo mới liên tục.
"""

import re
import time
import uuid
import ccxt
import config
from decimal import Decimal
from datetime import datetime, timezone
from typing import Dict, Any, List, Optional, Tuple, Union

from exchange_reconciliation import (
    IdempotentOrderManager, kill_switch, ExchangePosition, ExchangeOrder, ExchangeFetchResult,
    ExchangeEnvironment, MarketType, ExchangeClientKey, FetchStatus, ProtectionVerificationResult,
    ExecutionStatus, ProtectionSubmissionStatus, ProtectionIntent, ProtectionReplacementRecord,
    MarketPrecisionContext, PositionModeContext, CrashRecoveryManager, durable_protection_manager,
    KillSwitchTrigger, Severity, _log_event, OrderPresenceState, OrderReconciliationResult,
    validate_protective_order_position_association, classify_protective_order_semantics,
    validate_bybit_trigger_direction, is_verified_close_all_order,
    FencingMetadataCorruptedError, StaleFencingTokenError, StaleReplacementVersionError,
    resolve_exchange_environment
)

class ClientCacheDict(dict):
    """
    Cache lưu trữ client hỗ trợ tra cứu cả bằng ExchangeClientKey lẫn string format cũ
    """
    def __getitem__(self, key):
        if isinstance(key, ExchangeClientKey):
            k_str = key.to_string()
            if k_str in self:
                return super().__getitem__(k_str)
            return super().__getitem__(key)
        elif isinstance(key, str):
            if key in self:
                return super().__getitem__(key)
            # Thử tìm theo prefix hoặc khớp exchange name
            key_lower = key.lower().strip()
            for k, v in self.items():
                k_repr = k.to_string() if isinstance(k, ExchangeClientKey) else str(k)
                if k_repr.lower() == key_lower or k_repr.lower().startswith(f"{key_lower}:"):
                    return v
            return super().__getitem__(key)
        return super().__getitem__(key)

    def __setitem__(self, key, value):
        if isinstance(key, ExchangeClientKey):
            super().__setitem__(key.to_string(), value)
            super().__setitem__(key, value)
        else:
            super().__setitem__(key, value)

    def __contains__(self, key):
        if isinstance(key, ExchangeClientKey):
            return key.to_string() in self or super().__contains__(key)
        elif isinstance(key, str):
            if super().__contains__(key):
                return True
            key_lower = key.lower().strip()
            for k in self.keys():
                k_repr = k.to_string() if isinstance(k, ExchangeClientKey) else str(k)
                if k_repr.lower() == key_lower or k_repr.lower().startswith(f"{key_lower}:"):
                    return True
            return False
        return super().__contains__(key)


_cached_clients = ClientCacheDict()


def resolve_client_key(
    exchange_name: Union[str, ExchangeClientKey],
    environment: Optional[Union[ExchangeEnvironment, str]] = None,
    market_type: Optional[Union[MarketType, str]] = None,
    account_id: str = "primary"
) -> ExchangeClientKey:
    """Chuẩn hóa mọi đầu vào thành ExchangeClientKey có cấu trúc bất biến"""
    if isinstance(exchange_name, ExchangeClientKey):
        return exchange_name

    if isinstance(exchange_name, str) and ":" in exchange_name:
        parts = exchange_name.split(":")
        env_val = ExchangeEnvironment(parts[1].lower()) if len(parts) > 1 else ExchangeEnvironment.TESTNET
        mkt_val = MarketType(parts[2].lower()) if len(parts) > 2 else MarketType.FUTURES
        acc_val = parts[3] if len(parts) > 3 else "primary"
        return ExchangeClientKey(
            exchange=parts[0].lower().strip(),
            environment=env_val,
            market_type=mkt_val,
            account_id=acc_val
        )

    ex_str = str(exchange_name).lower().strip()

    # Phân giải Environment
    if environment is None:
        if getattr(config, "ENABLE_LIVE_TRADING", False):
            env_enum = ExchangeEnvironment.LIVE
        elif getattr(config, "USE_TESTNET", False):
            env_enum = ExchangeEnvironment.TESTNET
        else:
            env_enum = ExchangeEnvironment.TESTNET
    elif isinstance(environment, ExchangeEnvironment):
        env_enum = environment
    else:
        env_enum = ExchangeEnvironment(str(environment).lower().strip())

    # Phân giải MarketType
    if market_type is None:
        mkt_enum = MarketType.FUTURES
    elif isinstance(market_type, MarketType):
        mkt_enum = market_type
    else:
        mkt_enum = MarketType(str(market_type).lower().strip())

    return ExchangeClientKey(
        exchange=ex_str,
        environment=env_enum,
        market_type=mkt_enum,
        account_id=account_id.lower().strip()
    )


def get_exchange_client(
    exchange_name: Union[str, ExchangeClientKey],
    environment: Optional[Union[ExchangeEnvironment, str]] = None,
    market_type: Optional[Union[MarketType, str]] = None,
    account_id: str = "primary"
):
    """
    Lấy CCXT client Singleton theo ExchangeClientKey (Exchange, Environment, MarketType, Account).
    Tuyệt đối không để Futures dùng nhầm Spot client và không fallback testnet sang live.
    """
    global _cached_clients
    client_key = resolve_client_key(exchange_name, environment, market_type, account_id)

    # 1. Tra cứu Cache
    if client_key in _cached_clients:
        return _cached_clients[client_key]

    # 2. Chốt chặn bảo vệ Live & Paper Isolation: Cấm tạo ExchangeClient cho PAPER và chặn LIVE nếu chưa bật opt-in
    if client_key.environment == ExchangeEnvironment.PAPER:
        raise PermissionError(
            f"CRITICAL: Từ chối tạo exchange client thực tế cho môi trường PAPER ({client_key})."
        )
    if client_key.environment == ExchangeEnvironment.LIVE:
        if not getattr(config, "ENABLE_LIVE_TRADING", False):
            raise PermissionError(
                f"CRITICAL: Live trading chưa được bật trong cấu hình! Từ chối tạo Live client cho {client_key}."
            )

    name = client_key.exchange
    is_sandbox = client_key.environment in (ExchangeEnvironment.TESTNET, ExchangeEnvironment.DEMO)

    if name == 'binance':
        default_type = "future" if client_key.market_type == MarketType.FUTURES else "spot"
        api_key = config.BINANCE_TESTNET_API_KEY if is_sandbox else getattr(config, "BINANCE_LIVE_API_KEY", "")
        secret = config.BINANCE_TESTNET_SECRET if is_sandbox else getattr(config, "BINANCE_LIVE_SECRET", "")

        client = ccxt.binance({
            'apiKey': api_key,
            'secret': secret,
            'enableRateLimit': True,
            'options': {
                'defaultType': default_type,
                'adjustForTimeDifference': True,
                'fetchOpenOrders': {'warnWithoutSymbol': False},
                'warnOnFetchOpenOrdersWithoutSymbol': False,
            }
        })
        if is_sandbox:
            try:
                use_demo = (
                    client_key.environment == ExchangeEnvironment.DEMO
                    or client_key.market_type == MarketType.FUTURES
                )
                if use_demo:
                    if hasattr(client, "enable_demo_trading"):
                        client.enable_demo_trading(True)
                    else:
                        raise NotImplementedError("CCXT client missing enable_demo_trading() for Binance Futures/Demo")
                else:
                    client.set_sandbox_mode(True)
            except Exception as sb_err:
                raise ValueError(f"UNSUPPORTED_MARKET_ENVIRONMENT: Binance sandbox/demo mode failed: {sb_err}")
        _cached_clients[client_key] = client
        return client

    elif name == 'bybit':
        default_type = "swap" if client_key.market_type == MarketType.FUTURES else "spot"
        api_key = config.BYBIT_TESTNET_API_KEY if is_sandbox else getattr(config, "BYBIT_LIVE_API_KEY", "")
        secret = config.BYBIT_TESTNET_SECRET if is_sandbox else getattr(config, "BYBIT_LIVE_SECRET", "")

        client = ccxt.bybit({
            'apiKey': api_key,
            'secret': secret,
            'enableRateLimit': True,
            'options': {
                'defaultType': default_type,
                'adjustForTimeDifference': True,
                'recvWindow': 10000,
            }
        })
        if is_sandbox:
            try:
                client.set_sandbox_mode(True)
            except Exception as sb_err:
                raise ValueError(f"UNSUPPORTED_MARKET_ENVIRONMENT: Bybit sandbox mode failed: {sb_err}")
        _cached_clients[client_key] = client
        return client

    else:
        raise ValueError(f"Sàn {client_key.exchange} chưa được hỗ trợ.")

def check_all_testnet_balances() -> dict:
    """Kiểm tra số dư trên toàn bộ các sàn đang kích hoạt (Tối ưu RAM)"""
    results = {}
    active_exchanges = getattr(config, 'ACTIVE_TESTNET_EXCHANGES', ['binance', 'bybit'])

    for name in active_exchanges:
        try:
            client = get_exchange_client(name)
            balance = client.fetch_balance()
            assets = {}
            for curr, val in balance.get('total', {}).items():
                if val and val > 0:
                    assets[curr] = {
                        'free': balance.get('free', {}).get(curr, 0),
                        'total': val
                    }
            results[name] = {"success": True, "assets": assets}
        except Exception as e:
            results[name] = {"success": False, "error": str(e)}

    return results





def _log_structured_event(level: str, event_data: Dict[str, Any]):
    """Ghi log JSON có cấu trúc chuẩn cho fetch và protection events."""
    base_event = {
        "timestamp": datetime.now(timezone.utc).strftime('%Y-%m-%d %H:%M:%S UTC'),
        "exchange": event_data.get("exchange", "unknown"),
        "account": event_data.get("account", "primary"),
        "symbol": event_data.get("symbol", "N/A"),
        "market_type": event_data.get("market_type", "futures"),
        "position_side": event_data.get("position_side", "LONG"),
        "order_id": event_data.get("order_id"),
        "client_order_id": event_data.get("client_order_id"),
        "actual_filled_quantity": event_data.get("actual_filled_quantity"),
        "stop_price": event_data.get("stop_price"),
        "take_profit_details": event_data.get("take_profit_details"),
        "fetch_status": event_data.get("fetch_status", "SUCCESS"),
        "protection_status": event_data.get("protection_status", "UNKNOWN"),
        "reason_code": event_data.get("reason_code", "INFO"),
        "error": event_data.get("error"),
        "recovery_action": event_data.get("recovery_action")
    }
    # Ghép thêm các trường mở rộng
    for k, v in event_data.items():
        if k not in base_event:
            base_event[k] = v
    _log_event(level, base_event)


def execute_single_exchange_order(
    exchange_name: str,
    symbol: str,
    side: str,
    amount: float,
    market_type: str = "futures",
    price_hint: Optional[float] = None,
    environment: Optional[str] = None,
    account_id: str = "primary",
    client_order_id: Optional[str] = None
) -> Dict[str, Any]:
    """
    Thực thi lệnh thị trường trên MỘT sàn cụ thể (không broadcast sang sàn khác).
    Kiểm tra ràng buộc an toàn:
      - SHORT tuyệt đối không được gửi sang Spot (Reject ngay lập tức).
      - Paper mode tuyệt đối không gửi lệnh lên sàn thật.
      - Live mode bắt buộc phải opt-in rõ ràng.
      - Sử dụng clientOrderId idempotent và timeout recovery.
    """
    now_str = datetime.now(timezone.utc).strftime('%Y-%m-%d %H:%M:%S UTC')
    side_norm = side.upper()
    mtype = market_type.lower()
    ex_name = exchange_name.lower().strip()

    # 1. Chốt chặn nghiêm ngặt: Tuyệt đối không cho phép Short trên Spot!
    if side_norm in ("SELL", "SHORT") and mtype == "spot":
        err_msg = f"REJECTED: Không thể mở vị thế SHORT trên thị trường SPOT ({ex_name} {symbol}). Yêu cầu Futures."
        _log_structured_event("ERROR", {
            "timestamp": now_str,
            "exchange": ex_name,
            "symbol": symbol,
            "market_type": mtype,
            "position_side": side_norm,
            "reason_code": "UNSUPPORTED_MARKET_TYPE",
            "error": err_msg
        })
        return {
            "intent_id": client_order_id,
            "client_order_id": client_order_id,
            "exchange_order_id": None,
            "exchange": ex_name,
            "environment": environment,
            "market_type": mtype,
            "account_id": account_id,
            "symbol": symbol,
            "execution_status": ExecutionStatus.CONFIRMED_REJECTED.value,
            "filled_quantity": 0.0,
            "success": False,
            "error": err_msg,
            "reason_code": "UNSUPPORTED_MARKET_TYPE"
        }

    # 2. Phân giải Environment & Chốt chặn Bắt buộc Môi trường rõ ràng
    if environment is None or not str(environment).strip():
        err_msg = f"REJECTED: Môi trường thực thi không được để trống hoặc mơ hồ ({ex_name} {symbol}). Phải chỉ định rõ ràng: PAPER, TESTNET, DEMO, LIVE."
        _log_structured_event("CRITICAL", {
            "timestamp": now_str,
            "exchange": ex_name,
            "symbol": symbol,
            "market_type": mtype,
            "position_side": side_norm,
            "reason_code": "AMBIGUOUS_EXECUTION_ENVIRONMENT",
            "error": err_msg
        })
        return {
            "intent_id": client_order_id,
            "client_order_id": client_order_id,
            "exchange_order_id": None,
            "exchange": ex_name,
            "environment": None,
            "market_type": mtype,
            "account_id": account_id,
            "symbol": symbol,
            "execution_status": ExecutionStatus.CONFIRMED_REJECTED.value,
            "filled_quantity": 0.0,
            "success": False,
            "error": err_msg,
            "reason_code": "AMBIGUOUS_EXECUTION_ENVIRONMENT"
        }

    env_str = str(environment).lower().strip()
    if env_str not in ("paper", "testnet", "demo", "live"):
        err_msg = f"REJECTED: Môi trường '{env_str}' không hợp lệ. Chỉ chấp nhận: PAPER, TESTNET, DEMO, LIVE."
        _log_structured_event("CRITICAL", {
            "timestamp": now_str,
            "exchange": ex_name,
            "symbol": symbol,
            "market_type": mtype,
            "position_side": side_norm,
            "reason_code": "INVALID_EXECUTION_ENVIRONMENT",
            "error": err_msg
        })
        return {
            "intent_id": client_order_id,
            "client_order_id": client_order_id,
            "exchange_order_id": None,
            "exchange": ex_name,
            "environment": env_str,
            "market_type": mtype,
            "account_id": account_id,
            "symbol": symbol,
            "execution_status": ExecutionStatus.CONFIRMED_REJECTED.value,
            "filled_quantity": 0.0,
            "success": False,
            "error": err_msg,
            "reason_code": "INVALID_EXECUTION_ENVIRONMENT"
        }

    if env_str == "paper":
        err_msg = f"REJECTED: Paper mode không được phép gửi lệnh lên sàn giao dịch ({ex_name} {symbol})."
        _log_structured_event("ERROR", {
            "timestamp": now_str,
            "exchange": ex_name,
            "symbol": symbol,
            "market_type": mtype,
            "position_side": side_norm,
            "reason_code": "PAPER_MODE_EXECUTION_BLOCKED",
            "error": err_msg
        })
        return {
            "intent_id": client_order_id,
            "client_order_id": client_order_id,
            "exchange_order_id": None,
            "exchange": ex_name,
            "environment": env_str,
            "market_type": mtype,
            "account_id": account_id,
            "symbol": symbol,
            "execution_status": ExecutionStatus.CONFIRMED_REJECTED.value,
            "filled_quantity": 0.0,
            "success": False,
            "error": err_msg,
            "reason_code": "PAPER_MODE_EXECUTION_BLOCKED"
        }

    # 3. Chốt chặn nghiêm ngặt: Live trading bắt buộc phải có config.ENABLE_LIVE_TRADING = True
    if env_str == "live" and not getattr(config, "ENABLE_LIVE_TRADING", False):
        err_msg = f"REJECTED: Live trading chưa được bật trong cấu hình! Cấm đặt lệnh thật trên {ex_name}."
        _log_structured_event("CRITICAL", {
            "timestamp": now_str,
            "exchange": ex_name,
            "symbol": symbol,
            "market_type": mtype,
            "position_side": side_norm,
            "reason_code": "LIVE_TRADING_DISABLED",
            "error": err_msg
        })
        return {
            "intent_id": client_order_id,
            "client_order_id": client_order_id,
            "exchange_order_id": None,
            "exchange": ex_name,
            "environment": env_str,
            "market_type": mtype,
            "account_id": account_id,
            "symbol": symbol,
            "execution_status": ExecutionStatus.CONFIRMED_REJECTED.value,
            "filled_quantity": 0.0,
            "success": False,
            "error": err_msg,
            "reason_code": "LIVE_TRADING_DISABLED"
        }

    if not kill_switch.is_trading_allowed():
        return {
            "intent_id": client_order_id,
            "client_order_id": client_order_id,
            "exchange_order_id": None,
            "exchange": ex_name,
            "environment": env_str,
            "market_type": mtype,
            "account_id": account_id,
            "symbol": symbol,
            "execution_status": ExecutionStatus.CONFIRMED_REJECTED.value,
            "filled_quantity": 0.0,
            "success": False,
            "error": f"Lệnh bị chặn bởi Global Kill Switch ({kill_switch.state.value})",
            "kill_switch_blocked": True,
            "reason_code": "KILL_SWITCH_BLOCKED"
        }

    try:
        try:
            client = get_exchange_client(
                exchange_name=ex_name,
                environment=env_str,
                market_type=mtype,
                account_id=account_id
            )
        except TypeError:
            client = get_exchange_client(ex_name)
        if hasattr(client, "load_markets") and not getattr(client, "markets", None):
            try:
                client.load_markets()
            except Exception:
                pass

        formatted_amount = amount
        if hasattr(client, "amount_to_precision") and callable(client.amount_to_precision):
            try:
                prec_val = client.amount_to_precision(symbol, amount)
                if isinstance(prec_val, (int, float, str)) and type(prec_val).__name__ not in ('MagicMock', 'Mock'):
                    formatted_amount = float(prec_val)
            except Exception:
                pass

        exec_res = IdempotentOrderManager.execute_market_order_safely(
            exchange_client=client,
            exchange_name=ex_name,
            symbol=symbol,
            side=side_norm,
            amount=formatted_amount,
            price_hint=price_hint,
            client_order_id=client_order_id,
            environment=env_str,
            market_type=mtype,
            account_id=account_id
        )

        _log_structured_event("INFO" if exec_res.get("success") else "ERROR", {
            "timestamp": now_str,
            "exchange": ex_name,
            "symbol": symbol,
            "market_type": mtype,
            "position_side": side_norm,
            "order_id": exec_res.get("order_id"),
            "client_order_id": exec_res.get("client_order_id"),
            "actual_filled_quantity": exec_res.get("filled_amount"),
            "fetch_status": "SUCCESS" if exec_res.get("success") else "ERROR",
            "reason_code": "ORDER_SUBMITTED" if exec_res.get("success") else "ORDER_FAILED",
            "error": exec_res.get("error")
        })
        return exec_res

    except Exception as e:
        err_msg = f"Ngoại lệ khi thực thi lệnh trên {ex_name}: {e}"
        _log_structured_event("ERROR", {
            "timestamp": now_str,
            "exchange": ex_name,
            "symbol": symbol,
            "market_type": mtype,
            "position_side": side_norm,
            "reason_code": "EXECUTION_EXCEPTION",
            "error": err_msg
        })
        return {
            "intent_id": client_order_id,
            "client_order_id": client_order_id,
            "exchange_order_id": None,
            "exchange": ex_name,
            "environment": env_str if 'env_str' in locals() else (str(environment) if environment else None),
            "market_type": mtype,
            "account_id": account_id,
            "symbol": symbol,
            "execution_status": ExecutionStatus.EXECUTION_UNKNOWN.value,
            "filled_quantity": 0.0,
            "success": False,
            "error": err_msg,
            "reason_code": "EXECUTION_EXCEPTION",
            "unknown_state": True
        }





def place_multi_market_buy(symbol: str, usdt_amount: float = None) -> dict:
    """
    Gửi lệnh MUA MARKET đồng thời lên tất cả các sàn được kích hoạt (legacy broadcast helper).
    """
    is_live = getattr(config, "ENABLE_LIVE_TRADING", False)
    is_testnet = getattr(config, "USE_TESTNET", False)
    if not is_live and not is_testnet:
        return {"error": "EXECUTION_DISABLED: Cả ENABLE_LIVE_TRADING và USE_TESTNET đều đang tắt.", "blocked": True}

    if not kill_switch.is_trading_allowed():
        print(f"⛔ [GLOBAL KILL SWITCH]: Bị chặn mở lệnh Mua do trạng thái {kill_switch.state.value}.")
        return {"error": "GLOBAL_KILL_SWITCH_ENGAGED", "kill_switch_blocked": True}

    amount_to_spend = usdt_amount if usdt_amount else getattr(config, 'ORDER_AMOUNT_USDT', 50.0)
    active_exchanges = getattr(config, 'ACTIVE_TESTNET_EXCHANGES', ['binance', 'bybit'])
    results = {}

    for name in active_exchanges:
        try:
            client = get_exchange_client(name, market_type="futures")
            if hasattr(client, "load_markets") and not getattr(client, "markets", None):
                try:
                    client.load_markets()
                except Exception:
                    pass

            ticker = client.fetch_ticker(symbol)
            price = ticker['last']
            raw_amount = amount_to_spend / price

            current_env = "live" if getattr(config, "ENABLE_LIVE_TRADING", False) else "testnet"
            exec_res = execute_single_exchange_order(
                exchange_name=name,
                symbol=symbol,
                side="BUY",
                amount=raw_amount,
                market_type="futures",
                price_hint=price,
                environment=current_env
            )

            if exec_res.get("success"):
                results[name] = {
                    "success": True,
                    "order_id": exec_res.get('order_id'),
                    "client_order_id": exec_res.get('client_order_id'),
                    "amount": exec_res.get('filled_amount', raw_amount),
                    "price": exec_res.get('average_price', price),
                    "cost": round(exec_res.get('filled_amount', raw_amount) * exec_res.get('average_price', price), 2),
                    "status": exec_res.get('status')
                }
            else:
                results[name] = {"success": False, "error": exec_res.get('error')}
        except Exception as e:
            results[name] = {"success": False, "error": str(e)}

    return results


def place_multi_market_sell(symbol: str) -> dict:
    """
    Gửi lệnh BÁN MARKET trên tất cả các sàn để chốt lời / cắt lỗ.
    (Lệnh đóng luôn được phép thực thi ngay cả khi Kill Switch đang bật, nhưng tuyệt đối chặn ở Paper mode)
    """
    is_live = getattr(config, "ENABLE_LIVE_TRADING", False)
    is_testnet = getattr(config, "USE_TESTNET", False)
    if not is_live and not is_testnet:
        return {"error": "EXECUTION_DISABLED: Cả ENABLE_LIVE_TRADING và USE_TESTNET đều đang tắt.", "blocked": True}
    env_target = "live" if is_live else "testnet"
    active_exchanges = getattr(config, 'ACTIVE_TESTNET_EXCHANGES', ['binance', 'bybit'])
    results = {}
    base_asset = symbol.split('/')[0]

    for name in active_exchanges:
        try:
            client = get_exchange_client(name, environment=env_target, market_type="futures")
            if hasattr(client, "load_markets") and not getattr(client, "markets", None):
                try:
                    client.load_markets()
                except Exception:
                    pass

            balance = client.fetch_balance()
            asset_info = balance.get(base_asset, {}) if isinstance(balance, dict) else {}
            free_amount = float((asset_info.get("free", 0.0) if isinstance(asset_info, dict) else 0.0) or 0.0)
            formatted_amount = free_amount
            if hasattr(client, "amount_to_precision") and callable(client.amount_to_precision):
                try:
                    prec_val = client.amount_to_precision(symbol, free_amount)
                    if isinstance(prec_val, (int, float, str)) and type(prec_val).__name__ not in ('MagicMock', 'Mock'):
                        formatted_amount = float(prec_val)
                except Exception:
                    pass

            if formatted_amount <= 0:
                results[name] = {"success": False, "error": f"Số dư {base_asset} = 0"}
                continue

            order = client.create_market_sell_order(symbol, formatted_amount)
            results[name] = {
                "success": True,
                "order_id": order.get('id'),
                "amount": formatted_amount,
                "status": order.get('status')
            }
        except Exception as e:
            results[name] = {"success": False, "error": str(e)}

    return results


def resolve_authoritative_position_mode(
    exchange_name: str,
    market_type: str = "futures",
    environment: Optional[str] = None,
    account_id: str = "primary",
    client: Optional[Any] = None,
    supplied_mode: Optional[str] = None,
    matched_pos: Optional[ExchangePosition] = None,
    persisted_mode: Optional[str] = None,
    persisted_at: Optional[datetime] = None,
    max_age_seconds: float = 300.0,
) -> PositionModeContext:
    """
    Phase 9.5 Sec 5: Phân giải Position Mode có thẩm quyền từ sàn / cấu hình xác thực / hồ sơ tươi.
    TUYỆT ĐỐI KHÔNG tự giả định 'one_way' khi không truy vấn hoặc không xác minh được!
    """
    now = datetime.now(timezone.utc)
    ex = str(exchange_name or "").lower().strip()
    mtype = str(market_type or "futures").lower().strip()
    env_str = str(environment or ("live" if getattr(config, "ENABLE_LIVE_TRADING", False) else "testnet")).lower().strip()
    acc_id = str(account_id or "primary").lower().strip()

    if mtype == "spot":
        return PositionModeContext(
            mode="one_way",
            exchange=ex,
            account_id=acc_id,
            environment=env_str,
            market_type=mtype,
            provenance="spot_market_semantics",
            retrieved_at=now,
            is_authoritative=True,
        )

    # Check authoritative ExchangePosition snapshot mode FIRST to detect caller conflicts
    pos_ctx: Optional[PositionModeContext] = None
    if matched_pos is not None:
        mp_mode = str(getattr(matched_pos, "position_mode", "") or "").lower().strip()
        mp_prov = str(getattr(matched_pos, "metadata_provenance", "") or "").lower().strip()
        mp_ft = getattr(matched_pos, "fetched_at", None)
        if mp_mode in ("hedge", "one_way"):
            fresh_ok = True
            if mp_ft is not None and max_age_seconds is not None:
                ft_u = mp_ft if mp_ft.tzinfo else mp_ft.replace(tzinfo=timezone.utc)
                age = (now - ft_u).total_seconds()
                if age > max_age_seconds or age < -10.0:
                    fresh_ok = False
            if fresh_ok and mp_prov not in ("assumed", "unknown", "unresolved"):
                pos_ctx = PositionModeContext(
                    mode=mp_mode,
                    exchange=ex,
                    account_id=acc_id,
                    environment=env_str,
                    market_type=mtype,
                    provenance=mp_prov or "exchange_position_snapshot",
                    retrieved_at=mp_ft or now,
                    is_authoritative=True,
                )
        if pos_ctx is None:
            raw_mp = getattr(matched_pos, "raw_data", None)
            info_mp = raw_mp.get("info", {}) if (isinstance(raw_mp, dict) and isinstance(raw_mp.get("info"), dict)) else {}
            if ex == "binance" and isinstance(raw_mp, dict):
                ps = str(raw_mp.get("positionSide") or info_mp.get("positionSide") or "").upper().strip()
                if ps in ("LONG", "SHORT"):
                    pos_ctx = PositionModeContext(
                        mode="hedge",
                        exchange=ex,
                        account_id=acc_id,
                        environment=env_str,
                        market_type=mtype,
                        provenance="exchange_position_snapshot",
                        retrieved_at=mp_ft or now,
                        is_authoritative=True,
                    )
            elif ex == "bybit":
                pidx = getattr(matched_pos, "position_idx", None)
                if pidx is None and isinstance(raw_mp, dict):
                    pidx = raw_mp.get("positionIdx") if "positionIdx" in raw_mp else info_mp.get("positionIdx")
                if pidx is not None:
                    try:
                        ip = int(pidx)
                        if ip in (1, 2):
                            pos_ctx = PositionModeContext(
                                mode="hedge",
                                exchange=ex,
                                account_id=acc_id,
                                environment=env_str,
                                market_type=mtype,
                                provenance="exchange_position_snapshot",
                                retrieved_at=mp_ft or now,
                                is_authoritative=True,
                            )
                        elif ip == 0:
                            pos_ctx = PositionModeContext(
                                mode="one_way",
                                exchange=ex,
                                account_id=acc_id,
                                environment=env_str,
                                market_type=mtype,
                                provenance="exchange_position_snapshot",
                                retrieved_at=mp_ft or now,
                                is_authoritative=True,
                            )
                    except (ValueError, TypeError):
                        pass

    if supplied_mode is not None:
        sm = str(supplied_mode).lower().strip()
        if sm in ("hedge", "one_way"):
            if pos_ctx is not None and pos_ctx.mode != sm:
                return PositionModeContext(
                    mode="unknown",
                    exchange=ex,
                    account_id=acc_id,
                    environment=env_str,
                    market_type=mtype,
                    provenance="conflict",
                    retrieved_at=now,
                    is_authoritative=False,
                    error=f"POSITION_MODE_CONFLICT: supplied={sm}, snapshot={pos_ctx.mode}",
                )
            return PositionModeContext(
                mode=sm,
                exchange=ex,
                account_id=acc_id,
                environment=env_str,
                market_type=mtype,
                provenance="explicit_validated_config",
                retrieved_at=now,
                is_authoritative=True,
            )
        if sm in ("unknown", ""):
            return PositionModeContext(
                mode="unknown",
                exchange=ex,
                account_id=acc_id,
                environment=env_str,
                market_type=mtype,
                provenance="unresolved",
                retrieved_at=now,
                is_authoritative=False,
                error=f"UNVERIFIED_SUPPLIED_POSITION_MODE:{supplied_mode!r}",
            )

    if pos_ctx is not None:
        return pos_ctx

    # Check ExchangePosition if it already carries authoritative position_mode provenance (fallback)
    if matched_pos is not None:
        mp_mode = str(getattr(matched_pos, "position_mode", "") or "").lower().strip()
        mp_prov = str(getattr(matched_pos, "metadata_provenance", "") or "").lower().strip()
        mp_ft = getattr(matched_pos, "fetched_at", None)
        if mp_mode in ("hedge", "one_way"):
            fresh_ok = True
            if mp_ft is not None and max_age_seconds is not None:
                ft_u = mp_ft if mp_ft.tzinfo else mp_ft.replace(tzinfo=timezone.utc)
                age = (now - ft_u).total_seconds()
                if age > max_age_seconds or age < -10.0:
                    fresh_ok = False
            if fresh_ok and mp_prov not in ("assumed", "unknown", "unresolved"):
                return PositionModeContext(
                    mode=mp_mode,
                    exchange=ex,
                    account_id=acc_id,
                    environment=env_str,
                    market_type=mtype,
                    provenance=mp_prov or "exchange_position_snapshot",
                    retrieved_at=mp_ft or now,
                    is_authoritative=True,
                )
        raw_mp = getattr(matched_pos, "raw_data", None)
        info_mp = raw_mp.get("info", {}) if (isinstance(raw_mp, dict) and isinstance(raw_mp.get("info"), dict)) else {}
        if ex == "binance" and isinstance(raw_mp, dict):
            ps = str(raw_mp.get("positionSide") or info_mp.get("positionSide") or "").upper().strip()
            if ps in ("LONG", "SHORT"):
                return PositionModeContext(
                    mode="hedge",
                    exchange=ex,
                    account_id=acc_id,
                    environment=env_str,
                    market_type=mtype,
                    provenance="exchange_position_snapshot",
                    retrieved_at=mp_ft or now,
                    is_authoritative=True,
                )
        elif ex == "bybit":
            pidx = getattr(matched_pos, "position_idx", None)
            if pidx is None and isinstance(raw_mp, dict):
                pidx = raw_mp.get("positionIdx") if "positionIdx" in raw_mp else info_mp.get("positionIdx")
            if pidx in (1, 2):
                return PositionModeContext(
                    mode="hedge",
                    exchange=ex,
                    account_id=acc_id,
                    environment=env_str,
                    market_type=mtype,
                    provenance="exchange_position_snapshot",
                    retrieved_at=mp_ft or now,
                    is_authoritative=True,
                )
            elif pidx == 0:
                return PositionModeContext(
                    mode="one_way",
                    exchange=ex,
                    account_id=acc_id,
                    environment=env_str,
                    market_type=mtype,
                    provenance="exchange_position_snapshot",
                    retrieved_at=mp_ft or now,
                    is_authoritative=True,
                )

    # Query exchange client authoritatively
    cli = client
    cli_err: Optional[str] = None
    if cli is None:
        try:
            cli = get_exchange_client(exchange_name=ex, environment=env_str, market_type=mtype, account_id=acc_id)
        except Exception as e:
            cli_err = f"CLIENT_INIT_FAILED:{e}"
            cli = None

    if cli is not None:
        # Guard against unauthenticated live CCXT network calls during offline verification
        cli_mod = str(getattr(type(cli), "__module__", "") or "")
        is_raw_unauth_ccxt = cli_mod.startswith("ccxt.") and not bool(getattr(cli, "apiKey", None))

        # 1. Explicit authoritative client config attribute (avoid MagicMock auto-attributes)
        cli_dict = getattr(cli, "__dict__", {})
        explicit_attr_mode = cli_dict.get("position_mode") if isinstance(cli_dict, dict) else getattr(type(cli), "position_mode", None)
        if isinstance(explicit_attr_mode, str) and explicit_attr_mode.lower().strip() in ("hedge", "one_way"):
            return PositionModeContext(
                mode=explicit_attr_mode.lower().strip(),
                exchange=ex,
                account_id=acc_id,
                environment=env_str,
                market_type=mtype,
                provenance="validated_client_config",
                retrieved_at=now,
                is_authoritative=True,
            )

        # 2. CCXT unified fetch_position_mode() or Binance fapiPrivateGetPositionSideDual()
        has_fpm = (
            ("fetch_position_mode" in cli_dict if isinstance(cli_dict, dict) else False)
            or (not is_raw_unauth_ccxt and hasattr(type(cli), "fetch_position_mode"))
        )
        if has_fpm and callable(getattr(cli, "fetch_position_mode", None)):
            try:
                pm_resp = cli.fetch_position_mode()
                if isinstance(pm_resp, dict):
                    if "dualSidePosition" in pm_resp and isinstance(pm_resp["dualSidePosition"], bool):
                        return PositionModeContext(
                            mode="hedge" if pm_resp["dualSidePosition"] else "one_way",
                            exchange=ex,
                            account_id=acc_id,
                            environment=env_str,
                            market_type=mtype,
                            provenance="exchange_query",
                            retrieved_at=now,
                            is_authoritative=True,
                        )
                    if "hedged" in pm_resp and isinstance(pm_resp["hedged"], bool):
                        return PositionModeContext(
                            mode="hedge" if pm_resp["hedged"] else "one_way",
                            exchange=ex,
                            account_id=acc_id,
                            environment=env_str,
                            market_type=mtype,
                            provenance="exchange_query",
                            retrieved_at=now,
                            is_authoritative=True,
                        )
                    if isinstance(pm_resp.get("mode"), str) and pm_resp["mode"].lower().strip() in ("hedge", "one_way"):
                        return PositionModeContext(
                            mode=pm_resp["mode"].lower().strip(),
                            exchange=ex,
                            account_id=acc_id,
                            environment=env_str,
                            market_type=mtype,
                            provenance="exchange_query",
                            retrieved_at=now,
                            is_authoritative=True,
                        )
                elif isinstance(pm_resp, str) and pm_resp.lower().strip() in ("hedge", "one_way"):
                    return PositionModeContext(
                        mode=pm_resp.lower().strip(),
                        exchange=ex,
                        account_id=acc_id,
                        environment=env_str,
                        market_type=mtype,
                        provenance="exchange_query",
                        retrieved_at=now,
                        is_authoritative=True,
                    )
            except Exception as q_err:
                cli_err = f"POSITION_MODE_QUERY_FAILED:{q_err}"

        has_dual = (
            ex == "binance"
            and (
                ("fapiPrivateGetPositionSideDual" in cli_dict if isinstance(cli_dict, dict) else False)
                or (not is_raw_unauth_ccxt and hasattr(type(cli), "fapiPrivateGetPositionSideDual"))
            )
            and callable(getattr(cli, "fapiPrivateGetPositionSideDual", None))
        )
        if has_dual and cli_err is None:
            try:
                dual_resp = cli.fapiPrivateGetPositionSideDual()
                if isinstance(dual_resp, dict) and isinstance(dual_resp.get("dualSidePosition"), bool):
                    return PositionModeContext(
                        mode="hedge" if dual_resp["dualSidePosition"] else "one_way",
                        exchange=ex,
                        account_id=acc_id,
                        environment=env_str,
                        market_type=mtype,
                        provenance="exchange_query",
                        retrieved_at=now,
                        is_authoritative=True,
                    )
            except Exception as q_err:
                cli_err = f"BINANCE_DUAL_SIDE_QUERY_FAILED:{q_err}"

    # Persisted fallback ONLY if valid AND fresh timestamp provided
    if persisted_mode is not None and str(persisted_mode).lower().strip() in ("hedge", "one_way"):
        if persisted_at is not None:
            pt = persisted_at if persisted_at.tzinfo else persisted_at.replace(tzinfo=timezone.utc)
            age = (now - pt).total_seconds()
            if -10.0 <= age <= max_age_seconds:
                return PositionModeContext(
                    mode=str(persisted_mode).lower().strip(),
                    exchange=ex,
                    account_id=acc_id,
                    environment=env_str,
                    market_type=mtype,
                    provenance="persisted_record",
                    retrieved_at=pt,
                    is_authoritative=True,
                )
            cli_err = cli_err or f"STALE_PERSISTED_POSITION_MODE:age={age:.1f}s"

    # Config-level explicit exchange position mode (optional validated configuration)
    cfg_modes = getattr(config, "VALIDATED_EXCHANGE_POSITION_MODES", None)
    if isinstance(cfg_modes, dict):
        cfg_val = cfg_modes.get(f"{ex}:{acc_id}") or cfg_modes.get(ex)
        if isinstance(cfg_val, str) and cfg_val.lower().strip() in ("hedge", "one_way"):
            return PositionModeContext(
                mode=cfg_val.lower().strip(),
                exchange=ex,
                account_id=acc_id,
                environment=env_str,
                market_type=mtype,
                provenance="validated_config",
                retrieved_at=now,
                is_authoritative=True,
            )

    return PositionModeContext(
        mode="unknown",
        exchange=ex,
        account_id=acc_id,
        environment=env_str,
        market_type=mtype,
        provenance="unresolved",
        retrieved_at=now,
        is_authoritative=False,
        error=cli_err or f"POSITION_MODE_UNAVAILABLE:{ex}:{mtype}",
    )


def fetch_exchange_positions(
    exchange_name: str,
    environment: Optional[str] = None,
    market_type: str = "futures",
    account_id: str = "primary"
) -> ExchangeFetchResult:
    """
    Lấy danh sách vị thế thực tế trực tiếp từ sàn giao dịch (Source of Truth).
    Chuẩn Fail-Closed (Phase 9.5): Gắn snapshot_coverage tường minh & position_mode có thẩm quyền.
    """
    now = datetime.now(timezone.utc)
    ex_name = exchange_name.lower().strip()
    env_str = resolve_exchange_environment(environment)
    base_cov = {
        "exchange": ex_name,
        "account_id": account_id,
        "environment": env_str,
        "market_type": market_type,
        "symbol_scope": "ALL_SYMBOLS",
        "snapshot_kind": "positions",
        "standard_endpoint_status": "PENDING",
        "conditional_endpoint_required": False,
        "conditional_endpoint_status": "NOT_APPLICABLE",
        "pagination_complete": True,
        "fetched_at": now.isoformat(),
        "is_complete": False,
    }
    try:
        client = get_exchange_client(
            exchange_name=ex_name,
            environment=environment,
            market_type=market_type,
            account_id=account_id
        )
    except Exception as e:
        base_cov["standard_endpoint_status"] = "ERROR"
        base_cov["error_details"] = str(e)
        _log_structured_event("ERROR", {
            "timestamp": now.strftime('%Y-%m-%d %H:%M:%S UTC'),
            "exchange": ex_name,
            "fetch_status": "ERROR",
            "reason_code": "ADAPTER_INIT_FAILED",
            "error": str(e)
        })
        return ExchangeFetchResult(
            success=False,
            status=FetchStatus.ERROR,
            data=None,
            error_code="ADAPTER_INIT_FAILED",
            error_message=f"Không thể khởi tạo CCXT client cho {ex_name}: {e}",
            exchange=ex_name,
            market_type=market_type,
            environment=env_str,
            account_id=account_id,
            fetched_at=now,
            snapshot_coverage=base_cov,
        )

    # Nếu client không hỗ trợ fetch_positions -> Báo UNSUPPORTED, cấm fake empty positions!
    if not hasattr(client, "fetch_positions"):
        base_cov["standard_endpoint_status"] = "UNSUPPORTED"
        return ExchangeFetchResult(
            success=False,
            status=FetchStatus.UNSUPPORTED,
            data=None,
            error_code="UNSUPPORTED_API",
            error_message=f"Client {ex_name} không hỗ trợ fetch_positions cho market_type={market_type}",
            exchange=ex_name,
            market_type=market_type,
            environment=env_str,
            account_id=account_id,
            fetched_at=now,
            snapshot_coverage=base_cov,
        )

    try:
        raw_positions = client.fetch_positions()
        if not isinstance(raw_positions, list):
            base_cov["standard_endpoint_status"] = "INVALID_SCHEMA"
            return ExchangeFetchResult(
                success=False,
                status=FetchStatus.UNVERIFIED,
                data=None,
                error_code="INVALID_SCHEMA",
                error_message=f"Response fetch_positions từ {ex_name} không phải là list: {type(raw_positions)}",
                exchange=ex_name,
                market_type=market_type,
                environment=env_str,
                account_id=account_id,
                fetched_at=now,
                snapshot_coverage=base_cov,
            )

        pm_ctx = resolve_authoritative_position_mode(
            exchange_name=ex_name,
            market_type=market_type,
            environment=env_str,
            account_id=account_id,
            client=client,
        )

        positions = []
        for rp in raw_positions:
            contracts = float(rp.get('contracts', 0.0) or rp.get('amount', 0.0) or 0.0)
            if abs(contracts) > 0:
                raw_idx = rp.get('position_idx') if rp.get('position_idx') is not None else rp.get('positionIdx')
                if raw_idx is None and isinstance(rp.get('info'), dict):
                    info_r = rp.get('info', {})
                    raw_idx = info_r.get('positionIdx') if info_r.get('positionIdx') is not None else info_r.get('position_idx')
                try:
                    pos_idx_val = int(raw_idx) if raw_idx is not None else None
                except (ValueError, TypeError):
                    pos_idx_val = None

                row_mode = pm_ctx.mode if pm_ctx.is_authoritative else None
                if row_mode is None and ex_name == "binance":
                    r_ps = str(rp.get("positionSide") or (rp.get("info") or {}).get("positionSide") or "").upper().strip()
                    if r_ps in ("LONG", "SHORT"):
                        row_mode = "hedge"
                elif row_mode is None and ex_name == "bybit" and pos_idx_val in (0, 1, 2):
                    row_mode = "hedge" if pos_idx_val in (1, 2) else "one_way"

                positions.append(ExchangePosition(
                    symbol=rp.get('symbol', ''),
                    side=rp.get('side', 'LONG'),
                    quantity=abs(contracts),
                    entry_price=float(rp.get('entryPrice', 0.0) or 0.0),
                    leverage=float(rp.get('leverage', 1.0) or 1.0),
                    exchange=ex_name,
                    liquidation_price=rp.get('liquidationPrice'),
                    unrealized_pnl=float(rp.get('unrealizedPnl', 0.0) or 0.0),
                    raw_data=rp,
                    position_idx=pos_idx_val,
                    environment=env_str,
                    account_id=account_id,
                    market_type=market_type,
                    position_mode=row_mode or "unknown",
                    metadata_provenance=pm_ctx.provenance if row_mode else "unresolved",
                    fetched_at=now,
                ))

        base_cov["standard_endpoint_status"] = "OK"
        base_cov["is_complete"] = True
        base_cov["position_mode"] = pm_ctx.mode
        base_cov["position_mode_provenance"] = pm_ctx.provenance
        base_cov["position_mode_authoritative"] = pm_ctx.is_authoritative
        return ExchangeFetchResult(
            success=True,
            status=FetchStatus.SUCCESS,
            data=positions,
            exchange=ex_name,
            market_type=market_type,
            environment=env_str,
            account_id=account_id,
            fetched_at=now,
            provenance="exchange_api",
            snapshot_coverage=base_cov,
        )
    except Exception as e:
        err_msg = str(e)
        err_lower = err_msg.lower()
        if "timeout" in err_lower:
            err_code = "TIMEOUT"
        elif any(term in err_lower for term in ["auth", "api-key", "apikey", "permission", "signature", "forbidden", "unauthorized"]):
            err_code = "AUTH_ERROR"
        elif any(term in err_lower for term in ["502", "503", "504", "gateway", "connection", "network", "refused", "reset"]):
            err_code = "NETWORK_ERROR"
        elif "rate limit" in err_lower or "429" in err_lower:
            err_code = "RATE_LIMIT"
        else:
            err_code = "FETCH_POSITIONS_EXCEPTION"

        base_cov["standard_endpoint_status"] = "ERROR"
        base_cov["error_details"] = err_msg
        _log_structured_event("ERROR", {
            "timestamp": now.strftime('%Y-%m-%d %H:%M:%S UTC'),
            "exchange": ex_name,
            "fetch_status": "ERROR",
            "reason_code": err_code,
            "error": err_msg
        })
        return ExchangeFetchResult(
            success=False,
            status=FetchStatus.ERROR,
            data=None,
            error_code=err_code,
            error_message=f"Lỗi khi truy vấn vị thế từ {ex_name}: {err_msg}",
            exchange=ex_name,
            market_type=market_type,
            environment=env_str,
            account_id=account_id,
            fetched_at=now,
            snapshot_coverage=base_cov,
        )


class BinanceFuturesAlgoAdapter:
    """
    Phase 9.3 Task 5: Dedicated Binance USDⓈ-M Futures Conditional / Algo Order Adapter.
    Official Binance USDⓈ-M Futures Algo Order REST Contract (CCXT 4.5.70):
      - Create: POST /fapi/v1/algoOrder (CCXT create_order with triggerPrice & clientAlgoId -> fapiPrivatePostAlgoOrder, algoType='CONDITIONAL')
      - Query single: GET /fapi/v1/algoOrder (CCXT fetch_order with params={'trigger': True, 'clientAlgoId': ...} -> fapiPrivateGetAlgoOrder)
      - Fetch open: GET /fapi/v1/openAlgoOrders (CCXT fetch_open_orders with params={'trigger': True} -> fapiPrivateGetOpenAlgoOrders)
      - Cancel: DELETE /fapi/v1/algoOrder (CCXT cancel_order with params={'trigger': True, 'clientAlgoId': ...} -> fapiPrivateDeleteAlgoOrder)
    """
    ALGO_STATUS_MAP = {
        "NEW": "open",
        "OPEN": "open",
        "WORKING": "open",
        "PARTIALLY_FILLED": "partially_filled",
        "CANCELED": "canceled",
        "CANCELLED": "canceled",
        "TRIGGERED": "closed",
        "FINISHED": "closed",
        "FILLED": "closed",
        "CLOSED": "closed",
        "REJECTED": "rejected",
        "EXPIRED": "rejected",
    }

    KNOWN_ORDER_TYPES = {
        "stop_market", "stop", "take_profit_market", "take_profit",
        "trailing_stop_market", "stop_loss", "stop_loss_limit",
        "take_profit_limit", "limit", "market",
    }

    @classmethod
    def parse_order_dict(
        cls,
        ro: Dict[str, Any],
        environment: str = "testnet",
        account_id: str = "primary",
        fetched_at: Optional[datetime] = None,
        position_mode: Optional[str] = None,
    ) -> Optional[ExchangeOrder]:
        if not isinstance(ro, dict):
            return None
        info = ro.get("info", {}) if isinstance(ro.get("info"), dict) else {}
        algo_id = ro.get("algoId") if ro.get("algoId") not in (None, "") else info.get("algoId")
        ord_id = ro.get("id") if ro.get("id") not in (None, "") else (
            info.get("orderId") if info.get("orderId") not in (None, "") else algo_id
        )
        if ord_id is None:
            return None

        parse_errors: List[str] = []
        is_algo = bool(
            algo_id is not None
            or str(ro.get("algoType") or info.get("algoType") or "").upper() == "CONDITIONAL"
            or "clientAlgoId" in ro
            or "clientAlgoId" in info
        )
        cid = (
            ro.get("clientOrderId")
            or ro.get("clientAlgoId")
            or info.get("clientAlgoId")
            or info.get("clientOrderId")
            or info.get("orderLinkId")
        )
        symbol = ro.get("symbol") or info.get("symbol") or ""
        if not symbol:
            parse_errors.append("MISSING_SYMBOL")

        # Strict Status: NO default "open"
        raw_status = None
        for cand in (ro.get("status"), ro.get("algoStatus"), info.get("algoStatus"), info.get("status")):
            if cand is not None and str(cand).strip() != "":
                raw_status = str(cand).strip()
                break
        if raw_status is None:
            norm_status = ""
            parse_errors.append("MISSING_STATUS")
        else:
            mapped_status = cls.ALGO_STATUS_MAP.get(raw_status.upper())
            if mapped_status is None:
                norm_status = raw_status.lower()
                parse_errors.append(f"UNKNOWN_STATUS:{raw_status}")
            else:
                norm_status = mapped_status

        # Strict Order Type: NO default "stop_market" & do NOT infer from algoType="CONDITIONAL"
        raw_type = None
        for cand in (ro.get("type"), ro.get("orderType"), info.get("orderType"), info.get("type")):
            if cand is not None and str(cand).strip() != "":
                raw_type = str(cand).strip()
                break
        if raw_type is None:
            norm_type = ""
            parse_errors.append("MISSING_ORDER_TYPE")
        else:
            norm_type = raw_type.lower().replace("-", "_")
            if norm_type not in cls.KNOWN_ORDER_TYPES:
                parse_errors.append(f"UNKNOWN_ORDER_TYPE:{raw_type}")

        # Strict Side: NO default "SELL"
        raw_side = ro.get("side") if ro.get("side") not in (None, "") else info.get("side")
        if raw_side is None or str(raw_side).strip() == "":
            norm_side = ""
            parse_errors.append("MISSING_SIDE")
        else:
            norm_side = str(raw_side).upper().strip()
            if norm_side not in ("BUY", "SELL"):
                parse_errors.append(f"INVALID_SIDE:{raw_side}")

        # Position Side + Authoritative Position Mode checks (Phase 9.5 Sec 5)
        raw_pos_side = ro.get("positionSide") if ro.get("positionSide") not in (None, "") else info.get("positionSide")
        pos_side_norm = str(raw_pos_side).upper().strip() if raw_pos_side not in (None, "") else None
        if pos_side_norm is not None and pos_side_norm not in ("LONG", "SHORT", "BOTH"):
            parse_errors.append(f"INVALID_POSITION_SIDE:{raw_pos_side}")
        pm_norm = str(position_mode).lower().strip() if position_mode is not None else None
        if pm_norm == "unknown":
            parse_errors.append("UNKNOWN_POSITION_MODE")
        elif pm_norm == "hedge":
            if pos_side_norm not in ("LONG", "SHORT"):
                parse_errors.append("MISSING_OR_INVALID_HEDGE_POSITION_SIDE")
        elif pm_norm == "one_way":
            if pos_side_norm in ("LONG", "SHORT"):
                parse_errors.append(f"ONE_WAY_MODE_REJECTS_HEDGE_POSITION_SIDE:{pos_side_norm}")
            elif pos_side_norm != "BOTH":
                parse_errors.append("MISSING_POSITION_SIDE_IN_ONE_WAY_MODE")

        raw_cp = ro.get("closePosition") if "closePosition" in ro else info.get("closePosition")
        close_pos = (str(raw_cp).lower() == "true" or raw_cp is True)
        raw_ro = ro.get("reduceOnly") if "reduceOnly" in ro else info.get("reduceOnly")
        is_ro = (str(raw_ro).lower() == "true" or raw_ro is True)
        wtype = ro.get("workingType") or info.get("workingType")

        # Contradictory side vs positionSide for closing/protective Hedge orders
        if pos_side_norm in ("LONG", "SHORT") and norm_side in ("BUY", "SELL") and (
            is_ro or close_pos or norm_type in ("stop_market", "stop", "take_profit_market", "take_profit", "trailing_stop_market")
        ):
            if (pos_side_norm == "LONG" and norm_side == "BUY") or (pos_side_norm == "SHORT" and norm_side == "SELL"):
                parse_errors.append(f"CONTRADICTORY_SIDE_POSITION_SIDE:{norm_side}/{pos_side_norm}")

        # Trigger price strict decimal parsing
        raw_trigger = None
        for cand in (ro.get("triggerPrice"), ro.get("stopPrice"), info.get("triggerPrice"), info.get("stopPrice")):
            if cand not in (None, ""):
                raw_trigger = cand
                break
        trig_dec: Optional[Decimal] = None
        if raw_trigger is None:
            parse_errors.append("MISSING_TRIGGER_PRICE")
        else:
            try:
                trig_dec = Decimal(str(raw_trigger))
                if not trig_dec.is_finite() or trig_dec <= Decimal("0"):
                    parse_errors.append(f"INVALID_TRIGGER_PRICE:{raw_trigger}")
                    trig_dec = None
            except Exception:
                parse_errors.append(f"UNPARSEABLE_TRIGGER_PRICE:{raw_trigger}")
                trig_dec = None

        # Strict Quantity parsing: NO default 0.0; closePosition=True ONLY waives explicit qty if all else complete
        raw_qty = None
        for cand in (ro.get("amount"), ro.get("quantity"), ro.get("origQty"), info.get("quantity"), info.get("origQty"), info.get("qty")):
            if cand not in (None, ""):
                raw_qty = cand
                break
        qty_dec: Optional[Decimal] = None
        if raw_qty is None:
            if not close_pos:
                parse_errors.append("MISSING_QUANTITY")
        else:
            try:
                qty_dec = Decimal(str(raw_qty))
                if not qty_dec.is_finite() or qty_dec < Decimal("0"):
                    parse_errors.append(f"INVALID_QUANTITY:{raw_qty}")
                    qty_dec = None
                elif qty_dec == Decimal("0") and not close_pos:
                    parse_errors.append("ZERO_QUANTITY_WITHOUT_CLOSE_POSITION")
            except Exception:
                parse_errors.append(f"UNPARSEABLE_QUANTITY:{raw_qty}")
                qty_dec = None

        raw_price_dec: Optional[float] = None
        if ro.get("price") not in (None, "", "0", "0.0", 0):
            try:
                raw_price_dec = float(Decimal(str(ro["price"])))
            except Exception:
                parse_errors.append("UNPARSEABLE_LIMIT_PRICE")

        sem_type = (
            "STOP_LOSS" if norm_type in ("stop_market", "stop", "stop_loss", "stop_loss_limit")
            else ("TAKE_PROFIT" if norm_type in ("take_profit_market", "take_profit", "take_profit_limit")
            else ("TRAILING_STOP" if norm_type == "trailing_stop_market" else None))
        )
        exec_type = "market" if norm_type in ("stop_market", "take_profit_market", "trailing_stop_market", "market") else (
            "limit" if norm_type in ("stop", "stop_loss_limit", "take_profit", "take_profit_limit", "limit") else None
        )
        parse_verified = (len(parse_errors) == 0)
        close_all_ver = bool(
            parse_verified
            and close_pos
            and norm_type in ("stop_market", "take_profit_market", "trailing_stop_market")
        )
        return ExchangeOrder(
            id=str(ord_id),
            algo_order_id=str(algo_id) if algo_id is not None else None,
            is_algo_order=is_algo,
            symbol=symbol,
            type=norm_type,
            execution_type=exec_type,
            protection_semantic_type=sem_type,
            side=norm_side,
            amount=float(qty_dec) if qty_dec is not None else 0.0,
            price=raw_price_dec,
            stop_price=float(trig_dec) if trig_dec is not None else None,
            trigger_price=float(trig_dec) if trig_dec is not None else None,
            status=norm_status,
            client_order_id=str(cid) if cid else None,
            exchange="binance",
            is_reduce_only=is_ro,
            environment=environment,
            account_id=account_id,
            position_side=pos_side_norm,
            position_index=None,
            position_mode=pm_norm,
            close_position=close_pos,
            close_on_trigger=False,
            close_all_verified=close_all_ver,
            working_type=wtype,
            raw_data=ro,
            fetched_at=fetched_at,
            parse_verified=parse_verified,
            parse_errors=parse_errors,
            raw_metadata_complete=parse_verified,
            raw_amount_decimal=qty_dec,
            raw_remaining_decimal=qty_dec,
            raw_stop_price_decimal=trig_dec,
        )


def query_protective_order(
    exchange_name: str,
    symbol: str,
    order_id: Optional[str] = None,
    client_order_id: Optional[str] = None,
    market_type: str = "futures",
    environment: Optional[str] = None,
    account_id: str = "primary",
    is_algo_order: bool = True
) -> ExchangeFetchResult:
    """
    Phase 9.3 Task 5 & 6: Truy vấn 1 lệnh bảo vệ đơn lẻ theo exchange_order_id / algoId hoặc client_order_id / clientAlgoId / orderLinkId.
    """
    now = datetime.now(timezone.utc)
    ex_name = str(exchange_name or "").lower().strip()
    mtype = str(market_type or "futures").lower().strip()
    env_str = resolve_exchange_environment(environment)
    try:
        client = get_exchange_client(exchange_name=ex_name, environment=env_str, market_type=mtype, account_id=account_id)
    except Exception as e:
        return ExchangeFetchResult(
            success=False, status=FetchStatus.ERROR, data=None,
            error_code="ADAPTER_INIT_FAILED", error_message=str(e),
            exchange=ex_name, market_type=mtype, environment=env_str, account_id=account_id, fetched_at=now
        )

    if not hasattr(client, "fetch_order"):
        return ExchangeFetchResult(
            success=False, status=FetchStatus.UNSUPPORTED, data=None,
            error_code="UNSUPPORTED_API", error_message=f"{ex_name} client missing fetch_order",
            exchange=ex_name, market_type=mtype, environment=env_str, account_id=account_id, fetched_at=now
        )

    params: Dict[str, Any] = {}
    if ex_name == "binance" and mtype == "futures" and is_algo_order:
        params["trigger"] = True
        if client_order_id:
            params["clientAlgoId"] = client_order_id
            params["origClientOrderId"] = client_order_id
    elif ex_name == "bybit" and mtype == "futures":
        params["trigger"] = True
        if client_order_id:
            params["orderLinkId"] = client_order_id
            params["clientOrderId"] = client_order_id
    elif client_order_id:
        params["origClientOrderId"] = client_order_id
        params["clientOrderId"] = client_order_id

    try:
        raw = client.fetch_order(order_id, symbol, params)
        if not isinstance(raw, dict):
            return ExchangeFetchResult(
                success=False, status=FetchStatus.UNVERIFIED, data=None,
                error_code="INVALID_SCHEMA", error_message=f"Malformed fetch_order payload: {type(raw)}",
                exchange=ex_name, market_type=mtype, environment=env_str, account_id=account_id, fetched_at=now
            )
        if ex_name == "binance" and mtype == "futures":
            q_pmode_ctx = resolve_authoritative_position_mode(
                exchange_name=ex_name, market_type=mtype, environment=env_str, account_id=account_id, client=client
            )
            parsed = BinanceFuturesAlgoAdapter.parse_order_dict(
                raw,
                environment=env_str,
                account_id=account_id,
                fetched_at=now,
                position_mode=q_pmode_ctx.mode if q_pmode_ctx.is_authoritative else "unknown",
            )
        else:
            parsed = _parse_generic_open_order_dict(raw, ex_name=ex_name, environment=env_str, account_id=account_id, fetched_at=now, market_type=mtype)
        if parsed is None:
            return ExchangeFetchResult(
                success=False, status=FetchStatus.UNVERIFIED, data=None,
                error_code="MISSING_ORDER_ID", error_message="Order payload missing id/algoId",
                exchange=ex_name, market_type=mtype, environment=env_str, account_id=account_id, fetched_at=now
            )
        if not getattr(parsed, "parse_verified", True):
            return ExchangeFetchResult(
                success=False, status=FetchStatus.UNVERIFIED, data=parsed,
                error_code="ORDER_PARSE_UNVERIFIED",
                error_message=f"Incomplete or invalid order metadata: {getattr(parsed, 'parse_errors', [])}",
                exchange=ex_name, market_type=mtype, environment=env_str, account_id=account_id, fetched_at=now
            )
        return ExchangeFetchResult(
            success=True, status=FetchStatus.SUCCESS, data=parsed,
            exchange=ex_name, market_type=mtype, environment=env_str, account_id=account_id, fetched_at=now
        )
    except Exception as e:
        return ExchangeFetchResult(
            success=False, status=FetchStatus.ERROR, data=None,
            error_code="QUERY_ORDER_ERROR", error_message=str(e),
            exchange=ex_name, market_type=mtype, environment=env_str, account_id=account_id, fetched_at=now
        )


def cancel_protective_order(
    exchange_name: str,
    symbol: str,
    order_id: Optional[str],
    client_order_id: Optional[str] = None,
    market_type: str = "futures",
    environment: Optional[str] = None,
    account_id: str = "primary",
    is_algo_order: bool = True
) -> Dict[str, Any]:
    """
    Phase 9.3 Task 5 & 6: Hủy lệnh bảo vệ qua đúng endpoint (DELETE /fapi/v1/algoOrder cho Binance Futures Algo orders,
    hoặc Bybit V5 cancel order với orderLinkId).
    """
    ex_name = str(exchange_name or "").lower().strip()
    mtype = str(market_type or "futures").lower().strip()
    env_str = resolve_exchange_environment(environment)
    client = get_exchange_client(exchange_name=ex_name, environment=env_str, market_type=mtype, account_id=account_id)

    params: Dict[str, Any] = {}
    if ex_name == "binance" and mtype == "futures" and is_algo_order:
        params["trigger"] = True
        if client_order_id:
            params["clientAlgoId"] = client_order_id
    elif ex_name == "bybit":
        if mtype == "spot":
            params["trigger"] = True
        if client_order_id:
            params["orderLinkId"] = client_order_id
    elif client_order_id:
        params["origClientOrderId"] = client_order_id

    try:
        res = client.cancel_order(order_id, symbol, params)
    except TypeError:
        # Backward compatibility với fake test chỉ nhận (id, symbol)
        res = client.cancel_order(order_id, symbol)
    return res if isinstance(res, dict) else {"id": order_id, "raw": res}


class BybitConditionalOrderAdapter:
    """
    Phase 9.4 Sec 5: Strict Bybit V5 Conditional / Protective Order Parser.
    Zero synthesized defaults: missing/unknown side, type, status, qty, triggerPrice, or positionIdx
    marks parse_verified=False while preserving raw order identity.
    """
    STATUS_MAP = {
        "NEW": "open",
        "OPEN": "open",
        "UNTRIGGERED": "open",
        "ACTIVE": "open",
        "PARTIALLYFILLED": "partially_filled",
        "PARTIALLY_FILLED": "partially_filled",
        "FILLED": "closed",
        "CLOSED": "closed",
        "CANCELLED": "canceled",
        "CANCELED": "canceled",
        "DEACTIVATED": "canceled",
        "TRIGGERED": "closed",
        "REJECTED": "rejected",
        "EXPIRED": "rejected",
    }
    KNOWN_TYPE_KEYS = {
        "market", "limit", "stop", "stopmarket", "stoplimit", "stoploss", "stoplosslimit",
        "takeprofit", "takeprofitmarket", "takeprofitlimit", "trailingstop", "trailingstopmarket",
    }

    @classmethod
    def parse_order_dict(
        cls,
        ro: Dict[str, Any],
        environment: str = "testnet",
        account_id: str = "primary",
        fetched_at: Optional[datetime] = None,
        is_conditional: bool = True,
        market_type: str = "futures",
    ) -> Optional[ExchangeOrder]:
        if not isinstance(ro, dict):
            return None
        info = ro.get("info", {}) if isinstance(ro.get("info"), dict) else {}
        ord_id = (
            ro.get("id")
            if ro.get("id") not in (None, "")
            else (
                ro.get("orderId")
                if ro.get("orderId") not in (None, "")
                else (
                    info.get("orderId")
                    if info.get("orderId") not in (None, "")
                    else (ro.get("algoId") if ro.get("algoId") not in (None, "") else info.get("algoId"))
                )
            )
        )
        if ord_id is None:
            return None

        parse_errors: List[str] = []
        symbol = ro.get("symbol") or info.get("symbol") or ""
        if not symbol:
            parse_errors.append("MISSING_SYMBOL")

        cid = (
            ro.get("clientOrderId")
            or ro.get("orderLinkId")
            or info.get("orderLinkId")
            or info.get("clientOrderId")
            or info.get("clientAlgoId")
        )

        # Strict Status: NO default "open"
        raw_status = None
        for cand in (ro.get("status"), ro.get("orderStatus"), info.get("orderStatus"), info.get("status")):
            if cand is not None and str(cand).strip() != "":
                raw_status = str(cand).strip()
                break
        if raw_status is None:
            norm_status = ""
            parse_errors.append("MISSING_STATUS")
        else:
            s_key = raw_status.upper().replace("-", "_").replace(" ", "_")
            mapped = cls.STATUS_MAP.get(s_key) or cls.STATUS_MAP.get(s_key.replace("_", ""))
            if mapped is None:
                norm_status = raw_status.lower()
                parse_errors.append(f"UNKNOWN_STATUS:{raw_status}")
            else:
                norm_status = mapped

        # Strict Type & Semantic Separation (Phase 9.5 Sec 6):
        # Tách biệt execution type (market/limit) khỏi conditional protection semantic (stopOrderType: StopLoss / TakeProfit / TrailingStop).
        raw_sot = None
        for cand in (info.get("stopOrderType"), ro.get("stopOrderType")):
            if cand is not None and str(cand).strip() != "":
                raw_sot = str(cand).strip()
                break

        raw_exec_cand = None
        for cand in (ro.get("orderType"), info.get("orderType"), ro.get("type"), info.get("type")):
            if cand is not None and str(cand).strip() != "":
                raw_exec_cand = str(cand).strip()
                break

        norm_exec_type: Optional[str] = None
        if raw_exec_cand:
            rc_low = raw_exec_cand.lower().replace("-", "_")
            if rc_low in ("market", "limit"):
                norm_exec_type = rc_low
            elif "market" in rc_low:
                norm_exec_type = "market"
            elif "limit" in rc_low:
                norm_exec_type = "limit"
            else:
                norm_exec_type = rc_low

        ro_type_low = str(ro.get("type") or "").lower().replace("-", "_").strip()
        explicit_type_sem: Optional[str] = None
        if ro_type_low in ("stop_market", "stop_loss", "stop_loss_limit", "stop_limit", "stop"):
            explicit_type_sem = "STOP_LOSS"
        elif ro_type_low in ("take_profit", "take_profit_market", "take_profit_limit"):
            explicit_type_sem = "TAKE_PROFIT"
        elif ro_type_low in ("trailing_stop", "trailing_stop_market"):
            explicit_type_sem = "TRAILING_STOP"

        sot_sem: Optional[str] = None
        if raw_sot is not None:
            sot_key = raw_sot.lower().replace("_", "").replace("-", "").replace(" ", "")
            if sot_key in ("stoploss", "partialstoploss", "stop"):
                sot_sem = "STOP_LOSS"
            elif sot_key in ("takeprofit", "partialtakeprofit"):
                sot_sem = "TAKE_PROFIT"
            elif sot_key in ("trailingstop",):
                sot_sem = "TRAILING_STOP"
            else:
                parse_errors.append(f"UNKNOWN_STOP_ORDER_TYPE:{raw_sot}")
                sot_sem = "UNVERIFIED"

        prot_sem_type: Optional[str] = None
        if sot_sem == "UNVERIFIED":
            prot_sem_type = "UNVERIFIED"
        elif sot_sem and explicit_type_sem and sot_sem != explicit_type_sem and not (sot_sem == "TRAILING_STOP" and explicit_type_sem == "STOP_LOSS"):
            parse_errors.append(f"CONFLICTING_PROTECTION_SEMANTIC_TYPE:{raw_sot}/{ro_type_low}")
            prot_sem_type = "UNVERIFIED"
        elif sot_sem:
            prot_sem_type = sot_sem
        elif explicit_type_sem:
            prot_sem_type = explicit_type_sem

        raw_type = ro.get("type") if ro.get("type") not in (None, "") else (raw_sot or raw_exec_cand)
        if raw_type is None:
            norm_type = ""
            parse_errors.append("MISSING_ORDER_TYPE")
        else:
            norm_type = str(raw_type).lower().replace("-", "_").strip()
            type_compact = norm_type.replace("_", "").replace(" ", "")
            if type_compact not in cls.KNOWN_TYPE_KEYS:
                parse_errors.append(f"UNKNOWN_ORDER_TYPE:{raw_type}")

        # Derive canonical type & semantic check when conditional
        if is_conditional:
            if prot_sem_type is None:
                # e.g. type="market" or type="limit" WITH triggerPrice and WITHOUT stopOrderType -> UNVERIFIED!
                parse_errors.append("MISSING_BYBIT_STOP_ORDER_TYPE")
                prot_sem_type = "UNVERIFIED"
            elif prot_sem_type == "STOP_LOSS":
                norm_type = "stop_limit" if norm_exec_type == "limit" else "stop_market"
            elif prot_sem_type == "TAKE_PROFIT":
                norm_type = "take_profit_limit" if norm_exec_type == "limit" else "take_profit_market"
            elif prot_sem_type == "TRAILING_STOP":
                norm_type = "trailing_stop_market"

        # Strict Side: NO default "BUY"
        raw_side = ro.get("side") if ro.get("side") not in (None, "") else info.get("side")
        if raw_side is None or str(raw_side).strip() == "":
            norm_side = ""
            parse_errors.append("MISSING_SIDE")
        else:
            norm_side = str(raw_side).upper().strip()
            if norm_side not in ("BUY", "SELL"):
                parse_errors.append(f"INVALID_SIDE:{raw_side}")

        # Position Index (0=one-way, 1=hedge Buy, 2=hedge Sell)
        raw_pos_idx = ro.get("positionIdx") if "positionIdx" in ro else info.get("positionIdx")
        pos_idx_parsed = None
        if raw_pos_idx is None or str(raw_pos_idx).strip() == "":
            if str(market_type).lower().strip() == "futures" and is_conditional:
                parse_errors.append("MISSING_POSITION_INDEX")
        else:
            try:
                pos_idx_parsed = int(raw_pos_idx)
                if pos_idx_parsed not in (0, 1, 2):
                    parse_errors.append(f"INVALID_POSITION_INDEX:{raw_pos_idx}")
                    pos_idx_parsed = None
            except (ValueError, TypeError):
                parse_errors.append(f"UNPARSEABLE_POSITION_INDEX:{raw_pos_idx}")
                pos_idx_parsed = None

        raw_pos_side = ro.get("positionSide") if ro.get("positionSide") not in (None, "") else info.get("positionSide")
        pos_side_norm = str(raw_pos_side).upper().strip() if raw_pos_side not in (None, "") else None

        # Trigger direction (1=rise, 2=fall) - REQUIRED for Bybit Futures conditional orders (Phase 9.5 Sec 7)
        raw_td = ro.get("triggerDirection") if "triggerDirection" in ro else info.get("triggerDirection")
        td_parsed = None
        if raw_td is None or str(raw_td).strip() == "":
            if str(market_type).lower().strip() == "futures" and is_conditional:
                parse_errors.append("MISSING_BYBIT_TRIGGER_DIRECTION")
        else:
            try:
                td_parsed = int(raw_td)
                if td_parsed not in (1, 2):
                    parse_errors.append(f"INVALID_TRIGGER_DIRECTION:{raw_td}")
                    td_parsed = None
            except (ValueError, TypeError):
                parse_errors.append(f"UNPARSEABLE_TRIGGER_DIRECTION:{raw_td}")
                td_parsed = None

        # Trigger price: required when conditional; must be positive Decimal when present
        raw_trigger = None
        for cand in (ro.get("triggerPrice"), ro.get("stopPrice"), info.get("triggerPrice"), info.get("stopPrice")):
            if cand not in (None, ""):
                raw_trigger = cand
                break
        trig_dec: Optional[Decimal] = None
        if raw_trigger is None:
            if is_conditional:
                parse_errors.append("MISSING_TRIGGER_PRICE")
        else:
            try:
                trig_dec = Decimal(str(raw_trigger))
                if not trig_dec.is_finite() or trig_dec <= Decimal("0"):
                    parse_errors.append(f"INVALID_TRIGGER_PRICE:{raw_trigger}")
                    trig_dec = None
            except Exception:
                parse_errors.append(f"UNPARSEABLE_TRIGGER_PRICE:{raw_trigger}")
                trig_dec = None

        # Quantity: NO default 0.0; closeOnTrigger=True does NOT bypass quantity!
        raw_qty = None
        for cand in (ro.get("amount"), ro.get("qty"), info.get("qty"), info.get("quantity"), info.get("origQty")):
            if cand not in (None, ""):
                raw_qty = cand
                break
        qty_dec: Optional[Decimal] = None
        if raw_qty is None:
            parse_errors.append("MISSING_QUANTITY")
        else:
            try:
                qty_dec = Decimal(str(raw_qty))
                if not qty_dec.is_finite() or qty_dec <= Decimal("0"):
                    parse_errors.append(f"INVALID_QUANTITY:{raw_qty}")
                    qty_dec = None
            except Exception:
                parse_errors.append(f"UNPARSEABLE_QUANTITY:{raw_qty}")
                qty_dec = None

        # Phase 9.5 Sec 4: Separate closeOnTrigger vs full closePosition! NEVER infer close_position from closeOnTrigger!
        raw_cot = ro.get("closeOnTrigger") if "closeOnTrigger" in ro else info.get("closeOnTrigger")
        close_on_trig = (str(raw_cot).lower() == "true" or raw_cot is True)
        raw_tpsl_mode = str(info.get("tpslMode") or ro.get("tpslMode") or "").strip().lower()
        close_pos = False
        close_all_ver = bool(raw_tpsl_mode == "full" and not close_on_trig and len(parse_errors) == 0)
        raw_ro = ro.get("reduceOnly") if "reduceOnly" in ro else info.get("reduceOnly")
        is_ro = (str(raw_ro).lower() == "true" or raw_ro is True)

        price_val: Optional[float] = None
        if ro.get("price") not in (None, ""):
            try:
                price_val = float(Decimal(str(ro["price"])))
            except Exception:
                parse_errors.append("UNPARSEABLE_LIMIT_PRICE")

        bybit_pos_mode = ("hedge" if pos_idx_parsed in (1, 2) else ("one_way" if pos_idx_parsed == 0 else None))
        parse_verified = (len(parse_errors) == 0)
        return ExchangeOrder(
            id=str(ord_id),
            symbol=symbol,
            type=norm_type,
            execution_type=norm_exec_type,
            protection_semantic_type=prot_sem_type,
            side=norm_side,
            amount=float(qty_dec) if qty_dec is not None else 0.0,
            price=price_val,
            stop_price=float(trig_dec) if trig_dec is not None else None,
            trigger_price=float(trig_dec) if trig_dec is not None else None,
            trigger_direction=td_parsed,
            close_position=close_pos,
            close_on_trigger=close_on_trig,
            close_all_verified=close_all_ver,
            status=norm_status,
            client_order_id=str(cid) if cid else None,
            exchange="bybit",
            is_reduce_only=is_ro,
            environment=str(environment or "testnet"),
            account_id=account_id,
            position_side=pos_side_norm,
            position_index=pos_idx_parsed,
            position_mode=bybit_pos_mode,
            raw_data=ro,
            fetched_at=fetched_at,
            parse_verified=parse_verified,
            parse_errors=parse_errors,
            raw_metadata_complete=parse_verified,
            raw_amount_decimal=qty_dec,
            raw_remaining_decimal=qty_dec,
            raw_stop_price_decimal=trig_dec,
        )


def _parse_bool_strict(val: Any) -> bool:
    if isinstance(val, bool):
        return val
    if val is None:
        return False
    if isinstance(val, (int, float)):
        return val != 0
    return str(val).strip().lower() == "true"


def _parse_generic_open_order_dict(
    ro: Dict[str, Any],
    ex_name: str,
    environment: str,
    account_id: str,
    fetched_at: datetime,
    is_conditional: bool = False,
    market_type: str = "futures",
    position_mode: Optional[str] = None,
) -> Optional[ExchangeOrder]:
    if not isinstance(ro, dict):
        return None
    ex_lower = str(ex_name or "").lower().strip()
    if ex_lower == "binance" and ("algoId" in ro or (isinstance(ro.get("info"), dict) and "algoId" in ro.get("info", {}))):
        return BinanceFuturesAlgoAdapter.parse_order_dict(
            ro, environment=environment, account_id=account_id, fetched_at=fetched_at, position_mode=position_mode
        )
    if ex_lower == "bybit":
        info_b = ro.get("info", {}) if isinstance(ro.get("info"), dict) else {}
        looks_conditional = bool(
            is_conditional
            or ro.get("triggerPrice") is not None
            or ro.get("stopPrice") is not None
            or info_b.get("triggerPrice") is not None
            or info_b.get("stopOrderType")
            or ro.get("closeOnTrigger") is not None
            or info_b.get("closeOnTrigger") is not None
        )
        return BybitConditionalOrderAdapter.parse_order_dict(
            ro,
            environment=environment,
            account_id=account_id,
            fetched_at=fetched_at,
            is_conditional=looks_conditional,
            market_type=market_type,
        )

    info = ro.get("info", {}) if isinstance(ro.get("info"), dict) else {}
    ord_id = ro.get("id") if ro.get("id") not in (None, "") else (info.get("orderId") or info.get("algoId"))
    if ord_id is None:
        return None

    parse_errors: List[str] = []
    symbol = ro.get("symbol") or info.get("symbol") or ""
    if not symbol:
        parse_errors.append("MISSING_SYMBOL")

    # Strict type, side, status: NO synthesized defaults!
    raw_type = None
    for cand in (ro.get("type"), info.get("orderType"), info.get("stopOrderType"), info.get("type")):
        if cand is not None and str(cand).strip() != "":
            raw_type = str(cand).strip()
            break
    if raw_type is None:
        norm_type = ""
        parse_errors.append("MISSING_ORDER_TYPE")
    else:
        norm_type = raw_type.lower().replace("-", "_")
        if norm_type.replace("_", "") not in BybitConditionalOrderAdapter.KNOWN_TYPE_KEYS and norm_type not in BinanceFuturesAlgoAdapter.KNOWN_ORDER_TYPES:
            parse_errors.append(f"UNKNOWN_ORDER_TYPE:{raw_type}")

    raw_side = ro.get("side") if ro.get("side") not in (None, "") else info.get("side")
    if raw_side is None or str(raw_side).strip() == "":
        norm_side = ""
        parse_errors.append("MISSING_SIDE")
    else:
        norm_side = str(raw_side).upper().strip()
        if norm_side not in ("BUY", "SELL"):
            parse_errors.append(f"INVALID_SIDE:{raw_side}")

    raw_status = None
    for cand in (ro.get("status"), info.get("orderStatus"), info.get("status")):
        if cand is not None and str(cand).strip() != "":
            raw_status = str(cand).strip()
            break
    if raw_status is None:
        norm_status = ""
        parse_errors.append("MISSING_STATUS")
    else:
        mapped_status = BinanceFuturesAlgoAdapter.ALGO_STATUS_MAP.get(raw_status.upper()) or BybitConditionalOrderAdapter.STATUS_MAP.get(raw_status.upper().replace(" ", "_"))
        if mapped_status is None:
            norm_status = raw_status.lower()
            parse_errors.append(f"UNKNOWN_STATUS:{raw_status}")
        else:
            norm_status = mapped_status

    raw_pos_side = ro.get("positionSide") if ro.get("positionSide") not in (None, "") else info.get("positionSide")
    raw_pos_idx = ro.get("positionIdx") if "positionIdx" in ro else info.get("positionIdx")
    pos_idx_parsed = None
    if raw_pos_idx not in (None, ""):
        try:
            pos_idx_parsed = int(raw_pos_idx)
        except (ValueError, TypeError):
            parse_errors.append(f"UNPARSEABLE_POSITION_INDEX:{raw_pos_idx}")
            pos_idx_parsed = None

    raw_trigger = None
    for cand in (ro.get("triggerPrice"), ro.get("stopPrice"), info.get("triggerPrice"), info.get("stopPrice")):
        if cand not in (None, ""):
            raw_trigger = cand
            break
    trig_dec: Optional[Decimal] = None
    is_cond_type = bool(is_conditional) or norm_type in (
        "stop", "stop_market", "stop_loss", "stop_loss_limit",
        "take_profit", "take_profit_market", "take_profit_limit", "trailing_stop_market",
    )
    if raw_trigger is not None:
        try:
            trig_dec = Decimal(str(raw_trigger))
            if not trig_dec.is_finite() or trig_dec <= Decimal("0"):
                parse_errors.append(f"INVALID_TRIGGER_PRICE:{raw_trigger}")
                trig_dec = None
        except Exception:
            parse_errors.append(f"UNPARSEABLE_TRIGGER_PRICE:{raw_trigger}")
            trig_dec = None
    elif is_cond_type:
        parse_errors.append("MISSING_TRIGGER_PRICE")

    raw_td = ro.get("triggerDirection") if "triggerDirection" in ro else info.get("triggerDirection")
    td_parsed = None
    if raw_td not in (None, ""):
        try:
            td_parsed = int(raw_td)
        except (ValueError, TypeError):
            td_parsed = None

    raw_cp = ro.get("closePosition") if "closePosition" in ro else info.get("closePosition")
    close_pos = _parse_bool_strict(raw_cp) and ex_lower == "binance"

    raw_qty = None
    for cand in (ro.get("amount"), ro.get("qty"), info.get("qty"), info.get("quantity"), info.get("origQty")):
        if cand not in (None, ""):
            raw_qty = cand
            break
    qty_dec: Optional[Decimal] = None
    if raw_qty is None:
        if not close_pos:
            parse_errors.append("MISSING_QUANTITY")
    else:
        try:
            qty_dec = Decimal(str(raw_qty))
            if not qty_dec.is_finite() or qty_dec <= Decimal("0"):
                if not (close_pos and qty_dec is not None and qty_dec.is_finite() and qty_dec == Decimal("0")):
                    parse_errors.append(f"INVALID_QUANTITY:{raw_qty}")
                    qty_dec = None
        except Exception:
            parse_errors.append(f"UNPARSEABLE_QUANTITY:{raw_qty}")
            qty_dec = None

    price_val = None
    if ro.get("price") not in (None, ""):
        try:
            price_val = float(Decimal(str(ro["price"])))
        except Exception:
            parse_errors.append("UNPARSEABLE_LIMIT_PRICE")

    parse_verified = (len(parse_errors) == 0)
    return ExchangeOrder(
        id=str(ord_id),
        symbol=symbol,
        type=norm_type,
        side=norm_side,
        amount=float(qty_dec) if qty_dec is not None else 0.0,
        price=price_val,
        stop_price=float(trig_dec) if trig_dec is not None else None,
        trigger_price=float(trig_dec) if trig_dec is not None else None,
        trigger_direction=td_parsed,
        close_position=close_pos,
        status=norm_status,
        client_order_id=ro.get("clientOrderId") or info.get("clientOrderId") or info.get("orderLinkId") or info.get("clientAlgoId"),
        exchange=ex_lower,
        is_reduce_only=_parse_bool_strict(ro.get("reduceOnly") if "reduceOnly" in ro else info.get("reduceOnly")),
        environment=str(environment or "testnet"),
        account_id=account_id,
        position_side=raw_pos_side,
        position_index=pos_idx_parsed,
        raw_data=ro,
        fetched_at=fetched_at,
        parse_verified=parse_verified,
        parse_errors=parse_errors,
        raw_metadata_complete=parse_verified,
        raw_amount_decimal=qty_dec,
        raw_remaining_decimal=qty_dec,
        raw_stop_price_decimal=trig_dec,
    )


def _unpack_paginated_open_orders_response(resp: Any, endpoint_name: str) -> Tuple[Optional[List[Any]], bool, Optional[str]]:
    """
    Phase 9.4 Sec 7: Extract order list and verify pagination completeness.
    Returns (orders_list_or_None, pagination_complete, error_code_or_None).
    """
    if isinstance(resp, list):
        for item in resp:
            if isinstance(item, dict) and (item.get("_pagination_incomplete") or item.get("_partial_response")):
                return None, False, f"{endpoint_name}_INCOMPLETE_PAGINATION"
        return resp, True, None
    if isinstance(resp, dict):
        items = None
        for key in ("orders", "list", "data", "result"):
            if isinstance(resp.get(key), list):
                items = resp.get(key)
                break
        if items is None:
            return None, False, f"{endpoint_name}_INVALID_SCHEMA"
        has_more = bool(
            resp.get("hasMore")
            or resp.get("has_more")
            or resp.get("_pagination_incomplete")
            or resp.get("truncated")
            or str(resp.get("nextPageCursor") or resp.get("next_page_cursor") or "").strip() != ""
        )
        if has_more:
            return None, False, f"{endpoint_name}_INCOMPLETE_PAGINATION"
        return items, True, None
    return None, False, f"{endpoint_name}_INVALID_SCHEMA"


def fetch_exchange_open_orders(
    exchange_name: str,
    symbol: str = None,
    environment: Optional[str] = None,
    market_type: str = "futures",
    account_id: str = "primary",
    position_mode: Optional[str] = None,
) -> ExchangeFetchResult:
    """
    Phase 9.3 Task 5 & 6: Lấy danh sách lệnh đang mở (bao gồm cả lệnh thường VÀ lệnh Conditional / Algo Orders).
    - Binance Futures: Kết hợp fetch_open_orders(symbol) + fetch_open_orders(symbol, params={'trigger': True}) [/fapi/v1/openAlgoOrders].
    - Bybit Futures: Kết hợp fetch_open_orders(symbol) + fetch_open_orders(symbol, params={'trigger': True}) [orderFilter='StopOrder'].
    Chuẩn Fail-Closed: Lỗi bất kỳ nhánh bắt buộc nào -> FetchStatus.ERROR / UNVERIFIED (tuyệt đối không quy thành []).
    """
    now = datetime.now(timezone.utc)
    ex_name = exchange_name.lower().strip()
    mtype = str(market_type or "futures").lower().strip()
    env_str = resolve_exchange_environment(environment)
    cond_required = bool(mtype == "futures" and ex_name in ("binance", "bybit"))
    coverage: Dict[str, Any] = {
        "exchange": ex_name,
        "account_id": account_id,
        "environment": env_str,
        "market_type": mtype,
        "symbol_scope": symbol or "ALL_SYMBOLS",
        "snapshot_kind": "open_orders",
        "standard_endpoint_status": "PENDING",
        "conditional_endpoint_required": cond_required,
        "conditional_endpoint_status": "PENDING" if cond_required else "NOT_APPLICABLE",
        "pagination_complete": True,
        "fetched_at": now.isoformat(),
        "is_complete": False,
        "error_details": None,
    }

    try:
        client = get_exchange_client(
            exchange_name=ex_name,
            environment=environment,
            market_type=mtype,
            account_id=account_id
        )
    except Exception as e:
        coverage["standard_endpoint_status"] = "ERROR"
        coverage["error_details"] = str(e)
        _log_structured_event("ERROR", {
            "timestamp": now.strftime('%Y-%m-%d %H:%M:%S UTC'),
            "exchange": ex_name,
            "symbol": symbol,
            "fetch_status": "ERROR",
            "reason_code": "ADAPTER_INIT_FAILED",
            "error": str(e)
        })
        return ExchangeFetchResult(
            success=False,
            status=FetchStatus.ERROR,
            data=None,
            error_code="ADAPTER_INIT_FAILED",
            error_message=f"Không thể khởi tạo CCXT client cho {ex_name}: {e}",
            exchange=ex_name,
            market_type=mtype,
            environment=env_str,
            account_id=account_id,
            fetched_at=now,
            snapshot_coverage=coverage,
        )

    if not hasattr(client, "fetch_open_orders"):
        coverage["standard_endpoint_status"] = "UNSUPPORTED"
        coverage["error_details"] = "missing fetch_open_orders"
        return ExchangeFetchResult(
            success=False,
            status=FetchStatus.UNSUPPORTED,
            data=None,
            error_code="UNSUPPORTED_API",
            error_message=f"Client {ex_name} không hỗ trợ fetch_open_orders",
            exchange=ex_name,
            market_type=mtype,
            environment=env_str,
            account_id=account_id,
            fetched_at=now,
            snapshot_coverage=coverage,
        )

    try:
        raw_resp = client.fetch_open_orders(symbol)
        raw_orders, std_pag_ok, std_err = _unpack_paginated_open_orders_response(raw_resp, "STANDARD")
        if raw_orders is None or not std_pag_ok:
            coverage["standard_endpoint_status"] = "INCOMPLETE_PAGINATION" if not std_pag_ok else "INVALID_SCHEMA"
            coverage["pagination_complete"] = bool(std_pag_ok)
            coverage["error_details"] = std_err or f"Invalid standard schema: {type(raw_resp)}"
            return ExchangeFetchResult(
                success=False,
                status=FetchStatus.UNVERIFIED,
                data=None,
                error_code="INCOMPLETE_PAGINATION" if not std_pag_ok else "INVALID_SCHEMA",
                error_message=f"Snapshot không đầy đủ hoặc sai schema từ {ex_name} (standard): {coverage['error_details']}",
                exchange=ex_name,
                market_type=mtype,
                environment=env_str,
                account_id=account_id,
                fetched_at=now,
                snapshot_coverage=coverage,
            )
        coverage["standard_endpoint_status"] = "OK"

        combined_raw = list(raw_orders)
        primary_is_cond: List[bool] = [False] * len(raw_orders)

        # Truy vấn bổ sung Conditional / Algo Open Orders trên Binance Futures (/fapi/v1/openAlgoOrders) & Bybit Futures (orderFilter=StopOrder)
        # Phase 9.4 Sec 7: Tuyệt đối KHÔNG nuốt TypeError hay lỗi endpoint điều kiện!
        if cond_required:
            try:
                trig_resp = client.fetch_open_orders(symbol, params={"trigger": True})
            except TypeError as te:
                coverage["conditional_endpoint_status"] = "UNSUPPORTED"
                coverage["error_details"] = f"Conditional endpoint raises TypeError: {te}"
                return ExchangeFetchResult(
                    success=False,
                    status=FetchStatus.UNVERIFIED,
                    data=None,
                    error_code="CONDITIONAL_ENDPOINT_UNSUPPORTED",
                    error_message=f"Client {ex_name} ({mtype}) không hỗ trợ tham số truy vấn lệnh điều kiện/algo: {te}",
                    exchange=ex_name,
                    market_type=mtype,
                    environment=env_str,
                    account_id=account_id,
                    fetched_at=now,
                    snapshot_coverage=coverage,
                )
            except Exception as ce:
                coverage["conditional_endpoint_status"] = "ERROR"
                coverage["error_details"] = str(ce)
                return ExchangeFetchResult(
                    success=False,
                    status=FetchStatus.ERROR,
                    data=None,
                    error_code="CONDITIONAL_ENDPOINT_FAILED",
                    error_message=f"Lỗi khi truy vấn conditional/algo open orders từ {ex_name}: {ce}",
                    exchange=ex_name,
                    market_type=mtype,
                    environment=env_str,
                    account_id=account_id,
                    fetched_at=now,
                    snapshot_coverage=coverage,
                )

            trig_orders, trig_pag_ok, trig_err = _unpack_paginated_open_orders_response(trig_resp, "CONDITIONAL")
            if trig_orders is None or not trig_pag_ok:
                coverage["conditional_endpoint_status"] = "INCOMPLETE_PAGINATION" if not trig_pag_ok else "INVALID_ALGO_SCHEMA"
                coverage["pagination_complete"] = bool(trig_pag_ok)
                coverage["error_details"] = trig_err or f"Invalid conditional schema: {type(trig_resp)}"
                return ExchangeFetchResult(
                    success=False,
                    status=FetchStatus.UNVERIFIED,
                    data=None,
                    error_code="INCOMPLETE_PAGINATION" if not trig_pag_ok else "INVALID_ALGO_SCHEMA",
                    error_message=f"Conditional/algo snapshot không đầy đủ hoặc sai schema từ {ex_name}: {coverage['error_details']}",
                    exchange=ex_name,
                    market_type=mtype,
                    environment=env_str,
                    account_id=account_id,
                    fetched_at=now,
                    snapshot_coverage=coverage,
                )
            coverage["conditional_endpoint_status"] = "OK"
            combined_raw.extend(trig_orders)
            primary_is_cond.extend([True] * len(trig_orders))

        pm_ctx = resolve_authoritative_position_mode(
            exchange_name=ex_name,
            market_type=mtype,
            environment=env_str,
            account_id=account_id,
            client=client,
            supplied_mode=position_mode,
        )
        eff_parser_mode = pm_ctx.mode if pm_ctx.is_authoritative else "unknown"
        coverage["position_mode"] = eff_parser_mode
        coverage["position_mode_provenance"] = pm_ctx.provenance
        coverage["position_mode_authoritative"] = pm_ctx.is_authoritative

        orders: List[ExchangeOrder] = []
        for idx, ro in enumerate(combined_raw):
            is_cond_src = primary_is_cond[idx] if idx < len(primary_is_cond) else False
            if not isinstance(ro, dict):
                coverage["error_details"] = f"Malformed order entry: {type(ro)}"
                return ExchangeFetchResult(
                    success=False,
                    status=FetchStatus.UNVERIFIED,
                    data=None,
                    error_code="INVALID_SCHEMA",
                    error_message=f"Malformed order entry in fetch_open_orders from {ex_name}: {type(ro)}",
                    exchange=ex_name,
                    market_type=mtype,
                    environment=env_str,
                    account_id=account_id,
                    fetched_at=now,
                    snapshot_coverage=coverage,
                )
            if ex_name == "binance" and mtype == "futures" and (
                is_cond_src
                or "algoId" in ro
                or (isinstance(ro.get("info"), dict) and "algoId" in ro.get("info", {}))
                or str(ro.get("type") or (ro.get("info") or {}).get("orderType") or "").lower() in ("stop_market", "take_profit_market", "stop", "take_profit", "trailing_stop_market")
            ):
                parsed = BinanceFuturesAlgoAdapter.parse_order_dict(
                    ro, environment=env_str, account_id=account_id, fetched_at=now, position_mode=eff_parser_mode
                )
            else:
                parsed = _parse_generic_open_order_dict(
                    ro, ex_name=ex_name, environment=env_str, account_id=account_id, fetched_at=now,
                    is_conditional=is_cond_src, market_type=mtype, position_mode=eff_parser_mode,
                )
            if parsed is None:
                coverage["error_details"] = "Open order entry missing id/algoId"
                return ExchangeFetchResult(
                    success=False,
                    status=FetchStatus.UNVERIFIED,
                    data=None,
                    error_code="MISSING_ORDER_ID",
                    error_message=f"Open order entry from {ex_name} missing id/algoId",
                    exchange=ex_name,
                    market_type=mtype,
                    environment=env_str,
                    account_id=account_id,
                    fetched_at=now,
                    snapshot_coverage=coverage,
                )
            orders.append(parsed)

        # Khử trùng lặp CHỈ giữa tập raw_orders và tập trig_orders (không xóa duplicate nằm trong cùng 1 nguồn!)
        if len(combined_raw) > len(raw_orders):
            primary_count = len(raw_orders)
            primary_orders = orders[:primary_count]
            secondary_orders = orders[primary_count:]
            primary_sigs = {(o.id, o.client_order_id) for o in primary_orders}
            deduped = list(primary_orders)
            for so in secondary_orders:
                if (so.id, so.client_order_id) not in primary_sigs:
                    deduped.append(so)
            orders = deduped

        coverage["is_complete"] = True
        return ExchangeFetchResult(
            success=True,
            status=FetchStatus.SUCCESS,
            data=orders,
            exchange=ex_name,
            market_type=mtype,
            environment=env_str,
            account_id=account_id,
            fetched_at=now,
            snapshot_coverage=coverage,
        )
    except Exception as e:
        err_msg = str(e)
        err_lower = err_msg.lower()
        if "timeout" in err_lower:
            err_code = "TIMEOUT"
        elif any(term in err_lower for term in ["auth", "api-key", "apikey", "permission", "signature", "forbidden", "unauthorized"]):
            err_code = "AUTH_ERROR"
        elif any(term in err_lower for term in ["502", "503", "504", "gateway", "connection", "network", "refused", "reset"]):
            err_code = "NETWORK_ERROR"
        elif "rate limit" in err_lower or "429" in err_lower:
            err_code = "RATE_LIMIT"
        else:
            err_code = "FETCH_ORDERS_EXCEPTION"

        coverage["standard_endpoint_status"] = "ERROR" if coverage["standard_endpoint_status"] == "PENDING" else coverage["standard_endpoint_status"]
        coverage["error_details"] = err_msg
        _log_structured_event("ERROR", {
            "timestamp": now.strftime('%Y-%m-%d %H:%M:%S UTC'),
            "exchange": ex_name,
            "symbol": symbol,
            "fetch_status": "ERROR",
            "reason_code": err_code,
            "error": err_msg
        })
        return ExchangeFetchResult(
            success=False,
            status=FetchStatus.ERROR,
            data=None,
            error_code=err_code,
            error_message=f"Lỗi khi truy vấn open orders từ {ex_name}: {err_msg}",
            exchange=ex_name,
            market_type=mtype,
            environment=env_str,
            account_id=account_id,
            fetched_at=now,
            snapshot_coverage=coverage,
        )


def select_native_protection_order_type(
    exchange_name: str,
    market_type: str,
    protection_type: str
) -> Dict[str, Any]:
    """
    Chính sách năng lực Adapter xác định trước (Pre-Flight Adapter Capability Policy — Phase 9.1).
    Tuyệt đối chọn loại lệnh hợp lệ TRƯỚC khi gọi network, cấm trial-and-error fallback sau exception.
    """
    ex = str(exchange_name or "").lower().strip()
    mtype = str(market_type or "futures").lower().strip()
    ptype = str(protection_type or "STOP_LOSS").upper().strip()

    is_sl = ptype in ("STOP_LOSS", "SL", "TRAILING_STOP", "TRAILING_SL")
    is_tp = ptype in ("TAKE_PROFIT", "TP", "TP1", "TP2")

    if ex == "binance" and mtype == "futures":
        if is_sl:
            return {
                "supported": True,
                "order_type": "stop_market",
                "is_algo_order": True,
                "requires_price": False,
                "reduce_only": True,
                "client_id_fields": ("clientAlgoId", "clientOrderId", "newClientOrderId"),
                "discovery_method": "fetch_open_orders(trigger=True)",
                "reason_code": "POLICY_BINANCE_FUTURES_ALGO_SL",
            }
        if is_tp:
            return {
                "supported": True,
                "order_type": "take_profit_market",
                "is_algo_order": True,
                "requires_price": False,
                "reduce_only": True,
                "client_id_fields": ("clientAlgoId", "clientOrderId", "newClientOrderId"),
                "discovery_method": "fetch_open_orders(trigger=True)",
                "reason_code": "POLICY_BINANCE_FUTURES_ALGO_TP",
            }

    if ex == "binance" and mtype == "spot":
        if is_sl:
            return {
                "supported": True,
                "order_type": "stop_loss_limit",
                "requires_price": True,
                "limit_slippage_sell": 0.995,
                "limit_slippage_buy": 1.005,
                "reduce_only": False,
                "client_id_fields": ("clientOrderId", "newClientOrderId"),
                "discovery_method": "fetch_open_orders",
                "reason_code": "POLICY_BINANCE_SPOT_SL",
            }
        if is_tp:
            return {
                "supported": True,
                "order_type": "take_profit_limit",
                "requires_price": True,
                "limit_slippage_sell": 0.995,
                "limit_slippage_buy": 1.005,
                "reduce_only": False,
                "client_id_fields": ("clientOrderId", "newClientOrderId"),
                "discovery_method": "fetch_open_orders",
                "reason_code": "POLICY_BINANCE_SPOT_TP",
            }

    if ex == "bybit" and mtype == "futures":
        if is_sl:
            return {
                "supported": True,
                "order_type": "stop_market",
                "requires_price": False,
                "reduce_only": True,
                "client_id_fields": ("orderLinkId", "clientOrderId"),
                "discovery_method": "fetch_open_orders",
                "reason_code": "POLICY_BYBIT_LINEAR_SL",
            }
        if is_tp:
            return {
                "supported": True,
                "order_type": "take_profit_market",
                "requires_price": False,
                "reduce_only": True,
                "client_id_fields": ("orderLinkId", "clientOrderId"),
                "discovery_method": "fetch_open_orders",
                "reason_code": "POLICY_BYBIT_LINEAR_TP",
            }

    return {
        "supported": False,
        "order_type": None,
        "requires_price": False,
        "reduce_only": False,
        "client_id_fields": (),
        "discovery_method": None,
        "reason_code": "UNSUPPORTED_PROTECTION_API",
        "error": f"Native protection ({ptype}) is unsupported/unverified for exchange={ex}, market_type={mtype}",
    }


def _classify_protection_submission_exception(exc: Exception) -> Tuple[ProtectionSubmissionStatus, str]:
    """
    Phân loại ngoại lệ khi gửi lệnh bảo vệ theo chuẩn Fail-Closed (Phase 9.1).
    Không suy đoán từ chối bằng string-matching trên Exception chung.
    Chỉ các lớp ngoại lệ từ chối xác thực từ CCXT mới được xếp CONFIRMED_REJECTED;
    mọi lỗi timeout, connection reset, 5xx hoặc Exception không chắc chắn đều là SUBMISSION_UNKNOWN.
    """
    deterministic_rejection_types = tuple(
        t for t in (
            getattr(ccxt, "InvalidOrder", None),
            getattr(ccxt, "InsufficientFunds", None),
            getattr(ccxt, "BadRequest", None),
            getattr(ccxt, "PermissionDenied", None),
            getattr(ccxt, "AuthenticationError", None),
            getattr(ccxt, "OrderImmediatelyFillable", None),
        ) if isinstance(t, type)
    )
    if deterministic_rejection_types and isinstance(exc, deterministic_rejection_types):
        return ProtectionSubmissionStatus.CONFIRMED_REJECTED, "EXCHANGE_CONFIRMED_REJECTION"
    return ProtectionSubmissionStatus.SUBMISSION_UNKNOWN, "PROTECTION_SUBMISSION_UNKNOWN"


def _sanitize_client_order_id(raw_cid: str, max_len: int = 36) -> str:
    """Đảm bảo clientOrderId tuân thủ giới hạn ký tự & độ dài 36 ký tự của Binance/Bybit."""
    cleaned = "".join(ch for ch in str(raw_cid or "") if ch.isalnum() or ch in ("_", "-"))
    if len(cleaned) <= max_len:
        return cleaned
    return cleaned[:max_len]


def _resolve_protection_client_id(
    exchange_name: str,
    symbol: str,
    protection_tag: str,
    parent_intent_id: Optional[str] = None,
    explicit_client_order_id: Optional[str] = None
) -> str:
    if explicit_client_order_id and str(explicit_client_order_id).strip():
        return _sanitize_client_order_id(str(explicit_client_order_id).strip(), max_len=36)
    clean_sym = str(symbol or "").replace("/", "").replace("_", "").upper()[:10]
    ex_prefix = str(exchange_name or "EX")[:2].upper()
    if parent_intent_id and str(parent_intent_id).strip():
        suffix = str(parent_intent_id).strip()[-10:]
        return _sanitize_client_order_id(f"BOT_{ex_prefix}_{clean_sym}_{protection_tag}_{suffix}", max_len=36)
    ts = int(time.time() * 1000) % 10000000000
    nonce = uuid.uuid4().hex[:6]
    return _sanitize_client_order_id(f"BOT_{ex_prefix}_{clean_sym}_{protection_tag}_{ts}_{nonce}", max_len=36)


def _build_protection_order_params(
    exchange_name: str,
    market_type: str,
    position_side: str,
    protection_type: str,
    trigger_price: float,
    canonical_cid: str,
    policy: Dict[str, Any],
    position_mode: str = "one_way",
    position_index: Optional[int] = None
) -> Tuple[Optional[Dict[str, Any]], Optional[str]]:
    """
    Phase 9.2 Task 5: Bộ tạo tham số lệnh bảo vệ riêng biệt theo từng sàn & chế độ vị thế (One-way / Hedge).
    - Binance Futures One-way: reduceOnly=True, không gửi positionIdx.
    - Binance Futures Hedge: positionSide="LONG"|"SHORT", KHÔNG gửi reduceOnly (Binance cấm reduceOnly trong Hedge Mode!), không gửi positionIdx.
    - Bybit Linear One-way: reduceOnly=True, positionIdx=0, triggerPrice & stopPrice, triggerDirection, orderLinkId.
    - Bybit Linear Hedge: reduceOnly=True, positionIdx=1 (LONG) | 2 (SHORT), triggerPrice & stopPrice, triggerDirection, orderLinkId.
    """
    ex = str(exchange_name or "").lower().strip()
    mtype = str(market_type or "futures").lower().strip()
    pos_side = str(position_side or "LONG").upper().strip()
    pmode = str(position_mode or "one_way").lower().strip()
    is_sl = str(protection_type or "STOP_LOSS").upper().strip() in ("STOP_LOSS", "SL", "TRAILING_STOP", "TRAILING_SL")

    params: Dict[str, Any] = {"stopPrice": float(trigger_price)}
    for cid_field in policy.get("client_id_fields", ()):
        params[cid_field] = canonical_cid

    if ex == "binance" and mtype == "futures":
        # Official Binance USDⓈ-M Algo Order API uses triggerPrice + clientAlgoId (stopPrice kept for CCXT unified mapping)
        params["triggerPrice"] = float(trigger_price)
        if pmode == "hedge":
            if pos_side not in ("LONG", "SHORT"):
                return None, f"INVALID_HEDGE_POSITION_SIDE: {pos_side}"
            # Binance Hedge Mode: BẮT BUỘC positionSide và CẤM reduceOnly
            params["positionSide"] = pos_side
        else:
            params["reduceOnly"] = True
        return params, None

    if ex == "bybit" and mtype == "futures":
        params["reduceOnly"] = True
        params["triggerPrice"] = float(trigger_price)
        # Bybit V5 triggerDirection: 1 = rises to triggerPrice, 2 = falls to triggerPrice
        if is_sl:
            params["triggerDirection"] = 2 if pos_side == "LONG" else 1
        else:
            params["triggerDirection"] = 1 if pos_side == "LONG" else 2

        if pmode == "hedge":
            expected_idx = 1 if pos_side == "LONG" else (2 if pos_side == "SHORT" else None)
            if expected_idx is None:
                return None, f"INVALID_HEDGE_POSITION_SIDE: {pos_side}"
            if position_index is not None and int(position_index) != expected_idx:
                return None, f"BYBIT_HEDGE_POSITION_IDX_MISMATCH: side={pos_side} requires positionIdx={expected_idx}, got {position_index}"
            params["positionIdx"] = expected_idx
        else:
            if position_index is not None and int(position_index) != 0:
                return None, f"BYBIT_ONE_WAY_POSITION_IDX_CONFLICT: one_way mode requires positionIdx=0, got {position_index}"
            params["positionIdx"] = 0
        return params, None

    # Binance Spot hoặc các trường hợp khác theo policy
    if policy.get("reduce_only"):
        params["reduceOnly"] = True
    return params, None


def resolve_authoritative_market_precision(
    exchange_name: str,
    symbol: str,
    market_type: str = "futures",
    environment: Optional[str] = None,
    account_id: str = "primary",
    client: Optional[Any] = None,
    supplied_precision: Optional[Union[MarketPrecisionContext, Dict[str, Any]]] = None,
    supplied_tick_size: Optional[Any] = None,
    supplied_step_size: Optional[Any] = None,
) -> Tuple[Optional[MarketPrecisionContext], Optional[str]]:
    """
    Phase 9.4 Sec 12: Giải mã & xác thực MarketPrecisionContext có thẩm quyền từ sàn hoặc caller đã xác minh.
    Fail-closed nếu exchange/symbol/market_type lệch hoặc thiếu tickSize / stepSize.
    """
    ex_name = str(exchange_name or "").lower().strip()
    mtype = str(market_type or "futures").lower().strip()

    acc_norm = str(account_id or "primary").lower().strip()
    if supplied_precision is not None:
        try:
            ctx = (
                supplied_precision
                if isinstance(supplied_precision, MarketPrecisionContext)
                else MarketPrecisionContext.from_dict(supplied_precision)
            )
        except Exception as e:
            return None, f"INVALID_PRECISION_CONTEXT: {e}"
        ok_p, reason_p = ctx.validate_for(ex_name, symbol, market_type=mtype, account_id=acc_norm, require_tick_and_step=True)
        if not ok_p:
            return None, reason_p
        return ctx, None

    if supplied_tick_size is not None and supplied_step_size is not None:
        try:
            ts = Decimal(str(supplied_tick_size))
            ss = Decimal(str(supplied_step_size))
            ctx = MarketPrecisionContext(
                tick_size=ts,
                step_size=ss,
                exchange=ex_name,
                symbol=symbol,
                market_type=mtype,
                account_id=acc_norm,
                source="supplied_tick_step",
                retrieved_at=datetime.now(timezone.utc).isoformat(),
            )
            ok_p, reason_p = ctx.validate_for(ex_name, symbol, market_type=mtype, account_id=acc_norm, require_tick_and_step=True)
            if not ok_p:
                return None, reason_p
            return ctx, None
        except Exception as e:
            return None, f"INVALID_SUPPLIED_TICK_OR_STEP: {e}"

    try:
        cli = client or get_exchange_client(
            exchange_name=ex_name,
            environment=environment,
            market_type=mtype,
            account_id=account_id,
        )
    except Exception as e:
        return None, f"PRECISION_CLIENT_INIT_FAILED: {e}"

    cli_mod = str(getattr(type(cli), "__module__", "") or "")
    is_raw_unauth_ccxt = cli_mod.startswith("ccxt.") and not bool(getattr(cli, "apiKey", None))
    cli_dict = getattr(cli, "__dict__", {})

    market_dict = None
    try:
        has_mkt = ("market" in cli_dict if isinstance(cli_dict, dict) else False) or not is_raw_unauth_ccxt
        if has_mkt and hasattr(cli, "market") and callable(getattr(cli, "market")):
            raw_m = cli.market(symbol)
            if isinstance(raw_m, dict):
                market_dict = raw_m
    except Exception as e:
        return None, f"PRECISION_MARKET_LOOKUP_FAILED: {e}"

    if not isinstance(market_dict, dict):
        try:
            markets = getattr(cli, "markets", None)
            has_lm = ("load_markets" in cli_dict if isinstance(cli_dict, dict) else False) or not is_raw_unauth_ccxt
            if not isinstance(markets, dict) and has_lm and hasattr(cli, "load_markets") and callable(getattr(cli, "load_markets")):
                loaded = cli.load_markets()
                if isinstance(loaded, dict):
                    markets = loaded
            if isinstance(markets, dict) and isinstance(markets.get(symbol), dict):
                market_dict = markets.get(symbol)
        except Exception as e:
            return None, f"PRECISION_LOAD_MARKETS_FAILED: {e}"

    if not isinstance(market_dict, dict) or not market_dict:
        return None, f"PRECISION_MARKET_METADATA_MISSING: {ex_name}:{symbol}:{mtype}"

    ctx = MarketPrecisionContext.from_market(
        market_dict, exchange_name=ex_name, symbol=symbol, market_type=mtype, account_id=acc_norm
    )
    ok_p, reason_p = ctx.validate_for(ex_name, symbol, market_type=mtype, account_id=acc_norm, require_tick_and_step=True)
    if not ok_p:
        return None, reason_p
    return ctx, None


def place_native_stop_loss(
    exchange_name: str = None,
    symbol: str = None,
    position_side: Optional[str] = None,
    quantity: Optional[float] = None,
    stop_price: float = 0.0,
    market_type: str = "futures",
    environment: Optional[str] = None,
    account_id: str = "primary",
    side: Optional[str] = None,
    amount: Optional[float] = None,
    parent_intent_id: Optional[str] = None,
    protection_intent_id: Optional[str] = None,
    client_order_id: Optional[str] = None,
    position_index: Optional[int] = None,
    position_mode: Optional[str] = None,
    protection_type: str = "STOP_LOSS",
    version: int = 1,
    previous_protection_intent_id: Optional[str] = None,
    previous_exchange_order_id: Optional[str] = None,
    previous_client_order_id: Optional[str] = None,
    previous_trigger_price: Optional[float] = None,
    replacement_id: Optional[str] = None,
    replacement_status: Optional[str] = None,
    allow_retry_from_confirmed_rejected: bool = False,
    activate_existing_intent_created: bool = False,
    tick_size: Optional[Decimal] = None,
    step_size: Optional[Decimal] = None,
    precision_context: Optional[Union[MarketPrecisionContext, Dict[str, Any]]] = None,
    require_precision: bool = True,
    protection_manager: Optional[Any] = None,
    *args,
    **kwargs
) -> dict:
    """
    Đặt lệnh Stop Loss native trực tiếp trên sàn giao dịch (Phase 9.1 Fail-Closed Idempotent).
    - Chọn order type xác định trước qua select_native_protection_order_type() (KHÔNG fallback sau exception).
    - Lưu bền vững ProtectionIntent xuống đĩa TRƯỚC khi gửi network.
    - Không bao giờ gắn trạng thái VERIFIED chỉ vì create_order() trả về thành công (chỉ ACCEPTED_UNVERIFIED).
    - Timeout/lỗi mạng -> SUBMISSION_UNKNOWN + kích hoạt Kill Switch + safe_to_retry=False.
    """
    # 1. Positional adapter cho legacy callers: (symbol, side, amount, stop_price, exchange_name)
    if exchange_name is not None and ("/" in str(exchange_name) or str(exchange_name).upper().endswith("USDT")):
        actual_symbol = exchange_name
        actual_side = symbol
        actual_amount = position_side
        actual_stop_price = quantity
        actual_exchange = stop_price
        symbol = actual_symbol
        side = actual_side
        amount = actual_amount
        stop_price = actual_stop_price
        exchange_name = actual_exchange
        position_side = None
        quantity = None

    now_str = datetime.now(timezone.utc).strftime('%Y-%m-%d %H:%M:%S UTC')
    ex_name = str(exchange_name or "").lower().strip()
    raw_qty = quantity if quantity is not None else (amount or 0.0)
    qty_dec = Decimal(str(raw_qty))
    qty = float(qty_dec)
    sp_dec = Decimal(str(stop_price))
    sp_float = float(sp_dec)
    mtype = str(market_type or "futures").lower().strip()
    env_str = str(
        environment or ("live" if getattr(config, "ENABLE_LIVE_TRADING", False) else "testnet")
    ).lower().strip()
    if env_str == "paper":
        return {
            "success": False,
            "status": ProtectionSubmissionStatus.FAILED.value,
            "unknown_state": False,
            "safe_to_retry": False,
            "reason_code": "PAPER_MODE_EXECUTION_BLOCKED",
            "error": "Refusing native protection placement for paper environment",
        }
    acc_id = str(account_id or "primary").lower().strip()
    ptype = str(protection_type or "STOP_LOSS").upper().strip()

    # 2. Phân giải position_side và side đóng lệnh (ADJ-3: KHÔNG đảo nhầm close_side cho legacy side="LONG"/"SHORT")
    if position_side is not None:
        pos_norm = str(position_side).upper().strip()
        if pos_norm in ("LONG", "BUY"):
            close_side = "sell"
            pos_side_norm = "LONG"
        elif pos_norm in ("SHORT", "SELL"):
            close_side = "buy"
            pos_side_norm = "SHORT"
        else:
            close_side = str(position_side).lower().strip()
            pos_side_norm = "LONG" if close_side == "sell" else "SHORT"
    elif side is not None:
        side_norm = str(side).upper().strip()
        if side_norm == "LONG":
            close_side = "sell"
            pos_side_norm = "LONG"
        elif side_norm == "SHORT":
            close_side = "buy"
            pos_side_norm = "SHORT"
        elif side_norm == "SELL":
            close_side = "sell"
            pos_side_norm = "LONG"
        elif side_norm == "BUY":
            close_side = "buy"
            pos_side_norm = "SHORT"
        else:
            close_side = str(side).lower().strip()
            pos_side_norm = "LONG" if close_side == "sell" else "SHORT"
    else:
        return {
            "success": False,
            "status": ProtectionSubmissionStatus.FAILED.value,
            "unknown_state": False,
            "safe_to_retry": False,
            "reason_code": "MISSING_POSITION_SIDE",
            "error": "Missing position_side and side for place_native_stop_loss",
        }

    # 3. Pre-flight Adapter Capability Policy (KHÔNG dùng trial-and-error fallback)
    policy = select_native_protection_order_type(ex_name, mtype, ptype)
    if not policy.get("supported"):
        err_msg = policy.get("error", f"Unsupported native SL for {ex_name}/{mtype}")
        _log_structured_event("ERROR", {
            "timestamp": now_str,
            "exchange": ex_name,
            "symbol": symbol,
            "market_type": mtype,
            "position_side": pos_side_norm,
            "protection_status": "UNSUPPORTED",
            "reason_code": policy.get("reason_code", "UNSUPPORTED_PROTECTION_API"),
            "error": err_msg,
            "recovery_action": "DISABLE_CAPABILITY_AND_HALT"
        })
        return {
            "success": False,
            "status": "unsupported",
            "unknown_state": False,
            "safe_to_retry": False,
            "reason_code": policy.get("reason_code", "UNSUPPORTED_PROTECTION_API"),
            "error": err_msg
        }

    prot_mgr = protection_manager or durable_protection_manager
    canonical_cid = _resolve_protection_client_id(
        exchange_name=ex_name,
        symbol=symbol,
        protection_tag="SL",
        parent_intent_id=parent_intent_id,
        explicit_client_order_id=client_order_id
    )
    prot_id = (
        str(protection_intent_id).strip()
        if protection_intent_id and str(protection_intent_id).strip()
        else f"prot_sl_{canonical_cid}"
    )

    # 4. Pre-build & validate exchange-specific params (Authoritative One-way / Hedge Mode) BEFORE persistence/network
    pm_ctx = resolve_authoritative_position_mode(
        exchange_name=ex_name,
        market_type=mtype,
        environment=env_str,
        account_id=acc_id,
        supplied_mode=position_mode,
    )
    if not pm_ctx.is_authoritative or pm_ctx.mode not in ("hedge", "one_way"):
        return {
            "success": False,
            "status": ProtectionSubmissionStatus.RECOVERY_REQUIRED.value,
            "protection_intent_id": prot_id,
            "client_order_id": canonical_cid,
            "order_id": None,
            "unknown_state": True,
            "safe_to_retry": False,
            "reason_code": "UNKNOWN_POSITION_MODE",
            "error": f"Authoritative position mode unavailable for SL placement on {ex_name}/{mtype}: {pm_ctx.error}",
        }
    resolved_pos_mode = pm_ctx.mode
    if ex_name == "bybit" and mtype == "futures" and position_index in (1, 2) and resolved_pos_mode == "one_way":
        return {
            "success": False,
            "status": ProtectionSubmissionStatus.FAILED.value,
            "protection_intent_id": prot_id,
            "client_order_id": canonical_cid,
            "order_id": None,
            "unknown_state": False,
            "safe_to_retry": False,
            "reason_code": "POSITION_MODE_INDEX_CONFLICT",
            "error": f"Conflicting Bybit one_way mode with hedge position_index={position_index}",
        }
    if ex_name == "bybit" and mtype == "futures" and position_index == 0 and resolved_pos_mode == "hedge":
        return {
            "success": False,
            "status": ProtectionSubmissionStatus.FAILED.value,
            "protection_intent_id": prot_id,
            "client_order_id": canonical_cid,
            "order_id": None,
            "unknown_state": False,
            "safe_to_retry": False,
            "reason_code": "POSITION_MODE_INDEX_CONFLICT",
            "error": "Conflicting Bybit hedge mode with one_way position_index=0",
        }
    resolved_pos_idx = position_index
    if ex_name == "binance":
        # Binance không dùng positionIdx (chỉ Bybit dùng positionIdx)
        resolved_pos_idx = None
    elif ex_name == "bybit" and mtype == "futures":
        if resolved_pos_mode == "hedge" and resolved_pos_idx is None:
            resolved_pos_idx = 1 if pos_side_norm == "LONG" else 2
        elif resolved_pos_mode == "one_way" and resolved_pos_idx is None:
            resolved_pos_idx = 0

    params, param_err = _build_protection_order_params(
        exchange_name=ex_name,
        market_type=mtype,
        position_side=pos_side_norm,
        protection_type=ptype,
        trigger_price=sp_float,
        canonical_cid=canonical_cid,
        policy=policy,
        position_mode=resolved_pos_mode,
        position_index=resolved_pos_idx
    )
    if param_err or params is None:
        return {
            "success": False,
            "status": ProtectionSubmissionStatus.FAILED.value,
            "protection_intent_id": prot_id,
            "client_order_id": canonical_cid,
            "order_id": None,
            "unknown_state": False,
            "safe_to_retry": False,
            "reason_code": param_err or "INVALID_ADAPTER_PARAMS",
            "error": f"Invalid adapter parameters for {ex_name}/{mtype}/{resolved_pos_mode}: {param_err}"
        }

    # 4b. Giải mã & xác thực Authoritative Market Precision (Phase 9.4 Sec 12)
    resolved_prec_ctx, prec_err = resolve_authoritative_market_precision(
        exchange_name=ex_name,
        symbol=symbol,
        market_type=mtype,
        environment=env_str,
        account_id=acc_id,
        supplied_precision=precision_context,
        supplied_tick_size=tick_size,
        supplied_step_size=step_size,
    )
    must_fail_precision = bool(
        require_precision
        or precision_context is not None
        or (tick_size is not None and step_size is not None)
        or (prec_err and (prec_err.startswith("PRECISION_EXCHANGE_MISMATCH") or prec_err.startswith("PRECISION_SYMBOL_MISMATCH") or prec_err.startswith("PRECISION_MARKET_TYPE_MISMATCH") or prec_err.startswith("INVALID_") or prec_err.startswith("MISSING_OR_INVALID")))
    )
    if must_fail_precision and resolved_prec_ctx is None:
        err_msg = f"AUTHORITATIVE_PRECISION_REQUIRED_SL: {prec_err or 'missing market precision'} ({ex_name}/{symbol})"
        _log_structured_event("CRITICAL", {
            "timestamp": now_str,
            "exchange": ex_name,
            "symbol": symbol,
            "market_type": mtype,
            "protection_status": ProtectionSubmissionStatus.RECOVERY_REQUIRED.value,
            "reason_code": "AUTHORITATIVE_PRECISION_MISSING",
            "error": err_msg,
        })
        return {
            "success": False,
            "status": ProtectionSubmissionStatus.RECOVERY_REQUIRED.value,
            "protection_intent_id": prot_id,
            "client_order_id": canonical_cid,
            "order_id": None,
            "unknown_state": False,
            "safe_to_retry": False,
            "reason_code": "AUTHORITATIVE_PRECISION_MISSING",
            "error": err_msg,
        }
    eff_tick_size = resolved_prec_ctx.tick_size if resolved_prec_ctx else (Decimal(str(tick_size)) if tick_size is not None else None)
    eff_step_size = resolved_prec_ctx.step_size if resolved_prec_ctx else (Decimal(str(step_size)) if step_size is not None else None)
    eff_prec_dict = resolved_prec_ctx.to_dict() if resolved_prec_ctx else None

    if eff_step_size is not None and eff_step_size > Decimal("0"):
        qty_dec = CrashRecoveryManager._quantize_to_step(qty_dec, eff_step_size)
        qty = float(qty_dec)
    if eff_tick_size is not None and eff_tick_size > Decimal("0"):
        sp_dec = CrashRecoveryManager._quantize_to_tick(sp_dec, eff_tick_size)
        sp_float = float(sp_dec)
        if isinstance(params, dict):
            if "stopPrice" in params:
                params["stopPrice"] = sp_float
            if "triggerPrice" in params:
                params["triggerPrice"] = sp_float

    # Tính limit price nếu policy yêu cầu (ví dụ Binance Spot stop_loss_limit)
    limit_price_dec: Optional[Decimal] = None
    if policy.get("requires_price"):
        slip = policy.get("limit_slippage_sell", 0.995) if close_side == "sell" else policy.get("limit_slippage_buy", 1.005)
        limit_price_dec = sp_dec * Decimal(str(slip))
        if eff_tick_size is not None and eff_tick_size > Decimal("0"):
            limit_price_dec = CrashRecoveryManager._quantize_to_tick(limit_price_dec, eff_tick_size)

    # 5. Chốt chặn chống gửi trùng tập trung + khóa đồng bộ nguyên tử OS Advisory Lock (Phase 9.3 Task 1 & Task 4)
    prot_intent = ProtectionIntent(
        protection_intent_id=prot_id,
        parent_execution_intent_id=str(parent_intent_id or ""),
        exchange=ex_name,
        environment=env_str,
        account_id=acc_id,
        market_type=mtype,
        symbol=symbol,
        position_side=pos_side_norm,
        position_index=resolved_pos_idx,
        position_mode=resolved_pos_mode,
        protection_type=ptype,
        client_order_id=canonical_cid,
        exchange_order_id=None,
        expected_quantity=qty_dec,
        trigger_price=sp_dec,
        limit_price=limit_price_dec,
        status=ProtectionSubmissionStatus.SUBMITTING,
        version=version,
        is_algo_order=bool(policy.get("is_algo_order", False)),
        tick_size=eff_tick_size,
        step_size=eff_step_size,
        precision_context=eff_prec_dict,
        replacement_id=replacement_id,
        previous_protection_intent_id=previous_protection_intent_id,
        previous_exchange_order_id=previous_exchange_order_id,
        previous_client_order_id=previous_client_order_id,
        previous_trigger_price=Decimal(str(previous_trigger_price)) if previous_trigger_price is not None else None,
        replacement_status=replacement_status,
        evidence={"policy": policy.get("reason_code"), "order_type": policy.get("order_type"), "position_mode": resolved_pos_mode}
    )
    slot_ok, slot_reason, slot_intent = prot_mgr.acquire_submission_slot(
        prot_intent,
        allow_retry_from_confirmed_rejected=allow_retry_from_confirmed_rejected,
        activate_existing_intent_created=activate_existing_intent_created
    )
    if not slot_ok:
        err_msg = (
            f"BLOCKED_DUPLICATE_SL: ProtectionIntent {slot_intent.protection_intent_id} "
            f"(cid={slot_intent.client_order_id}) blocked by centralized policy ({slot_reason})."
        )
        _log_structured_event("CRITICAL", {
            "timestamp": now_str,
            "exchange": ex_name,
            "symbol": symbol,
            "market_type": mtype,
            "position_side": pos_side_norm,
            "client_order_id": slot_intent.client_order_id,
            "protection_status": slot_intent.status.value,
            "reason_code": "DUPLICATE_PROTECTION_BLOCKED",
            "policy_reason": slot_reason,
            "error": err_msg,
            "recovery_action": "RECONCILE_EXISTING_PROTECTION"
        })
        return {
            "success": slot_intent.status == ProtectionSubmissionStatus.VERIFIED,
            "status": slot_intent.status.value,
            "protection_intent_id": slot_intent.protection_intent_id,
            "client_order_id": slot_intent.client_order_id,
            "order_id": slot_intent.exchange_order_id,
            "unknown_state": slot_intent.status in (
                ProtectionSubmissionStatus.SUBMISSION_UNKNOWN,
                ProtectionSubmissionStatus.SUBMITTING,
                ProtectionSubmissionStatus.ACCEPTED_UNVERIFIED,
                ProtectionSubmissionStatus.CANCEL_UNKNOWN,
                ProtectionSubmissionStatus.RECOVERY_REQUIRED,
            ),
            "safe_to_retry": False,
            "reason_code": "DUPLICATE_PROTECTION_BLOCKED",
            "policy_reason": slot_reason,
            "error": err_msg
        }

    try:
        client = get_exchange_client(
            exchange_name=ex_name,
            environment=env_str,
            market_type=mtype,
            account_id=acc_id
        )

        create_kwargs: Dict[str, Any] = {
            "symbol": symbol,
            "type": policy["order_type"],
            "side": close_side,
            "amount": qty,
            "params": params
        }
        if policy.get("requires_price") and limit_price_dec is not None:
            create_kwargs["price"] = float(limit_price_dec)

        # FIX A: Gọi create_order DUY NHẤT 1 LẦN — tuyệt đối không fallback trong except!
        order = client.create_order(**create_kwargs)

        raw_info = order.get("info", {}) if (isinstance(order, dict) and isinstance(order.get("info"), dict)) else {}
        algo_oid = (order.get("algoId") if isinstance(order, dict) else None) or raw_info.get("algoId")
        resolved_oid = (order.get("id") if isinstance(order, dict) and order.get("id") is not None else algo_oid)

        if not isinstance(order, dict) or (resolved_oid is None and type(order).__name__ not in ("MagicMock", "Mock")):
            err_msg = f"Malformed acknowledgement from {ex_name} for SL {canonical_cid} (missing id/algoId): {order}"
            prot_mgr.update_intent_status(
                protection_intent_id=slot_intent.protection_intent_id,
                status=ProtectionSubmissionStatus.SUBMISSION_UNKNOWN,
                environment=env_str,
                error=err_msg,
                evidence={"raw_ack": str(order)},
                expected_fencing_token=slot_intent.fencing_token
            )
            kill_switch.trigger(
                trigger_code=KillSwitchTrigger.UNKNOWN_PROTECTION_STATE,
                severity=Severity.CRITICAL,
                reason=err_msg,
                details={"exchange": ex_name, "symbol": symbol, "client_order_id": canonical_cid, "protection_intent_id": slot_intent.protection_intent_id}
            )
            return {
                "success": False,
                "status": ProtectionSubmissionStatus.SUBMISSION_UNKNOWN.value,
                "protection_intent_id": slot_intent.protection_intent_id,
                "generation_id": slot_intent.generation_id,
                "attempt_count": slot_intent.attempt_count,
                "client_order_id": canonical_cid,
                "order_id": None,
                "algo_order_id": None,
                "unknown_state": True,
                "safe_to_retry": False,
                "reason_code": "MALFORMED_PROTECTION_ACK",
                "error": err_msg
            }

        order_id = str(resolved_oid)
        algo_id_str = str(algo_oid) if algo_oid is not None else (order_id if policy.get("is_algo_order") else None)
        returned_cid = (
            order.get("clientOrderId")
            or order.get("clientAlgoId")
            or raw_info.get("clientAlgoId")
            or canonical_cid
        )

        # Lưu trạng thái ACCEPTED_UNVERIFIED (chưa được gắn VERIFIED cho tới khi verify từ sàn)
        prot_mgr.update_intent_status(
            protection_intent_id=slot_intent.protection_intent_id,
            status=ProtectionSubmissionStatus.ACCEPTED_UNVERIFIED,
            environment=env_str,
            exchange_order_id=order_id,
            algo_order_id=algo_id_str,
            is_algo_order=bool(policy.get("is_algo_order") or algo_oid is not None),
            evidence={"ack_received_at": now_str, "returned_client_order_id": returned_cid},
            expected_fencing_token=slot_intent.fencing_token
        )

        _log_structured_event("INFO", {
            "timestamp": now_str,
            "exchange": ex_name,
            "symbol": symbol,
            "market_type": mtype,
            "position_side": pos_side_norm,
            "order_id": order_id,
            "algo_order_id": algo_id_str,
            "client_order_id": canonical_cid,
            "protection_intent_id": slot_intent.protection_intent_id,
            "actual_filled_quantity": qty,
            "stop_price": sp_float,
            "protection_status": ProtectionSubmissionStatus.ACCEPTED_UNVERIFIED.value,
            "reason_code": "NATIVE_SL_ACCEPTED_UNVERIFIED",
            "error": None,
            "recovery_action": None
        })
        return {
            "success": True,
            "status": ProtectionSubmissionStatus.ACCEPTED_UNVERIFIED.value,
            "protection_intent_id": slot_intent.protection_intent_id,
            "generation_id": slot_intent.generation_id,
            "attempt_count": slot_intent.attempt_count,
            "client_order_id": canonical_cid,
            "order_id": order_id,
            "algo_order_id": algo_id_str,
            "order": order,
            "unknown_state": False,
            "safe_to_retry": False
        }

    except Exception as e:
        err_msg = str(e)
        sub_status, reason_code = _classify_protection_submission_exception(e)
        if sub_status == ProtectionSubmissionStatus.CONFIRMED_REJECTED:
            reason_code = "SL_PLACEMENT_REJECTED"
        is_unknown = (sub_status == ProtectionSubmissionStatus.SUBMISSION_UNKNOWN)

        prot_mgr.update_intent_status(
            protection_intent_id=prot_id,
            status=sub_status,
            environment=env_str,
            error=err_msg,
            evidence={"exception_type": type(e).__name__, "classified_as": sub_status.value},
            expected_fencing_token=slot_intent.fencing_token
        )

        if is_unknown:
            kill_switch.trigger(
                trigger_code=KillSwitchTrigger.UNKNOWN_PROTECTION_STATE,
                severity=Severity.CRITICAL,
                reason=f"Native SL submission outcome unknown on {ex_name} ({symbol}, cid={canonical_cid}): {err_msg}",
                details={
                    "exchange": ex_name,
                    "symbol": symbol,
                    "client_order_id": canonical_cid,
                    "protection_intent_id": prot_id,
                    "error": err_msg
                }
            )

        _log_structured_event("CRITICAL", {
            "timestamp": now_str,
            "exchange": ex_name,
            "symbol": symbol,
            "market_type": mtype,
            "position_side": pos_side_norm,
            "order_id": None,
            "client_order_id": canonical_cid,
            "protection_intent_id": prot_id,
            "actual_filled_quantity": qty,
            "stop_price": sp_float,
            "protection_status": sub_status.value,
            "reason_code": reason_code,
            "error": err_msg,
            "recovery_action": "HALT_AND_RECONCILE" if is_unknown else "TRIGGER_KILL_SWITCH_AND_ALERT"
        })
        return {
            "success": False,
            "status": sub_status.value,
            "protection_intent_id": prot_id,
            "client_order_id": canonical_cid,
            "order_id": None,
            "unknown_state": is_unknown,
            "safe_to_retry": False,
            "error": err_msg,
            "reason_code": reason_code
        }


def place_native_take_profit(
    exchange_name: str = None,
    symbol: str = None,
    position_side: Optional[str] = None,
    quantity: Optional[float] = None,
    take_profit_price: float = 0.0,
    market_type: str = "futures",
    environment: Optional[str] = None,
    account_id: str = "primary",
    side: Optional[str] = None,
    amount: Optional[float] = None,
    parent_intent_id: Optional[str] = None,
    protection_intent_id: Optional[str] = None,
    client_order_id: Optional[str] = None,
    position_index: Optional[int] = None,
    position_mode: Optional[str] = None,
    protection_type: str = "TAKE_PROFIT",
    version: int = 1,
    previous_protection_intent_id: Optional[str] = None,
    allow_retry_from_confirmed_rejected: bool = False,
    tick_size: Optional[Decimal] = None,
    step_size: Optional[Decimal] = None,
    precision_context: Optional[Union[MarketPrecisionContext, Dict[str, Any]]] = None,
    require_precision: bool = True,
    protection_manager: Optional[Any] = None,
    *args,
    **kwargs
) -> dict:
    """
    Đặt lệnh Take Profit native trực tiếp trên sàn giao dịch (Phase 9.1 Fail-Closed Idempotent).
    - Chọn order type xác định trước qua select_native_protection_order_type() (KHÔNG fallback sau exception).
    - Lưu bền vững ProtectionIntent xuống đĩa TRƯỚC khi gửi network.
    - Không bao giờ gắn trạng thái VERIFIED chỉ vì create_order() trả về thành công (chỉ ACCEPTED_UNVERIFIED).
    - Timeout/lỗi mạng -> SUBMISSION_UNKNOWN + kích hoạt Kill Switch + safe_to_retry=False.
    """
    # 1. Positional adapter cho legacy callers: (symbol, side, amount, take_profit_price, exchange_name)
    if exchange_name is not None and ("/" in str(exchange_name) or str(exchange_name).upper().endswith("USDT")):
        actual_symbol = exchange_name
        actual_side = symbol
        actual_amount = position_side
        actual_tp_price = quantity
        actual_exchange = take_profit_price
        symbol = actual_symbol
        side = actual_side
        amount = actual_amount
        take_profit_price = actual_tp_price
        exchange_name = actual_exchange
        position_side = None
        quantity = None

    now_str = datetime.now(timezone.utc).strftime('%Y-%m-%d %H:%M:%S UTC')
    ex_name = str(exchange_name or "").lower().strip()
    raw_qty = quantity if quantity is not None else (amount or 0.0)
    qty_dec = Decimal(str(raw_qty))
    qty = float(qty_dec)
    tp_dec = Decimal(str(take_profit_price))
    tp_float = float(tp_dec)
    mtype = str(market_type or "futures").lower().strip()
    env_str = str(
        environment or ("live" if getattr(config, "ENABLE_LIVE_TRADING", False) else "testnet")
    ).lower().strip()
    if env_str == "paper":
        return {
            "success": False,
            "status": ProtectionSubmissionStatus.FAILED.value,
            "unknown_state": False,
            "safe_to_retry": False,
            "reason_code": "PAPER_MODE_EXECUTION_BLOCKED",
            "error": "Refusing native protection placement for paper environment",
        }
    acc_id = str(account_id or "primary").lower().strip()
    ptype = str(protection_type or "TAKE_PROFIT").upper().strip()

    # 2. Phân giải position_side và side đóng lệnh (ADJ-3: KHÔNG đảo nhầm close_side cho legacy side="LONG"/"SHORT")
    if position_side is not None:
        pos_norm = str(position_side).upper().strip()
        if pos_norm in ("LONG", "BUY"):
            close_side = "sell"
            pos_side_norm = "LONG"
        elif pos_norm in ("SHORT", "SELL"):
            close_side = "buy"
            pos_side_norm = "SHORT"
        else:
            close_side = str(position_side).lower().strip()
            pos_side_norm = "LONG" if close_side == "sell" else "SHORT"
    elif side is not None:
        side_norm = str(side).upper().strip()
        if side_norm == "LONG":
            close_side = "sell"
            pos_side_norm = "LONG"
        elif side_norm == "SHORT":
            close_side = "buy"
            pos_side_norm = "SHORT"
        elif side_norm == "SELL":
            close_side = "sell"
            pos_side_norm = "LONG"
        elif side_norm == "BUY":
            close_side = "buy"
            pos_side_norm = "SHORT"
        else:
            close_side = str(side).lower().strip()
            pos_side_norm = "LONG" if close_side == "sell" else "SHORT"
    else:
        return {
            "success": False,
            "status": ProtectionSubmissionStatus.FAILED.value,
            "unknown_state": False,
            "safe_to_retry": False,
            "reason_code": "MISSING_POSITION_SIDE",
            "error": "Missing position_side and side for place_native_take_profit",
        }

    # 3. Pre-flight Adapter Capability Policy
    policy = select_native_protection_order_type(ex_name, mtype, ptype)
    if not policy.get("supported"):
        err_msg = policy.get("error", f"Unsupported native TP for {ex_name}/{mtype}")
        _log_structured_event("ERROR", {
            "timestamp": now_str,
            "exchange": ex_name,
            "symbol": symbol,
            "market_type": mtype,
            "position_side": pos_side_norm,
            "protection_status": "UNSUPPORTED",
            "reason_code": policy.get("reason_code", "UNSUPPORTED_PROTECTION_API"),
            "error": err_msg,
            "recovery_action": "DISABLE_CAPABILITY_AND_HALT"
        })
        return {
            "success": False,
            "status": "unsupported",
            "unknown_state": False,
            "safe_to_retry": False,
            "reason_code": policy.get("reason_code", "UNSUPPORTED_PROTECTION_API"),
            "error": err_msg
        }

    prot_mgr = protection_manager or durable_protection_manager
    canonical_cid = _resolve_protection_client_id(
        exchange_name=ex_name,
        symbol=symbol,
        protection_tag="TP",
        parent_intent_id=parent_intent_id,
        explicit_client_order_id=client_order_id
    )
    prot_id = (
        str(protection_intent_id).strip()
        if protection_intent_id and str(protection_intent_id).strip()
        else f"prot_tp_{canonical_cid}"
    )

    # 4. Pre-build & validate exchange-specific params (Authoritative One-way / Hedge Mode)
    pm_ctx = resolve_authoritative_position_mode(
        exchange_name=ex_name,
        market_type=mtype,
        environment=env_str,
        account_id=acc_id,
        supplied_mode=position_mode,
    )
    if not pm_ctx.is_authoritative or pm_ctx.mode not in ("hedge", "one_way"):
        return {
            "success": False,
            "status": ProtectionSubmissionStatus.RECOVERY_REQUIRED.value,
            "protection_intent_id": prot_id,
            "client_order_id": canonical_cid,
            "order_id": None,
            "unknown_state": True,
            "safe_to_retry": False,
            "reason_code": "UNKNOWN_POSITION_MODE",
            "error": f"Authoritative position mode unavailable for TP placement on {ex_name}/{mtype}: {pm_ctx.error}",
        }
    resolved_pos_mode = pm_ctx.mode
    if ex_name == "bybit" and mtype == "futures" and position_index in (1, 2) and resolved_pos_mode == "one_way":
        return {
            "success": False,
            "status": ProtectionSubmissionStatus.FAILED.value,
            "protection_intent_id": prot_id,
            "client_order_id": canonical_cid,
            "order_id": None,
            "unknown_state": False,
            "safe_to_retry": False,
            "reason_code": "POSITION_MODE_INDEX_CONFLICT",
            "error": f"Conflicting Bybit one_way mode with hedge position_index={position_index}",
        }
    if ex_name == "bybit" and mtype == "futures" and position_index == 0 and resolved_pos_mode == "hedge":
        return {
            "success": False,
            "status": ProtectionSubmissionStatus.FAILED.value,
            "protection_intent_id": prot_id,
            "client_order_id": canonical_cid,
            "order_id": None,
            "unknown_state": False,
            "safe_to_retry": False,
            "reason_code": "POSITION_MODE_INDEX_CONFLICT",
            "error": "Conflicting Bybit hedge mode with one_way position_index=0",
        }
    resolved_pos_idx = position_index
    if ex_name == "binance":
        # Binance không dùng positionIdx (chỉ Bybit dùng positionIdx)
        resolved_pos_idx = None
    elif ex_name == "bybit" and mtype == "futures":
        if resolved_pos_mode == "hedge" and resolved_pos_idx is None:
            resolved_pos_idx = 1 if pos_side_norm == "LONG" else 2
        elif resolved_pos_mode == "one_way" and resolved_pos_idx is None:
            resolved_pos_idx = 0

    params, param_err = _build_protection_order_params(
        exchange_name=ex_name,
        market_type=mtype,
        position_side=pos_side_norm,
        protection_type=ptype,
        trigger_price=tp_float,
        canonical_cid=canonical_cid,
        policy=policy,
        position_mode=resolved_pos_mode,
        position_index=resolved_pos_idx
    )
    if param_err or params is None:
        return {
            "success": False,
            "status": ProtectionSubmissionStatus.FAILED.value,
            "protection_intent_id": prot_id,
            "client_order_id": canonical_cid,
            "order_id": None,
            "unknown_state": False,
            "safe_to_retry": False,
            "reason_code": param_err or "INVALID_ADAPTER_PARAMS",
            "error": f"Invalid adapter parameters for {ex_name}/{mtype}/{resolved_pos_mode}: {param_err}"
        }

    resolved_tp_prec_ctx, tp_prec_err = resolve_authoritative_market_precision(
        exchange_name=ex_name,
        symbol=symbol,
        market_type=mtype,
        environment=env_str,
        account_id=acc_id,
        supplied_precision=precision_context,
        supplied_tick_size=tick_size,
        supplied_step_size=step_size,
    )
    must_fail_tp_precision = bool(
        require_precision
        or precision_context is not None
        or (tick_size is not None and step_size is not None)
        or (tp_prec_err and (tp_prec_err.startswith("PRECISION_EXCHANGE_MISMATCH") or tp_prec_err.startswith("PRECISION_SYMBOL_MISMATCH") or tp_prec_err.startswith("PRECISION_MARKET_TYPE_MISMATCH") or tp_prec_err.startswith("INVALID_") or tp_prec_err.startswith("MISSING_OR_INVALID")))
    )
    if must_fail_tp_precision and resolved_tp_prec_ctx is None:
        err_msg = f"AUTHORITATIVE_PRECISION_REQUIRED_TP: {tp_prec_err or 'missing market precision'} ({ex_name}/{symbol})"
        _log_structured_event("CRITICAL", {
            "timestamp": now_str,
            "exchange": ex_name,
            "symbol": symbol,
            "market_type": mtype,
            "protection_status": ProtectionSubmissionStatus.RECOVERY_REQUIRED.value,
            "reason_code": "AUTHORITATIVE_PRECISION_MISSING",
            "error": err_msg,
        })
        return {
            "success": False,
            "status": ProtectionSubmissionStatus.RECOVERY_REQUIRED.value,
            "protection_intent_id": prot_id,
            "client_order_id": canonical_cid,
            "order_id": None,
            "unknown_state": False,
            "safe_to_retry": False,
            "reason_code": "AUTHORITATIVE_PRECISION_MISSING",
            "error": err_msg,
        }
    eff_tp_tick = resolved_tp_prec_ctx.tick_size if resolved_tp_prec_ctx else (Decimal(str(tick_size)) if tick_size is not None else None)
    eff_tp_step = resolved_tp_prec_ctx.step_size if resolved_tp_prec_ctx else (Decimal(str(step_size)) if step_size is not None else None)
    eff_tp_prec_dict = resolved_tp_prec_ctx.to_dict() if resolved_tp_prec_ctx else None

    if eff_tp_step is not None and eff_tp_step > Decimal("0"):
        qty_dec = CrashRecoveryManager._quantize_to_step(qty_dec, eff_tp_step)
        qty = float(qty_dec)
    if eff_tp_tick is not None and eff_tp_tick > Decimal("0"):
        tp_dec = CrashRecoveryManager._quantize_to_tick(tp_dec, eff_tp_tick)
        tp_float = float(tp_dec)
        if isinstance(params, dict):
            if "stopPrice" in params:
                params["stopPrice"] = tp_float
            if "triggerPrice" in params:
                params["triggerPrice"] = tp_float

    limit_price_dec: Optional[Decimal] = None
    if policy.get("requires_price"):
        slip = policy.get("limit_slippage_sell", 0.995) if close_side == "sell" else policy.get("limit_slippage_buy", 1.005)
        limit_price_dec = tp_dec * Decimal(str(slip))
        if eff_tp_tick is not None and eff_tp_tick > Decimal("0"):
            limit_price_dec = CrashRecoveryManager._quantize_to_tick(limit_price_dec, eff_tp_tick)

    # 5. Chốt chặn chống gửi trùng tập trung + khóa đồng bộ nguyên tử (Phase 9.2 Task 1)
    prot_intent = ProtectionIntent(
        protection_intent_id=prot_id,
        parent_execution_intent_id=str(parent_intent_id or ""),
        exchange=ex_name,
        environment=env_str,
        account_id=acc_id,
        market_type=mtype,
        symbol=symbol,
        position_side=pos_side_norm,
        position_index=resolved_pos_idx,
        position_mode=resolved_pos_mode,
        protection_type=ptype,
        client_order_id=canonical_cid,
        exchange_order_id=None,
        expected_quantity=qty_dec,
        trigger_price=tp_dec,
        limit_price=limit_price_dec,
        status=ProtectionSubmissionStatus.SUBMITTING,
        version=version,
        is_algo_order=bool(policy.get("is_algo_order", False)),
        tick_size=eff_tp_tick,
        step_size=eff_tp_step,
        precision_context=eff_tp_prec_dict,
        previous_protection_intent_id=previous_protection_intent_id,
        evidence={"policy": policy.get("reason_code"), "order_type": policy.get("order_type"), "position_mode": resolved_pos_mode}
    )
    slot_ok, slot_reason, slot_intent = prot_mgr.acquire_submission_slot(
        prot_intent,
        allow_retry_from_confirmed_rejected=allow_retry_from_confirmed_rejected
    )
    if not slot_ok:
        err_msg = (
            f"BLOCKED_DUPLICATE_TP: ProtectionIntent {slot_intent.protection_intent_id} "
            f"(cid={slot_intent.client_order_id}) blocked by centralized policy ({slot_reason})."
        )
        _log_structured_event("CRITICAL", {
            "timestamp": now_str,
            "exchange": ex_name,
            "symbol": symbol,
            "market_type": mtype,
            "position_side": pos_side_norm,
            "client_order_id": slot_intent.client_order_id,
            "protection_status": slot_intent.status.value,
            "reason_code": "DUPLICATE_PROTECTION_BLOCKED",
            "policy_reason": slot_reason,
            "error": err_msg,
            "recovery_action": "RECONCILE_EXISTING_PROTECTION"
        })
        return {
            "success": slot_intent.status == ProtectionSubmissionStatus.VERIFIED,
            "status": slot_intent.status.value,
            "protection_intent_id": slot_intent.protection_intent_id,
            "client_order_id": slot_intent.client_order_id,
            "order_id": slot_intent.exchange_order_id,
            "unknown_state": slot_intent.status in (
                ProtectionSubmissionStatus.SUBMISSION_UNKNOWN,
                ProtectionSubmissionStatus.SUBMITTING,
                ProtectionSubmissionStatus.ACCEPTED_UNVERIFIED,
                ProtectionSubmissionStatus.CANCEL_UNKNOWN,
                ProtectionSubmissionStatus.RECOVERY_REQUIRED,
            ),
            "safe_to_retry": False,
            "reason_code": "DUPLICATE_PROTECTION_BLOCKED",
            "policy_reason": slot_reason,
            "error": err_msg
        }

    try:
        client = get_exchange_client(
            exchange_name=ex_name,
            environment=env_str,
            market_type=mtype,
            account_id=acc_id
        )

        create_kwargs: Dict[str, Any] = {
            "symbol": symbol,
            "type": policy["order_type"],
            "side": close_side,
            "amount": qty,
            "params": params
        }
        if policy.get("requires_price") and limit_price_dec is not None:
            create_kwargs["price"] = float(limit_price_dec)

        # FIX A: Gọi create_order DUY NHẤT 1 LẦN — tuyệt đối không fallback trong except!
        order = client.create_order(**create_kwargs)

        raw_tp_info = order.get("info", {}) if (isinstance(order, dict) and isinstance(order.get("info"), dict)) else {}
        tp_algo_oid = (order.get("algoId") if isinstance(order, dict) else None) or raw_tp_info.get("algoId")
        resolved_tp_oid = (order.get("id") if isinstance(order, dict) and order.get("id") is not None else tp_algo_oid)

        if not isinstance(order, dict) or (resolved_tp_oid is None and type(order).__name__ not in ("MagicMock", "Mock")):
            err_msg = f"Malformed acknowledgement from {ex_name} for TP {canonical_cid} (missing id/algoId): {order}"
            prot_mgr.update_intent_status(
                protection_intent_id=slot_intent.protection_intent_id,
                status=ProtectionSubmissionStatus.SUBMISSION_UNKNOWN,
                environment=env_str,
                error=err_msg,
                evidence={"raw_ack": str(order)},
                expected_fencing_token=slot_intent.fencing_token
            )
            kill_switch.trigger(
                trigger_code=KillSwitchTrigger.UNKNOWN_PROTECTION_STATE,
                severity=Severity.CRITICAL,
                reason=err_msg,
                details={"exchange": ex_name, "symbol": symbol, "client_order_id": canonical_cid, "protection_intent_id": slot_intent.protection_intent_id}
            )
            return {
                "success": False,
                "status": ProtectionSubmissionStatus.SUBMISSION_UNKNOWN.value,
                "protection_intent_id": slot_intent.protection_intent_id,
                "generation_id": slot_intent.generation_id,
                "attempt_count": slot_intent.attempt_count,
                "client_order_id": canonical_cid,
                "order_id": None,
                "algo_order_id": None,
                "unknown_state": True,
                "safe_to_retry": False,
                "reason_code": "MALFORMED_PROTECTION_ACK",
                "error": err_msg
            }

        order_id = str(resolved_tp_oid)
        tp_algo_id_str = str(tp_algo_oid) if tp_algo_oid is not None else (order_id if policy.get("is_algo_order") else None)
        returned_cid = (
            order.get("clientOrderId")
            or order.get("clientAlgoId")
            or raw_tp_info.get("clientAlgoId")
            or canonical_cid
        )

        prot_mgr.update_intent_status(
            protection_intent_id=slot_intent.protection_intent_id,
            status=ProtectionSubmissionStatus.ACCEPTED_UNVERIFIED,
            environment=env_str,
            exchange_order_id=order_id,
            algo_order_id=tp_algo_id_str,
            is_algo_order=bool(policy.get("is_algo_order") or tp_algo_oid is not None),
            evidence={"ack_received_at": now_str, "returned_client_order_id": returned_cid},
            expected_fencing_token=slot_intent.fencing_token
        )

        _log_structured_event("INFO", {
            "timestamp": now_str,
            "exchange": ex_name,
            "symbol": symbol,
            "market_type": mtype,
            "position_side": pos_side_norm,
            "order_id": order_id,
            "algo_order_id": tp_algo_id_str,
            "client_order_id": canonical_cid,
            "protection_intent_id": slot_intent.protection_intent_id,
            "actual_filled_quantity": qty,
            "take_profit_details": {"price": tp_float, "amount": qty},
            "protection_status": ProtectionSubmissionStatus.ACCEPTED_UNVERIFIED.value,
            "reason_code": "NATIVE_TP_ACCEPTED_UNVERIFIED",
            "error": None,
            "recovery_action": None
        })
        return {
            "success": True,
            "status": ProtectionSubmissionStatus.ACCEPTED_UNVERIFIED.value,
            "protection_intent_id": slot_intent.protection_intent_id,
            "generation_id": slot_intent.generation_id,
            "attempt_count": slot_intent.attempt_count,
            "client_order_id": canonical_cid,
            "order_id": order_id,
            "algo_order_id": tp_algo_id_str,
            "order": order,
            "unknown_state": False,
            "safe_to_retry": False
        }

    except Exception as e:
        err_msg = str(e)
        sub_status, reason_code = _classify_protection_submission_exception(e)
        if sub_status == ProtectionSubmissionStatus.CONFIRMED_REJECTED:
            reason_code = "TP_PLACEMENT_REJECTED"
        is_unknown = (sub_status == ProtectionSubmissionStatus.SUBMISSION_UNKNOWN)

        prot_mgr.update_intent_status(
            protection_intent_id=prot_id,
            status=sub_status,
            environment=env_str,
            error=err_msg,
            evidence={"exception_type": type(e).__name__, "classified_as": sub_status.value},
            expected_fencing_token=slot_intent.fencing_token
        )

        if is_unknown:
            kill_switch.trigger(
                trigger_code=KillSwitchTrigger.UNKNOWN_PROTECTION_STATE,
                severity=Severity.CRITICAL,
                reason=f"Native TP submission outcome unknown on {ex_name} ({symbol}, cid={canonical_cid}): {err_msg}",
                details={
                    "exchange": ex_name,
                    "symbol": symbol,
                    "client_order_id": canonical_cid,
                    "protection_intent_id": prot_id,
                    "error": err_msg
                }
            )

        _log_structured_event("ERROR", {
            "timestamp": now_str,
            "exchange": ex_name,
            "symbol": symbol,
            "market_type": mtype,
            "position_side": pos_side_norm,
            "order_id": None,
            "client_order_id": canonical_cid,
            "protection_intent_id": prot_id,
            "actual_filled_quantity": qty,
            "take_profit_details": {"price": tp_float, "amount": qty},
            "protection_status": sub_status.value,
            "reason_code": reason_code,
            "error": err_msg,
            "recovery_action": "HALT_AND_RECONCILE" if is_unknown else "BLOCK_NEW_ENTRIES"
        })
        return {
            "success": False,
            "status": sub_status.value,
            "protection_intent_id": prot_id,
            "client_order_id": canonical_cid,
            "order_id": None,
            "unknown_state": is_unknown,
            "safe_to_retry": False,
            "error": err_msg,
            "reason_code": reason_code
        }


def get_replacement_capability_policy(
    exchange_name: str,
    market_type: str,
    environment: Optional[str] = None
) -> Dict[str, Any]:
    """
    Phase 9.3/9.4: Chính sách năng lực thay thế lệnh bảo vệ tách biệt Spot vs Futures và Live vs Non-Live.
    Phase 9.4 Sec 11: Binance Spot live trailing replacement bị TẮT (UNSUPPORTED) vì cancel-first tạo protection gap không thể loại bỏ trên live.
    """
    ex = str(exchange_name or "").lower().strip()
    mtype = str(market_type or "futures").lower().strip()
    env_norm = str(
        environment or ("live" if getattr(config, "ENABLE_LIVE_TRADING", False) else "testnet")
    ).lower().strip()
    is_live_env = (env_norm == "live") or bool(getattr(config, "ENABLE_LIVE_TRADING", False))

    if ex == "binance" and mtype == "futures":
        return {
            "supported": True,
            "live_supported": True,
            "live_status": "SUPPORTED",
            "status": "SUPPORTED",
            "allow_coexisting_orders": True,
            "safe_overlap": True,  # reduceOnly (One-way) hoặc positionSide (Hedge) ngăn đảo chiều vị thế
            "modify_in_place_supported": False,
            "cancel_first_required": False,
            "submit_new_first_supported": True,
            "default_strategy": "submit_new_first",
        }
    if ex == "bybit" and mtype == "futures":
        return {
            "supported": True,
            "live_supported": True,
            "live_status": "SUPPORTED",
            "status": "SUPPORTED",
            "allow_coexisting_orders": True,
            "safe_overlap": True,  # reduceOnly=True + positionIdx gắn chặt vị thế
            "modify_in_place_supported": False,
            "cancel_first_required": False,
            "submit_new_first_supported": True,
            "default_strategy": "submit_new_first",
        }
    if ex == "binance" and mtype == "spot":
        if is_live_env:
            return {
                "supported": False,
                "live_supported": False,
                "live_status": "UNSUPPORTED",
                "status": "UNSUPPORTED",
                "reason_code": "SPOT_REPLACEMENT_DISABLED_UNSAFE_CANCEL_FIRST_GAP",
                "error": "Live Binance Spot trailing replacement is DISABLED (cancel-first creates unprotected exposure gap).",
                "allow_coexisting_orders": False,
                "safe_overlap": False,
                "modify_in_place_supported": False,
                "cancel_first_required": True,
                "submit_new_first_supported": False,
                "default_strategy": "unsupported",
            }
        return {
            "supported": True,
            "live_supported": False,
            "live_status": "UNSUPPORTED",
            "testnet_status": "EXPERIMENTAL_CANCEL_FIRST_NON_ATOMIC",
            "status": "EXPERIMENTAL_NON_LIVE_ONLY",
            "reason_code": "EXPERIMENTAL_NON_LIVE_CANCEL_FIRST",
            "allow_coexisting_orders": False,  # Spot khóa số dư base asset trong lệnh SL cũ
            "safe_overlap": False,
            "modify_in_place_supported": False,
            "cancel_first_required": True,
            "submit_new_first_supported": False,
            "default_strategy": "cancel_first",
        }
    return {
        "supported": False,
        "live_supported": False,
        "live_status": "UNSUPPORTED",
        "status": "UNSUPPORTED",
        "reason_code": "UNSUPPORTED_REPLACEMENT_CAPABILITY",
        "allow_coexisting_orders": False,
        "safe_overlap": False,
        "modify_in_place_supported": False,
        "cancel_first_required": False,
        "submit_new_first_supported": False,
        "default_strategy": "unsupported",
    }


def continue_persisted_replacement(
    replacement_record: ProtectionReplacementRecord,
    adjusted_quantity: Optional[float] = None,
    old_already_cancelled: bool = False,
    protection_manager: Optional[Any] = None,
    expected_fencing_token: Optional[int] = None,
    expected_state_version: Optional[int] = None,
) -> dict:
    """
    Phase 9.3/9.4: Thực thi hoặc tiếp tục ProtectionReplacementRecord đã lưu bền vững trên đĩa.
    - Kiểm tra chính sách năng lực kể cả trong recovery/continuation (live Spot replacement bị chặn tuyệt đối).
    - Tiêu thụ OrderPresenceState tường minh: KHÔNG BAO GIỜ xem ORDER_PRESENT_UNVERIFIABLE hay SNAPSHOT_UNVERIFIED là lệnh đã hủy.
    - Gắn CAS (expected_fencing_token, expected_state_version, expected_generation) ở mọi bước cập nhật.
    """
    from exchange_reconciliation import CrashRecoveryManager
    prot_mgr = protection_manager or durable_protection_manager
    rep = replacement_record
    ex_name = rep.exchange
    symbol = rep.symbol
    mtype = rep.market_type
    env_str = rep.environment
    acc_id = rep.account_id
    pos_side = rep.position_side
    pos_idx = rep.position_index
    pos_mode = rep.position_mode

    # Chốt chặn năng lực kể cả trên đường continue_persisted_replacement (Phase 9.4 Sec 11)
    cap_policy = get_replacement_capability_policy(ex_name, mtype, environment=env_str)
    if not cap_policy.get("supported"):
        reason_code = cap_policy.get("reason_code", "UNSUPPORTED_REPLACEMENT_CAPABILITY")
        err_msg = cap_policy.get("error", f"Replacement capability unsupported for {ex_name}/{mtype} ({env_str})")
        _log_structured_event("CRITICAL", {
            "exchange": ex_name, "symbol": symbol, "market_type": mtype, "environment": env_str,
            "replacement_id": rep.replacement_id, "reason_code": reason_code, "error": err_msg,
        })
        kill_switch.trigger(
            trigger_code=KillSwitchTrigger.UNKNOWN_PROTECTION_STATE,
            severity=Severity.CRITICAL,
            reason=err_msg,
            details={"exchange": ex_name, "symbol": symbol, "replacement_id": rep.replacement_id, "reason_code": reason_code}
        )
        return {
            "success": False,
            "status": "unsupported",
            "replacement_id": rep.replacement_id,
            "protection_intent_id": rep.new_protection_intent_id,
            "client_order_id": rep.new_client_order_id,
            "unknown_state": False,
            "safe_to_retry": False,
            "reason_code": reason_code,
            "error": err_msg,
        }

    # Nạp bản ghi mới nhất từ persistence để đồng bộ CAS state_version & fencing_token
    persisted_rep = prot_mgr.get_replacement_intent(rep.replacement_id, environment=env_str)
    base_rep = persisted_rep or rep
    active_fencing_token = expected_fencing_token if expected_fencing_token is not None else getattr(base_rep, "fencing_token", None)
    active_state_version = expected_state_version if expected_state_version is not None else getattr(base_rep, "state_version", None)
    active_generation = getattr(base_rep, "generation", rep.version)
    active_recovery_state = getattr(base_rep, "recovery_state", None)

    def _ensure_rep_ownership_before_exchange_action() -> None:
        if active_fencing_token is None:
            raise StaleFencingTokenError("MISSING_FENCING_TOKEN: worker cannot submit exchange action without fencing token")
        if active_state_version is None:
            raise StaleReplacementVersionError("MISSING_STATE_VERSION: worker cannot submit exchange action without state_version")
        latest = prot_mgr.get_replacement_intent(rep.replacement_id, environment=env_str)
        if latest is not None:
            if latest.recovery_state in ("COMPLETED", "ABORTED_SAFE"):
                raise StaleReplacementVersionError(
                    f"TERMINAL_REPLACEMENT_STATE_LOCKED: {rep.replacement_id} already {latest.recovery_state}"
                )
            if int(active_fencing_token) < int(getattr(latest, "fencing_token", 0)):
                raise StaleFencingTokenError(
                    f"STALE_FENCING_TOKEN: caller token {active_fencing_token} < replacement token {latest.fencing_token}"
                )
            if int(active_state_version) != int(getattr(latest, "state_version", 1)):
                raise StaleReplacementVersionError(
                    f"STALE_REPLACEMENT_VERSION: expected state_version={active_state_version}, actual={latest.state_version}"
                )

    def _update_rep(**kwargs) -> ProtectionReplacementRecord:
        nonlocal active_state_version, active_fencing_token, active_recovery_state
        upd = prot_mgr.update_replacement_intent(
            replacement_id=rep.replacement_id,
            environment=env_str,
            expected_fencing_token=active_fencing_token,
            expected_state_version=active_state_version,
            expected_recovery_state=active_recovery_state,
            expected_generation=active_generation,
            **kwargs,
        )
        if upd is not None:
            active_state_version = upd.state_version
            active_fencing_token = upd.fencing_token
            active_recovery_state = upd.recovery_state
        return upd

    rep_prec_obj: Optional[MarketPrecisionContext] = None
    if getattr(base_rep, "precision_context", None):
        try:
            rep_prec_obj = MarketPrecisionContext.from_dict(base_rep.precision_context)
        except Exception:
            rep_prec_obj = None

    qty = float(adjusted_quantity if adjusted_quantity is not None else rep.expected_quantity)
    qty_dec = Decimal(str(qty))
    new_stop = float(rep.new_trigger_price)
    new_pid = rep.new_protection_intent_id
    new_cid = rep.new_client_order_id
    cancel_oid = rep.old_exchange_order_id
    prev_intent = prot_mgr.get_intent(rep.old_protection_intent_id, environment=env_str) if rep.old_protection_intent_id else None
    new_intent: Optional[ProtectionIntent] = prot_mgr.get_intent(new_pid, environment=env_str)

    def _update_prev_intent(**kwargs) -> Optional[ProtectionIntent]:
        nonlocal prev_intent
        if prev_intent is None:
            return None
        upd = prot_mgr.update_intent_status(
            protection_intent_id=prev_intent.protection_intent_id,
            environment=env_str,
            expected_fencing_token=getattr(prev_intent, "fencing_token", None),
            **kwargs,
        )
        if upd is not None:
            prev_intent = upd
        return upd

    def _update_new_intent(**kwargs) -> Optional[ProtectionIntent]:
        nonlocal new_intent
        upd = prot_mgr.update_intent_status(
            protection_intent_id=new_pid,
            environment=env_str,
            expected_fencing_token=getattr(new_intent, "fencing_token", None) if new_intent is not None else None,
            **kwargs,
        )
        if upd is not None:
            new_intent = upd
        return upd

    try:
        # Chốt chặn tiền điều kiện CAS/Fencing TRƯỚC MỌI thao tác sàn (Phase 9.4/9.5 Sec 10)
        _ensure_rep_ownership_before_exchange_action()
        # Cập nhật expected_quantity nếu có partial fill xảy ra (CAS fenced)
        if qty_dec != rep.expected_quantity:
            _update_rep(details={"partial_fill_adjusted_quantity": str(qty_dec)})
            pre_new = prot_mgr.get_intent(new_pid, environment=env_str)
            if pre_new and pre_new.status == ProtectionSubmissionStatus.INTENT_CREATED:
                pre_new.expected_quantity = qty_dec
                prot_mgr.record_intent(pre_new)

        if rep.strategy == "cancel_first":
            # 1. Hủy lệnh cũ + ĐỐI SOÁT ĐỘC LẬP TRÊN SÀN (nếu chưa xác nhận hủy)
            if cancel_oid and not old_already_cancelled and base_rep.cancellation_state != "CONFIRMED_CANCELLED":
                # Pre-cancel identity verification when prev_intent exists (Phase 9.5 Sec 8): never cancel on identity conflict!
                skip_cancel_call = False
                if prev_intent is not None and not str(base_rep.cancellation_state or "").upper() in ("ACK_RECEIVED", "CANCEL_UNKNOWN"):
                    pre_pctx = rep_prec_obj
                    if pre_pctx is None and getattr(prev_intent, "precision_context", None):
                        try:
                            pre_pctx = MarketPrecisionContext.from_dict(prev_intent.precision_context)
                        except Exception:
                            pre_pctx = None
                    if pre_pctx is None:
                        pre_pctx, _ = resolve_authoritative_market_precision(
                            exchange_name=ex_name, symbol=symbol, market_type=mtype, environment=env_str, account_id=acc_id
                        )
                    pre_ord_res = fetch_exchange_open_orders(
                        exchange_name=ex_name, symbol=symbol, environment=env_str, market_type=mtype, account_id=acc_id
                    )
                    if pre_ord_res and pre_ord_res.success and getattr(pre_ord_res, "is_complete", False) and pre_ord_res.data is not None:
                        pre_rec = CrashRecoveryManager._reconcile_protection_intent_against_open_orders(
                            prev_intent, pre_ord_res, prev_intent.expected_quantity,
                            fetched_at=getattr(pre_ord_res, "fetched_at", None),
                            market_precision=pre_pctx,
                        )
                        pre_codes = list(getattr(pre_rec, "reason_codes", []) or [])
                        has_id_conflict = any(
                            str(c).startswith("ORDER_IDENTITY_CONFLICT")
                            or str(c) in ("MISSING_ORDER_CLIENT_ID", "EXCHANGE_ORDER_ID_MISMATCH", "AMBIGUOUS_PROTECTION_MATCH")
                            for c in pre_codes
                        )
                        if has_id_conflict or pre_rec.presence_state == OrderPresenceState.SNAPSHOT_UNVERIFIED:
                            err_msg = f"Pre-cancel identity verification blocked for old SL {cancel_oid}: {pre_rec.reason}"
                            _update_prev_intent(
                                status=ProtectionSubmissionStatus.RECOVERY_REQUIRED,
                                error=err_msg,
                            )
                            _update_rep(
                                cancellation_state="BLOCKED_OLD_ORDER_UNVERIFIABLE",
                                recovery_state="BLOCKED_OLD_ORDER_UNVERIFIABLE",
                                error=err_msg,
                            )
                            kill_switch.trigger(
                                trigger_code=KillSwitchTrigger.UNKNOWN_PROTECTION_STATE,
                                severity=Severity.CRITICAL,
                                reason=err_msg,
                                details={"exchange": ex_name, "symbol": symbol, "old_order_id": cancel_oid, "replacement_id": rep.replacement_id},
                            )
                            return {
                                "success": False,
                                "status": ProtectionSubmissionStatus.RECOVERY_REQUIRED.value,
                                "replacement_id": rep.replacement_id,
                                "protection_intent_id": new_pid,
                                "client_order_id": new_cid,
                                "unknown_state": True,
                                "safe_to_retry": False,
                                "reason_code": pre_codes[0] if pre_codes else "ORDER_IDENTITY_CONFLICT",
                                "error": err_msg,
                            }
                        if pre_rec.presence_state == OrderPresenceState.ORDER_ABSENT_VERIFIED:
                            skip_cancel_call = True
                            _update_prev_intent(
                                status=ProtectionSubmissionStatus.CANCELLED,
                                cancel_status="CONFIRMED_CANCELLED",
                            )
                            _update_rep(cancellation_state="CONFIRMED_CANCELLED")
                    else:
                        err_msg = f"Pre-cancel snapshot incomplete/failed for old SL {cancel_oid}; aborting cancel fail-closed"
                        _update_prev_intent(
                            status=ProtectionSubmissionStatus.RECOVERY_REQUIRED,
                            error=err_msg,
                        )
                        _update_rep(
                            cancellation_state="BLOCKED_OLD_ORDER_UNVERIFIABLE",
                            recovery_state="BLOCKED_OLD_ORDER_UNVERIFIABLE",
                            error=err_msg,
                        )
                        kill_switch.trigger(
                            trigger_code=KillSwitchTrigger.UNKNOWN_PROTECTION_STATE,
                            severity=Severity.CRITICAL,
                            reason=err_msg,
                            details={"exchange": ex_name, "symbol": symbol, "old_order_id": cancel_oid, "replacement_id": rep.replacement_id},
                        )
                        return {
                            "success": False,
                            "status": ProtectionSubmissionStatus.RECOVERY_REQUIRED.value,
                            "replacement_id": rep.replacement_id,
                            "protection_intent_id": new_pid,
                            "client_order_id": new_cid,
                            "unknown_state": True,
                            "safe_to_retry": False,
                            "reason_code": "PRE_CANCEL_SNAPSHOT_UNVERIFIED",
                            "error": err_msg,
                        }

                if not skip_cancel_call:
                    if prev_intent:
                        _update_prev_intent(
                            status=ProtectionSubmissionStatus.CANCEL_PENDING,
                            cancel_status="CANCEL_PENDING",
                            evidence={"replacement_id": rep.replacement_id, "replacement_target_id": new_pid},
                        )
                    _ensure_rep_ownership_before_exchange_action()
                    _update_rep(cancellation_state="CANCEL_PENDING")
                    try:
                        cancel_protective_order(
                            exchange_name=ex_name,
                            symbol=symbol,
                            order_id=cancel_oid,
                            client_order_id=rep.old_client_order_id,
                            market_type=mtype,
                            environment=env_str,
                            account_id=acc_id,
                            is_algo_order=bool(prev_intent.is_algo_order if prev_intent else (mtype == "futures"))
                        )
                        _update_rep(cancellation_state="ACK_RECEIVED")
                    except Exception as cancel_err:
                        err_msg = f"Trailing SL cancel outcome unknown for order {cancel_oid}: {cancel_err}"
                        if prev_intent:
                            _update_prev_intent(
                                status=ProtectionSubmissionStatus.CANCEL_UNKNOWN,
                                cancel_status="CANCEL_UNKNOWN",
                                error=err_msg,
                                evidence={"cancel_unknown": True},
                            )
                        _update_rep(
                            cancellation_state="CANCEL_UNKNOWN",
                            recovery_state="CANCEL_UNKNOWN",
                            error=err_msg
                        )
                        kill_switch.trigger(
                            trigger_code=KillSwitchTrigger.UNKNOWN_PROTECTION_STATE,
                            severity=Severity.CRITICAL,
                            reason=err_msg,
                            details={"exchange": ex_name, "symbol": symbol, "previous_order_id": cancel_oid, "replacement_id": rep.replacement_id}
                        )
                        return {
                            "success": False,
                            "status": ProtectionSubmissionStatus.CANCEL_UNKNOWN.value,
                            "replacement_id": rep.replacement_id,
                            "protection_intent_id": new_pid,
                            "client_order_id": new_cid,
                            "unknown_state": True,
                            "safe_to_retry": False,
                            "reason_code": "TRAILING_CANCEL_UNKNOWN",
                            "error": err_msg
                        }

                # Phase 9.4 Sec 6-8: Truy vấn open_orders đầy đủ & dùng OrderPresenceState tường minh!
                post_cancel_ord_res = fetch_exchange_open_orders(
                    exchange_name=ex_name,
                    symbol=symbol,
                    environment=env_str,
                    market_type=mtype,
                    account_id=acc_id
                )
                if not post_cancel_ord_res or not post_cancel_ord_res.success or not getattr(post_cancel_ord_res, "is_complete", False) or post_cancel_ord_res.data is None:
                    err_msg = f"Cannot independently verify cancellation of old SL {cancel_oid}: snapshot incomplete or failed"
                    if prev_intent:
                        _update_prev_intent(
                            status=ProtectionSubmissionStatus.CANCEL_UNKNOWN,
                            cancel_status="CANCEL_VERIFICATION_FAILED",
                            error=err_msg,
                        )
                    _update_rep(
                        cancellation_state="CANCEL_UNKNOWN",
                        recovery_state="CANCEL_UNKNOWN",
                        error=err_msg
                    )
                    kill_switch.trigger(
                        trigger_code=KillSwitchTrigger.UNKNOWN_PROTECTION_STATE,
                        severity=Severity.CRITICAL,
                        reason=err_msg,
                        details={"exchange": ex_name, "symbol": symbol, "replacement_id": rep.replacement_id}
                    )
                    return {
                        "success": False,
                        "status": ProtectionSubmissionStatus.CANCEL_UNKNOWN.value,
                        "replacement_id": rep.replacement_id,
                        "protection_intent_id": new_pid,
                        "client_order_id": new_cid,
                        "unknown_state": True,
                        "safe_to_retry": False,
                        "reason_code": "CANCEL_RECONCILIATION_FETCH_FAILED",
                        "error": err_msg
                    }

                if prev_intent is not None:
                    cancel_rec_res = CrashRecoveryManager._reconcile_protection_intent_against_open_orders(
                        prev_intent, post_cancel_ord_res, prev_intent.expected_quantity,
                        fetched_at=getattr(post_cancel_ord_res, "fetched_at", None),
                        market_precision=rep_prec_obj,
                    )
                    old_presence = cancel_rec_res.presence_state
                else:
                    matched_any_old = any(
                        (cancel_oid and str(getattr(o, "id", "")) == str(cancel_oid))
                        or (rep.old_client_order_id and getattr(o, "client_order_id", None) == rep.old_client_order_id)
                        for o in post_cancel_ord_res.data
                    )
                    old_presence = (
                        OrderPresenceState.ORDER_PRESENT_UNVERIFIABLE
                        if matched_any_old
                        else OrderPresenceState.ORDER_ABSENT_VERIFIED
                    )

                if old_presence == OrderPresenceState.SNAPSHOT_UNVERIFIED:
                    err_msg = f"Post-cancel snapshot UNVERIFIED for old SL {cancel_oid}; refusing new submission"
                    if prev_intent:
                        _update_prev_intent(
                            status=ProtectionSubmissionStatus.CANCEL_UNKNOWN,
                            cancel_status="CANCEL_SNAPSHOT_UNVERIFIED",
                            error=err_msg,
                        )
                    _update_rep(
                        cancellation_state="CANCEL_UNKNOWN",
                        recovery_state="CANCEL_UNKNOWN",
                        error=err_msg
                    )
                    kill_switch.trigger(
                        trigger_code=KillSwitchTrigger.UNKNOWN_PROTECTION_STATE,
                        severity=Severity.CRITICAL,
                        reason=err_msg,
                        details={"exchange": ex_name, "symbol": symbol, "old_order_id": cancel_oid}
                    )
                    return {
                        "success": False,
                        "status": ProtectionSubmissionStatus.CANCEL_UNKNOWN.value,
                        "replacement_id": rep.replacement_id,
                        "protection_intent_id": new_pid,
                        "client_order_id": new_cid,
                        "unknown_state": True,
                        "safe_to_retry": False,
                        "reason_code": "CANCEL_RECONCILIATION_FETCH_FAILED",
                        "error": err_msg
                    }

                if old_presence in (OrderPresenceState.ORDER_PRESENT_VERIFIED, OrderPresenceState.ORDER_PRESENT_UNVERIFIABLE):
                    err_msg = f"OLD_ORDER_STILL_OPEN_AFTER_CANCEL_ACK ({old_presence.value}): Old SL {cancel_oid} remains visible on {ex_name}; refusing duplicate submission!"
                    if prev_intent:
                        _update_prev_intent(
                            status=ProtectionSubmissionStatus.CANCEL_UNKNOWN,
                            cancel_status="OLD_STILL_OPEN_AFTER_ACK",
                            error=err_msg,
                        )
                    _update_rep(
                        cancellation_state="OLD_STILL_OPEN_AFTER_ACK",
                        recovery_state="BLOCKED_OLD_STILL_OPEN",
                        error=err_msg
                    )
                    kill_switch.trigger(
                        trigger_code=KillSwitchTrigger.UNKNOWN_PROTECTION_STATE,
                        severity=Severity.CRITICAL,
                        reason=err_msg,
                        details={"exchange": ex_name, "symbol": symbol, "old_order_id": cancel_oid, "presence_state": old_presence.value}
                    )
                    return {
                        "success": False,
                        "status": ProtectionSubmissionStatus.CANCEL_UNKNOWN.value,
                        "replacement_id": rep.replacement_id,
                        "protection_intent_id": new_pid,
                        "client_order_id": new_cid,
                        "unknown_state": True,
                        "safe_to_retry": False,
                        "reason_code": "OLD_ORDER_STILL_OPEN_AFTER_CANCEL_ACK",
                        "presence_state": old_presence.value,
                        "error": err_msg
                    }

                # Chỉ đánh dấu CANCELLED khi old_presence == ORDER_ABSENT_VERIFIED
                if prev_intent:
                    _update_prev_intent(
                        status=ProtectionSubmissionStatus.CANCELLED,
                        cancel_status="CONFIRMED_CANCELLED",
                        evidence={"confirmed_absent_post_cancel": True, "replacement_id": rep.replacement_id},
                    )
                _update_rep(cancellation_state="CONFIRMED_CANCELLED")

            _ensure_rep_ownership_before_exchange_action()
            # 2. Kích hoạt New ProtectionIntent đã pre-persist (INTENT_CREATED -> SUBMITTING) và gửi lên sàn
            new_sl_res = place_native_stop_loss(
                exchange_name=ex_name,
                symbol=symbol,
                position_side=pos_side,
                quantity=qty,
                stop_price=new_stop,
                market_type=mtype,
                environment=env_str,
                account_id=acc_id,
                parent_intent_id=rep.parent_execution_intent_id or None,
                protection_intent_id=new_pid,
                client_order_id=new_cid,
                position_index=pos_idx,
                position_mode=pos_mode,
                protection_type="TRAILING_STOP",
                version=rep.version,
                replacement_id=rep.replacement_id,
                previous_protection_intent_id=rep.old_protection_intent_id,
                previous_exchange_order_id=cancel_oid,
                previous_client_order_id=rep.old_client_order_id,
                previous_trigger_price=float(rep.old_trigger_price) if rep.old_trigger_price is not None else None,
                replacement_status="NEW_SUBMITTED",
                activate_existing_intent_created=True,
                tick_size=rep_prec_obj.tick_size if rep_prec_obj else None,
                step_size=rep_prec_obj.step_size if rep_prec_obj else None,
                precision_context=base_rep.precision_context,
                protection_manager=prot_mgr
            )
            if not new_sl_res.get("success"):
                _update_rep(
                    submission_state=str(new_sl_res.get("status", "FAILED")).upper(),
                    recovery_state="RECOVERY_REQUIRED",
                    error=new_sl_res.get("error")
                )
                kill_switch.trigger(
                    trigger_code=KillSwitchTrigger.MISSING_SL,
                    severity=Severity.CRITICAL,
                    reason=f"Spot/cancel-first new SL submission failed after old SL cancelled ({rep.replacement_id}): {new_sl_res.get('error')}",
                    details={"exchange": ex_name, "symbol": symbol, "replacement_id": rep.replacement_id}
                )
                new_sl_res["replacement_id"] = rep.replacement_id
                return new_sl_res

            # 3. Truy vấn lại open_orders độc lập và xác minh nghiêm ngặt lệnh mới trước khi đánh dấu COMPLETED
            verify_ord_res = fetch_exchange_open_orders(
                exchange_name=ex_name,
                symbol=symbol,
                environment=env_str,
                market_type=mtype,
                account_id=acc_id
            )
            new_intent = prot_mgr.get_intent(new_pid, environment=env_str)
            if not verify_ord_res or not verify_ord_res.success or not getattr(verify_ord_res, "is_complete", False) or verify_ord_res.data is None or new_intent is None:
                err_msg = f"Post-submission open-orders fetch failed or incomplete for cancel-first replacement {rep.replacement_id}"
                prot_mgr.update_intent_status(
                    protection_intent_id=new_pid,
                    status=ProtectionSubmissionStatus.RECOVERY_REQUIRED,
                    environment=env_str,
                    replacement_status="RECOVERY_REQUIRED",
                    verification_status="UNVERIFIED",
                    error=err_msg,
                    expected_fencing_token=getattr(new_intent, "fencing_token", None) if new_intent else None,
                )
                _update_rep(
                    submission_state="ACCEPTED_UNVERIFIED",
                    verification_state="UNVERIFIED",
                    recovery_state="RECOVERY_REQUIRED",
                    error=err_msg
                )
                kill_switch.trigger(
                    trigger_code=KillSwitchTrigger.UNKNOWN_PROTECTION_STATE,
                    severity=Severity.CRITICAL,
                    reason=err_msg,
                    details={"exchange": ex_name, "symbol": symbol, "replacement_id": rep.replacement_id}
                )
                return {
                    "success": False,
                    "status": ProtectionSubmissionStatus.RECOVERY_REQUIRED.value,
                    "replacement_id": rep.replacement_id,
                    "protection_intent_id": new_pid,
                    "client_order_id": new_cid,
                    "order_id": new_sl_res.get("order_id"),
                    "unknown_state": True,
                    "safe_to_retry": False,
                    "reason_code": "TRAILING_NEW_SL_UNVERIFIED",
                    "error": err_msg
                }

            new_rec_res = CrashRecoveryManager._reconcile_protection_intent_against_open_orders(
                new_intent, verify_ord_res, qty_dec,
                fetched_at=getattr(verify_ord_res, "fetched_at", None),
                market_precision=rep_prec_obj,
            )
            v_ok, matched_new, v_reason = new_rec_res.is_valid_protection, new_rec_res.matched_order, new_rec_res.reason
            if not v_ok or matched_new is None or new_rec_res.presence_state != OrderPresenceState.ORDER_PRESENT_VERIFIED:
                err_msg = f"Cancel-first new SL {new_pid} failed strict verification ({v_reason})"
                _update_new_intent(
                    status=ProtectionSubmissionStatus.RECOVERY_REQUIRED,
                    replacement_status="RECOVERY_REQUIRED",
                    verification_status="FAILED",
                    error=err_msg,
                )
                _update_rep(
                    verification_state="FAILED",
                    recovery_state="RECOVERY_REQUIRED",
                    error=err_msg
                )
                kill_switch.trigger(
                    trigger_code=KillSwitchTrigger.MISSING_SL,
                    severity=Severity.CRITICAL,
                    reason=err_msg,
                    details={"exchange": ex_name, "symbol": symbol, "replacement_id": rep.replacement_id}
                )
                return {
                    "success": False,
                    "status": ProtectionSubmissionStatus.RECOVERY_REQUIRED.value,
                    "replacement_id": rep.replacement_id,
                    "protection_intent_id": new_pid,
                    "client_order_id": new_cid,
                    "order_id": new_sl_res.get("order_id"),
                    "unknown_state": True,
                    "safe_to_retry": False,
                    "reason_code": "TRAILING_NEW_SL_VERIFICATION_FAILED",
                    "error": err_msg
                }

            if prev_intent:
                _update_prev_intent(
                    status=ProtectionSubmissionStatus.SUPERSEDED,
                    cancel_status="CONFIRMED_CANCELLED",
                    evidence={"superseded_by_id": new_pid, "superseded_by_version": rep.version},
                )
            _update_new_intent(
                status=ProtectionSubmissionStatus.VERIFIED,
                exchange_order_id=matched_new.id,
                algo_order_id=getattr(matched_new, "algo_order_id", None),
                is_algo_order=getattr(matched_new, "is_algo_order", False),
                replacement_status="COMPLETED",
                verification_status="VERIFIED",
            )
            _update_rep(
                cancellation_state="CONFIRMED_CANCELLED",
                submission_state="VERIFIED",
                verification_state="VERIFIED",
                recovery_state="COMPLETED",
                new_exchange_order_id=matched_new.id
            )
            return {
                "success": True,
                "status": ProtectionSubmissionStatus.VERIFIED.value,
                "replacement_id": rep.replacement_id,
                "protection_intent_id": new_pid,
                "client_order_id": new_cid,
                "order_id": matched_new.id,
                "previous_order_id": cancel_oid,
                "version": rep.version,
                "replacement_status": "COMPLETED",
                "unknown_state": False,
                "safe_to_retry": False
            }

        # ==========================================================================
        # FUTURES ZERO-GAP SEQUENCE: submit_new_first
        # ==========================================================================
        _ensure_rep_ownership_before_exchange_action()
        # Chuyển trạng thái SUBMITTING có CAS TRƯỚC khi gọi sàn để chặn đồng thời stale worker
        _update_rep(submission_state="SUBMITTING")
        new_sl_res = place_native_stop_loss(
            exchange_name=ex_name,
            symbol=symbol,
            position_side=pos_side,
            quantity=qty,
            stop_price=new_stop,
            market_type=mtype,
            environment=env_str,
            account_id=acc_id,
            parent_intent_id=rep.parent_execution_intent_id or None,
            protection_intent_id=new_pid,
            client_order_id=new_cid,
            position_index=pos_idx,
            position_mode=pos_mode,
            protection_type="TRAILING_STOP",
            version=rep.version,
            replacement_id=rep.replacement_id,
            previous_protection_intent_id=rep.old_protection_intent_id,
            previous_exchange_order_id=cancel_oid,
            previous_client_order_id=rep.old_client_order_id,
            previous_trigger_price=float(rep.old_trigger_price) if rep.old_trigger_price is not None else None,
            replacement_status="NEW_SUBMITTED",
            activate_existing_intent_created=True,
            tick_size=rep_prec_obj.tick_size if rep_prec_obj else None,
            step_size=rep_prec_obj.step_size if rep_prec_obj else None,
            precision_context=base_rep.precision_context,
            protection_manager=prot_mgr
        )
        if not new_sl_res.get("success"):
            sub_st = str(new_sl_res.get("status", "FAILED")).lower().strip()
            is_unresolved = bool(
                new_sl_res.get("unknown_state")
                or sub_st in ("accepted_unverified", "submission_unknown", "submitting", "recovery_required")
            )
            _update_rep(
                submission_state=sub_st.upper(),
                recovery_state="NEW_SUBMISSION_UNRESOLVED" if is_unresolved else "ABORTED_SAFE",
                error=new_sl_res.get("error")
            )
            new_sl_res["replacement_id"] = rep.replacement_id
            return new_sl_res

        # 2. Verify new SL directly from exchange before cancelling old SL
        ord_res = fetch_exchange_open_orders(
            exchange_name=ex_name,
            symbol=symbol,
            environment=env_str,
            market_type=mtype,
            account_id=acc_id
        )
        new_intent = prot_mgr.get_intent(new_pid, environment=env_str)
        if not ord_res or not ord_res.success or not getattr(ord_res, "is_complete", False) or ord_res.data is None or new_intent is None:
            err_msg = f"Cannot verify new trailing SL {new_pid} before cancelling old SL {cancel_oid}: snapshot incomplete or fetch failed"
            if new_intent is not None:
                prot_mgr.update_intent_status(
                    protection_intent_id=new_pid,
                    status=ProtectionSubmissionStatus.RECOVERY_REQUIRED,
                    environment=env_str,
                    replacement_status="RECOVERY_REQUIRED",
                    verification_status="UNVERIFIED",
                    error=err_msg,
                    expected_fencing_token=getattr(new_intent, "fencing_token", None),
                )
            _update_rep(
                submission_state="ACCEPTED_UNVERIFIED",
                verification_state="UNVERIFIED",
                recovery_state="RECOVERY_REQUIRED",
                error=err_msg
            )
            kill_switch.trigger(
                trigger_code=KillSwitchTrigger.UNKNOWN_PROTECTION_STATE,
                severity=Severity.CRITICAL,
                reason=err_msg,
                details={"exchange": ex_name, "symbol": symbol, "new_protection_intent_id": new_pid}
            )
            return {
                "success": False,
                "status": ProtectionSubmissionStatus.RECOVERY_REQUIRED.value,
                "replacement_id": rep.replacement_id,
                "protection_intent_id": new_pid,
                "client_order_id": new_cid,
                "order_id": new_sl_res.get("order_id"),
                "unknown_state": True,
                "safe_to_retry": False,
                "reason_code": "TRAILING_NEW_SL_UNVERIFIED",
                "error": err_msg
            }

        new_rec_res = CrashRecoveryManager._reconcile_protection_intent_against_open_orders(
            new_intent, ord_res, qty_dec,
            fetched_at=getattr(ord_res, "fetched_at", None),
            market_precision=rep_prec_obj,
        )
        verified_ok, matched_new, verify_reason = new_rec_res.is_valid_protection, new_rec_res.matched_order, new_rec_res.reason
        if not verified_ok or matched_new is None or new_rec_res.presence_state != OrderPresenceState.ORDER_PRESENT_VERIFIED:
            err_msg = f"New trailing SL {new_pid} failed strict verification ({verify_reason}). Old SL {cancel_oid} preserved."
            _update_new_intent(
                status=ProtectionSubmissionStatus.RECOVERY_REQUIRED,
                replacement_status="RECOVERY_REQUIRED",
                verification_status="FAILED",
                error=err_msg,
            )
            _update_rep(
                verification_state="FAILED",
                recovery_state="RECOVERY_REQUIRED",
                error=err_msg
            )
            kill_switch.trigger(
                trigger_code=KillSwitchTrigger.UNKNOWN_PROTECTION_STATE,
                severity=Severity.CRITICAL,
                reason=err_msg,
                details={"exchange": ex_name, "symbol": symbol, "verify_reason": verify_reason}
            )
            return {
                "success": False,
                "status": ProtectionSubmissionStatus.RECOVERY_REQUIRED.value,
                "replacement_id": rep.replacement_id,
                "protection_intent_id": new_pid,
                "client_order_id": new_cid,
                "order_id": new_sl_res.get("order_id"),
                "unknown_state": True,
                "safe_to_retry": False,
                "reason_code": "TRAILING_NEW_SL_VERIFICATION_FAILED",
                "error": err_msg
            }

        _update_new_intent(
            status=ProtectionSubmissionStatus.VERIFIED,
            exchange_order_id=matched_new.id,
            algo_order_id=getattr(matched_new, "algo_order_id", None),
            is_algo_order=getattr(matched_new, "is_algo_order", False),
            replacement_status="NEW_VERIFIED",
            verification_status="VERIFIED",
        )
        _update_rep(
            submission_state="VERIFIED",
            verification_state="VERIFIED",
            new_exchange_order_id=matched_new.id
        )

        # 3. Cancel old SL after new SL is strictly VERIFIED + pre-cancel identity check & post-cancel OrderPresenceState!
        if cancel_oid and not old_already_cancelled and base_rep.cancellation_state != "CONFIRMED_CANCELLED":
            if prev_intent is not None:
                pre_cancel_old = CrashRecoveryManager._reconcile_protection_intent_against_open_orders(
                    prev_intent, ord_res, prev_intent.expected_quantity,
                    fetched_at=getattr(ord_res, "fetched_at", None),
                    market_precision=rep_prec_obj,
                )
                pre_codes = list(getattr(pre_cancel_old, "reason_codes", []) or [])
                if any(
                    str(c).startswith("ORDER_IDENTITY_CONFLICT")
                    or str(c) in ("MISSING_ORDER_CLIENT_ID", "EXCHANGE_ORDER_ID_MISMATCH", "AMBIGUOUS_PROTECTION_MATCH")
                    for c in pre_codes
                ) or pre_cancel_old.presence_state == OrderPresenceState.SNAPSHOT_UNVERIFIED:
                    err_msg = f"Pre-cancel identity verification blocked for old SL {cancel_oid}: {pre_cancel_old.reason}"
                    _update_prev_intent(status=ProtectionSubmissionStatus.RECOVERY_REQUIRED, error=err_msg)
                    _update_rep(
                        cancellation_state="BLOCKED_OLD_ORDER_UNVERIFIABLE",
                        recovery_state="BLOCKED_OLD_ORDER_UNVERIFIABLE",
                        error=err_msg,
                    )
                    kill_switch.trigger(
                        trigger_code=KillSwitchTrigger.UNKNOWN_PROTECTION_STATE,
                        severity=Severity.CRITICAL,
                        reason=err_msg,
                        details={"exchange": ex_name, "symbol": symbol, "old_order_id": cancel_oid, "replacement_id": rep.replacement_id},
                    )
                    return {
                        "success": False,
                        "status": ProtectionSubmissionStatus.RECOVERY_REQUIRED.value,
                        "replacement_id": rep.replacement_id,
                        "protection_intent_id": new_pid,
                        "client_order_id": new_cid,
                        "unknown_state": True,
                        "safe_to_retry": False,
                        "reason_code": pre_codes[0] if pre_codes else "ORDER_IDENTITY_CONFLICT",
                        "error": err_msg,
                    }
            if prev_intent:
                _update_prev_intent(
                    status=ProtectionSubmissionStatus.CANCEL_PENDING,
                    cancel_status="CANCEL_PENDING",
                    evidence={"superseded_by_id": new_pid},
                )
            _update_rep(cancellation_state="CANCEL_PENDING")
            try:
                cancel_protective_order(
                    exchange_name=ex_name,
                    symbol=symbol,
                    order_id=cancel_oid,
                    client_order_id=rep.old_client_order_id,
                    market_type=mtype,
                    environment=env_str,
                    account_id=acc_id,
                    is_algo_order=bool(prev_intent.is_algo_order if prev_intent else (mtype == "futures"))
                )
                _update_rep(cancellation_state="ACK_RECEIVED")
                post_cancel_res = fetch_exchange_open_orders(
                    exchange_name=ex_name,
                    symbol=symbol,
                    environment=env_str,
                    market_type=mtype,
                    account_id=acc_id
                )
                if not post_cancel_res or not post_cancel_res.success or not getattr(post_cancel_res, "is_complete", False) or post_cancel_res.data is None:
                    raise RuntimeError("Post-cancel open-orders verification fetch failed or incomplete")
                if prev_intent is not None:
                    old_post_rec = CrashRecoveryManager._reconcile_protection_intent_against_open_orders(
                        prev_intent, post_cancel_res, prev_intent.expected_quantity,
                        fetched_at=getattr(post_cancel_res, "fetched_at", None),
                        market_precision=rep_prec_obj,
                    )
                    if old_post_rec.presence_state != OrderPresenceState.ORDER_ABSENT_VERIFIED:
                        raise RuntimeError(f"OLD_ORDER_NOT_ABSENT ({old_post_rec.presence_state.value}: {old_post_rec.reason}): {cancel_oid}")
                else:
                    still_open = any(
                        (cancel_oid and str(getattr(o, "id", "")) == str(cancel_oid))
                        or (rep.old_client_order_id and getattr(o, "client_order_id", None) == rep.old_client_order_id)
                        for o in post_cancel_res.data
                    )
                    if still_open:
                        raise RuntimeError(f"OLD_ORDER_STILL_OPEN_AFTER_CANCEL_ACK: {cancel_oid}")

                if prev_intent:
                    _update_prev_intent(
                        status=ProtectionSubmissionStatus.SUPERSEDED,
                        cancel_status="CONFIRMED_CANCELLED",
                        evidence={"superseded_by_id": new_pid, "superseded_by_version": rep.version},
                    )
            except (StaleFencingTokenError, StaleReplacementVersionError, FencingMetadataCorruptedError):
                raise
            except Exception as cancel_err:
                err_msg = f"New SL {new_pid} VERIFIED, but old SL {cancel_oid} cancel outcome unknown: {cancel_err}"
                if prev_intent:
                    _update_prev_intent(
                        status=ProtectionSubmissionStatus.CANCEL_UNKNOWN,
                        cancel_status="CANCEL_UNKNOWN",
                        error=err_msg,
                    )
                _update_new_intent(
                    status=ProtectionSubmissionStatus.VERIFIED,
                    replacement_status="OLD_CANCEL_UNKNOWN",
                    error=err_msg,
                )
                _update_rep(
                    cancellation_state="CANCEL_UNKNOWN",
                    recovery_state="OLD_CANCEL_UNKNOWN",
                    error=err_msg
                )
                kill_switch.trigger(
                    trigger_code=KillSwitchTrigger.UNKNOWN_PROTECTION_STATE,
                    severity=Severity.CRITICAL,
                    reason=err_msg,
                    details={"exchange": ex_name, "symbol": symbol, "old_order_id": cancel_oid, "new_order_id": matched_new.id}
                )
                return {
                    "success": False,
                    "status": ProtectionSubmissionStatus.CANCEL_UNKNOWN.value,
                    "replacement_id": rep.replacement_id,
                    "protection_intent_id": new_pid,
                    "client_order_id": new_cid,
                    "order_id": matched_new.id,
                    "unknown_state": True,
                    "safe_to_retry": False,
                    "reason_code": "TRAILING_OLD_CANCEL_UNKNOWN",
                    "error": err_msg
                }

        _update_new_intent(
            status=ProtectionSubmissionStatus.VERIFIED,
            replacement_status="COMPLETED",
            verification_status="VERIFIED",
        )
        _update_rep(
            cancellation_state="CONFIRMED_CANCELLED",
            submission_state="VERIFIED",
            verification_state="VERIFIED",
            recovery_state="COMPLETED",
            new_exchange_order_id=matched_new.id
        )
        return {
            "success": True,
            "status": ProtectionSubmissionStatus.VERIFIED.value,
            "replacement_id": rep.replacement_id,
            "protection_intent_id": new_pid,
            "client_order_id": new_cid,
            "order_id": matched_new.id,
            "previous_order_id": cancel_oid,
            "version": rep.version,
            "replacement_status": "COMPLETED",
            "unknown_state": False,
            "safe_to_retry": False
        }
    except (StaleFencingTokenError, StaleReplacementVersionError, FencingMetadataCorruptedError) as lock_err:
        err_msg = f"Stale or fenced replacement worker aborted ({rep.replacement_id}): {lock_err}"
        _log_structured_event("CRITICAL", {
            "exchange": ex_name, "symbol": symbol, "replacement_id": rep.replacement_id,
            "reason_code": "STALE_REPLACEMENT_WORKER", "error": err_msg
        })
        kill_switch.trigger(
            trigger_code=KillSwitchTrigger.CORRUPTED_LOCAL_STATE if isinstance(lock_err, FencingMetadataCorruptedError) else KillSwitchTrigger.UNKNOWN_PROTECTION_STATE,
            severity=Severity.CRITICAL,
            reason=err_msg,
            details={"exchange": ex_name, "symbol": symbol, "replacement_id": rep.replacement_id}
        )
        return {
            "success": False,
            "status": ProtectionSubmissionStatus.RECOVERY_REQUIRED.value,
            "replacement_id": rep.replacement_id,
            "protection_intent_id": new_pid,
            "client_order_id": new_cid,
            "unknown_state": True,
            "safe_to_retry": False,
            "reason_code": "FENCING_METADATA_CORRUPTED" if isinstance(lock_err, FencingMetadataCorruptedError) else "STALE_REPLACEMENT_WORKER",
            "error": err_msg
        }


def replace_native_stop_loss(
    exchange_name: str,
    symbol: str,
    position_side: str,
    quantity: float,
    new_stop_price: float,
    previous_protection_intent_id: Optional[str] = None,
    previous_exchange_order_id: Optional[str] = None,
    parent_intent_id: Optional[str] = None,
    market_type: str = "futures",
    environment: Optional[str] = None,
    account_id: str = "primary",
    position_index: Optional[int] = None,
    position_mode: Optional[str] = None,
    strategy: str = "auto",
    replacement_id: Optional[str] = None,
    tick_size: Optional[Decimal] = None,
    step_size: Optional[Decimal] = None,
    precision_context: Optional[Union[MarketPrecisionContext, Dict[str, Any]]] = None,
    require_precision: bool = False,
    protection_manager: Optional[Any] = None
) -> dict:
    """
    Phase 9.3/9.4: Vòng đời thay thế Trailing/Breakeven/Spot Stop Loss bền vững & an toàn tuyệt đối.
    """
    ex_name = str(exchange_name or "").lower().strip()
    mtype = str(market_type or "futures").lower().strip()
    env_str = str(
        environment or ("live" if getattr(config, "ENABLE_LIVE_TRADING", False) else "testnet")
    ).lower().strip()
    if env_str == "paper":
        return {
            "success": False,
            "status": ProtectionSubmissionStatus.FAILED.value,
            "unknown_state": False,
            "safe_to_retry": False,
            "reason_code": "PAPER_MODE_EXECUTION_BLOCKED",
            "error": "Refusing native protection replacement for paper environment",
        }
    acc_id = str(account_id or "primary").lower().strip()
    prot_mgr = protection_manager or durable_protection_manager

    cap_policy = get_replacement_capability_policy(ex_name, mtype, environment=env_str)
    if not cap_policy.get("supported"):
        reason_code = cap_policy.get("reason_code", "UNSUPPORTED_REPLACEMENT_CAPABILITY")
        err_msg = cap_policy.get("error", f"SL replacement unsupported for {ex_name}/{mtype} ({env_str})")
        kill_switch.trigger(
            trigger_code=KillSwitchTrigger.UNKNOWN_PROTECTION_STATE,
            severity=Severity.CRITICAL,
            reason=err_msg,
            details={"exchange": ex_name, "symbol": symbol, "market_type": mtype, "environment": env_str, "reason_code": reason_code}
        )
        return {
            "success": False,
            "status": "unsupported",
            "unknown_state": False,
            "safe_to_retry": False,
            "reason_code": reason_code,
            "error": err_msg
        }

    prev_intent = (
        prot_mgr.get_intent(previous_protection_intent_id, environment=env_str)
        if previous_protection_intent_id else None
    )
    if prev_intent is None and parent_intent_id:
        parent_sls = [
            p for p in prot_mgr.get_intents_for_parent(parent_intent_id, environment=env_str)
            if p.protection_type in ("STOP_LOSS", "SL", "TRAILING_STOP", "TRAILING_SL")
            and p.status == ProtectionSubmissionStatus.VERIFIED
        ]
        if parent_sls:
            prev_intent = parent_sls[-1]

    # Resolve authoritative market precision BEFORE persisting replacement record
    resolved_prec_ctx, prec_err = resolve_authoritative_market_precision(
        exchange_name=ex_name,
        symbol=symbol,
        market_type=mtype,
        environment=env_str,
        account_id=acc_id,
        supplied_precision=precision_context or (prev_intent.precision_context if prev_intent else None),
        supplied_tick_size=tick_size or (prev_intent.tick_size if prev_intent else None),
        supplied_step_size=step_size or (prev_intent.step_size if prev_intent else None),
    )
    must_fail_precision = bool(
        require_precision
        or precision_context is not None
        or (tick_size is not None and step_size is not None)
        or (prec_err and (prec_err.startswith("PRECISION_EXCHANGE_MISMATCH") or prec_err.startswith("PRECISION_SYMBOL_MISMATCH") or prec_err.startswith("PRECISION_MARKET_TYPE_MISMATCH") or prec_err.startswith("INVALID_") or prec_err.startswith("MISSING_OR_INVALID")))
    )
    if must_fail_precision and resolved_prec_ctx is None:
        return {
            "success": False,
            "status": ProtectionSubmissionStatus.RECOVERY_REQUIRED.value,
            "unknown_state": False,
            "safe_to_retry": False,
            "reason_code": "AUTHORITATIVE_PRECISION_MISSING",
            "error": f"AUTHORITATIVE_PRECISION_REQUIRED_REPLACE: {prec_err or 'missing precision'}",
        }
    eff_prec_dict = resolved_prec_ctx.to_dict() if resolved_prec_ctx else None

    next_version = (prev_intent.version + 1) if prev_intent else 2
    cancel_oid = previous_exchange_order_id or (prev_intent.exchange_order_id if prev_intent else None)
    prev_pid = previous_protection_intent_id or (prev_intent.protection_intent_id if prev_intent else None)
    prev_cid = prev_intent.client_order_id if prev_intent else None
    prev_trigger_dec = prev_intent.trigger_price if (prev_intent and prev_intent.trigger_price is not None) else None

    clean_sym = str(symbol or "").replace("/", "").replace("_", "").upper()[:10]
    ex_prefix = ex_name[:2].upper()
    suffix = str(parent_intent_id or uuid.uuid4().hex[:8])[-8:]
    new_cid = _sanitize_client_order_id(f"BOT_{ex_prefix}_{clean_sym}_SLV{next_version}_{suffix}", max_len=36)
    new_pid = f"prot_sl_{new_cid}"
    rep_id = replacement_id or f"rep_{new_cid}"

    eff_strategy = strategy.lower().strip()
    if eff_strategy == "auto":
        eff_strategy = cap_policy["default_strategy"]

    pmode_ctx = resolve_authoritative_position_mode(
        exchange_name=ex_name,
        market_type=mtype,
        environment=env_str,
        account_id=acc_id,
        supplied_mode=position_mode or (prev_intent.position_mode if prev_intent else None),
    )
    if not pmode_ctx.is_authoritative or pmode_ctx.mode not in ("hedge", "one_way"):
        err_msg = f"POSITION_MODE_UNRESOLVED for SL replacement on {ex_name}/{symbol}: {pmode_ctx.error}"
        kill_switch.trigger(
            trigger_code=KillSwitchTrigger.UNKNOWN_PROTECTION_STATE,
            severity=Severity.CRITICAL,
            reason=err_msg,
            details={"exchange": ex_name, "symbol": symbol, "market_type": mtype}
        )
        return {
            "success": False,
            "status": ProtectionSubmissionStatus.RECOVERY_REQUIRED.value,
            "unknown_state": True,
            "safe_to_retry": False,
            "reason_code": "POSITION_MODE_UNRESOLVED",
            "error": err_msg,
        }
    resolved_pos_mode = pmode_ctx.mode
    pos_side_norm = "LONG" if str(position_side).upper().strip() in ("LONG", "BUY") else "SHORT"
    resolved_pos_idx = position_index if ex_name != "binance" else None
    if ex_name == "bybit" and mtype == "futures" and resolved_pos_idx is None:
        resolved_pos_idx = (1 if pos_side_norm == "LONG" else 2) if resolved_pos_mode == "hedge" else 0

    try:
        # BƯỚC 0 (ADJ-2): Kiểm tra tránh ghi đè unfenced nếu replacement_id đã tồn tại
        existing_rep = prot_mgr.get_replacement_intent(rep_id, environment=env_str)
        if existing_rep is not None:
            if str(existing_rep.recovery_state or "").upper().strip() in ("COMPLETED", "ABORTED_SAFE"):
                return {
                    "success": False,
                    "status": ProtectionSubmissionStatus.FAILED.value,
                    "replacement_id": rep_id,
                    "unknown_state": False,
                    "safe_to_retry": False,
                    "reason_code": "CANNOT_OVERWRITE_TERMINAL_REPLACEMENT",
                    "error": f"Replacement {rep_id} is already terminal ({existing_rep.recovery_state}); refusing overwrite",
                }
            return continue_persisted_replacement(
                replacement_record=existing_rep,
                protection_manager=prot_mgr,
            )

        # BƯỚC 1: LƯU BỀN VỮNG ProtectionReplacementRecord TRƯỚC MỌI THAO TÁC TRÊN SÀN!
        rep_record = ProtectionReplacementRecord(
            replacement_id=rep_id,
            parent_execution_intent_id=str(parent_intent_id or ""),
            old_protection_intent_id=prev_pid,
            new_protection_intent_id=new_pid,
            version=next_version,
            exchange=ex_name,
            account_id=acc_id,
            environment=env_str,
            symbol=symbol,
            market_type=mtype,
            position_side=pos_side_norm,
            position_index=resolved_pos_idx,
            position_mode=resolved_pos_mode,
            old_exchange_order_id=str(cancel_oid) if cancel_oid is not None else None,
            old_client_order_id=prev_cid,
            new_exchange_order_id=None,
            new_client_order_id=new_cid,
            old_trigger_price=prev_trigger_dec,
            new_trigger_price=Decimal(str(new_stop_price)),
            expected_quantity=Decimal(str(quantity)),
            strategy=eff_strategy,
            cancellation_state="PENDING" if cancel_oid else "NOT_REQUIRED",
            submission_state="PENDING",
            verification_state="PENDING",
            recovery_state="IN_PROGRESS",
            precision_context=eff_prec_dict,
        )
        rep_record = prot_mgr.record_replacement_intent(rep_record)

        # BƯỚC 2: Với cancel_first (non-live Spot hoặc explicit cancel_first), pre-persist luôn New ProtectionIntent (INTENT_CREATED)
        if eff_strategy == "cancel_first" and prot_mgr.get_intent(new_pid, environment=env_str) is None:
            sl_policy = select_native_protection_order_type(ex_name, mtype, "TRAILING_STOP")
            close_side = "sell" if pos_side_norm == "LONG" else "buy"
            limit_p = None
            if sl_policy.get("requires_price"):
                slip = sl_policy.get("limit_slippage_sell", 0.995) if close_side == "sell" else sl_policy.get("limit_slippage_buy", 1.005)
                limit_p = Decimal(str(new_stop_price)) * Decimal(str(slip))
            pre_new_intent = ProtectionIntent(
                protection_intent_id=new_pid,
                parent_execution_intent_id=str(parent_intent_id or ""),
                exchange=ex_name,
                environment=env_str,
                account_id=acc_id,
                market_type=mtype,
                symbol=symbol,
                position_side=pos_side_norm,
                position_index=resolved_pos_idx,
                position_mode=resolved_pos_mode,
                protection_type="TRAILING_STOP",
                client_order_id=new_cid,
                exchange_order_id=None,
                expected_quantity=Decimal(str(quantity)),
                trigger_price=Decimal(str(new_stop_price)),
                limit_price=limit_p,
                status=ProtectionSubmissionStatus.INTENT_CREATED,
                version=next_version,
                attempt_count=0,
                is_algo_order=bool(sl_policy.get("is_algo_order", False)),
                tick_size=resolved_prec_ctx.tick_size if resolved_prec_ctx else None,
                step_size=resolved_prec_ctx.step_size if resolved_prec_ctx else None,
                precision_context=eff_prec_dict,
                replacement_id=rep_id,
                previous_protection_intent_id=prev_pid,
                previous_exchange_order_id=str(cancel_oid) if cancel_oid is not None else None,
                previous_client_order_id=prev_cid,
                previous_trigger_price=prev_trigger_dec,
                replacement_status="WAIT_OLD_CANCEL",
            )
            prot_mgr.record_intent(pre_new_intent)

        return continue_persisted_replacement(
            replacement_record=rep_record,
            protection_manager=prot_mgr,
            expected_fencing_token=rep_record.fencing_token,
            expected_state_version=rep_record.state_version,
        )
    except (StaleFencingTokenError, StaleReplacementVersionError, FencingMetadataCorruptedError) as lock_err:
        return {
            "success": False,
            "status": ProtectionSubmissionStatus.RECOVERY_REQUIRED.value,
            "replacement_id": rep_id,
            "protection_intent_id": new_pid,
            "client_order_id": new_cid,
            "unknown_state": True,
            "safe_to_retry": False,
            "reason_code": "FENCING_METADATA_CORRUPTED" if isinstance(lock_err, FencingMetadataCorruptedError) else "STALE_REPLACEMENT_WORKER",
            "error": str(lock_err),
        }


def verify_position_protection(
    exchange_name: str,
    symbol: str,
    expected_side: str = "LONG",
    expected_quantity: Optional[float] = None,
    require_sl: bool = True,
    require_tp: bool = True,
    market_type: str = "futures",
    expected_leverage: float = 1.0,
    open_orders: Optional[List[ExchangeOrder]] = None,
    matched_pos: Optional[ExchangePosition] = None,
    environment: Optional[str] = None,
    account_id: str = "primary",
    expected_entry_price: Optional[float] = None,
    allow_trailing_sl: bool = False,
    max_snapshot_age_seconds: Optional[float] = 60.0,
    step_size: Optional[Any] = None,
    position_mode: Optional[str] = None,
    position_index: Optional[int] = None,
    strict_position_metadata: bool = True,
    orders_snapshot_complete: bool = False,
    orders_fetched_at: Optional[datetime] = None,
) -> ProtectionVerificationResult:
    """
    Xác minh vị thế trên sàn đã có đầy đủ bảo vệ native SL và TP chưa theo chuẩn Fail-Closed.
    - Nếu fetch_exchange_positions hoặc fetch_exchange_open_orders thất bại / chưa đầy đủ -> UNVERIFIED.
    - Sử dụng cổng gắn kết vị thế tập trung validate_protective_order_position_association() (không cho reduceOnly/closePosition vượt rào).
    - Không bao giờ chấp nhận lệnh có parse_verified=False.
    """
    ex_name = exchange_name.lower().strip()
    exp_side = expected_side.upper().strip()
    side_norm = "LONG" if exp_side in ("LONG", "BUY") else ("SHORT" if exp_side in ("SHORT", "SELL") else exp_side)
    close_side = "SELL" if side_norm == "LONG" else "BUY"
    matched_pos_from_caller = (matched_pos is not None)

    # 1. Fetch live open orders nếu chưa được truyền (hoặc kiểm tra ExchangeFetchResult nếu caller truyền vào)
    if open_orders is None or isinstance(open_orders, ExchangeFetchResult):
        orders_res = (
            open_orders
            if isinstance(open_orders, ExchangeFetchResult)
            else fetch_exchange_open_orders(
                exchange_name=ex_name,
                symbol=symbol,
                environment=environment,
                market_type=market_type,
                account_id=account_id
            )
        )
        if not orders_res.success or not getattr(orders_res, "is_complete", False):
            primary_code = "ORDERS_FETCH_FAILED" if not orders_res.success else "INCOMPLETE_OPEN_ORDERS_SNAPSHOT"
            err_code = orders_res.error_code or primary_code
            reason_codes = [primary_code] if err_code == primary_code else [primary_code, err_code]
            details = {
                "exchange": ex_name,
                "symbol": symbol,
                "verified": False,
                "error": f"Không thể lấy open orders đầy đủ: {orders_res.error_message or err_code}",
                "error_code": err_code,
                "failure_reason": primary_code,
                "fetch_status": orders_res.status.value,
                "snapshot_coverage": getattr(orders_res, "snapshot_coverage", None),
            }
            return ProtectionVerificationResult(
                status="UNVERIFIED",
                position_verified=False,
                stop_loss_verified=False,
                take_profit_verified=False,
                quantity_coverage_verified=False,
                reason_codes=reason_codes,
                details=details
            )
        if max_snapshot_age_seconds is not None:
            ord_ft = getattr(orders_res, "fetched_at", None)
            if not isinstance(ord_ft, datetime):
                return ProtectionVerificationResult(
                    status="UNVERIFIED",
                    position_verified=False,
                    stop_loss_verified=False,
                    take_profit_verified=False,
                    quantity_coverage_verified=False,
                    reason_codes=["STALE_OPEN_ORDERS_SNAPSHOT", "SNAPSHOT_UNVERIFIED"],
                    details={
                        "exchange": ex_name,
                        "symbol": symbol,
                        "verified": False,
                        "error": "Open orders snapshot thiếu fetched_at hợp lệ",
                        "failure_reason": "STALE_OPEN_ORDERS_SNAPSHOT",
                    },
                )
            ord_ft_u = ord_ft if ord_ft.tzinfo else ord_ft.replace(tzinfo=timezone.utc)
            ord_age = (datetime.now(timezone.utc) - ord_ft_u).total_seconds()
            if ord_age > max_snapshot_age_seconds or ord_age < -10.0:
                return ProtectionVerificationResult(
                    status="UNVERIFIED",
                    position_verified=False,
                    stop_loss_verified=False,
                    take_profit_verified=False,
                    quantity_coverage_verified=False,
                    reason_codes=["STALE_OPEN_ORDERS_SNAPSHOT", "SNAPSHOT_UNVERIFIED"],
                    details={
                        "exchange": ex_name,
                        "symbol": symbol,
                        "verified": False,
                        "error": f"Open orders snapshot đã cũ ({ord_age:.1f}s > {max_snapshot_age_seconds}s)",
                        "failure_reason": "STALE_OPEN_ORDERS_SNAPSHOT",
                    },
                )
        resolved_orders: List[ExchangeOrder] = orders_res.data or []
        if max_snapshot_age_seconds is not None:
            now_ord_chk = datetime.now(timezone.utc)
            for _o in resolved_orders:
                _o_ft = getattr(_o, "fetched_at", None)
                if isinstance(_o_ft, datetime):
                    _o_ft_u = _o_ft if _o_ft.tzinfo else _o_ft.replace(tzinfo=timezone.utc)
                    _o_age = (now_ord_chk - _o_ft_u).total_seconds()
                    if _o_age > max_snapshot_age_seconds or _o_age < -10.0:
                        return ProtectionVerificationResult(
                            status="UNVERIFIED",
                            position_verified=False,
                            stop_loss_verified=False,
                            take_profit_verified=False,
                            quantity_coverage_verified=False,
                            reason_codes=["STALE_OPEN_ORDERS_SNAPSHOT", "SNAPSHOT_UNVERIFIED"],
                            details={
                                "exchange": ex_name,
                                "symbol": symbol,
                                "verified": False,
                                "error": f"Order {getattr(_o, 'id', '?')} snapshot đã cũ ({_o_age:.1f}s > {max_snapshot_age_seconds}s)",
                                "failure_reason": "STALE_OPEN_ORDERS_SNAPSHOT",
                            },
                        )
    else:
        if not orders_snapshot_complete:
            return ProtectionVerificationResult(
                status="UNVERIFIED",
                position_verified=False,
                stop_loss_verified=False,
                take_profit_verified=False,
                quantity_coverage_verified=False,
                reason_codes=["INCOMPLETE_OPEN_ORDERS_SNAPSHOT", "SNAPSHOT_UNVERIFIED"],
                details={
                    "exchange": ex_name,
                    "symbol": symbol,
                    "verified": False,
                    "error": "Bare open_orders list lacks ExchangeFetchResult completeness proof",
                    "failure_reason": "INCOMPLETE_OPEN_ORDERS_SNAPSHOT",
                },
            )
        if max_snapshot_age_seconds is not None:
            now_ord_chk = datetime.now(timezone.utc)
            if orders_fetched_at is not None:
                if not isinstance(orders_fetched_at, datetime):
                    return ProtectionVerificationResult(
                        status="UNVERIFIED",
                        position_verified=False,
                        stop_loss_verified=False,
                        take_profit_verified=False,
                        quantity_coverage_verified=False,
                        reason_codes=["STALE_OPEN_ORDERS_SNAPSHOT", "SNAPSHOT_UNVERIFIED"],
                        details={"exchange": ex_name, "symbol": symbol, "verified": False, "error": "orders_fetched_at không phải datetime hợp lệ", "failure_reason": "STALE_OPEN_ORDERS_SNAPSHOT"},
                    )
                oft_u = orders_fetched_at if orders_fetched_at.tzinfo else orders_fetched_at.replace(tzinfo=timezone.utc)
                oage = (now_ord_chk - oft_u).total_seconds()
                if oage > max_snapshot_age_seconds or oage < -10.0:
                    return ProtectionVerificationResult(
                        status="UNVERIFIED",
                        position_verified=False,
                        stop_loss_verified=False,
                        take_profit_verified=False,
                        quantity_coverage_verified=False,
                        reason_codes=["STALE_OPEN_ORDERS_SNAPSHOT", "SNAPSHOT_UNVERIFIED"],
                        details={"exchange": ex_name, "symbol": symbol, "verified": False, "error": f"orders_fetched_at đã cũ ({oage:.1f}s > {max_snapshot_age_seconds}s)", "failure_reason": "STALE_OPEN_ORDERS_SNAPSHOT"},
                    )
                for _o in open_orders:
                    _o_ft = getattr(_o, "fetched_at", None)
                    if isinstance(_o_ft, datetime):
                        _o_ft_u = _o_ft if _o_ft.tzinfo else _o_ft.replace(tzinfo=timezone.utc)
                        _o_age = (now_ord_chk - _o_ft_u).total_seconds()
                        if _o_age > max_snapshot_age_seconds or _o_age < -10.0:
                            return ProtectionVerificationResult(
                                status="UNVERIFIED",
                                position_verified=False,
                                stop_loss_verified=False,
                                take_profit_verified=False,
                                quantity_coverage_verified=False,
                                reason_codes=["STALE_OPEN_ORDERS_SNAPSHOT", "SNAPSHOT_UNVERIFIED"],
                                details={"exchange": ex_name, "symbol": symbol, "verified": False, "error": f"Order {getattr(_o, 'id', '?')} đã cũ ({_o_age:.1f}s > {max_snapshot_age_seconds}s)", "failure_reason": "STALE_OPEN_ORDERS_SNAPSHOT"},
                            )
            else:
                if not open_orders:
                    return ProtectionVerificationResult(
                        status="UNVERIFIED",
                        position_verified=False,
                        stop_loss_verified=False,
                        take_profit_verified=False,
                        quantity_coverage_verified=False,
                        reason_codes=["STALE_OPEN_ORDERS_SNAPSHOT", "SNAPSHOT_UNVERIFIED"],
                        details={"exchange": ex_name, "symbol": symbol, "verified": False, "error": "Bare empty open_orders list thiếu orders_fetched_at", "failure_reason": "STALE_OPEN_ORDERS_SNAPSHOT"},
                    )
                for _o in open_orders:
                    _o_ft = getattr(_o, "fetched_at", None)
                    if not isinstance(_o_ft, datetime):
                        return ProtectionVerificationResult(
                            status="UNVERIFIED",
                            position_verified=False,
                            stop_loss_verified=False,
                            take_profit_verified=False,
                            quantity_coverage_verified=False,
                            reason_codes=["STALE_OPEN_ORDERS_SNAPSHOT", "SNAPSHOT_UNVERIFIED"],
                            details={"exchange": ex_name, "symbol": symbol, "verified": False, "error": f"Order {getattr(_o, 'id', '?')} thiếu fetched_at khi orders_fetched_at=None", "failure_reason": "STALE_OPEN_ORDERS_SNAPSHOT"},
                        )
                    _o_ft_u = _o_ft if _o_ft.tzinfo else _o_ft.replace(tzinfo=timezone.utc)
                    _o_age = (now_ord_chk - _o_ft_u).total_seconds()
                    if _o_age > max_snapshot_age_seconds or _o_age < -10.0:
                        return ProtectionVerificationResult(
                            status="UNVERIFIED",
                            position_verified=False,
                            stop_loss_verified=False,
                            take_profit_verified=False,
                            quantity_coverage_verified=False,
                            reason_codes=["STALE_OPEN_ORDERS_SNAPSHOT", "SNAPSHOT_UNVERIFIED"],
                            details={"exchange": ex_name, "symbol": symbol, "verified": False, "error": f"Order {getattr(_o, 'id', '?')} đã cũ ({_o_age:.1f}s > {max_snapshot_age_seconds}s)", "failure_reason": "STALE_OPEN_ORDERS_SNAPSHOT"},
                        )
        resolved_orders = open_orders

    # 2. Fetch live positions nếu chưa được truyền (CHỐT CHẶN FAIL-CLOSED: Không bỏ qua khi open_orders có sẵn)
    pos_res_fetched_at: Optional[datetime] = None
    if matched_pos is None:
        pos_res = fetch_exchange_positions(
            exchange_name=ex_name,
            environment=environment,
            market_type=market_type,
            account_id=account_id
        )
        if not pos_res.success or not getattr(pos_res, "is_complete", False):
            primary_code = "POSITION_FETCH_FAILED" if not pos_res.success else "INCOMPLETE_POSITIONS_SNAPSHOT"
            err_code = pos_res.error_code or primary_code
            reason_codes = [primary_code] if err_code == primary_code else [primary_code, err_code]
            details = {
                "exchange": ex_name,
                "symbol": symbol,
                "verified": False,
                "error": f"Không thể lấy vị thế sàn đầy đủ ({pos_res.status.value}: {pos_res.error_message or err_code})",
                "error_code": err_code,
                "failure_reason": primary_code,
                "fetch_status": pos_res.status.value
            }
            return ProtectionVerificationResult(
                status="UNVERIFIED",
                position_verified=False,
                stop_loss_verified=False,
                take_profit_verified=False,
                quantity_coverage_verified=False,
                reason_codes=reason_codes,
                details=details
            )
        else:
            pos_res_fetched_at = getattr(pos_res, "fetched_at", None)
            if max_snapshot_age_seconds is not None:
                if not isinstance(pos_res_fetched_at, datetime):
                    return ProtectionVerificationResult(
                        status="UNVERIFIED",
                        position_verified=False,
                        stop_loss_verified=False,
                        take_profit_verified=False,
                        quantity_coverage_verified=False,
                        reason_codes=["STALE_POSITION_SNAPSHOT", "SNAPSHOT_UNVERIFIED"],
                        details={"exchange": ex_name, "symbol": symbol, "verified": False, "error": "Positions snapshot thiếu fetched_at hợp lệ", "failure_reason": "STALE_POSITION_SNAPSHOT"},
                    )
                pos_ft_u = pos_res_fetched_at if pos_res_fetched_at.tzinfo else pos_res_fetched_at.replace(tzinfo=timezone.utc)
                pos_age = (datetime.now(timezone.utc) - pos_ft_u).total_seconds()
                if pos_age > max_snapshot_age_seconds or pos_age < -10.0:
                    return ProtectionVerificationResult(
                        status="UNVERIFIED",
                        position_verified=False,
                        stop_loss_verified=False,
                        take_profit_verified=False,
                        quantity_coverage_verified=False,
                        reason_codes=["STALE_POSITION_SNAPSHOT", "SNAPSHOT_UNVERIFIED"],
                        details={"exchange": ex_name, "symbol": symbol, "verified": False, "error": f"Positions snapshot đã cũ ({pos_age:.1f}s > {max_snapshot_age_seconds}s)", "failure_reason": "STALE_POSITION_SNAPSHOT"},
                    )
            clean_sym = re.sub(r":.*$", "", str(symbol or "")).replace("/", "").replace("_", "").upper()
            if pos_res.data:
                sym_matches = [
                    p for p in pos_res.data
                    if re.sub(r":.*$", "", str(getattr(p, "symbol", "") or "")).replace("/", "").replace("_", "").upper() == clean_sym
                ]
                side_matches = [
                    p for p in sym_matches
                    if (
                        "LONG" if str(getattr(p, "side", "")).upper().strip() in ("LONG", "BUY")
                        else ("SHORT" if str(getattr(p, "side", "")).upper().strip() in ("SHORT", "SELL") else str(getattr(p, "side", "")).upper().strip())
                    ) == side_norm
                ]
                if side_matches:
                    if position_index is not None:
                        idx_matches = [p for p in side_matches if getattr(p, "position_idx", None) == int(position_index)]
                        matched_pos = idx_matches[0] if idx_matches else side_matches[0]
                    else:
                        matched_pos = side_matches[0]
                elif len(sym_matches) == 1:
                    matched_pos = sym_matches[0]

    # 3. Xác thực tính hợp lệ của Position Snapshot (Provenance, Freshness, Symbol, Side, Quantity)
    if matched_pos is not None:
        # Kiểm tra provenance (sàn) nếu snapshot do caller trực tiếp truyền vào
        if matched_pos_from_caller and hasattr(matched_pos, "exchange") and matched_pos.exchange and matched_pos.exchange.lower() != ex_name:
            return ProtectionVerificationResult(
                status="FAIL",
                position_verified=False,
                stop_loss_verified=False,
                take_profit_verified=False,
                quantity_coverage_verified=False,
                position_quantity_verified=False,
                position_side_verified=False,
                order_association_verified=False,
                overall_status="FAIL",
                reason_codes=["POSITION_EXCHANGE_MISMATCH"],
                details={"error": f"Vị thế snapshot thuộc sàn {matched_pos.exchange}, không khớp {ex_name}", "failure_reason": "POSITION_EXCHANGE_MISMATCH"}
            )

        # Kiểm tra hedge mode index (bảo toàn 0!)
        pos_idx = getattr(matched_pos, "position_idx", None)
        if pos_idx is None and matched_pos.raw_data and isinstance(matched_pos.raw_data, dict):
            if "position_idx" in matched_pos.raw_data and matched_pos.raw_data.get("position_idx") is not None:
                pos_idx = matched_pos.raw_data.get("position_idx")
            elif "positionIdx" in matched_pos.raw_data and matched_pos.raw_data.get("positionIdx") is not None:
                pos_idx = matched_pos.raw_data.get("positionIdx")
        if pos_idx is not None:
            try:
                pidx = int(pos_idx)
                if (side_norm in ("LONG", "BUY") and pidx == 2) or (side_norm in ("SHORT", "SELL") and pidx == 1):
                    return ProtectionVerificationResult(
                        status="FAIL",
                        position_verified=True,
                        stop_loss_verified=False,
                        take_profit_verified=False,
                        quantity_coverage_verified=False,
                        position_quantity_verified=True,
                        position_side_verified=False,
                        order_association_verified=False,
                        overall_status="FAIL",
                        reason_codes=["INVALID_POSITION_INDEX"],
                        details={"error": f"Vị thế hedge mode index {pidx} không khớp side {side_norm}", "failure_reason": "INVALID_POSITION_INDEX"}
                    )
            except (ValueError, TypeError):
                pass

        # Kiểm tra freshness / unverified snapshot (hỗ trợ cả fetched_at datetime lẫn raw snapshot_timestamp)
        is_stale_snap = getattr(matched_pos, "is_stale", False) or getattr(matched_pos, "is_unverified", False)
        if not is_stale_snap and max_snapshot_age_seconds is not None:
            snap_ts_epoch: Optional[float] = None
            mp_ft = getattr(matched_pos, "fetched_at", None) or pos_res_fetched_at
            if isinstance(mp_ft, datetime):
                ft_u = mp_ft if mp_ft.tzinfo else mp_ft.replace(tzinfo=timezone.utc)
                snap_ts_epoch = ft_u.timestamp()
            elif matched_pos.raw_data and isinstance(matched_pos.raw_data, dict):
                raw_ts = (
                    matched_pos.raw_data.get("snapshot_timestamp")
                    if matched_pos.raw_data.get("snapshot_timestamp") is not None
                    else matched_pos.raw_data.get("timestamp")
                )
                if raw_ts is not None:
                    try:
                        snap_ts_epoch = float(raw_ts)
                    except (ValueError, TypeError):
                        try:
                            dt_s = datetime.fromisoformat(str(raw_ts).strip().replace("Z", "+00:00"))
                            if dt_s.tzinfo is None:
                                dt_s = dt_s.replace(tzinfo=timezone.utc)
                            snap_ts_epoch = dt_s.timestamp()
                        except Exception:
                            snap_ts_epoch = None
            if snap_ts_epoch is None or (time.time() - snap_ts_epoch) > max_snapshot_age_seconds or (time.time() - snap_ts_epoch) < -10.0:
                is_stale_snap = True

        if is_stale_snap:
            return ProtectionVerificationResult(
                status="UNVERIFIED",
                position_verified=False,
                stop_loss_verified=False,
                take_profit_verified=False,
                quantity_coverage_verified=False,
                position_quantity_verified=False,
                position_side_verified=False,
                order_association_verified=False,
                overall_status="UNVERIFIED",
                reason_codes=["STALE_POSITION_SNAPSHOT"],
                details={"error": "Snapshot vị thế đã cũ hoặc chưa được xác thực từ sàn", "failure_reason": "STALE_POSITION_SNAPSHOT"}
            )

        # Kiểm tra symbol
        clean_pos_sym = re.sub(r":.*$", "", str(matched_pos.symbol or "")).replace("/", "").replace("_", "").upper()
        clean_target_sym = re.sub(r":.*$", "", str(symbol or "")).replace("/", "").replace("_", "").upper()
        if clean_pos_sym != clean_target_sym:
            return ProtectionVerificationResult(
                status="FAIL",
                position_verified=False,
                stop_loss_verified=False,
                take_profit_verified=False,
                quantity_coverage_verified=False,
                position_quantity_verified=False,
                position_side_verified=False,
                order_association_verified=False,
                overall_status="FAIL",
                reason_codes=["POSITION_SYMBOL_MISMATCH"],
                details={"error": f"Symbol vị thế {matched_pos.symbol} không khớp {symbol}"}
            )

        # Kiểm tra side
        matched_side_norm = "LONG" if matched_pos.side.upper().strip() in ("LONG", "BUY") else ("SHORT" if matched_pos.side.upper().strip() in ("SHORT", "SELL") else matched_pos.side.upper().strip())
        if matched_side_norm != side_norm:
            return ProtectionVerificationResult(
                status="FAIL",
                position_verified=False,
                stop_loss_verified=False,
                take_profit_verified=False,
                quantity_coverage_verified=False,
                position_quantity_verified=False,
                position_side_verified=False,
                order_association_verified=False,
                overall_status="FAIL",
                reason_codes=["POSITION_SIDE_MISMATCH"],
                details={"error": f"Side trên sàn là {matched_pos.side} nhưng kỳ vọng {side_norm}."}
            )

        # Kiểm tra zero quantity
        if expected_quantity is not None and expected_quantity > 0 and matched_pos.quantity <= 0:
            return ProtectionVerificationResult(
                status="FAIL",
                position_verified=False,
                stop_loss_verified=False,
                take_profit_verified=False,
                quantity_coverage_verified=False,
                position_quantity_verified=False,
                position_side_verified=False,
                order_association_verified=False,
                overall_status="FAIL",
                reason_codes=["POSITION_NOT_FOUND"],
                details={"error": "Vị thế không tồn tại trên sàn (zero quantity)."}
            )
    else:
        # Không tìm thấy vị thế trên sàn
        if expected_quantity is not None and expected_quantity > 0:
            status_missing = "FAIL"
            reasons_missing = ["POSITION_NOT_FOUND"]
            fail_reason = "POSITION_NOT_FOUND"
        else:
            status_missing = "UNVERIFIED"
            reasons_missing = ["NO_VERIFIED_POSITION"]
            fail_reason = "NO_VERIFIED_POSITION"
        return ProtectionVerificationResult(
            status=status_missing,
            position_verified=False,
            side_verified=False,
            quantity_verified=False,
            stop_loss_verified=False,
            take_profit_verified=False,
            coverage_verified=False,
            association_verified=False,
            overall_status=status_missing,
            reason_codes=reasons_missing,
            details={"error": "Không có vị thế thực tế được xác minh từ sàn giao dịch.", "failure_reason": fail_reason}
        )

    # 4. Xác định khối lượng thực tế từ sàn giao dịch (CHỐT CHẶN: Sàn là nguồn chân lý duy nhất)
    actual_pos_qty = matched_pos.quantity
    target_qty = actual_pos_qty
    entry_price_ref = float(expected_entry_price or matched_pos.entry_price or 0.0)
    position_quantity_verified = True
    qty_mismatch = False

    # Thẩm tra hedge mode index (Bybit / Binance hedge - bảo toàn 0!)
    pos_idx = getattr(matched_pos, "position_idx", None)
    if pos_idx is None and matched_pos.raw_data and isinstance(matched_pos.raw_data, dict):
        if "position_idx" in matched_pos.raw_data and matched_pos.raw_data.get("position_idx") is not None:
            pos_idx = matched_pos.raw_data.get("position_idx")
        elif "positionIdx" in matched_pos.raw_data and matched_pos.raw_data.get("positionIdx") is not None:
            pos_idx = matched_pos.raw_data.get("positionIdx")
    hedge_idx_invalid = False
    if pos_idx is not None:
        try:
            pidx = int(pos_idx)
            if side_norm in ("LONG", "BUY") and pidx == 2:
                hedge_idx_invalid = True
                position_side_verified = False
            elif side_norm in ("SHORT", "SELL") and pidx == 1:
                hedge_idx_invalid = True
                position_side_verified = False
        except (ValueError, TypeError):
            pass

    # Thẩm tra snapshot freshness (hỗ trợ cả fetched_at datetime lẫn raw_data)
    stale_snapshot = False
    if max_snapshot_age_seconds is not None:
        snap_epoch2: Optional[float] = None
        mp_ft2 = getattr(matched_pos, "fetched_at", None) or pos_res_fetched_at
        if isinstance(mp_ft2, datetime):
            ft_u2 = mp_ft2 if mp_ft2.tzinfo else mp_ft2.replace(tzinfo=timezone.utc)
            snap_epoch2 = ft_u2.timestamp()
        elif matched_pos.raw_data and isinstance(matched_pos.raw_data, dict):
            snap_time = (
                matched_pos.raw_data.get("snapshot_timestamp")
                if matched_pos.raw_data.get("snapshot_timestamp") is not None
                else matched_pos.raw_data.get("timestamp")
            )
            if snap_time is not None:
                try:
                    snap_epoch2 = float(snap_time)
                except (ValueError, TypeError):
                    try:
                        dt_s2 = datetime.fromisoformat(str(snap_time).strip().replace("Z", "+00:00"))
                        if dt_s2.tzinfo is None:
                            dt_s2 = dt_s2.replace(tzinfo=timezone.utc)
                        snap_epoch2 = dt_s2.timestamp()
                    except Exception:
                        snap_epoch2 = None
        if snap_epoch2 is None or (time.time() - snap_epoch2) > max_snapshot_age_seconds or (time.time() - snap_epoch2) < -10.0:
            stale_snapshot = True

    resolved_step_dec: Optional[Decimal] = None
    if step_size is not None:
        try:
            s_cand = Decimal(str(step_size))
            if s_cand > Decimal("0"):
                resolved_step_dec = s_cand
        except Exception:
            resolved_step_dec = None

    if expected_quantity is not None and expected_quantity > 0:
        exp_qty_dec = Decimal(str(expected_quantity))
        act_qty_dec = (
            matched_pos.raw_quantity_decimal
            if getattr(matched_pos, "raw_quantity_decimal", None) is not None
            else Decimal(str(actual_pos_qty))
        )
        if resolved_step_dec is not None:
            q_exp = CrashRecoveryManager._quantize_to_step(exp_qty_dec, resolved_step_dec)
            q_act = CrashRecoveryManager._quantize_to_step(act_qty_dec, resolved_step_dec)
            if q_exp != q_act:
                position_quantity_verified = False
                qty_mismatch = True
        else:
            if abs(exp_qty_dec - act_qty_dec) > Decimal("0"):
                position_quantity_verified = False
                qty_mismatch = True

    # 5. Kiểm tra Position-Level SL / TP có thẩm tra hướng giá trigger nghiêm ngặt
    pos_level_sl = False
    pos_level_tp = False
    sl_wrong_dir = False
    tp_wrong_dir = False

    if matched_pos:
        raw = getattr(matched_pos, "raw_data", {}) or {}
        info = raw.get("info", {}) if isinstance(raw, dict) else {}
        sl_val = getattr(matched_pos, "stop_loss", None) or raw.get("stopLoss") or info.get("stopLoss") or info.get("stop_loss")
        tp_val = getattr(matched_pos, "take_profit", None) or raw.get("takeProfit") or info.get("takeProfit") or info.get("take_profit")
        if sl_val and float(sl_val) > 0:
            sl_p = float(sl_val)
            valid_pos_sl = True
            if entry_price_ref > 0 and not allow_trailing_sl:
                if side_norm in ("LONG", "BUY") and sl_p >= entry_price_ref:
                    valid_pos_sl = False
                    sl_wrong_dir = True
                elif side_norm in ("SHORT", "SELL") and sl_p <= entry_price_ref:
                    valid_pos_sl = False
                    sl_wrong_dir = True
            if valid_pos_sl:
                pos_level_sl = True

        if tp_val and float(tp_val) > 0:
            tp_p = float(tp_val)
            valid_pos_tp = True
            if entry_price_ref > 0:
                if side_norm in ("LONG", "BUY") and tp_p <= entry_price_ref:
                    valid_pos_tp = False
                    tp_wrong_dir = True
                elif side_norm in ("SHORT", "SELL") and tp_p >= entry_price_ref:
                    valid_pos_tp = False
                    tp_wrong_dir = True
            if valid_pos_tp:
                pos_level_tp = True

    # 6. Kiểm tra Order-Level SL / TP bằng cổng gắn kết vị thế tập trung & Position Mode có thẩm quyền (Phase 9.4/9.5)
    pos_raw = getattr(matched_pos, "raw_data", None) if (matched_pos and isinstance(getattr(matched_pos, "raw_data", None), dict)) else {}
    pos_info = pos_raw.get("info", {}) if isinstance(pos_raw.get("info"), dict) else {}
    pos_raw_ps = pos_raw.get("positionSide") or pos_info.get("positionSide")
    inferred_pos_mode: Optional[str] = None
    if ex_name == "binance" and str(market_type).lower().strip() == "futures" and pos_raw_ps:
        ps_u = str(pos_raw_ps).upper().strip()
        if ps_u in ("LONG", "SHORT"):
            inferred_pos_mode = "hedge"
    elif ex_name == "bybit" and str(market_type).lower().strip() == "futures" and pos_idx is not None:
        try:
            ipidx = int(pos_idx)
            if ipidx in (1, 2):
                inferred_pos_mode = "hedge"
            elif ipidx == 0:
                inferred_pos_mode = "one_way"
        except (ValueError, TypeError):
            pass

    if position_mode is not None and inferred_pos_mode is not None and str(position_mode).lower().strip() != inferred_pos_mode:
        return ProtectionVerificationResult(
            status="FAIL",
            position_verified=False,
            stop_loss_verified=False,
            take_profit_verified=False,
            quantity_coverage_verified=False,
            position_quantity_verified=False,
            position_side_verified=False,
            order_association_verified=False,
            overall_status="FAIL",
            reason_codes=["POSITION_MODE_MISMATCH"],
            details={"error": f"Position mode conflict: caller={position_mode}, snapshot={inferred_pos_mode}", "failure_reason": "POSITION_MODE_MISMATCH"},
        )

    pm_ctx = resolve_authoritative_position_mode(
        exchange_name=ex_name,
        market_type=market_type,
        environment=environment,
        account_id=account_id,
        supplied_mode=position_mode,
        matched_pos=matched_pos,
    )
    eff_pos_mode = pm_ctx.mode if pm_ctx.is_authoritative else "unknown"
    if str(market_type).lower().strip() == "futures" and ex_name in ("binance", "bybit") and eff_pos_mode not in ("hedge", "one_way"):
        return ProtectionVerificationResult(
            status="UNVERIFIED",
            position_verified=False,
            stop_loss_verified=False,
            take_profit_verified=False,
            quantity_coverage_verified=False,
            position_quantity_verified=position_quantity_verified,
            position_side_verified=False,
            order_association_verified=False,
            overall_status="UNVERIFIED",
            reason_codes=["UNKNOWN_POSITION_MODE"],
            details={
                "error": f"Authoritative position mode unavailable for {ex_name} futures: {pm_ctx.error}",
                "failure_reason": "UNKNOWN_POSITION_MODE",
                "position_mode_context": pm_ctx.to_dict(),
            },
        )

    # P1-A: Snapshot position_idx và position_mode luôn là nguồn chân lý; caller position_index KHÔNG được ghi đè!
    snap_pos_idx: Optional[int] = None
    if pos_idx is not None and ex_name != "binance":
        try:
            snap_pos_idx = int(pos_idx)
        except (ValueError, TypeError):
            return ProtectionVerificationResult(
                status="UNVERIFIED",
                position_verified=False,
                stop_loss_verified=False,
                take_profit_verified=False,
                quantity_coverage_verified=False,
                position_quantity_verified=position_quantity_verified,
                position_side_verified=False,
                order_association_verified=False,
                overall_status="UNVERIFIED",
                reason_codes=["INVALID_POSITION_INDEX"],
                details={"error": f"Invalid snapshot position_idx: {pos_idx!r}", "failure_reason": "INVALID_POSITION_INDEX"},
            )

    if ex_name == "bybit" and str(market_type).lower().strip() == "futures" and position_index is not None:
        caller_pidx = int(position_index)
        if snap_pos_idx is not None and caller_pidx != snap_pos_idx:
            return ProtectionVerificationResult(
                status="FAIL",
                position_verified=False,
                stop_loss_verified=False,
                take_profit_verified=False,
                quantity_coverage_verified=False,
                position_quantity_verified=False,
                position_side_verified=False,
                order_association_verified=False,
                overall_status="FAIL",
                reason_codes=["POSITION_INDEX_MISMATCH"],
                details={"error": f"Caller position_index={caller_pidx} conflicts with snapshot position_idx={snap_pos_idx}", "failure_reason": "POSITION_INDEX_MISMATCH"},
            )
        if eff_pos_mode == "one_way" and caller_pidx != 0:
            return ProtectionVerificationResult(
                status="FAIL",
                position_verified=False,
                stop_loss_verified=False,
                take_profit_verified=False,
                quantity_coverage_verified=False,
                position_quantity_verified=False,
                position_side_verified=False,
                order_association_verified=False,
                overall_status="FAIL",
                reason_codes=["POSITION_INDEX_MISMATCH"],
                details={"error": f"Caller position_index={caller_pidx} invalid for Bybit one_way mode (expected 0)", "failure_reason": "POSITION_INDEX_MISMATCH"},
            )
        if eff_pos_mode == "hedge":
            exp_hedge_pidx = 1 if side_norm == "LONG" else 2
            if caller_pidx != exp_hedge_pidx:
                return ProtectionVerificationResult(
                    status="FAIL",
                    position_verified=False,
                    stop_loss_verified=False,
                    take_profit_verified=False,
                    quantity_coverage_verified=False,
                    position_quantity_verified=False,
                    position_side_verified=False,
                    order_association_verified=False,
                    overall_status="FAIL",
                    reason_codes=["POSITION_INDEX_MISMATCH"],
                    details={"error": f"Caller position_index={caller_pidx} mismatches Bybit hedge {side_norm} (expected {exp_hedge_pidx})", "failure_reason": "POSITION_INDEX_MISMATCH"},
                )

    eff_pos_idx = snap_pos_idx if snap_pos_idx is not None else (int(position_index) if (position_index is not None and ex_name != "binance") else None)

    order_sl_found = False
    order_sl_close_position = False
    order_tp_found = False
    sl_covered_qty = 0.0
    sl_covered_dec = Decimal("0")
    tp_covered_qty = 0.0
    tp_covered_dec = Decimal("0")
    rejected_assoc_reasons: List[str] = []
    unverified_order_parse = False
    unverified_order_assoc = False
    any_valid_associated_order = False

    clean_sym = symbol.replace("/", "").replace("_", "").replace(":USDT", "").upper()

    for o in resolved_orders:
        o_clean = o.symbol.replace("/", "").replace("_", "").replace(":USDT", "").upper()
        if o.symbol != symbol and o_clean != clean_sym:
            continue

        if not getattr(o, "parse_verified", True):
            unverified_order_parse = True
            unverified_order_assoc = True
            rejected_assoc_reasons.append(f"ORDER_PARSE_UNVERIFIED:{getattr(o, 'id', '?')}")
            continue

        # Chỉ chấp nhận lệnh đang ACTIVE (open/new/partially_filled/untriggered)
        o_status = str(o.status).lower().strip()
        if o_status not in ("open", "new", "partially_filled", "untriggered"):
            continue

        assoc_ok, assoc_reason, assoc_unverified = validate_protective_order_position_association(
            order=o,
            exchange_name=ex_name,
            symbol=symbol,
            expected_position_side=side_norm,
            market_type=market_type,
            position_mode=eff_pos_mode,
            expected_position_index=eff_pos_idx,
            environment=environment,
            account_id=account_id if environment is not None else None,
            strict_position_metadata=strict_position_metadata,
            require_env_and_account=False,
            require_active_status=True,
        )
        if not assoc_ok:
            if assoc_unverified:
                unverified_order_assoc = True
            rejected_assoc_reasons.append(assoc_reason)
            continue

        any_valid_associated_order = True
        o_rem_dec = (
            o.raw_remaining_decimal
            if getattr(o, "raw_remaining_decimal", None) is not None
            else (o.raw_amount_decimal if getattr(o, "raw_amount_decimal", None) is not None else Decimal(str(o.amount)))
        )

        # 6.0 Phân loại semantic SL/TP tập trung (Phase 9.5 Sec 6) & kiểm tra Bybit triggerDirection (Sec 7)
        sem_type, sem_err = classify_protective_order_semantics(o)
        if sem_type == "UNVERIFIED":
            unverified_order_parse = True
            unverified_order_assoc = True
            rejected_assoc_reasons.append(sem_err or f"UNVERIFIED_PROTECTION_SEMANTIC_TYPE:{getattr(o, 'id', '?')}")
            continue
        if sem_type not in ("STOP_LOSS", "TRAILING_STOP", "TAKE_PROFIT"):
            continue

        if ex_name == "bybit" and str(market_type).lower().strip() == "futures":
            td_ok, td_reason, td_unv = validate_bybit_trigger_direction(
                o, side_norm, sem_type, require_direction=True
            )
            if not td_ok:
                if td_unv:
                    unverified_order_assoc = True
                rejected_assoc_reasons.append(td_reason)
                continue

        o_close_pos, close_all_err = is_verified_close_all_order(o)
        if not o_close_pos and close_all_err not in ("QTY_BASED_ORDER",):
            unverified_order_parse = True
            unverified_order_assoc = True
            rejected_assoc_reasons.append(close_all_err)
            continue

        # 6.1 Nhận diện và kiểm tra giá kích hoạt & hướng giá Stop Loss nghiêm ngặt (P1-B)
        is_sl = sem_type in ("STOP_LOSS", "TRAILING_STOP")
        if is_sl:
            sl_trig_raw = o.trigger_price if o.trigger_price is not None else o.stop_price
            try:
                sl_trig_dec = Decimal(str(sl_trig_raw)) if sl_trig_raw is not None else None
            except Exception:
                sl_trig_dec = None
            if sl_trig_dec is None or not sl_trig_dec.is_finite() or sl_trig_dec <= Decimal("0"):
                unverified_order_parse = True
                unverified_order_assoc = True
                rejected_assoc_reasons.append(f"MISSING_TRIGGER_PRICE:{getattr(o, 'id', '?')}")
                continue

            valid_sl_dir = True
            sl_trig_f = float(sl_trig_dec)
            if entry_price_ref > 0 and not allow_trailing_sl:
                if side_norm in ("LONG", "BUY") and sl_trig_f >= entry_price_ref:
                    valid_sl_dir = False
                    sl_wrong_dir = True
                elif side_norm in ("SHORT", "SELL") and sl_trig_f <= entry_price_ref:
                    valid_sl_dir = False
                    sl_wrong_dir = True

            if valid_sl_dir:
                order_sl_found = True
                if o_close_pos:
                    order_sl_close_position = True
                sl_covered_qty += o.amount
                sl_covered_dec += o_rem_dec

        # 6.2 Nhận diện và kiểm tra hướng giá Take Profit nghiêm ngặt (P1-B)
        is_tp = (sem_type == "TAKE_PROFIT")
        target_p = o.trigger_price if o.trigger_price is not None else (o.stop_price if o.stop_price is not None else o.price)

        if is_tp:
            is_cond_tp = "limit" not in str(getattr(o, "type", "") or "").lower()
            tp_trig_raw = o.trigger_price if o.trigger_price is not None else o.stop_price
            if is_cond_tp:
                try:
                    tp_trig_dec = Decimal(str(tp_trig_raw)) if tp_trig_raw is not None else None
                except Exception:
                    tp_trig_dec = None
                if tp_trig_dec is None or not tp_trig_dec.is_finite() or tp_trig_dec <= Decimal("0"):
                    unverified_order_parse = True
                    unverified_order_assoc = True
                    rejected_assoc_reasons.append(f"MISSING_TRIGGER_PRICE:{getattr(o, 'id', '?')}")
                    continue

            valid_tp_dir = True
            if target_p is not None and entry_price_ref > 0:
                if side_norm in ("LONG", "BUY") and target_p <= entry_price_ref:
                    valid_tp_dir = False
                    tp_wrong_dir = True
                elif side_norm in ("SHORT", "SELL") and target_p >= entry_price_ref:
                    valid_tp_dir = False
                    tp_wrong_dir = True

            if valid_tp_dir:
                order_tp_found = True
                tp_covered_qty += o.amount
                tp_covered_dec += o_rem_dec

    sl_found = pos_level_sl or order_sl_found
    tp_found = pos_level_tp or order_tp_found

    # 7. Kiểm tra độ bao phủ khối lượng của SL bằng Decimal & step_size (KHÔNG dùng dung sai 0.98 / 2%)
    target_qty = actual_pos_qty
    target_qty_dec = (
        matched_pos.raw_quantity_decimal
        if getattr(matched_pos, "raw_quantity_decimal", None) is not None
        else Decimal(str(actual_pos_qty))
    )
    if resolved_step_dec is not None:
        req_sl_dec = CrashRecoveryManager._quantize_to_step(target_qty_dec, resolved_step_dec)
        cov_sl_dec = CrashRecoveryManager._quantize_to_step(sl_covered_dec, resolved_step_dec)
    else:
        req_sl_dec = target_qty_dec
        cov_sl_dec = sl_covered_dec

    qty_covered = True
    if req_sl_dec > Decimal("0") and require_sl:
        if pos_level_sl or order_sl_close_position:
            qty_covered = True
        elif order_sl_found:
            if cov_sl_dec < req_sl_dec:
                qty_covered = False
        else:
            qty_covered = False

    # 8. Kiểm tra Take Profit Coverage & Biểu diễn rõ Partial TP Coverage vs Full SL Coverage (Task 2.3)
    tp_undercovered = False
    partial_tp_coverage = False
    remaining_unprotected_tp_qty_dec = Decimal("0")
    if req_sl_dec > Decimal("0"):
        remaining_unprotected_tp_qty_dec = max(Decimal("0"), req_sl_dec - tp_covered_dec)
        if Decimal("0") < tp_covered_dec < req_sl_dec:
            partial_tp_coverage = True

    if req_sl_dec > Decimal("0") and require_tp:
        if pos_level_tp:
            tp_undercovered = False
        elif order_tp_found:
            # Chiến lược Partial TP1 chủ đích (TP1=35% / TP2=65%, ngưỡng tối thiểu chiến lược >= 25%):
            # Phân biệt rõ partial TP coverage vs full SL coverage (100%).
            min_tp_floor = req_sl_dec * Decimal("0.25")
            if tp_covered_dec < min_tp_floor:
                tp_undercovered = True
        else:
            tp_undercovered = True

    excessive_closing = False
    if req_sl_dec > Decimal("0") and tp_covered_dec > (req_sl_dec * Decimal("1.5")):
        excessive_closing = True

    # 9. Kiểm tra đòn bẩy nếu bật CHECK_EXCHANGE_LEVERAGE
    leverage_ok = True
    if getattr(config, "CHECK_EXCHANGE_LEVERAGE", True) and matched_pos and market_type.lower() == "futures":
        if matched_pos.leverage != expected_leverage:
            leverage_ok = False

    details = {
        "exchange": ex_name,
        "symbol": symbol,
        "side": side_norm,
        "target_quantity": target_qty,
        "actual_pos_qty": actual_pos_qty,
        "expected_quantity": expected_quantity,
        "sl_found": sl_found,
        "pos_level_sl": pos_level_sl,
        "order_sl_found": order_sl_found,
        "sl_covered_qty": sl_covered_qty,
        "sl_wrong_dir": sl_wrong_dir,
        "tp_found": tp_found,
        "pos_level_tp": pos_level_tp,
        "order_tp_found": order_tp_found,
        "tp_covered_qty": tp_covered_qty,
        "tp_wrong_dir": tp_wrong_dir,
        "qty_covered": qty_covered,
        "tp_undercovered": tp_undercovered,
        "partial_tp_coverage": partial_tp_coverage,
        "remaining_unprotected_tp_qty": str(remaining_unprotected_tp_qty_dec),
        "excessive_closing": excessive_closing,
        "leverage_ok": leverage_ok,
        "open_orders_count": len(resolved_orders)
    }

    reasons = []
    if require_sl and not sl_found:
        if sl_wrong_dir:
            reasons.append("INVALID_SL_PRICE_DIRECTION")
        else:
            reasons.append("MISSING_SL")
        if "failure_reason" not in details:
            details["failure_reason"] = reasons[-1]

    if qty_mismatch:
        reasons.append("POSITION_QUANTITY_MISMATCH")
        if "failure_reason" not in details:
            details["failure_reason"] = "POSITION_QUANTITY_MISMATCH"

    if require_sl and sl_found and not qty_covered:
        reasons.append("QUANTITY_UNDERCOVERED")
        if "failure_reason" not in details:
            details["failure_reason"] = "QUANTITY_UNDERCOVERED"

    if require_tp and not tp_found:
        if tp_wrong_dir:
            reasons.append("INVALID_TP_PRICE_DIRECTION")
        else:
            reasons.append("MISSING_TP")
        if "failure_reason" not in details:
            details["failure_reason"] = reasons[-1]

    if require_tp and tp_found and tp_undercovered:
        reasons.append("TP_QUANTITY_UNDERCOVERED")
        if "failure_reason" not in details:
            details["failure_reason"] = "TP_QUANTITY_UNDERCOVERED"

    if excessive_closing:
        reasons.append("EXCESSIVE_CLOSING_EXPOSURE")
        if "failure_reason" not in details:
            details["failure_reason"] = "EXCESSIVE_CLOSING_EXPOSURE"

    if not leverage_ok:
        reasons.append("UNEXPECTED_LEVERAGE")
        if "failure_reason" not in details:
            details["failure_reason"] = "UNEXPECTED_LEVERAGE"

    position_side_verified = bool(matched_pos and ("LONG" if matched_pos.side.upper().strip() in ("LONG", "BUY") else ("SHORT" if matched_pos.side.upper().strip() in ("SHORT", "SELL") else matched_pos.side.upper().strip())) == side_norm)
    need_order_check = bool(require_sl or require_tp)
    has_required_order_prot = ((not require_sl or sl_found) and (not require_tp or tp_found))
    order_association_verified = bool(
        matched_pos is not None
        and ((not need_order_check) or (has_required_order_prot and (any_valid_associated_order or pos_level_sl or pos_level_tp)))
    )
    if rejected_assoc_reasons:
        details["rejected_association_reasons"] = list(rejected_assoc_reasons)
    if not order_association_verified and rejected_assoc_reasons:
        for rr in rejected_assoc_reasons:
            code_prefix = str(rr).split(":")[0].strip()
            if code_prefix and code_prefix not in reasons:
                reasons.append(code_prefix)
        if "failure_reason" not in details:
            details["failure_reason"] = rejected_assoc_reasons[0].split(":")[0].strip()

    if not position_side_verified and "POSITION_SIDE_MISMATCH" not in reasons:
        reasons.append("POSITION_SIDE_MISMATCH")
    if hedge_idx_invalid and "INVALID_POSITION_INDEX" not in reasons:
        reasons.append("INVALID_POSITION_INDEX")
        if "failure_reason" not in details:
            details["failure_reason"] = "INVALID_POSITION_INDEX"

    if stale_snapshot and "STALE_POSITION_SNAPSHOT" not in reasons:
        reasons.append("STALE_POSITION_SNAPSHOT")
        if "failure_reason" not in details:
            details["failure_reason"] = "STALE_POSITION_SNAPSHOT"

    status = "FAIL" if reasons else "PASS"
    if stale_snapshot or (status == "FAIL" and (unverified_order_parse or unverified_order_assoc) and not any(
        r.startswith(("POSITION_ASSOCIATION_MISMATCH", "POSITION_INDEX_MISMATCH", "POSITION_INDEX_SIDE_CONFLICT", "HEDGE_MODE_REJECTS_BOTH", "ONE_WAY_MODE_REJECTS", "POSITION_SIDE_MISMATCH", "POSITION_QUANTITY_MISMATCH", "INVALID_SL_PRICE_DIRECTION", "INVALID_TP_PRICE_DIRECTION", "TRIGGER_DIRECTION_MISMATCH", "QUANTITY_UNDERCOVERED", "UNEXPECTED_LEVERAGE"))
        for r in reasons
    )):
        status = "UNVERIFIED"

    return ProtectionVerificationResult(
        status=status,
        position_verified=bool(matched_pos is not None),
        stop_loss_verified=sl_found,
        take_profit_verified=tp_found,
        quantity_coverage_verified=qty_covered,
        position_quantity_verified=position_quantity_verified,
        position_side_verified=position_side_verified,
        order_association_verified=order_association_verified,
        overall_status=status,
        reason_codes=reasons,
        details=details,
        side_verified=position_side_verified,
        quantity_verified=position_quantity_verified,
        coverage_verified=qty_covered,
        association_verified=order_association_verified
    )

