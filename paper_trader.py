import json
import os
import time
from typing import Optional, List, Dict, Any, Union, Tuple
from datetime import datetime, timezone
import ccxt
import config
import multi_exchange_trader
import gemini_auditor
import signal_engine
import exchange_reconciliation

from exchange_reconciliation import (
    AtomicStateManager, CorruptedStateError, kill_switch,
    KillSwitchTrigger, Severity, PositionLifecycleState,
    IdempotentOrderManager, OrderIntent, durable_execution_manager,
    durable_protection_manager, ProtectionSubmissionStatus,
    get_environment_storage_path, ProtectionVerificationResult,
    ExecutionStatus, TradeStateCorruptedError, is_first_time_initialization,
    mark_environment_initialized, MarketPrecisionContext
)

TRADES_FILE = "paper_trades.json"
DATA_DIR = os.path.join(os.path.dirname(os.path.abspath(__file__)), "state")


def _resolve_trade_precision_context(
    exchange_name: str,
    symbol: str,
    market_type: str = "futures",
    environment: str = "testnet",
    account_id: str = "primary",
    trade_record: Optional[Dict[str, Any]] = None,
):
    """
    Phase 9.4 Sec 12: Giải mã & xác thực MarketPrecisionContext có thẩm quyền cho paper_trader.
    Ưu tiên client.market(symbol) trực tiếp; chỉ fallback sang precision_context đã xác minh trên trade_record.
    """
    prec_ctx, prec_err = multi_exchange_trader.resolve_authoritative_market_precision(
        exchange_name=exchange_name,
        symbol=symbol,
        market_type=market_type,
        environment=environment,
        account_id=account_id,
    )
    if prec_ctx is not None:
        return prec_ctx, None
    if isinstance(trade_record, dict) and isinstance(trade_record.get("precision_context"), dict):
        try:
            persisted_ctx = MarketPrecisionContext.from_dict(trade_record["precision_context"])
            ok_p, _ = persisted_ctx.validate_for(
                exchange_name, symbol, market_type=market_type, account_id=account_id, require_tick_and_step=True
            )
            if ok_p:
                return persisted_ctx, None
        except Exception:
            pass
    return None, prec_err or "AUTHORITATIVE_PRECISION_MISSING"

def get_current_trades_file(environment: Optional[str] = None) -> str:
    """Trả về đường dẫn file trades được cô lập theo môi trường thực thi"""
    if environment is not None:
        env = str(environment).lower().strip()
    elif getattr(config, "ENABLE_LIVE_TRADING", False):
        env = "live"
    elif getattr(config, "USE_TESTNET", False):
        env = "testnet"
    else:
        env = "paper"
    # Nếu TRADES_FILE được test hoặc caller chỉ định rõ đường dẫn tuyệt đối hoặc khác mặc định, ưu tiên dùng
    if TRADES_FILE != "paper_trades.json" and (os.path.isabs(TRADES_FILE) or "/" in TRADES_FILE or "\\" in TRADES_FILE):
        return TRADES_FILE
    return get_environment_storage_path(env, TRADES_FILE)


# Khởi tạo Singleton CCXT clients cho cả 2 sàn Binance & Bybit
_binance_client = ccxt.binance({'enableRateLimit': True})
_bybit_client = ccxt.bybit({'enableRateLimit': True})

def _get_exchange_client(exchange_name: str = 'binance'):
    name = (exchange_name or 'binance').lower().strip()
    return _bybit_client if name == 'bybit' else _binance_client

def get_live_exchange_price(symbol: str, exchange_name: str = 'binance') -> float:
    """Lấy giá thị trường hiện tại (ticker last) theo từng sàn"""
    try:
        client = _get_exchange_client(exchange_name)
        ticker = client.fetch_ticker(symbol)
        return float(ticker['last'])
    except Exception as e:
        print(f"❌ Lỗi lấy giá {symbol} trên {exchange_name}: {e}")
        return None

def load_trades():
    """
    Nạp dữ liệu trades an toàn qua AtomicStateManager.
    Nếu file bị hỏng hoặc rỗng bất thường -> Kích hoạt Kill Switch, raise TradeStateCorruptedError.
    Tuyệt đối không tự reset về [] làm mất lịch sử giao dịch!
    """
    target_file = get_current_trades_file()
    try:
        data = AtomicStateManager.safe_load_json(target_file, allow_missing=True)
        if not isinstance(data, list):
            raise TradeStateCorruptedError(f"Dữ liệu trong {target_file} không phải list (type: {type(data)})")
        return data
    except CorruptedStateError as cse:
        print(f"🚨 [CORRUPTED STATE GUARD]: {cse}")
        kill_switch.trigger_kill(
            trigger=KillSwitchTrigger.CORRUPTED_LOCAL_STATE,
            severity=Severity.CRITICAL,
            reason=str(cse),
            details={"file": target_file}
        )
        raise TradeStateCorruptedError(f"CRITICAL: Trade state bị hỏng tại {target_file}: {cse}") from cse


def save_trades(trades):
    """
    Lưu dữ liệu trades nguyên tử (Atomic Write) chống hỏng file khi crash giữa chừng.
    """
    target_file = get_current_trades_file()
    AtomicStateManager.atomic_save_json(target_file, trades, backup=True)


def save_trades_for_environment(trades, environment: str = "testnet"):
    """
    Lưu dữ liệu trades cho môi trường cụ thể (paper, testnet, live) và đánh dấu khởi tạo an toàn.
    """
    target_file = get_current_trades_file(environment)
    AtomicStateManager.atomic_save_json(target_file, trades, backup=True)
    mark_environment_initialized(environment, data_dir=DATA_DIR)


def reset_paper_trades() -> int:
    """
    Xóa sạch lịch sử giao dịch và reset số dư về ban đầu ($500/sàn).
    Tự động sao lưu dữ liệu cũ ra paper_trades_backup.json trước khi reset.
    Trả về số lượng lệnh đã reset.
    """
    trades = load_trades()
    backup_file = "paper_trades_backup.json"
    if os.path.exists(TRADES_FILE):
        try:
            with open(backup_file, 'w', encoding='utf-8') as f:
                json.dump(trades, f, ensure_ascii=False, indent=2)
        except Exception as e:
            print(f"⚠️ [Backup Error]: {e}")
    save_trades([])

    # Xóa file live csv nếu có
    live_csv = os.path.join(os.path.dirname(os.path.abspath(__file__)), "reports", "live_paper_trades.csv")
    if os.path.exists(live_csv):
        try:
            os.remove(live_csv)
        except Exception:
            pass

    return len(trades)

def get_current_paper_balance(exchange_name: str = None):
    """
    Tính số dư khả dụng thực tế của tài khoản Paper Trading:
    - Nếu truyền exchange_name ('binance' hoặc 'bybit'): Trả về số dư của sàn đó ($500 + Realized PnL sàn đó).
    - Nếu exchange_name = None: Trả về dict {'binance': ..., 'bybit': ..., 'total': ...}
    """
    trades = load_trades()
    initial_cap_per_ex = float(getattr(config, 'INITIAL_PAPER_BALANCE_PER_EXCHANGE', 500.0))

    if exchange_name:
        ex_name = exchange_name.lower().strip()
        realized_pnl = sum(
            float(t.get('pnl_usd', 0.0))
            for t in trades
            if t.get('exchange', 'binance').lower() == ex_name and str(t.get('status', '')).startswith('CLOSED')
        )
        return round(initial_cap_per_ex + realized_pnl, 2)

    # Tính toán cho cả 2 sàn
    bal_binance = initial_cap_per_ex + sum(
        float(t.get('pnl_usd', 0.0))
        for t in trades
        if t.get('exchange', 'binance').lower() == 'binance' and str(t.get('status', '')).startswith('CLOSED')
    )
    bal_bybit = initial_cap_per_ex + sum(
        float(t.get('pnl_usd', 0.0))
        for t in trades
        if t.get('exchange', 'binance').lower() == 'bybit' and str(t.get('status', '')).startswith('CLOSED')
    )

    return {
        "binance": round(bal_binance, 2),
        "bybit": round(bal_bybit, 2),
        "total": round(bal_binance + bal_bybit, 2)
    }

def is_symbol_in_cooldown(symbol: str, exchange_name: str = None) -> dict:
    """
    🛡️ GIÁP 3: MẠCH NGẮT CHUỖI THUA & THỜI GIAN HẠ NHIỆT (2-TIER COOLDOWN)
    - Tầng 1: Vừa dính 1 SL -> Tạm khóa 4h (SINGLE_SL_COOLDOWN_HOURS) để tránh bắt dao rơi spam re-entry.
    - Tầng 2: Dính 2 SL liên tiếp -> Tạm khóa 72h (COOLDOWN_HOURS) để bảo toàn vốn.
    """
    if not getattr(config, 'ENABLE_CONSECUTIVE_LOSS_COOLDOWN', True):
        return {"in_cooldown": False}

    trades = load_trades()
    closed_sym_trades = [
        t for t in trades 
        if t.get('symbol') == symbol 
        and (exchange_name is None or t.get('exchange', 'binance').lower() == exchange_name.lower())
        and t.get('status') in ['CLOSED_SL', 'CLOSED_TP', 'CLOSED_TP2', 'CLOSED_BE', 'CLOSED_TIMEOUT']
    ]
    if not closed_sym_trades:
        return {"in_cooldown": False}

    now_dt = datetime.now(timezone.utc)

    # 1. Kiểm tra Tầng 2: Dính 2 SL liên tiếp trong vòng 72h
    if len(closed_sym_trades) >= 2 and all(t.get('status') == 'CLOSED_SL' for t in closed_sym_trades[-2:]):
        try:
            last_closed_at = closed_sym_trades[-1].get('closed_at')
            if last_closed_at:
                clean_time_str = last_closed_at.replace(' UTC', '').strip()
                last_dt = datetime.strptime(clean_time_str, '%Y-%m-%d %H:%M:%S').replace(tzinfo=timezone.utc)
                hours_passed = (now_dt - last_dt).total_seconds() / 3600.0
                cooldown_limit = getattr(config, 'COOLDOWN_HOURS', 72)
                if hours_passed < cooldown_limit:
                    remaining_h = round(cooldown_limit - hours_passed, 1)
                    return {
                        "in_cooldown": True,
                        "remaining_hours": remaining_h,
                        "detail": f"🛡️ [GIÁP 3: MẠCH NGẮT 72H] {symbol} ({exchange_name or 'All'}) dính 2 SL liên tiếp. Tạm khóa còn {remaining_h}h."
                    }
        except Exception:
            pass

    # 2. Kiểm tra Tầng 1: Vừa dính 1 SL gần nhất -> Khóa tạm 4h hạ nhiệt
    single_limit = getattr(config, 'SINGLE_SL_COOLDOWN_HOURS', 4)
    if single_limit > 0 and closed_sym_trades[-1].get('status') == 'CLOSED_SL':
        try:
            last_closed_at = closed_sym_trades[-1].get('closed_at')
            if last_closed_at:
                clean_time_str = last_closed_at.replace(' UTC', '').strip()
                last_dt = datetime.strptime(clean_time_str, '%Y-%m-%d %H:%M:%S').replace(tzinfo=timezone.utc)
                hours_passed = (now_dt - last_dt).total_seconds() / 3600.0
                if hours_passed < single_limit:
                    remaining_h = round(single_limit - hours_passed, 1)
                    return {
                        "in_cooldown": True,
                        "remaining_hours": remaining_h,
                        "detail": f"🛡️ [GIÁP 3: HẠ NHIỆT 4H] {symbol} ({exchange_name or 'All'}) vừa dính SL. Tạm dừng {remaining_h}h tránh bắt dao rơi."
                    }
        except Exception:
            pass

    return {"in_cooldown": False}

def _promote_verified_protection_intents(
    trade_rec: Dict[str, Any],
    sl_res: Any,
    tp_res: Any,
    environment: str,
    sl_oid_fallback: Any = None,
    tp_oid_fallback: Any = None,
    stop_loss_verified: bool = True,
    take_profit_verified: bool = False,
) -> None:
    """Promote SL/TP ProtectionIntents strictly from ACCEPTED_UNVERIFIED/VERIFIED after verified exchange coverage (F-R5-1)."""
    prot_mgr = exchange_reconciliation.durable_protection_manager
    allowed_prev = (ProtectionSubmissionStatus.ACCEPTED_UNVERIFIED, ProtectionSubmissionStatus.VERIFIED)
    if isinstance(sl_res, dict) and sl_res.get("protection_intent_id") and stop_loss_verified:
        if sl_res.get("success") is not True:
            raise RuntimeError(f"SL_SUBMISSION_NOT_SUCCESS:{sl_res.get('status') or sl_res.get('reason_code')}")
        sl_oid_v = sl_res.get("order_id") or sl_oid_fallback
        upd_sl = prot_mgr.update_intent_status(
            protection_intent_id=sl_res["protection_intent_id"],
            status=ProtectionSubmissionStatus.VERIFIED,
            environment=environment,
            verification_status="VERIFIED",
            exchange_order_id=sl_oid_v,
            expected_status=allowed_prev,
        )
        if upd_sl is None:
            raise RuntimeError(f"SL_PROTECTION_INTENT_NOT_FOUND:{sl_res['protection_intent_id']}")
        trade_rec["active_sl_protection_intent_id"] = sl_res["protection_intent_id"]
        if sl_oid_v:
            trade_rec["active_sl_order_id"] = sl_oid_v

    if isinstance(tp_res, dict) and tp_res.get("protection_intent_id") and take_profit_verified:
        if tp_res.get("success") is not True:
            raise RuntimeError(f"TP_SUBMISSION_NOT_SUCCESS:{tp_res.get('status') or tp_res.get('reason_code')}")
        tp_oid_v = tp_res.get("order_id") or tp_oid_fallback
        upd_tp = prot_mgr.update_intent_status(
            protection_intent_id=tp_res["protection_intent_id"],
            status=ProtectionSubmissionStatus.VERIFIED,
            environment=environment,
            verification_status="VERIFIED",
            exchange_order_id=tp_oid_v,
            expected_status=allowed_prev,
        )
        if upd_tp is None:
            raise RuntimeError(f"TP_PROTECTION_INTENT_NOT_FOUND:{tp_res['protection_intent_id']}")


def _build_testnet_sl_replacement_kwargs(
    trade_rec: Dict[str, Any],
    ex_name: str,
    symbol: str,
    position_side: str,
    rem_qty: float,
    new_stop_price: float,
) -> Dict[str, Any]:
    """Prepare authoritative kwargs for multi_exchange_trader.replace_native_stop_loss (F-R5-5 / F-R5-6)."""
    trail_prec, _ = _resolve_trade_precision_context(
        ex_name, symbol,
        market_type=trade_rec.get("market_type", "futures"),
        environment=trade_rec.get("environment", "testnet"),
        account_id=trade_rec.get("account_id", "primary"),
        trade_record=trade_rec,
    )
    prot_subs = trade_rec.get("protection_submissions")
    sl_sub = (prot_subs.get("sl") if isinstance(prot_subs, dict) else None)
    ex_ords = trade_rec.get("exchange_orders")
    prev_prot_id = trade_rec.get("active_sl_protection_intent_id") or (sl_sub.get("protection_intent_id") if isinstance(sl_sub, dict) else None)
    prev_ex_oid = trade_rec.get("active_sl_order_id") or (ex_ords.get("sl") if isinstance(ex_ords, dict) else None)
    return {
        "exchange_name": ex_name,
        "symbol": symbol,
        "position_side": position_side,
        "quantity": rem_qty,
        "new_stop_price": new_stop_price,
        "previous_protection_intent_id": prev_prot_id,
        "previous_exchange_order_id": prev_ex_oid,
        "parent_intent_id": trade_rec.get("client_order_id") or trade_rec.get("id"),
        "market_type": "futures",
        "environment": trade_rec.get("environment", "testnet"),
        "account_id": trade_rec.get("account_id", "primary"),
        "position_index": trade_rec.get("position_index"),
        "position_mode": trade_rec.get("position_mode"),
        "tick_size": trail_prec.tick_size if trail_prec else None,
        "step_size": trail_prec.step_size if trail_prec else None,
        "precision_context": trail_prec.to_dict() if trail_prec else None,
        "require_precision": True,
    }


def _handle_testnet_sl_replacement_result(
    trade_rec: Dict[str, Any],
    rep_res: Any,
    ex_name: str,
    symbol: str,
    context_label: str,
) -> Tuple[bool, Optional[str]]:
    """
    Centralized fail-closed post-replacement handler for TP1 & EMA20 trailing (F-R5-5, F-R5-6).
    Never overwrites active_sl_* IDs when rep_res['success'] is not True.
    """
    if isinstance(rep_res, dict) and rep_res.get("success") is True:
        if rep_res.get("protection_intent_id"):
            trade_rec["active_sl_protection_intent_id"] = rep_res["protection_intent_id"]
        if rep_res.get("order_id"):
            trade_rec["active_sl_order_id"] = rep_res["order_id"]
        else:
            trade_rec.pop("active_sl_order_id", None)
        trade_rec["is_protected"] = True
        trade_rec["protection_status"] = "PROTECTED"
        trade_rec.pop("sl_replacement_error", None)
        return True, None

    err_rep = (rep_res.get("error") or rep_res.get("reason_code") or "SL_REPLACEMENT_FAILED") if isinstance(rep_res, dict) else "SL_REPLACEMENT_INVALID_RESULT"
    trade_rec["is_protected"] = False
    trade_rec["protection_status"] = "RECOVERY_REQUIRED"
    trade_rec["sl_replacement_error"] = str(err_rep)
    if isinstance(rep_res, dict):
        trade_rec["last_failed_replacement"] = {
            "replacement_id": rep_res.get("replacement_id"),
            "protection_intent_id": rep_res.get("protection_intent_id"),
            "order_id": rep_res.get("order_id"),
            "reason_code": rep_res.get("reason_code"),
            "error": err_rep,
        }
    kill_switch.trigger(
        trigger_code=KillSwitchTrigger.UNKNOWN_PROTECTION_STATE,
        severity=Severity.CRITICAL,
        reason=f"{context_label} SL replacement failed for {symbol} on {ex_name}: {err_rep}",
        details={"symbol": symbol, "exchange": ex_name, "rep_res": rep_res},
    )
    return False, str(err_rep)


def open_paper_trade(symbol: str, entry_price: float, sl_pct: float = None, tp_pct: float = None,
                      ai_score: int = 0, stop_loss: float = None, take_profit: float = None,
                      take_profit_1: float = None, take_profit_2: float = None,
                      tp1_pct: float = None, tp2_pct: float = None,
                      tp1_share: float = None, tp2_share: float = None,
                      macro_regime: str = None, fng_summary: str = None, ai_reasoning: str = None,
                      strategy_type: str = "SNIPER_TREND", strategy_desc: str = None,
                      exchange_name: str = 'binance', side: str = None):
    """
    Mở một lệnh mua/bán khống mô phỏng mới theo chuẩn DUAL Regime và Position Sizing Động cho từng sàn (Binance / Bybit).
    """
    ex_name = (exchange_name or 'binance').lower().strip()

    # 🛡️ GLOBAL KILL SWITCH CHECK (CHẶN TOÀN BỘ LỆNH MỞ MỚI NẾU HỆ THỐNG HALTED)
    if not kill_switch.is_trading_allowed():
        print(f"   └─ ⛔ [GLOBAL KILL SWITCH BLOCKED - {ex_name.upper()}]: Giao dịch đang bị tạm dừng ({kill_switch.state.value}).")
        return None

    trades = load_trades()

    # Kiểm tra xem coin này đã có lệnh nào đang chạy trên sàn này chưa
    for t in trades:
        if t['symbol'] == symbol and t.get('exchange', 'binance').lower() == ex_name and t['status'] == 'OPEN':
            return None

    # Lấy giá thực tế của sàn tương ứng nếu có
    actual_entry_price = entry_price
    live_price = get_live_exchange_price(symbol, ex_name)
    if live_price and live_price > 0:
        actual_entry_price = live_price

    is_short = (side in ("SHORT", "SELL")) or (strategy_type == "FUTURES_SHORT")
    trade_side = "SHORT" if is_short else "LONG"

    # Tính toán lại các mốc TP/SL theo giá vào lệnh thực tế của sàn
    if is_short:
        if sl_pct is not None:
            calculated_sl = actual_entry_price * (1.0 + (sl_pct / 100.0 if sl_pct > 1.0 else sl_pct))
        else:
            calculated_sl = stop_loss if stop_loss is not None else actual_entry_price * 1.02

        if tp2_pct is not None:
            calculated_tp2 = actual_entry_price * (1.0 - (tp2_pct / 100.0 if tp2_pct > 1.0 else tp2_pct))
        else:
            calculated_tp2 = take_profit_2 if take_profit_2 is not None else (take_profit if take_profit is not None else actual_entry_price * 0.94)

        if tp1_pct is not None:
            calculated_tp1 = actual_entry_price * (1.0 - (tp1_pct / 100.0 if tp1_pct > 1.0 else tp1_pct))
        else:
            calculated_tp1 = take_profit_1 if take_profit_1 is not None else actual_entry_price - (actual_entry_price - calculated_tp2) * 0.5

        actual_sl_pct = (calculated_sl - actual_entry_price) / actual_entry_price * 100.0
        actual_tp1_pct = (actual_entry_price - calculated_tp1) / actual_entry_price * 100.0
        actual_tp2_pct = (actual_entry_price - calculated_tp2) / actual_entry_price * 100.0
        sl_decimal = (calculated_sl - actual_entry_price) / actual_entry_price if actual_entry_price > 0 else 0.02
    else:
        if sl_pct is not None:
            calculated_sl = actual_entry_price * (1.0 - (sl_pct / 100.0 if sl_pct > 1.0 else sl_pct))
        else:
            calculated_sl = stop_loss if stop_loss is not None else actual_entry_price * 0.98

        if tp2_pct is not None:
            calculated_tp2 = actual_entry_price * (1.0 + (tp2_pct / 100.0 if tp2_pct > 1.0 else tp2_pct))
        else:
            calculated_tp2 = take_profit_2 if take_profit_2 is not None else (take_profit if take_profit is not None else actual_entry_price * 1.06)

        if tp1_pct is not None:
            calculated_tp1 = actual_entry_price * (1.0 + (tp1_pct / 100.0 if tp1_pct > 1.0 else tp1_pct))
        else:
            calculated_tp1 = take_profit_1 if take_profit_1 is not None else (calculated_tp2 if strategy_type == "SIDEWAY_RANGE" else actual_entry_price + (calculated_tp2 - actual_entry_price) * 0.35)

        actual_sl_pct = (actual_entry_price - calculated_sl) / actual_entry_price * 100.0
        actual_tp1_pct = (calculated_tp1 - actual_entry_price) / actual_entry_price * 100.0
        actual_tp2_pct = (calculated_tp2 - actual_entry_price) / actual_entry_price * 100.0
        sl_decimal = (actual_entry_price - calculated_sl) / actual_entry_price if actual_entry_price > 0 else 0.02

    # Tính toán Position Sizing dựa trên số dư riêng của sàn đó
    current_bal = get_current_paper_balance(ex_name)
    sizing_info = config.calculate_position_size(current_bal, sl_decimal)
    position_size_usdt = sizing_info["position_size_usdt"]

    # 🛡️ PORTFOLIO RISK ENGINE GATE CHECK (LỚP BẢO VỆ DANH MỤC TOÀN CỤC TRƯỚC KHI MỞ VỊ THẾ)
    try:
        import portfolio_risk_engine
        global_state = portfolio_risk_engine.build_global_portfolio_state()
        risk_dec = portfolio_risk_engine.can_open_trade(
            signal={
                "symbol": symbol,
                "side": trade_side,
                "strategy_type": strategy_type,
                "entry_price": actual_entry_price,
                "stop_loss": calculated_sl,
                "position_size_usdt": position_size_usdt,
                "exchange": ex_name,
            },
            global_portfolio_state=global_state
        )
        if not risk_dec.allowed:
            print(f"   └─ ⛔ [PORTFOLIO RISK REJECT - {ex_name.upper()}]: [{risk_dec.reason_code}] {risk_dec.reason}")
            return None
    except Exception as e:
        print(f"   └─ 🚨 [CRITICAL RISK ENGINE FAILURE - {ex_name.upper()}]: {e}. UNKNOWN RISK = REJECT TRADE (FAIL-CLOSED).")
        try:
            import telegram_commander
            if hasattr(telegram_commander, 'reply_telegram') and config.TELEGRAM_CHAT_ID:
                telegram_commander.reply_telegram(
                    config.TELEGRAM_CHAT_ID,
                    f"🚨 *RISK ENGINE FAILURE*\nNew orders blocked for `{symbol}` on `{ex_name}`\nReason: `{e}`"
                )
        except Exception:
            pass
        return None

    trade_id = f"{ex_name.upper()}_{symbol.replace('/', '_')}_{int(time.time())}"
    opened_at = datetime.now(timezone.utc).strftime('%Y-%m-%d %H:%M:%S UTC')

    # Đặt lệnh thực tế lên sàn và xác minh bảo vệ Native SL/TP (nếu bật USE_TESTNET)
    exchange_orders = {}
    is_protected = True
    protection_details = {"mode": "PAPER_MODE", "sl_found": True, "tp_found": True}
    client_order_id = IdempotentOrderManager.generate_client_order_id(exchange=ex_name, symbol=symbol, side=trade_side)

    if getattr(config, "USE_TESTNET", False):
        mtype = "futures"  # Futures cho Short & Long có đòn bẩy/native protection
        entry_side = "SELL" if is_short else "BUY"
        close_side = "BUY" if is_short else "SELL"
        raw_qty = position_size_usdt / actual_entry_price

        # BƯỚC 1: LƯU ORDER INTENT XUỐNG ĐĨA BỀN VỮNG TRƯỚC KHI GỬI LỆNH LÊN NETWORK
        intent = OrderIntent(
            client_order_id=client_order_id,
            exchange=ex_name,
            environment="testnet",
            market_type=mtype,
            symbol=symbol,
            side=entry_side,
            quantity=raw_qty,
            strategy=strategy_desc or strategy_type,
            price_hint=actual_entry_price,
            stop_loss=calculated_sl,
            take_profit=calculated_tp1,
            state=PositionLifecycleState.ORDER_SUBMITTED.value
        )
        durable_execution_manager.record_intent(intent)

        # BƯỚC 2: Thực thi lệnh Entry có idempotency & clientOrderId
        exec_res = multi_exchange_trader.execute_single_exchange_order(
            exchange_name=ex_name,
            symbol=symbol,
            side=entry_side,
            amount=raw_qty,
            market_type=mtype,
            price_hint=actual_entry_price,
            environment="testnet",
            client_order_id=client_order_id
        )

        if not exec_res.get("success"):
            exec_status = exec_res.get("execution_status")
            reason = exec_res.get("reason_code", "")
            err_str = str(exec_res.get("error", "")).lower()

            is_confirmed_terminal = (
                exec_status in (ExecutionStatus.CONFIRMED_REJECTED.value, ExecutionStatus.CONFIRMED_CANCELED.value)
                or reason in ("UNSUPPORTED_MARKET_TYPE", "PAPER_MODE_EXECUTION_BLOCKED", "AMBIGUOUS_EXECUTION_ENVIRONMENT", "LIVE_TRADING_DISABLED", "KILL_SWITCH_BLOCKED")
                or exec_res.get("kill_switch_blocked") is True
            )

            if not is_confirmed_terminal:
                print(f"⚠️ [{ex_name.upper()} UNKNOWN EXECUTION]: {exec_res.get('error')}. Chuyển intent sang EXECUTION_UNKNOWN.")
                durable_execution_manager.update_intent_state(
                    client_order_id=client_order_id,
                    state=PositionLifecycleState.EXECUTION_UNKNOWN,
                    error=exec_res.get('error')
                )
                kill_switch.trigger(
                    trigger_code=KillSwitchTrigger.DUPLICATE_ORDER,
                    severity=Severity.CRITICAL,
                    reason=f"Unknown order execution on {ex_name} ({client_order_id}): {exec_res.get('error')}. Preserving intent in EXECUTION_UNKNOWN.",
                    details={"client_order_id": client_order_id, "symbol": symbol, "exchange": ex_name}
                )
                return None
            else:
                print(f"❌ [{ex_name.upper()} ORDER REJECTED]: {exec_res.get('error')}")
                durable_execution_manager.update_intent_state(
                    client_order_id=client_order_id,
                    state=PositionLifecycleState.CLOSED,
                    error=exec_res.get('error')
                )
                return None

        filled_qty = float(exec_res.get("filled_amount", raw_qty) or exec_res.get("filled_quantity", raw_qty) or 0.0)
        if filled_qty <= 0:
            exec_status = exec_res.get("execution_status")
            if exec_status in (ExecutionStatus.CONFIRMED_REJECTED.value, ExecutionStatus.CONFIRMED_CANCELED.value):
                terminal_state = PositionLifecycleState.CLOSED
            else:
                terminal_state = PositionLifecycleState.EXECUTION_UNKNOWN
                kill_switch.trigger(
                    trigger_code=KillSwitchTrigger.DUPLICATE_ORDER,
                    severity=Severity.CRITICAL,
                    reason=f"Zero fill on non-terminal order {ex_name} ({client_order_id})",
                    details={"client_order_id": client_order_id, "symbol": symbol, "exchange": ex_name}
                )
            print(f"❌ [{ex_name.upper()} ZERO FILL]: Lệnh không khớp khối lượng ({terminal_state}).")
            durable_execution_manager.update_intent_state(
                client_order_id=client_order_id,
                state=terminal_state,
                error="Zero fill"
            )
            return None


        actual_entry_price = float(exec_res.get("average_price", actual_entry_price) or actual_entry_price)
        position_size_usdt = round(filled_qty * actual_entry_price, 2)
        exchange_orders["entry"] = exec_res.get("order_id")

        # BƯỚC 3: NGUYÊN TẮC VÀNG — LƯU VỊ THẾ KHỚP XUỐNG ĐĨA TRƯỚC KHI ĐẶT PROTECTION
        # Tuyệt đối không để vị thế bị quên lãng nếu bước sau bị crash/lỗi!
        new_trade = {
            "id": trade_id,
            "client_order_id": client_order_id,
            "exchange": ex_name,
            "environment": "testnet",
            "symbol": symbol,
            "side": trade_side,
            "strategy_type": strategy_type,
            "strategy_desc": strategy_desc or ("📉 FUTURES SHORT" if is_short else ("🎯 SNIPER TREND" if strategy_type == "SNIPER_TREND" else "📦 SIDEWAY RANGE")),
            "position_size_usdt": position_size_usdt,
            "risk_usd": sizing_info["risk_usd"],
            "risk_pct": sizing_info["risk_pct"],
            "sizing_mode": sizing_info["mode"],
            "account_balance_at_entry": current_bal,
            "entry_price": round(actual_entry_price, 4),
            "initial_sl": round(calculated_sl, 4),
            "stop_loss": round(calculated_sl, 4),
            "take_profit_1": round(calculated_tp1, 4),
            "take_profit_2": round(calculated_tp2, 4),
            "take_profit": round(calculated_tp2, 4),
            "sl_pct": round(actual_sl_pct, 2),
            "tp1_pct": round(actual_tp1_pct, 2),
            "tp2_pct": round(actual_tp2_pct, 2),
            "tp_pct": round(actual_tp2_pct, 2),
            "tp1_share": tp1_share if tp1_share is not None else getattr(config, 'TP1_SHARE', 0.35),
            "tp2_share": tp2_share if tp2_share is not None else getattr(config, 'TP2_SHARE', 0.65),
            "tp1_hit": False,
            "tp1_hit_at": None,
            "ai_score": ai_score,
            "macro_regime": macro_regime or "N/A",
            "fng_summary": fng_summary or "N/A",
            "ai_reasoning": ai_reasoning or "N/A",
            "status": PositionLifecycleState.FILLED_UNPROTECTED.value,
            "is_protected": False,
            "protection_status": "FILLED_UNPROTECTED",
            "protection_details": protection_details,
            "opened_at": opened_at,
            "exchange_orders": exchange_orders
        }
        trades.append(new_trade)
        save_trades(trades) # ĐÃ LƯU BỀN VỮNG XUỐNG ĐĨA!

        durable_execution_manager.update_intent_state(
            client_order_id=client_order_id,
            state=PositionLifecycleState.FILLED_UNPROTECTED,
            exchange_order_id=exec_res.get("order_id"),
            filled_quantity=filled_qty,
            average_price=actual_entry_price
        )

        # BƯỚC 4: Giải mã & xác thực Position Mode và Authoritative Market Precision trước khi đặt SL/TP (ADJ-3)
        mode_ctx = multi_exchange_trader.resolve_authoritative_position_mode(
            exchange_name=ex_name,
            market_type=mtype,
            environment="testnet",
            account_id="primary",
        )
        if not mode_ctx.is_authoritative or mode_ctx.mode not in ("hedge", "one_way"):
            err_pm = f"Authoritative position mode unavailable for {ex_name}/{symbol}: {mode_ctx.error}"
            new_trade["status"] = PositionLifecycleState.RECOVERY_REQUIRED.value
            new_trade["is_protected"] = False
            new_trade["protection_status"] = "RECOVERY_REQUIRED"
            new_trade["position_mode"] = "unknown"
            new_trade["protection_details"] = {"failure_reason": "UNKNOWN_POSITION_MODE", "error": err_pm}
            save_trades(trades)
            durable_execution_manager.update_intent_state(
                client_order_id=client_order_id,
                state=PositionLifecycleState.RECOVERY_REQUIRED,
                environment="testnet",
                error=err_pm,
            )
            kill_switch.trigger(
                trigger_code=KillSwitchTrigger.UNKNOWN_PROTECTION_STATE,
                severity=Severity.CRITICAL,
                reason=err_pm,
                details={"symbol": symbol, "exchange": ex_name, "client_order_id": client_order_id},
            )
            return new_trade

        resolved_pos_mode = mode_ctx.mode
        resolved_pos_idx = (
            (1 if trade_side in ("LONG", "BUY") else 2) if resolved_pos_mode == "hedge" else 0
        ) if ex_name == "bybit" else None
        new_trade["position_mode"] = resolved_pos_mode
        new_trade["position_index"] = resolved_pos_idx

        prec_ctx, prec_err = _resolve_trade_precision_context(
            ex_name, symbol, market_type=mtype, environment="testnet", account_id="primary", trade_record=new_trade
        )
        if prec_ctx is not None:
            new_trade["precision_context"] = prec_ctx.to_dict()
        elif prec_err:
            new_trade["precision_error"] = prec_err

        require_sl = getattr(config, "REQUIRE_NATIVE_EXCHANGE_SL", True)
        sl_res = {}
        sl_unknown = False
        if require_sl:
            try:
                sl_res = multi_exchange_trader.place_native_stop_loss(
                    exchange_name=ex_name,
                    symbol=symbol,
                    position_side=trade_side,
                    quantity=filled_qty,
                    stop_price=calculated_sl,
                    market_type=mtype,
                    environment="testnet",
                    account_id="primary",
                    parent_intent_id=client_order_id,
                    position_mode=resolved_pos_mode,
                    position_index=resolved_pos_idx,
                    tick_size=prec_ctx.tick_size if prec_ctx else None,
                    step_size=prec_ctx.step_size if prec_ctx else None,
                    precision_context=prec_ctx.to_dict() if prec_ctx else None,
                    require_precision=True,
                )
                if sl_res.get("success"):
                    exchange_orders["sl"] = sl_res.get("order_id")
                if sl_res.get("unknown_state"):
                    sl_unknown = True
            except Exception as sl_exc:
                sl_unknown = True
                sl_res = {
                    "success": False,
                    "status": ProtectionSubmissionStatus.SUBMISSION_UNKNOWN.value,
                    "unknown_state": True,
                    "error": f"{type(sl_exc).__name__}: {sl_exc}",
                    "reason_code": "NATIVE_SL_EXCEPTION",
                }

        # BƯỚC 5: Đặt Native Take Profit (Độc lập trạng thái với SL)
        require_tp = getattr(config, "REQUIRE_NATIVE_EXCHANGE_TP", True)
        tp_res = {}
        tp_unknown = False
        if require_tp:
            tp_share_val = tp1_share if tp1_share is not None else getattr(config, 'TP1_SHARE', 0.35)
            tp_qty = round(filled_qty * (1.0 if strategy_type == "SIDEWAY_RANGE" else tp_share_val), 6)
            tp_target_price = calculated_tp2 if strategy_type == "SIDEWAY_RANGE" else calculated_tp1
            try:
                tp_res = multi_exchange_trader.place_native_take_profit(
                    exchange_name=ex_name,
                    symbol=symbol,
                    position_side=trade_side,
                    quantity=tp_qty,
                    take_profit_price=tp_target_price,
                    market_type=mtype,
                    environment="testnet",
                    account_id="primary",
                    parent_intent_id=client_order_id,
                    position_mode=resolved_pos_mode,
                    position_index=resolved_pos_idx,
                    tick_size=prec_ctx.tick_size if prec_ctx else None,
                    step_size=prec_ctx.step_size if prec_ctx else None,
                    precision_context=prec_ctx.to_dict() if prec_ctx else None,
                    require_precision=True,
                )
                if tp_res.get("success"):
                    exchange_orders["tp"] = tp_res.get("order_id")
                if tp_res.get("unknown_state"):
                    tp_unknown = True
            except Exception as tp_exc:
                tp_unknown = True
                tp_res = {
                    "success": False,
                    "status": ProtectionSubmissionStatus.SUBMISSION_UNKNOWN.value,
                    "unknown_state": True,
                    "error": f"{type(tp_exc).__name__}: {tp_exc}",
                    "reason_code": "NATIVE_TP_EXCEPTION",
                }

        new_trade["status"] = PositionLifecycleState.PROTECTION_PENDING.value
        new_trade["protection_submissions"] = {
            "sl": {"status": sl_res.get("status"), "client_order_id": sl_res.get("client_order_id"), "protection_intent_id": sl_res.get("protection_intent_id")},
            "tp": {"status": tp_res.get("status"), "client_order_id": tp_res.get("client_order_id"), "protection_intent_id": tp_res.get("protection_intent_id")},
        }
        save_trades(trades)

        # BƯỚC 6: Xác minh Native Protection trực tiếp từ sàn (CẤM retry mù nếu submission unknown hoặc fetch fail)
        try:
            prot_res = multi_exchange_trader.verify_position_protection(
                exchange_name=ex_name,
                symbol=symbol,
                expected_side=trade_side,
                expected_quantity=filled_qty,
                require_sl=require_sl,
                require_tp=require_tp,
                market_type=mtype,
                environment="testnet",
                account_id="primary",
                expected_entry_price=actual_entry_price,
                step_size=prec_ctx.step_size if prec_ctx else None,
                position_mode=new_trade.get("position_mode"),
                position_index=new_trade.get("position_index"),
            )
        except Exception as v_exc:
            prot_res = ProtectionVerificationResult(
                status="UNVERIFIED",
                position_verified=False,
                stop_loss_verified=False,
                take_profit_verified=False,
                quantity_coverage_verified=False,
                reason_codes=["PROTECTION_VERIFY_EXCEPTION"],
                details={"error": f"{type(v_exc).__name__}: {v_exc}", "sl_found": False, "tp_found": False},
            )
        sl_ok_sub = (not require_sl) or bool(sl_res.get("success"))
        tp_ok_sub = (not require_tp) or bool(tp_res.get("success"))
        is_protected = prot_res.is_protected and (not sl_unknown) and (not tp_unknown) and sl_ok_sub and tp_ok_sub
        protection_details = prot_res.details

        if not is_protected:
            print(f"🚨 [{ex_name.upper()} PROTECTION VERIFICATION FAILED]: {protection_details}")
            # CHỐT CHẶN BỀN VỮNG (Phase 9.1): CẤM đặt lại SL mù khi chưa đối soát sàn!
            # Giữ lại bản ghi vị thế trên đĩa với trạng thái RECOVERY_REQUIRED để StartupRecovery đối soát.
            new_trade["status"] = PositionLifecycleState.RECOVERY_REQUIRED.value
            new_trade["is_protected"] = False
            new_trade["protection_status"] = "RECOVERY_REQUIRED"
            new_trade["protection_details"] = protection_details
            save_trades(trades)

            durable_execution_manager.update_intent_state(
                client_order_id=client_order_id,
                state=PositionLifecycleState.RECOVERY_REQUIRED,
                environment="testnet",
                error=str(prot_res.reason_codes)
            )

            kill_switch.trigger(
                trigger_code=(
                    KillSwitchTrigger.UNKNOWN_PROTECTION_STATE
                    if (sl_unknown or tp_unknown)
                    else (KillSwitchTrigger.MISSING_SL if not protection_details.get("sl_found") else KillSwitchTrigger.MISSING_TP)
                ),
                severity=Severity.CRITICAL,
                reason=f"Position opened on {ex_name} without verified native protection: {protection_details}",
                details={"symbol": symbol, "exchange": ex_name, "protection": protection_details}
            )
            return new_trade

        # Nếu xác minh thành công -> Cập nhật ProtectionIntent sang VERIFIED trước khi đánh dấu PROTECTED (F-R4-2 / F-R5-1 / F-R5-2)
        try:
            _promote_verified_protection_intents(
                trade_rec=new_trade,
                sl_res=sl_res,
                tp_res=tp_res,
                environment="testnet",
                sl_oid_fallback=exchange_orders.get("sl"),
                tp_oid_fallback=exchange_orders.get("tp"),
                stop_loss_verified=bool(prot_res.stop_loss_verified),
                take_profit_verified=bool(prot_res.take_profit_verified),
            )
        except Exception as promo_err:
            new_trade["status"] = PositionLifecycleState.RECOVERY_REQUIRED.value
            new_trade["is_protected"] = False
            new_trade["protection_status"] = "RECOVERY_REQUIRED"
            new_trade["protection_details"] = {
                **(protection_details if isinstance(protection_details, dict) else {}),
                "intent_promotion_error": str(promo_err),
            }
            save_trades(trades)
            durable_execution_manager.update_intent_state(
                client_order_id=client_order_id,
                state=PositionLifecycleState.RECOVERY_REQUIRED,
                environment="testnet",
                error=str(promo_err),
            )
            kill_switch.trigger(
                trigger_code=KillSwitchTrigger.UNKNOWN_PROTECTION_STATE,
                severity=Severity.CRITICAL,
                reason=f"ProtectionIntent promotion failed for {symbol} on {ex_name}: {promo_err}",
                details={"symbol": symbol, "exchange": ex_name, "error": str(promo_err)},
            )
            return new_trade

        new_trade["status"] = "OPEN"
        new_trade["is_protected"] = True
        new_trade["protection_status"] = "PROTECTED"
        new_trade["protection_details"] = protection_details
        save_trades(trades)
        durable_execution_manager.update_intent_state(
            client_order_id=client_order_id,
            state=PositionLifecycleState.PROTECTED,
            environment="testnet",
        )
        return new_trade

    else:
        # Chế độ Paper Trading thuần túy (Mô phỏng 100%, không gửi lệnh sàn)
        new_trade = {
            "id": trade_id,
            "client_order_id": client_order_id,
            "exchange": ex_name,
            "mode": "PAPER",
            "environment": "paper",
            "is_paper": True,
            "symbol": symbol,
            "side": trade_side,
            "strategy_type": strategy_type,
            "strategy_desc": strategy_desc or ("📉 FUTURES SHORT" if is_short else ("🎯 SNIPER TREND" if strategy_type == "SNIPER_TREND" else "📦 SIDEWAY RANGE")),
            "position_size_usdt": position_size_usdt,
            "risk_usd": sizing_info["risk_usd"],
            "risk_pct": sizing_info["risk_pct"],
            "sizing_mode": sizing_info["mode"],
            "account_balance_at_entry": current_bal,
            "entry_price": round(actual_entry_price, 4),
            "initial_sl": round(calculated_sl, 4),
            "stop_loss": round(calculated_sl, 4),
            "take_profit_1": round(calculated_tp1, 4),
            "take_profit_2": round(calculated_tp2, 4),
            "take_profit": round(calculated_tp2, 4),
            "sl_pct": round(actual_sl_pct, 2),
            "tp1_pct": round(actual_tp1_pct, 2),
            "tp2_pct": round(actual_tp2_pct, 2),
            "tp_pct": round(actual_tp2_pct, 2),
            "tp1_share": tp1_share if tp1_share is not None else getattr(config, 'TP1_SHARE', 0.35),
            "tp2_share": tp2_share if tp2_share is not None else getattr(config, 'TP2_SHARE', 0.65),
            "tp1_hit": False,
            "tp1_hit_at": None,
            "ai_score": ai_score,
            "macro_regime": macro_regime or "N/A",
            "fng_summary": fng_summary or "N/A",
            "ai_reasoning": ai_reasoning or "N/A",
            "status": "OPEN",
            "is_protected": True,
            "protection_status": "PROTECTED",
            "protection_details": protection_details,
            "opened_at": opened_at,
            "exchange_orders": exchange_orders
        }
        trades.append(new_trade)
        save_trades(trades)
        return new_trade


def load_trades_for_environment(environment: str = "testnet") -> List[Dict[str, Any]]:
    """Tải danh sách trades cho môi trường cụ thể an toàn qua AtomicStateManager (Fail-Closed)"""
    target_file = get_current_trades_file(environment)
    if not os.path.exists(target_file):
        if is_first_time_initialization(environment, data_dir=DATA_DIR):
            mark_environment_initialized(environment, data_dir=DATA_DIR)
            return []
        err_msg = f"STATE_MISSING: File {target_file} bị thiếu trong môi trường đã khởi tạo!"
        kill_switch.trigger_kill(
            trigger=KillSwitchTrigger.CORRUPTED_LOCAL_STATE,
            severity=Severity.CRITICAL,
            reason=err_msg,
            details={"file": target_file}
        )
        raise TradeStateCorruptedError(err_msg)

    try:
        data = AtomicStateManager.safe_load_json(target_file, allow_missing=False)
        if not isinstance(data, list):
            raise TradeStateCorruptedError(f"Dữ liệu trades {target_file} không phải list (type: {type(data)})")
        mark_environment_initialized(environment, data_dir=DATA_DIR)
        return data
    except CorruptedStateError as cse:
        kill_switch.trigger_kill(
            trigger=KillSwitchTrigger.CORRUPTED_LOCAL_STATE,
            severity=Severity.CRITICAL,
            reason=f"File trades bị hỏng tại {target_file}: {cse}",
            details={"file": target_file}
        )
        raise TradeStateCorruptedError(f"CRITICAL: File trades bị hỏng tại {target_file}: {cse}") from cse


def execute_live_exchange_trade(
    exchange_name: str,
    symbol: str,
    side: str,
    quantity: float,
    stop_loss: float,
    take_profit: Optional[float] = None,
    strategy_name: str = "LONG_TREND",
    environment: str = "testnet",
    account_id: str = "primary",
    entry_price_hint: Optional[float] = None,
    position_mode: Optional[str] = None,
    position_index: Optional[int] = None,
) -> Optional[Dict[str, Any]]:
    """
    Thực thi giao dịch sàn thật / testnet tuân thủ nghiêm ngặt Durable Lifecycle:
      INTENT_CREATED -> ORDER_SUBMITTED -> FILLED_UNPROTECTED (lưu đĩa) -> PROTECTION -> PROTECTED / RECOVERY_REQUIRED
    """
    ex_name = exchange_name.lower().strip()
    side_norm = side.upper().strip()
    entry_side = "SELL" if side_norm in ("SHORT", "SELL") else "BUY"
    client_order_id = IdempotentOrderManager.generate_client_order_id(exchange=ex_name, symbol=symbol, side=entry_side)

    # 1. BƯỚC 1: LƯU ORDER INTENT XUỐNG ĐĨA BỀN VỮNG TRƯỚC KHI GỬI LỆNH LÊN NETWORK
    intent = OrderIntent(
        client_order_id=client_order_id,
        exchange=ex_name,
        environment=environment,
        market_type="futures",
        symbol=symbol,
        side=entry_side,
        quantity=quantity,
        strategy=strategy_name,
        price_hint=entry_price_hint,
        stop_loss=stop_loss,
        take_profit=take_profit,
        state=PositionLifecycleState.ORDER_SUBMITTED.value
    )
    durable_execution_manager.record_intent(intent)

    # 2. BƯỚC 2: Thực thi lệnh Entry có idempotency & clientOrderId
    exec_res = multi_exchange_trader.execute_single_exchange_order(
        exchange_name=ex_name,
        symbol=symbol,
        side=entry_side,
        amount=quantity,
        market_type="futures",
        price_hint=entry_price_hint,
        environment=environment,
        account_id=account_id,
        client_order_id=client_order_id
    )

    if not exec_res.get("success"):
        exec_status = exec_res.get("execution_status")
        reason = exec_res.get("reason_code", "")
        err_str = str(exec_res.get("error", "")).lower()

        is_confirmed_terminal = (
            exec_status in (ExecutionStatus.CONFIRMED_REJECTED.value, ExecutionStatus.CONFIRMED_CANCELED.value)
            or reason in ("UNSUPPORTED_MARKET_TYPE", "PAPER_MODE_EXECUTION_BLOCKED", "AMBIGUOUS_EXECUTION_ENVIRONMENT", "LIVE_TRADING_DISABLED", "KILL_SWITCH_BLOCKED")
            or exec_res.get("kill_switch_blocked") is True
        )

        if not is_confirmed_terminal:
            # TRẠNG THÁI KHÔNG XÁC ĐỊNH: Bắt buộc chuyển sang EXECUTION_UNKNOWN, không đánh dấu CLOSED
            durable_execution_manager.update_intent_state(
                client_order_id=client_order_id,
                state=PositionLifecycleState.EXECUTION_UNKNOWN,
                environment=environment,
                error=exec_res.get('error')
            )
            kill_switch.trigger(
                trigger_code=KillSwitchTrigger.DUPLICATE_ORDER,
                severity=Severity.CRITICAL,
                reason=f"Unknown order execution on {ex_name} ({client_order_id}): {exec_res.get('error')}. Preserving intent in EXECUTION_UNKNOWN.",
                details={"client_order_id": client_order_id, "symbol": symbol, "exchange": ex_name}
            )
            return None
        else:
            # Xác nhận từ chối dứt khoát
            durable_execution_manager.update_intent_state(
                client_order_id=client_order_id,
                state=PositionLifecycleState.CLOSED,
                environment=environment,
                error=exec_res.get('error')
            )
            return None

    filled_qty = float(exec_res.get("filled_amount", quantity) or exec_res.get("filled_quantity", quantity) or 0.0)
    actual_entry_price = float(exec_res.get("average_price", entry_price_hint or 0.0) or (entry_price_hint or 0.0))
    trade_id = f"{ex_name.upper()}_{symbol.replace('/', '_')}_{int(time.time())}"
    opened_at = datetime.now(timezone.utc).strftime('%Y-%m-%d %H:%M:%S UTC')

    mode_ctx = multi_exchange_trader.resolve_authoritative_position_mode(
        exchange_name=ex_name,
        market_type="futures",
        environment=environment,
        account_id=account_id,
        supplied_mode=position_mode,
    )
    resolved_pos_mode = mode_ctx.mode if (mode_ctx.is_authoritative and mode_ctx.mode in ("hedge", "one_way")) else "unknown"
    resolved_pos_idx = position_index if ex_name != "binance" else None
    if ex_name == "bybit" and resolved_pos_idx is None and resolved_pos_mode in ("hedge", "one_way"):
        resolved_pos_idx = (1 if side_norm in ("LONG", "BUY") else 2) if resolved_pos_mode == "hedge" else 0

    # 3. BƯỚC 3: NGUYÊN TẮC VÀNG — LƯU VỊ THẾ KHỚP XUỐNG ĐĨA TRƯỚC KHI ĐẶT PROTECTION
    trade_record = {
        "id": trade_id,
        "client_order_id": client_order_id,
        "exchange_order_id": exec_res.get("order_id"),
        "exchange": ex_name,
        "environment": environment,
        "symbol": symbol,
        "side": side_norm,
        "position_mode": resolved_pos_mode,
        "position_index": resolved_pos_idx,
        "quantity": filled_qty,
        "entry_price": actual_entry_price,
        "stop_loss": stop_loss,
        "take_profit": take_profit,
        "strategy": strategy_name,
        "status": "OPEN",
        "lifecycle_state": PositionLifecycleState.FILLED_UNPROTECTED.value,
        "is_protected": False,
        "opened_at": opened_at
    }

    trades_file = get_current_trades_file(environment)
    trades = []
    if os.path.exists(trades_file):
        try:
            data = AtomicStateManager.safe_load_json(trades_file, allow_missing=False)
            if not isinstance(data, list):
                raise TradeStateCorruptedError(f"Trades file {trades_file} không phải list")
            trades = data
        except Exception as err:
            corrupted_backup = f"{trades_file}.corrupted.{int(time.time())}"
            try:
                import shutil
                shutil.copy2(trades_file, corrupted_backup)
            except Exception:
                pass
            kill_switch.trigger_kill(
                trigger=KillSwitchTrigger.CORRUPTED_LOCAL_STATE,
                severity=Severity.CRITICAL,
                reason=f"Không thể nạp trades file khi lưu trade mới: {err}",
                details={"file": trades_file, "corrupted_backup": corrupted_backup}
            )
            raise TradeStateCorruptedError(f"CRITICAL: Không thể nạp trades file để ghi lệnh mới: {err}") from err
    trades.append(trade_record)
    AtomicStateManager.atomic_save_json(trades_file, trades)
    mark_environment_initialized(environment, data_dir=DATA_DIR)


    durable_execution_manager.update_intent_state(
        client_order_id=client_order_id,
        state=PositionLifecycleState.FILLED_UNPROTECTED,
        environment=environment,
        exchange_order_id=exec_res.get("order_id"),
        filled_quantity=filled_qty,
        average_price=actual_entry_price
    )

    if resolved_pos_mode not in ("hedge", "one_way") or not mode_ctx.is_authoritative:
        err_pm = f"Authoritative position mode unavailable for {ex_name} ({symbol}): {mode_ctx.error}"
        trade_record["status"] = PositionLifecycleState.RECOVERY_REQUIRED.value
        trade_record["lifecycle_state"] = PositionLifecycleState.RECOVERY_REQUIRED.value
        trade_record["is_protected"] = False
        trade_record["position_mode_error"] = mode_ctx.error
        trade_record["protection_details"] = {
            "failure_reason": "UNKNOWN_POSITION_MODE",
            "error": err_pm,
            "position_mode_context": mode_ctx.to_dict(),
        }
        AtomicStateManager.atomic_save_json(trades_file, trades)
        durable_execution_manager.update_intent_state(
            client_order_id=client_order_id,
            state=PositionLifecycleState.RECOVERY_REQUIRED,
            environment=environment,
            error=f"UNKNOWN_POSITION_MODE: {mode_ctx.error}"
        )
        kill_switch.trigger_kill(
            trigger=KillSwitchTrigger.UNKNOWN_PROTECTION_STATE,
            severity=Severity.CRITICAL,
            reason=err_pm,
            details={"symbol": symbol, "exchange": ex_name, "client_order_id": client_order_id}
        )
        return trade_record

    # 4. BƯỚC 4: Đặt Native SL & TP độc lập với ProtectionIntent bền vững + Authoritative Market Precision (Phase 9.4)
    prec_ctx, prec_err = _resolve_trade_precision_context(
        ex_name, symbol, market_type="futures", environment=environment, account_id=account_id, trade_record=trade_record
    )
    if prec_ctx is not None:
        trade_record["precision_context"] = prec_ctx.to_dict()
        AtomicStateManager.atomic_save_json(trades_file, trades)
    elif prec_err:
        trade_record["precision_error"] = prec_err

    sl_id = None
    tp_id = None
    sl_failed = False
    sl_unknown = False
    tp_unknown = False
    sl_res = {}
    tp_res = {}
    try:
        sl_res = multi_exchange_trader.place_native_stop_loss(
            exchange_name=ex_name,
            symbol=symbol,
            position_side=side_norm,
            quantity=filled_qty,
            stop_price=stop_loss,
            market_type="futures",
            environment=environment,
            account_id=account_id,
            parent_intent_id=client_order_id,
            tick_size=prec_ctx.tick_size if prec_ctx else None,
            step_size=prec_ctx.step_size if prec_ctx else None,
            precision_context=prec_ctx.to_dict() if prec_ctx else None,
            require_precision=True,
            position_mode=resolved_pos_mode,
            position_index=resolved_pos_idx,
        )
        if isinstance(sl_res, dict):
            if sl_res.get("success"):
                sl_id = sl_res.get("order_id")
            else:
                sl_failed = True
                sl_unknown = bool(sl_res.get("unknown_state"))
        elif sl_res:
            sl_id = str(sl_res)
        else:
            sl_failed = True
    except Exception:
        sl_failed = True
        sl_unknown = True

    if take_profit is not None and not sl_failed:
        try:
            tp_res = multi_exchange_trader.place_native_take_profit(
                exchange_name=ex_name,
                symbol=symbol,
                position_side=side_norm,
                quantity=filled_qty,
                take_profit_price=take_profit,
                market_type="futures",
                environment=environment,
                account_id=account_id,
                parent_intent_id=client_order_id,
                tick_size=prec_ctx.tick_size if prec_ctx else None,
                step_size=prec_ctx.step_size if prec_ctx else None,
                precision_context=prec_ctx.to_dict() if prec_ctx else None,
                require_precision=True,
                position_mode=resolved_pos_mode,
                position_index=resolved_pos_idx,
            )
            if isinstance(tp_res, dict):
                if tp_res.get("success"):
                    tp_id = tp_res.get("order_id")
                else:
                    tp_unknown = bool(tp_res.get("unknown_state"))
            elif tp_res:
                tp_id = str(tp_res)
        except Exception:
            tp_unknown = True

    trade_record["protection_submissions"] = {
        "sl": {"status": sl_res.get("status") if isinstance(sl_res, dict) else None, "order_id": sl_id, "client_order_id": sl_res.get("client_order_id") if isinstance(sl_res, dict) else None},
        "tp": {"status": tp_res.get("status") if isinstance(tp_res, dict) else None, "order_id": tp_id, "client_order_id": tp_res.get("client_order_id") if isinstance(tp_res, dict) else None},
    }

    # 5. BƯỚC 5: Xác minh Native Protection
    if not sl_failed and not tp_unknown:
        try:
            prot_res = multi_exchange_trader.verify_position_protection(
                exchange_name=ex_name,
                symbol=symbol,
                expected_side=side_norm,
                expected_quantity=filled_qty,
                expected_entry_price=actual_entry_price,
                require_sl=True,
                require_tp=bool(take_profit is not None),
                environment=environment,
                account_id=account_id,
                step_size=prec_ctx.step_size if prec_ctx else None,
                position_mode=trade_record.get("position_mode"),
                position_index=trade_record.get("position_index"),
            )
        except Exception:
            prot_res = ProtectionVerificationResult(
                status="UNVERIFIED",
                position_verified=False,
                stop_loss_verified=False,
                take_profit_verified=False,
                quantity_coverage_verified=False,
                reason_codes=["PROTECTION_VERIFY_EXCEPTION"]
            )
    else:
        prot_res = ProtectionVerificationResult(
            status="UNVERIFIED" if (sl_unknown or tp_unknown) else "FAIL",
            position_verified=True,
            stop_loss_verified=not sl_failed,
            take_profit_verified=bool(tp_id) and not tp_unknown,
            quantity_coverage_verified=False,
            reason_codes=["PROTECTION_SUBMISSION_UNKNOWN"] if (sl_unknown or tp_unknown) else ["SL_PLACEMENT_FAILED"]
        )

    # 6. BƯỚC 6: Cập nhật trạng thái bền vững (F-R5-1 / F-R5-2)
    sl_live_ok = (not isinstance(sl_res, dict)) or bool(sl_res.get("success"))
    tp_live_ok = (take_profit is None) or (not isinstance(tp_res, dict)) or bool(tp_res.get("success"))
    promo_error_live = None
    if prot_res.is_protected and sl_live_ok and tp_live_ok:
        try:
            _promote_verified_protection_intents(
                trade_rec=trade_record,
                sl_res=sl_res,
                tp_res=tp_res,
                environment=environment,
                sl_oid_fallback=sl_id,
                tp_oid_fallback=tp_id,
                stop_loss_verified=bool(prot_res.stop_loss_verified),
                take_profit_verified=bool(prot_res.take_profit_verified),
            )
        except Exception as pe:
            promo_error_live = str(pe)
        if promo_error_live is None:
            trade_record["lifecycle_state"] = PositionLifecycleState.PROTECTED.value
            trade_record["is_protected"] = True
            trade_record["protection_status"] = "PROTECTED"
            AtomicStateManager.atomic_save_json(trades_file, trades)
            durable_execution_manager.update_intent_state(
                client_order_id=client_order_id,
                state=PositionLifecycleState.PROTECTED,
                environment=environment
            )
            return trade_record

    # BẢO TỒN VỊ THẾ CẦN RECOVERY: Không bao giờ trả về None khi lệnh đã fill!
    trade_record["status"] = PositionLifecycleState.RECOVERY_REQUIRED.value
    trade_record["lifecycle_state"] = PositionLifecycleState.RECOVERY_REQUIRED.value
    trade_record["is_protected"] = False
    trade_record["protection_status"] = "RECOVERY_REQUIRED"
    trade_record["protection_details"] = {
        **(prot_res.details if isinstance(prot_res.details, dict) else {}),
        **({"intent_promotion_error": promo_error_live} if promo_error_live else {}),
    }
    AtomicStateManager.atomic_save_json(trades_file, trades)
    durable_execution_manager.update_intent_state(
        client_order_id=client_order_id,
        state=PositionLifecycleState.RECOVERY_REQUIRED,
        environment=environment,
        error=promo_error_live or str(prot_res.reason_codes)
    )
    kill_switch.trigger_kill(
        trigger=KillSwitchTrigger.UNKNOWN_PROTECTION_STATE if promo_error_live else KillSwitchTrigger.MISSING_SL,
        severity=Severity.CRITICAL,
        reason=f"Position filled on {ex_name} without verified native protection: {promo_error_live or prot_res.reason_codes}",
        details={"symbol": symbol, "exchange": ex_name, "reasons": promo_error_live or prot_res.reason_codes}
    )
    return trade_record


def check_and_update_paper_trades():
    """
    Quét giá sàn Binance và Bybit thực tế để xử lý vị thế song song cho cả 2 sàn.
    """
    trades = load_trades()
    open_trades = [t for t in trades if t.get('status') == 'OPEN']
    
    if not open_trades:
        return []

    events = []
    dirty = False

    for t in open_trades:
        if getattr(config, "USE_TESTNET", False) and (
            t.get("protection_status") == "RECOVERY_REQUIRED"
            or t.get("status") == "RECOVERY_REQUIRED"
            or t.get("is_protected") is False
        ):
            continue
        symbol = t['symbol']
        ex_name = t.get('exchange', 'binance').lower().strip()
        client = _get_exchange_client(ex_name)

        try:
            ticker = client.fetch_ticker(symbol)
            current_price = float(ticker['last'])
            entry_price = float(t['entry_price'])
            now_str = datetime.now(timezone.utc).strftime('%Y-%m-%d %H:%M:%S UTC')
            strat_type = t.get('strategy_type', 'SNIPER_TREND')
            pos_size = float(t.get('position_size_usdt', getattr(config, 'ORDER_AMOUNT_USDT', 50.0)))
            ex_tag = f"🏦 [{ex_name.upper()}]"

            # =========================================================
            # XỬ LÝ VỊ THẾ SIDEWAY RANGE
            # =========================================================
            if strat_type == "SIDEWAY_RANGE":
                tp_target = float(t.get('take_profit', entry_price * 1.022))
                sl_target = float(t.get('stop_loss', entry_price * 0.98))

                if current_price >= tp_target:
                    t['status'] = 'CLOSED_TP'
                    t['close_price'] = current_price
                    pnl_pct = (current_price - entry_price) / entry_price * 100.0
                    t['pnl_pct'] = round(pnl_pct, 2)
                    t['pnl_usd'] = round(pos_size * (pnl_pct / 100.0), 2)
                    t['closed_at'] = now_str
                    events.append((t, f"{ex_tag} 📦 [SIDEWAY] CHỐT LỜI BIÊN TRÊN (+{t['pnl_pct']:.1f}% | +${t['pnl_usd']:,.2f})"))

                elif current_price <= sl_target:
                    t['status'] = 'CLOSED_SL'
                    t['close_price'] = current_price
                    pnl_pct = (current_price - entry_price) / entry_price * 100.0
                    t['pnl_pct'] = round(pnl_pct, 2)
                    t['pnl_usd'] = round(pos_size * (pnl_pct / 100.0), 2)
                    t['closed_at'] = now_str
                    events.append((t, f"{ex_tag} 🔴 [SIDEWAY] CẮT LỖ THỦNG BIÊN (-{abs(t['pnl_pct']):.1f}% | -${abs(t['pnl_usd']):,.2f})"))

            # =========================================================
            # XỬ LÝ VỊ THẾ BÁN KHỐNG FUTURES SHORT
            # =========================================================
            elif t.get('side') == 'SHORT' or strat_type == "FUTURES_SHORT":
                tp1_target = float(t.get('take_profit_1', entry_price * 0.98))
                tp2_target = float(t.get('take_profit_2', entry_price * 0.94))
                tp1_share = float(t.get('tp1_share', getattr(config, 'SHORT_TP1_SHARE', 0.5)))
                tp2_share = float(t.get('tp2_share', getattr(config, 'SHORT_TP2_SHARE', 0.5)))

                if not t.get('tp1_hit', False):
                    # Short: Chạm TP1 khi giá giảm xuống <= tp1_target
                    if current_price <= tp1_target:
                        if getattr(config, "USE_TESTNET", False):
                            rem_qty = (pos_size * tp2_share) / entry_price
                            try:
                                rep_res = multi_exchange_trader.replace_native_stop_loss(
                                    **_build_testnet_sl_replacement_kwargs(t, ex_name, symbol, "SHORT", rem_qty, entry_price)
                                )
                            except Exception as rep_exc:
                                rep_res = {
                                    "success": False,
                                    "error": f"{type(rep_exc).__name__}: {rep_exc}",
                                    "reason_code": "SL_REPLACEMENT_EXCEPTION",
                                }
                            rep_ok, err_rep = _handle_testnet_sl_replacement_result(
                                t, rep_res, ex_name, symbol, "SHORT TP1 breakeven",
                            )
                            dirty = True
                            if rep_ok:
                                t['tp1_hit'] = True
                                t['tp1_hit_at'] = now_str
                                t['tp1_price'] = current_price
                                t['stop_loss'] = entry_price
                                tp1_gain_usd = round(pos_size * tp1_share * (t.get('tp1_pct', 0) / 100.0), 2)
                                events.append((
                                    t,
                                    f"{ex_tag} 📉 [SHORT] CHỐT LỜI {tp1_share*100:.0f}% VỊ THẾ (TP1: +{t.get('tp1_pct', 0):.1f}% | +${tp1_gain_usd:,.2f})\n🛡️ ĐÃ TỰ ĐỘNG DỜI STOP LOSS VỀ GIÁ ENTRY (${entry_price:,.2f}) - RỦI RO = 0%!"
                                ))
                            else:
                                events.append((
                                    t,
                                    f"{ex_tag} 🚨 [SHORT] CHẠM TP1 NHƯNG THẤT BẠI DỜI STOP LOSS VỀ ENTRY (${entry_price:,.2f}): {err_rep}"
                                ))
                        else:
                            t['tp1_hit'] = True
                            t['tp1_hit_at'] = now_str
                            t['tp1_price'] = current_price
                            t['stop_loss'] = entry_price  # Paper mode only
                            dirty = True
                            tp1_gain_usd = round(pos_size * tp1_share * (t.get('tp1_pct', 0) / 100.0), 2)
                            events.append((
                                t,
                                f"{ex_tag} 📉 [SHORT] CHỐT LỜI {tp1_share*100:.0f}% VỊ THẾ (TP1: +{t.get('tp1_pct', 0):.1f}% | +${tp1_gain_usd:,.2f})\n🛡️ ĐÃ TỰ ĐỘNG DỜI STOP LOSS VỀ GIÁ ENTRY (${entry_price:,.2f}) - RỦI RO = 0%!"
                            ))

                    # Chưa chạm TP1 mà chạm Stop Loss ban đầu (giá tăng vượt SL)
                    elif current_price >= float(t['stop_loss']):
                        t['status'] = 'CLOSED_SL'
                        t['close_price'] = current_price
                        pnl_pct = -(current_price - entry_price) / entry_price * 100.0
                        t['pnl_pct'] = round(pnl_pct, 2)
                        t['pnl_usd'] = round(pos_size * (pnl_pct / 100.0), 2)
                        t['closed_at'] = now_str
                        events.append((t, f"{ex_tag} 🔴 [SHORT] CẮT LỖ STOP LOSS (-{abs(t['pnl_pct']):.1f}% | -${abs(t['pnl_usd']):,.2f})"))

                else:
                    # GIAI ĐOẠN RUNNER CHO SHORT: Bám EMA20 dốc xuống
                    now_ts = int(time.time())
                    if getattr(config, 'ENABLE_EMA20_TRAILING_RUNNER', True):
                        runner_ctx = signal_engine.get_runner_technical_context(symbol, ex_name)
                        if runner_ctx and 'ema20_4h' in runner_ctx:
                            ema20_val = runner_ctx['ema20_4h']
                            # Kéo Stop Loss xuống bám sát EMA20 nhưng không bao giờ cao hơn giá Entry
                            new_trailing_sl = min(float(t.get('stop_loss', entry_price)), entry_price, ema20_val)
                            if new_trailing_sl < float(t.get('stop_loss', entry_price)):
                                dirty = True
                                if getattr(config, "USE_TESTNET", False):
                                    rem_qty = (pos_size * tp2_share) / entry_price
                                    try:
                                        rep_res = multi_exchange_trader.replace_native_stop_loss(
                                            **_build_testnet_sl_replacement_kwargs(t, ex_name, symbol, "SHORT", rem_qty, new_trailing_sl)
                                        )
                                    except Exception as rep_exc:
                                        rep_res = {
                                            "success": False,
                                            "error": f"{type(rep_exc).__name__}: {rep_exc}",
                                            "reason_code": "SL_REPLACEMENT_EXCEPTION",
                                        }
                                    rep_ok, err_rep = _handle_testnet_sl_replacement_result(
                                        t, rep_res, ex_name, symbol, "SHORT EMA20 trailing",
                                    )
                                    if rep_ok:
                                        t['trailing_ema20'] = round(ema20_val, 4)
                                        t['stop_loss'] = round(new_trailing_sl, 4)
                                    else:
                                        events.append((
                                            t,
                                            f"{ex_tag} 🚨 [SHORT] THẤT BẠI DỜI TRAILING STOP LOSS EMA20 (${new_trailing_sl:,.2f}): {err_rep}"
                                        ))
                                        continue
                                else:
                                    t['trailing_ema20'] = round(ema20_val, 4)
                                    t['stop_loss'] = round(new_trailing_sl, 4)

                    # Chạm TP2 Runner Cố Định (giá giảm sâu)
                    if current_price <= tp2_target:
                        t['status'] = 'CLOSED_TP2'
                        t['close_price'] = current_price
                        tp1_pnl = float(t.get('tp1_pct', 0))
                        tp2_pnl = (entry_price - current_price) / entry_price * 100.0
                        t['pnl_pct'] = round(tp1_share * tp1_pnl + tp2_share * tp2_pnl, 2)
                        t['pnl_usd'] = round(pos_size * (t['pnl_pct'] / 100.0), 2)
                        t['closed_at'] = now_str
                        events.append((t, f"{ex_tag} 🏆 [SHORT RUNNER] CHỐT LỜI TOÀN BỘ TP2 (+{t['pnl_pct']:.1f}% | +${t['pnl_usd']:,.2f})"))

                    # Quay đầu tăng vượt Trailing Stop Loss (EMA20 hoặc Entry hòa vốn)
                    elif current_price >= float(t['stop_loss']):
                        is_trailing_profit = float(t['stop_loss']) < (entry_price * 0.998)
                        t['status'] = 'CLOSED_TRAILING_EMA' if is_trailing_profit else 'CLOSED_BE'
                        t['close_price'] = current_price
                        tp1_pnl = float(t.get('tp1_pct', 0))
                        locked_exit_pct = (entry_price - float(t['stop_loss'])) / entry_price * 100.0
                        t['pnl_pct'] = round(tp1_share * tp1_pnl + tp2_share * max(0.0, locked_exit_pct), 2)
                        t['pnl_usd'] = round(pos_size * (t['pnl_pct'] / 100.0), 2)
                        t['closed_at'] = now_str

                        if is_trailing_profit:
                            events.append((
                                t,
                                f"{ex_tag} 🚀 [SHORT TRAILING EMA20] ĐÃ KHÓA LỢI NHUẬN (+{t['pnl_pct']:.1f}% | +${t['pnl_usd']:,.2f})\n"
                                f"🛡️ Stop Loss đã bám theo đường EMA20 (${float(t['stop_loss']):,.2f}) an toàn!"
                            ))
                        else:
                            events.append((
                                t,
                                f"{ex_tag} 🛡️ [SHORT] QUAY ĐẦU CHẠM HÒA VỐN ENTRY (LÃI TRỌN TP1: +{t['pnl_pct']:.1f}% | +${t['pnl_usd']:,.2f})"
                            ))

            # =========================================================
            # XỬ LÝ VỊ THẾ SNIPER TREND (TP1 35% + TP2 RUNNER 65%)
            # =========================================================
            else:
                tp1_target = float(t.get('take_profit_1', entry_price * 1.02))
                tp2_target = float(t.get('take_profit_2', entry_price * 1.06))
                tp1_share = float(t.get('tp1_share', getattr(config, 'TP1_SHARE', 0.35)))
                tp2_share = float(t.get('tp2_share', getattr(config, 'TP2_SHARE', 0.65)))

                if not t.get('tp1_hit', False):
                    # Chạm TP1 -> Chốt 35% & Kéo SL về Entry hòa vốn
                    if current_price >= tp1_target:
                        if getattr(config, "USE_TESTNET", False):
                            rem_qty = (pos_size * tp2_share) / entry_price
                            try:
                                rep_res = multi_exchange_trader.replace_native_stop_loss(
                                    **_build_testnet_sl_replacement_kwargs(t, ex_name, symbol, "LONG", rem_qty, entry_price)
                                )
                            except Exception as rep_exc:
                                rep_res = {
                                    "success": False,
                                    "error": f"{type(rep_exc).__name__}: {rep_exc}",
                                    "reason_code": "SL_REPLACEMENT_EXCEPTION",
                                }
                            rep_ok, err_rep = _handle_testnet_sl_replacement_result(
                                t, rep_res, ex_name, symbol, "LONG TP1 breakeven",
                            )
                            dirty = True
                            if rep_ok:
                                t['tp1_hit'] = True
                                t['tp1_hit_at'] = now_str
                                t['tp1_price'] = current_price
                                t['stop_loss'] = entry_price
                                tp1_gain_usd = round(pos_size * tp1_share * (t.get('tp1_pct', 0) / 100.0), 2)
                                events.append((
                                    t,
                                    f"{ex_tag} 🎯 [SNIPER] CHỐT LỜI 35% VỊ THẾ (TP1: +{t.get('tp1_pct', 0):.1f}% | +${tp1_gain_usd:,.2f})\n🛡️ ĐÃ TỰ ĐỘNG DỜI STOP LOSS VỀ GIÁ ENTRY (${entry_price:,.2f}) - RỦI RO = 0%!"
                                ))
                            else:
                                events.append((
                                    t,
                                    f"{ex_tag} 🚨 [SNIPER] CHẠM TP1 NHƯNG THẤT BẠI DỜI STOP LOSS VỀ ENTRY (${entry_price:,.2f}): {err_rep}"
                                ))
                        else:
                            t['tp1_hit'] = True
                            t['tp1_hit_at'] = now_str
                            t['tp1_price'] = current_price
                            t['stop_loss'] = entry_price  # Paper mode only
                            dirty = True
                            tp1_gain_usd = round(pos_size * tp1_share * (t.get('tp1_pct', 0) / 100.0), 2)
                            events.append((
                                t,
                                f"{ex_tag} 🎯 [SNIPER] CHỐT LỜI 35% VỊ THẾ (TP1: +{t.get('tp1_pct', 0):.1f}% | +${tp1_gain_usd:,.2f})\n🛡️ ĐÃ TỰ ĐỘNG DỜI STOP LOSS VỀ GIÁ ENTRY (${entry_price:,.2f}) - RỦI RO = 0%!"
                            ))

                    # Chưa chạm TP1 mà chạm Stop Loss ban đầu
                    elif current_price <= float(t['stop_loss']):
                        t['status'] = 'CLOSED_SL'
                        t['close_price'] = current_price
                        pnl_pct = (current_price - entry_price) / entry_price * 100.0
                        t['pnl_pct'] = round(pnl_pct, 2)
                        t['pnl_usd'] = round(pos_size * (pnl_pct / 100.0), 2)
                        t['closed_at'] = now_str
                        events.append((t, f"{ex_tag} 🔴 [SNIPER] CẮT LỖ STOP LOSS (-{abs(t['pnl_pct']):.1f}% | -${abs(t['pnl_usd']):,.2f})"))

                else:
                    # =========================================================
                    # GIAI ĐOẠN RUNNER 65%: TRAILING STOP EMA20 & AI AUDIT
                    # =========================================================
                    now_ts = int(time.time())

                    # 1. Cập nhật Trailing Stop bám theo đường EMA20 (4H)
                    if getattr(config, 'ENABLE_EMA20_TRAILING_RUNNER', True):
                        runner_ctx = signal_engine.get_runner_technical_context(symbol, ex_name)
                        if runner_ctx and 'ema20_4h' in runner_ctx:
                            ema20_val = runner_ctx['ema20_4h']
                            # Nâng Stop Loss bám sát EMA20 nhưng không bao giờ thấp hơn giá Entry
                            new_trailing_sl = max(float(t.get('stop_loss', entry_price)), entry_price, ema20_val)
                            if new_trailing_sl > float(t.get('stop_loss', entry_price)):
                                dirty = True
                                if getattr(config, "USE_TESTNET", False):
                                    rem_qty = (pos_size * tp2_share) / entry_price
                                    try:
                                        rep_res = multi_exchange_trader.replace_native_stop_loss(
                                            **_build_testnet_sl_replacement_kwargs(t, ex_name, symbol, "LONG", rem_qty, new_trailing_sl)
                                        )
                                    except Exception as rep_exc:
                                        rep_res = {
                                            "success": False,
                                            "error": f"{type(rep_exc).__name__}: {rep_exc}",
                                            "reason_code": "SL_REPLACEMENT_EXCEPTION",
                                        }
                                    rep_ok, err_rep = _handle_testnet_sl_replacement_result(
                                        t, rep_res, ex_name, symbol, "LONG EMA20 trailing",
                                    )
                                    if rep_ok:
                                        t['trailing_ema20'] = round(ema20_val, 4)
                                        t['stop_loss'] = round(new_trailing_sl, 4)
                                    else:
                                        events.append((
                                            t,
                                            f"{ex_tag} 🚨 [SNIPER] THẤT BẠI DỜI TRAILING STOP LOSS EMA20 (${new_trailing_sl:,.2f}): {err_rep}"
                                        ))
                                        continue
                                else:
                                    t['trailing_ema20'] = round(ema20_val, 4)
                                    t['stop_loss'] = round(new_trailing_sl, 4)

                    # 2. AI Gemini Runner Audit định kỳ để phát hiện xả đỉnh sớm
                    if getattr(config, 'ENABLE_AI_RUNNER_AUDIT', True):
                        last_audit_ts = int(t.get('last_ai_runner_audit_ts', 0))
                        audit_interval = getattr(config, 'AI_RUNNER_AUDIT_INTERVAL_SEC', 1800)
                        current_gain_pct = (current_price - entry_price) / entry_price * 100.0

                        # Chỉ gọi AI audit nếu đang có lãi dương và đã qua thời gian interval
                        if current_gain_pct > 2.0 and (now_ts - last_audit_ts) >= audit_interval:
                            t['last_ai_runner_audit_ts'] = now_ts
                            dirty = True
                            runner_ctx = signal_engine.get_runner_technical_context(symbol, ex_name)
                            if runner_ctx:
                                try:
                                    ai_runner_res = gemini_auditor.audit_runner_position_with_gemini(
                                        symbol=symbol,
                                        entry_price=entry_price,
                                        current_price=current_price,
                                        current_pnl_pct=current_gain_pct,
                                        ema20_4h=runner_ctx.get('ema20_4h', entry_price),
                                        rsi_4h=runner_ctx.get('rsi_4h', 50.0),
                                        adx_4h=runner_ctx.get('adx_4h', 25.0),
                                        candles_summary=runner_ctx.get('candles_summary', ''),
                                        exchange_name=ex_name
                                    )

                                    score_threshold = getattr(config, 'AI_RUNNER_EXIT_SCORE_THRESHOLD', 8)
                                    if ai_runner_res and ai_runner_res.decision == "TAKE_PROFIT_NOW" and ai_runner_res.confidence_score >= score_threshold:
                                        t['status'] = 'CLOSED_AI_RUNNER_EXIT'
                                        t['close_price'] = current_price
                                        tp1_pnl = float(t.get('tp1_pct', 0))
                                        tp2_pnl = current_gain_pct
                                        t['pnl_pct'] = round(tp1_share * tp1_pnl + tp2_share * tp2_pnl, 2)
                                        t['pnl_usd'] = round(pos_size * (t['pnl_pct'] / 100.0), 2)
                                        t['closed_at'] = now_str
                                        events.append((
                                            t,
                                            f"{ex_tag} ⚡ [AI RUNNER AUDIT] CHỐT LỜI SỚM NGAY ĐỈNH (+{t['pnl_pct']:.1f}% | +${t['pnl_usd']:,.2f})\n"
                                            f"🎯 Điểm AI: {ai_runner_res.confidence_score}/10 | {ai_runner_res.risk_assessment}\n"
                                            f"💡 Lý do: {ai_runner_res.ai_reasoning}"
                                        ))
                                        continue
                                except Exception as e:
                                    print(f"⚠️ [Runner Audit Error] {symbol}: {e}")

                    # 3. Chạm TP2 Runner Cố Định (nếu có)
                    if current_price >= tp2_target:
                        t['status'] = 'CLOSED_TP2'
                        t['close_price'] = current_price
                        tp1_pnl = float(t.get('tp1_pct', 0))
                        tp2_pnl = (current_price - entry_price) / entry_price * 100.0
                        t['pnl_pct'] = round(tp1_share * tp1_pnl + tp2_share * tp2_pnl, 2)
                        t['pnl_usd'] = round(pos_size * (t['pnl_pct'] / 100.0), 2)
                        t['closed_at'] = now_str
                        events.append((t, f"{ex_tag} 🏆 [SNIPER RUNNER] CHỐT LỜI TOÀN BỘ TP2 (+{t['pnl_pct']:.1f}% | +${t['pnl_usd']:,.2f})"))

                    # 4. Quay đầu chạm Trailing Stop Loss (EMA20 hoặc Entry hòa vốn)
                    elif current_price <= float(t['stop_loss']):
                        is_trailing_profit = float(t['stop_loss']) > (entry_price * 1.002)
                        t['status'] = 'CLOSED_TRAILING_EMA' if is_trailing_profit else 'CLOSED_BE'
                        t['close_price'] = current_price
                        tp1_pnl = float(t.get('tp1_pct', 0))
                        locked_exit_pct = (float(t['stop_loss']) - entry_price) / entry_price * 100.0
                        t['pnl_pct'] = round(tp1_share * tp1_pnl + tp2_share * max(0.0, locked_exit_pct), 2)
                        t['pnl_usd'] = round(pos_size * (t['pnl_pct'] / 100.0), 2)
                        t['closed_at'] = now_str
                        
                        if is_trailing_profit:
                            events.append((
                                t,
                                f"{ex_tag} 🚀 [TRAILING EMA20] ĐÃ KHÓA LỢI NHUẬN BẢO VỆ ĐỈNH (+{t['pnl_pct']:.1f}% | +${t['pnl_usd']:,.2f})\n"
                                f"🛡️ Stop Loss đã bám theo đường EMA20 (${float(t['stop_loss']):,.2f}) an toàn!"
                            ))
                        else:
                            events.append((
                                t,
                                f"{ex_tag} 🛡️ [SNIPER] QUAY ĐẦU CHẠM HÒA VỐN ENTRY (LÃI TRỌN 35% TP1: +{t['pnl_pct']:.1f}% | +${t['pnl_usd']:,.2f})"
                            ))

        except Exception as e:
            print(f"❌ Lỗi lấy giá {symbol} trên {ex_name}: {e}")

    if events or dirty:
        save_trades(trades)

    return events