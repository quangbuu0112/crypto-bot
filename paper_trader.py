import json
import os
import time
from datetime import datetime, timezone
import ccxt
import config
import multi_exchange_trader
import gemini_auditor
import signal_engine

from exchange_reconciliation import (
    AtomicStateManager, CorruptedStateError, kill_switch,
    KillSwitchTrigger, Severity, PositionLifecycleState
)

TRADES_FILE = "paper_trades.json"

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
    Nếu file bị hỏng hoặc rỗng bất thường -> Kích hoạt Kill Switch, cấm giao dịch.
    """
    try:
        return AtomicStateManager.safe_load_json(TRADES_FILE, allow_missing=True)
    except CorruptedStateError as cse:
        print(f"🚨 [CORRUPTED STATE GUARD]: {cse}")
        kill_switch.trigger(
            trigger_code=KillSwitchTrigger.CORRUPTED_LOCAL_STATE,
            severity=Severity.CRITICAL,
            reason=str(cse),
            details={"file": TRADES_FILE}
        )
        return []

def save_trades(trades):
    """
    Lưu dữ liệu trades nguyên tử (Atomic Write) chống hỏng file khi crash giữa chừng.
    """
    AtomicStateManager.atomic_save_json(TRADES_FILE, trades, backup=True)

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

    # 🛡️ PORTFOLIO RISK ENGINE GATE CHECK (LỚP BẢO VỆ DANH MỤC TRƯỚC KHI MỞ VỊ THẾ)
    try:
        import portfolio_risk_engine
        open_pos_on_ex = [t for t in trades if t.get('status') == 'OPEN' and t.get('exchange', 'binance').lower() == ex_name]
        closed_pos_on_ex = [t for t in trades if t.get('status') != 'OPEN' and t.get('exchange', 'binance').lower() == ex_name]
        portfolio_state = {
            "equity": current_bal,
            "open_positions": open_pos_on_ex,
            "closed_trades": closed_pos_on_ex,
        }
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
            portfolio_state=portfolio_state
        )
        if not risk_dec.allowed:
            print(f"   └─ ⛔ [PORTFOLIO RISK REJECT - {ex_name.upper()}]: [{risk_dec.reason_code}] {risk_dec.reason}")
            return None
    except Exception as e:
        print(f"   └─ ⚠️ [Risk Engine Warning]: {e}")

    trade_id = f"{ex_name.upper()}_{symbol.replace('/', '_')}_{int(time.time())}"
    opened_at = datetime.now(timezone.utc).strftime('%Y-%m-%d %H:%M:%S UTC')

    # Đặt lệnh Mua song song lên sàn Testnet (nếu bật USE_TESTNET)
    exchange_orders = {}
    if getattr(config, "USE_TESTNET", False):
        try:
            multi_res = multi_exchange_trader.place_multi_market_buy(symbol, usdt_amount=position_size_usdt)
            for e_name, o_data in multi_res.items():
                if o_data.get('success'):
                    exchange_orders[e_name] = o_data.get('order_id')
        except Exception as e:
            print(f"⚠️ Lỗi đặt Testnet: {e}")

    new_trade = {
        "id": trade_id,
        "exchange": ex_name,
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
        "opened_at": opened_at,
        "exchange_orders": exchange_orders
    }
    trades.append(new_trade)
    save_trades(trades)
    return new_trade

def check_and_update_paper_trades():
    """
    Quét giá sàn Binance và Bybit thực tế để xử lý vị thế song song cho cả 2 sàn.
    """
    trades = load_trades()
    open_trades = [t for t in trades if t.get('status') == 'OPEN']
    
    if not open_trades:
        return []

    events = []

    for t in open_trades:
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
                        t['tp1_hit'] = True
                        t['tp1_hit_at'] = now_str
                        t['tp1_price'] = current_price
                        t['stop_loss'] = entry_price # Dời SL về Entry hòa vốn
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
                                t['stop_loss'] = round(new_trailing_sl, 4)
                                t['trailing_ema20'] = round(ema20_val, 4)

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
                        t['tp1_hit'] = True
                        t['tp1_hit_at'] = now_str
                        t['tp1_price'] = current_price
                        t['stop_loss'] = entry_price # Dời SL về hòa vốn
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
                                t['stop_loss'] = round(new_trailing_sl, 4)
                                t['trailing_ema20'] = round(ema20_val, 4)

                    # 2. AI Gemini Runner Audit định kỳ để phát hiện xả đỉnh sớm
                    if getattr(config, 'ENABLE_AI_RUNNER_AUDIT', True):
                        last_audit_ts = int(t.get('last_ai_runner_audit_ts', 0))
                        audit_interval = getattr(config, 'AI_RUNNER_AUDIT_INTERVAL_SEC', 1800)
                        current_gain_pct = (current_price - entry_price) / entry_price * 100.0

                        # Chỉ gọi AI audit nếu đang có lãi dương và đã qua thời gian interval
                        if current_gain_pct > 2.0 and (now_ts - last_audit_ts) >= audit_interval:
                            t['last_ai_runner_audit_ts'] = now_ts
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

    if events:
        save_trades(trades)

    return events