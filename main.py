import time
import gc
import ctypes
import requests
import config
from signal_engine import analyze_technical_signal
from gemini_auditor import audit_signal_with_gemini
from paper_trader import open_paper_trade, check_and_update_paper_trades, is_symbol_in_cooldown
from market_gatekeeper import check_market_health
from telegram_commander import start_telegram_listener
from portfolio_risk_engine import can_open_trade, build_global_portfolio_state
from exchange_reconciliation import (
    kill_switch, crash_recovery_manager, reconciliation_engine,
    GlobalTradingState, Severity, KillSwitchTrigger, fetch_live_exchange_state,
    ReconciliationStatus, TRADES_FILE, AtomicStateManager, resolve_exchange_environment
)

# Persistent HTTP Session cho thông báo Telegram
_alert_session = requests.Session()
_alert_adapter = requests.adapters.HTTPAdapter(pool_connections=2, pool_maxsize=5, max_retries=2)
_alert_session.mount('https://', _alert_adapter)
_alert_session.mount('http://', _alert_adapter)

def release_system_memory():
    """Dọn sạch rác Python cả 3 thế hệ và ép Linux OS thu hồi 100% RAM dư thừa về hệ thống"""
    gc.collect(generation=2)
    try:
        # Lệnh can thiệp trực tiếp vào C runtime của Linux để trả RAM về cho OS
        libc = ctypes.CDLL("libc.so.6")
        libc.malloc_trim(0)
    except Exception:
        pass

def send_telegram_alert(message: str):
    clean_token = str(config.TELEGRAM_BOT_TOKEN).strip() if config.TELEGRAM_BOT_TOKEN else ""
    clean_chat_id = str(config.TELEGRAM_CHAT_ID).strip() if config.TELEGRAM_CHAT_ID else ""
    if not clean_token or not clean_chat_id:
        return

    url = f"https://api.telegram.org/bot{clean_token}/sendMessage"
    payload = {
        "chat_id": clean_chat_id,
        "text": message,
        "parse_mode": "Markdown"
    }
    try:
        res = _alert_session.post(url, json=payload, timeout=10)
        if res.status_code != 200:
            plain_text = message.replace("*", "").replace("`", "").replace("_", "")
            _alert_session.post(url, json={"chat_id": clean_chat_id, "text": plain_text}, timeout=10)
    except Exception as e:
        print(f"❌ Lỗi gửi Telegram: {e}")

# Kết nối Global Kill Switch gửi cảnh báo qua Telegram
kill_switch.set_telegram_callback(send_telegram_alert)

def run_bot_cycle():
    print("\n" + "=" * 55)
    print(f"🔍 [{time.strftime('%Y-%m-%d %H:%M:%S')}] Bắt đầu chu kỳ quét mới (Binance & Bybit Độc lập)...")
    print("=" * 55)

    # 🛡️ BƯỚC 0: KIỂM ĐỊNH GLOBAL KILL SWITCH & TRẠNG THÁI HỆ THỐNG
    if not kill_switch.is_trading_allowed():
        print(f"⛔ [GLOBAL KILL SWITCH ENGAGED]: Trạng thái hiện tại: {kill_switch.state.value}.")
        print("   └─ Chặn mở toàn bộ lệnh mới (LONG / SHORT / SIDEWAY) để bảo vệ tài khoản.")
        return

    # BƯỚC 1: BỘ LỌC VĨ MÔ TOÀN THỊ TRƯỜNG (MACRO GATEKEEPER)
    market_health = check_market_health()
    if market_health:
        status_b1 = "[ĐẠT] Đủ điều kiện an toàn để mở lệnh mua Altcoin." if market_health.can_open_trades else "[TỪ CHỐI] Khóa lệnh mua do thị trường rủi ro cao."
        print(f"🌐 [Bước 1: Macro Gatekeeper] {status_b1}")
        print(f"   ├─ Chế độ: {market_health.market_regime} | F&G: {market_health.fng_summary}")
        print(f"   └─ Đánh giá BTC: {market_health.summary}")

        if not market_health.can_open_trades:
            enable_short_live = getattr(config, 'ENABLE_FUTURES_SHORT_LIVE', True)
            if not enable_short_live:
                print("⛔ [MACRO LOCK] Thị trường BTC rủi ro cao. Khóa toàn bộ lệnh Altcoin chu kỳ này!")
                return
            else:
                print("⚠️ [MACRO ALERT] Thị trường BTC rủi ro cao. Khóa toàn bộ lệnh Mua (Long/Sideway), chỉ cho phép mở luồng Bán Khống (Short)!")

    min_required_score = market_health.min_confidence_score if market_health else 7
    macro_info = (
        f"🌐 *Thị trường:* `{market_health.market_regime}` | *{market_health.fng_summary}*\n\n"
        if market_health else ""
    )

    exchanges = (
        getattr(config, 'ACTIVE_TESTNET_EXCHANGES', getattr(config, 'PAPER_EXCHANGES', ['binance', 'bybit']))
        if getattr(config, 'USE_TESTNET', False)
        else getattr(config, 'PAPER_EXCHANGES', ['binance', 'bybit'])
    )

    # QUÉT ĐỘC LẬP TỪNG SÀN GIAO DỊCH
    for ex_name in exchanges:
        ex_name_upper = ex_name.upper()
        print(f"\n==================================================")
        print(f"🏦 [QUÉT PHÂN TÍCH ĐỘC LẬP SÀN {ex_name_upper}]")
        print(f"==================================================")

        for symbol in config.SYMBOLS:
            print(f"\n👉 [{ex_name_upper}] Kiểm tra {symbol}:")

            # 🛡️ KIỂM TRA GIÁP 3: COOLDOWN RIÊNG THEO TỪNG SÀN
            cooldown_info = is_symbol_in_cooldown(symbol, exchange_name=ex_name)
            if cooldown_info.get("in_cooldown"):
                print(f"   └─ 🛡️ [COOLDOWN {ex_name_upper}] {cooldown_info.get('detail')} -> Tạm dừng quét coin này trên {ex_name_upper}.")
                continue

            # Bước 2 & 3: Phân tích kỹ thuật ĐỘC LẬP trên dữ liệu nến sàn đó
            tech_signal, diag = analyze_technical_signal(symbol, exchange_name=ex_name)

            if not tech_signal:
                step2 = diag.get("step2_trend_4h")
                step3 = diag.get("step3_trigger_1h")
                if step2 and step2.get("status") != "PASS":
                    print(f"   └─ Bước 2 (Trend 4H - {ex_name_upper}): [{step2.get('status')}] {step2.get('detail')}")
                elif step3 and step3.get("status") != "PASS":
                    print(f"   └─ Bước 3 (Kỹ thuật 1H - {ex_name_upper}): [{step3.get('status')}] {step3.get('detail')}")
                continue

            step2 = diag.get("step2_trend_4h")
            step3 = diag.get("step3_trigger_1h")
            strat_type = tech_signal.get('strategy_type', 'SNIPER_TREND')

            # Nếu vĩ mô đang Bearish Danger, chỉ cho phép mở các lệnh Bán Khống (Short)
            if market_health and not market_health.can_open_trades and strat_type != "FUTURES_SHORT":
                print(f"   └─ ⛔ [MACRO LOCK] Khóa lệnh Mua ({strat_type}) do BTC đang ở vùng nguy hiểm.")
                continue

            print(f"   ├─ Bước 2 (Trend 4H - {ex_name_upper}): [ĐẠT] {step2['detail']}")
            print(f"   ├─ Bước 3 (Kỹ thuật 1H - {ex_name_upper}): [ĐẠT] {step3['detail']}")

            # Bước 3.5: Portfolio Risk Engine Validation (Kiểm định rủi ro danh mục tập trung toàn cục)
            risk_decision = can_open_trade(
                signal=tech_signal,
                global_portfolio_state=build_global_portfolio_state()
            )
            if not risk_decision.allowed:
                print(f"   └─ 🛡️ [PORTFOLIO RISK REJECT - {ex_name_upper}]: [{risk_decision.reason_code}] {risk_decision.reason}")
                continue

            print(f"   ├─ Bước 3.5 (Portfolio Risk - {ex_name_upper}): [ĐẠT] Rủi ro lệnh {risk_decision.new_trade_risk_pct*100:.2f}% | Toàn danh mục: {risk_decision.projected_risk_pct*100:.2f}% (Trần: {risk_decision.limit_pct*100:.2f}%)")

            # Bước 4: Gemini AI Audit (độc lập cho sàn đó với mức giá thực của sàn đó)
            print(f"   ├─ Bước 4 (Gemini AI Audit - {strat_type} - {ex_name_upper}): Đang gửi thẩm định ({config.GEMINI_PRIMARY_MODEL})...")
            
            # Điều phối ngưỡng điểm thông minh theo chiến lược
            if strat_type == "FUTURES_SHORT":
                req_score = getattr(market_health, 'min_confidence_score_short', 7) if market_health else 7
            else:
                req_score = market_health.min_confidence_score if market_health else 7

            ai_audit = audit_signal_with_gemini(
                symbol=tech_signal['symbol'],
                entry_price=tech_signal['entry_price'],
                rsi=tech_signal['rsi'],
                adx=tech_signal['adx'],
                vol_ratio=tech_signal['vol_ratio'],
                candles_summary=tech_signal['candles_summary'],
                stop_loss=tech_signal.get('stop_loss'),
                take_profit=tech_signal.get('take_profit'),
                atr=tech_signal.get('atr'),
                strategy_type=strat_type,
                strategy_desc=tech_signal.get('strategy_desc', ''),
                exchange_name=ex_name
            )

            if ai_audit:
                if ai_audit.decision == "APPROVE" and ai_audit.confidence_score >= req_score:
                    print(f"   ├─ Bước 4 (Gemini AI Audit - {ex_name_upper}): [ĐẠT] Điểm {ai_audit.confidence_score}/10 (Yêu cầu >={req_score})")
                    print(f"   │  └─ Lý do: {ai_audit.ai_reasoning}")
                else:
                    print(f"   └─ Bước 4 (Gemini AI Audit - {ex_name_upper}): [TỪ CHỐI] Quyết định: {ai_audit.decision}, Điểm {ai_audit.confidence_score}/10 (Yêu cầu >={req_score})")
                    print(f"      └─ Lý do: {ai_audit.ai_reasoning}")
                    continue
            else:
                print(f"   └─ Bước 4 (Gemini AI Audit - {ex_name_upper}): [TỪ CHỐI] Không nhận được phản hồi từ AI.")
                continue

            # Bước 5: Mở vị thế paper trade trên ĐÚNG SÀN ĐÓ
            trade = open_paper_trade(
                symbol=symbol,
                entry_price=tech_signal['entry_price'],
                stop_loss=tech_signal.get('stop_loss'),
                take_profit=tech_signal.get('take_profit'),
                take_profit_1=tech_signal.get('take_profit_1'),
                take_profit_2=tech_signal.get('take_profit_2'),
                sl_pct=tech_signal.get('sl_pct'),
                tp_pct=tech_signal.get('tp_pct'),
                tp1_pct=tech_signal.get('tp1_pct'),
                tp2_pct=tech_signal.get('tp2_pct'),
                tp1_share=tech_signal.get('tp1_share'),
                tp2_share=tech_signal.get('tp2_share'),
                ai_score=ai_audit.confidence_score,
                macro_regime=market_health.market_regime if market_health else "N/A",
                fng_summary=market_health.fng_summary if market_health else "N/A",
                ai_reasoning=ai_audit.ai_reasoning,
                strategy_type=strat_type,
                strategy_desc=tech_signal.get('strategy_desc'),
                exchange_name=ex_name,
                side=tech_signal.get('side', 'BUY')
            )

            if trade:
                is_recovery_trade = (
                    trade.get("status") in ("RECOVERY_REQUIRED", "FILLED_UNPROTECTED", "EXECUTION_UNKNOWN")
                    or trade.get("protection_status") == "RECOVERY_REQUIRED"
                    or trade.get("is_protected") is False
                )
                if is_recovery_trade:
                    print(
                        f"   └─ 🚨 Bước 5 (Thực thi {ex_name_upper}): [RECOVERY_REQUIRED] {symbol} "
                        f"đã mở/khớp lệnh tại ${trade.get('entry_price', 0):,.2f} nhưng XÁC MINH BẢO VỆ THẤT BẠI — Kill Switch ĐANG BẬT!"
                    )
                    msg = (
                        f"🚨 *RECOVERY REQUIRED — BẢO VỆ NATIVE THẤT BẠI ({ex_name_upper})* 🚨\n\n"
                        f"🏦 *Sàn giao dịch:* `{ex_name_upper}`\n"
                        f"• *Cặp coin:* `{symbol}`\n"
                        f"• *Trạng thái:* `{trade.get('status')}` / `{trade.get('protection_status')}`\n"
                        f"• *Giá Entry:* `${trade.get('entry_price', 0):,.2f}` | *Stop Loss:* `${trade.get('stop_loss', 0):,.2f}`\n"
                        f"• *Chi tiết:* `{trade.get('protection_details')}`\n\n"
                        f"⛔ *Kill Switch đã kích hoạt — Dừng mọi lệnh mở mới, yêu cầu kiểm tra sàn ngay!*"
                    )
                    send_telegram_alert(msg)
                    run_periodic_reconciliation()
                    time.sleep(1)
                    continue

                pos_amt = trade.get('position_size_usdt', 50.0)
                risk_usd = trade.get('risk_usd', 0.0)
                risk_pct = trade.get('risk_pct', 0.0)
                sizing_mode = trade.get('sizing_mode', 'ATR_RISK')
                sizing_desc = f"${pos_amt:,.2f} USDT (Rủi ro: ${risk_usd:,.2f} ~ {risk_pct:.1f}%)" if sizing_mode == "ATR_RISK" else f"${pos_amt:,.2f} USDT (Cố định)"

                if strat_type == "SIDEWAY_RANGE":
                    coin_note = tech_signal.get('strategy_desc', f"Bắt đáy Lower BB + RSI quá bán ({tech_signal.get('rsi', 0):.1f})")
                    print(f"   └─ Bước 5 (Thực thi Sideway Range - {ex_name_upper}): [THÀNH CÔNG] Mở MUA ${pos_amt:,.2f} tại ${trade['entry_price']:,.2f} | Rủi ro: ${risk_usd:,.2f} ({risk_pct:.1f}%) | TP: ${trade['take_profit']:,.2f} | SL: ${trade['stop_loss']:,.2f}")
                    msg = (
                        f"📦 *MỞ LỆNH MUA SIDEWAY RANGE - {ex_name_upper}* 📦\n\n"
                        f"🏦 *Sàn giao dịch:* `{ex_name_upper}`\n"
                        f"{macro_info}"
                        f"• *Cặp coin:* `{symbol}`\n"
                        f"• *Khối lượng vào:* `{sizing_desc}`\n"
                        f"• *Chiến lược riêng:* _{coin_note}_\n"
                        f"• *Giá Mua (Entry):* `${trade['entry_price']:,.2f}`\n"
                        f"• *Mục tiêu Chốt lời (+{trade.get('tp_pct', 0):.1f}%):* `${trade['take_profit']:,.2f}`\n"
                        f"• *Cắt lỗ chặt (-{trade.get('sl_pct', 0):.1f}%):* `${trade['stop_loss']:,.2f}`\n\n"
                        f"🧠 *Gemini AI Audit:* Điểm `{ai_audit.confidence_score}/10` (Yêu cầu >={min_required_score})\n"
                        f"• *Lý do:* {ai_audit.ai_reasoning}\n\n"
                        f"⚡ *Cơ chế:* Quản lý vốn ATR Risk, lướt sóng bật đáy ngắn hạn!"
                    )
                elif strat_type == "FUTURES_SHORT":
                    tp1_val = trade.get('take_profit_1', trade['take_profit'])
                    tp2_val = trade.get('take_profit_2', trade['take_profit'])
                    tp1_s = int(trade.get('tp1_share', 0.35) * 100)
                    tp2_s = int(trade.get('tp2_share', 0.65) * 100)
                    coin_note = tech_signal.get('strategy_desc', 'Futures Short Downtrend')
                    print(f"   └─ Bước 5 (Thực thi Futures Short - {ex_name_upper}): [THÀNH CÔNG] Mở BÁN KHỐNG ${pos_amt:,.2f} tại ${trade['entry_price']:,.2f} | Rủi ro: ${risk_usd:,.2f} ({risk_pct:.1f}%) | TP1: ${tp1_val:,.2f} | TP2: ${tp2_val:,.2f} | SL: ${trade['stop_loss']:,.2f}")
                    msg = (
                        f"📉 *MỞ LỆNH BÁN KHỐNG FUTURES SHORT - {ex_name_upper}* 📉\n\n"
                        f"🏦 *Sàn giao dịch:* `{ex_name_upper}`\n"
                        f"{macro_info}"
                        f"• *Cặp coin:* `{symbol}`\n"
                        f"• *Khối lượng vào:* `{sizing_desc}`\n"
                        f"• *Chiến lược:* _{coin_note}_\n"
                        f"• *Giá Bán (Entry):* `${trade['entry_price']:,.2f}`\n"
                        f"• *Mục tiêu TP1 (+{trade.get('tp1_pct', 0):.1f}%):* `${tp1_val:,.2f}` (Chốt {tp1_s}% & kéo SL về Entry)\n"
                        f"• *Mục tiêu TP2 (+{trade.get('tp2_pct', 0):.1f}%):* `${tp2_val:,.2f}` (Gồng {tp2_s}% sóng giảm theo EMA20)\n"
                        f"• *Cắt lỗ SL (-{trade.get('sl_pct', 0):.1f}%):* `${trade['stop_loss']:,.2f}`\n\n"
                        f"🧠 *Gemini AI Audit:* Điểm `{ai_audit.confidence_score}/10` (Yêu cầu >={min_required_score})\n"
                        f"• *Lý do:* {ai_audit.ai_reasoning}\n\n"
                        f"🛡️ *Cơ chế:* Futures Short bảo hiểm danh mục, chạm TP1 dời SL về Entry khóa 100% rủi ro!"
                    )
                else:
                    tp1_val = trade.get('take_profit_1', trade['take_profit'])
                    tp2_val = trade.get('take_profit_2', trade['take_profit'])
                    tp1_s = int(trade.get('tp1_share', 0.35) * 100)
                    tp2_s = int(trade.get('tp2_share', 0.65) * 100)
                    coin_note = tech_signal.get('coin_strategy_desc', 'Sniper Custom')
                    print(f"   └─ Bước 5 (Thực thi Sniper Trend - {ex_name_upper}): [THÀNH CÔNG] Mở MUA ${pos_amt:,.2f} tại ${trade['entry_price']:,.2f} | Rủi ro: ${risk_usd:,.2f} ({risk_pct:.1f}%) | TP1: ${tp1_val:,.2f} | TP2: ${tp2_val:,.2f} | SL: ${trade['stop_loss']:,.2f}")
                    msg = (
                        f"🎯 *MỞ LỆNH MUA SNIPER TREND - {ex_name_upper}* 🎯\n\n"
                        f"🏦 *Sàn giao dịch:* `{ex_name_upper}`\n"
                        f"{macro_info}"
                        f"• *Cặp coin:* `{symbol}`\n"
                        f"• *Khối lượng vào:* `{sizing_desc}`\n"
                        f"• *Chiến lược riêng:* _{coin_note}_\n"
                        f"• *Giá Mua (Entry):* `${trade['entry_price']:,.2f}`\n"
                        f"• *Mục tiêu TP1 (+{trade.get('tp1_pct', 0):.1f}%):* `${tp1_val:,.2f}` (Chốt {tp1_s}% & kéo SL về Entry)\n"
                        f"• *Mục tiêu TP2 (+{trade.get('tp2_pct', 0):.1f}%):* `${tp2_val:,.2f}` (Gồng {tp2_s}% còn lại)\n"
                        f"• *Cắt lỗ SL (-{trade.get('sl_pct', 0):.1f}%):* `${trade['stop_loss']:,.2f}`\n\n"
                        f"🧠 *Gemini AI Audit:* Điểm `{ai_audit.confidence_score}/10` (Yêu cầu >={min_required_score})\n"
                        f"• *Lý do:* {ai_audit.ai_reasoning}\n\n"
                        f"🛡️ *Cơ chế:* Chạm TP1 tự động khóa rủi ro về 0%, gồng {tp2_s}% vị thế miễn phí rủi ro!"
                    )
                send_telegram_alert(msg)
                # Chạy đối soát ngay sau khi mở lệnh mới
                run_periodic_reconciliation()
            else:
                print(f"   └─ Bước 5 (Thực thi lệnh {ex_name_upper}): [BỎ QUA] Coin {symbol} đã có vị thế OPEN trên {ex_name_upper} hoặc đang trong cooldown.")

            time.sleep(1)

def run_periodic_reconciliation():
    """
    Thực hiện đối soát định kỳ trạng thái giữa Local và Exchange theo RECONCILIATION_INTERVAL_SEC (300s).
    Phát hiện và xử lý kịp thời các sai lệch: missing/ghost positions, missing SL/TP, leverage mismatch.
    Fail-Closed (ADJ-1): Bất kỳ lỗi fetch / snapshot unverified / exception nào đều kích hoạt Global Kill Switch.
    """
    if not getattr(config, "USE_TESTNET", False) and not getattr(config, "ENABLE_LIVE_TRADING", False):
        print("ℹ️ [PAPER MODE] Bỏ qua đối soát sàn Testnet/Live trong chế độ Paper thuần túy.")
        return

    from exchange_reconciliation import kill_switch, KillSwitchTrigger, Severity
    from paper_trader import get_current_trades_file
    try:
        local_trades = AtomicStateManager.safe_load_json(get_current_trades_file(), allow_missing=True)
        live_state = fetch_live_exchange_state()
        if hasattr(live_state, "is_verified") and not live_state.is_verified:
            reasons_str = '; '.join(live_state.unverified_reasons)
            print(f"🚨 [RECONCILIATION UNVERIFIED]: {live_state.unverified_reasons}")
            kill_switch.trigger(
                trigger_code=KillSwitchTrigger.EXCHANGE_DISCONNECTED,
                severity=Severity.CRITICAL,
                reason=f"Periodic reconciliation unverified: {reasons_str}",
                details={"unverified_reasons": list(live_state.unverified_reasons)},
            )
            send_telegram_alert(
                f"🚨 *RECONCILIATION UNVERIFIED*\n"
                f"Không thể xác minh trạng thái sàn ({reasons_str}).\n"
                f"Mọi lệnh mở mới bị khóa bởi Global Kill Switch!"
            )
            return

        results = reconciliation_engine.reconcile_portfolio(
            local_positions=local_trades,
            exchange_positions_map=live_state,
            open_orders_map=live_state.ord_map if hasattr(live_state, "ord_map") else None
        )
        has_critical = any(r.status in [ReconciliationStatus.CRITICAL, ReconciliationStatus.FAIL] for r in results.values())
        if has_critical:
            print("🚨 [RECONCILIATION]: Phát hiện sai lệch nghiêm trọng giữa Local và Exchange!")
            send_telegram_alert("🚨 *RECONCILIATION MISMATCH DETECTED*\nNew orders blocked by Kill Switch until verified clean.")
        else:
            print("⚖️ [RECONCILIATION]: Đối soát thành công - Local và Exchange đồng nhất.")
    except Exception as e:
        print(f"⚠️ [RECONCILIATION ERROR]: {e}")
        try:
            kill_switch.trigger(
                trigger_code=KillSwitchTrigger.EXCHANGE_DISCONNECTED,
                severity=Severity.CRITICAL,
                reason=f"Periodic reconciliation exception (fail-closed): {e}",
                details={"error": str(e)},
            )
        except Exception:
            pass

def monitor_paper_trades():
    """Kiểm tra xem có lệnh mô phỏng nào khớp TP1/TP2/SL không để báo Telegram"""
    closed_events = check_and_update_paper_trades()
    for trade, result_title in closed_events:
        ex_name_upper = trade.get('exchange', 'binance').upper()
        is_short = trade.get('strategy_type') == 'FUTURES_SHORT' or trade.get('side') in ('SHORT', 'SELL')
        entry_label = "Giá Bán (Short Entry)" if is_short else "Giá Mua (Entry)"
        pos_badge = "📉 VỊ THẾ BÁN KHỐNG (SHORT)" if is_short else "🎯 VỊ THẾ MUA (LONG)"

        # Nếu là sự cố bảo vệ / thất bại dời Stop Loss (F-R5-7) -> BẮT BUỘC cảnh báo CRITICAL, cấm báo "Rủi ro bằng 0%!"
        if (
            trade.get("protection_status") == "RECOVERY_REQUIRED"
            or trade.get("status") == "RECOVERY_REQUIRED"
            or trade.get("is_protected") is False
            or "THẤT BẠI" in str(result_title).upper()
        ):
            msg = (
                f"🚨 *CẢNH BÁO KHẨN CẤP BẢO VỆ ({pos_badge}) - {ex_name_upper}* 🚨\n\n"
                f"🏦 *Sàn giao dịch:* `{ex_name_upper}`\n"
                f"• *Cặp coin:* `{trade['symbol']}`\n"
                f"• *Sự kiện:* {result_title}\n"
                f"• *Trạng thái bảo vệ:* `{trade.get('protection_status', 'RECOVERY_REQUIRED')}` (`is_protected={trade.get('is_protected')}`)\n"
                f"• *{entry_label}:* `${trade['entry_price']:,.2f}` | *Stop Loss hiện tại:* `${trade.get('stop_loss', 0):,.2f}`\n"
                f"• *Lỗi:* `{trade.get('sl_replacement_error', 'UNKNOWN_PROTECTION_STATE')}`\n\n"
                f"⛔ *Kill Switch đã kích hoạt — Dừng mở lệnh mới cho đến khi xác minh Stop Loss trên sàn!*"
            )
        # Nếu là sự kiện TP1 thành công (lệnh vẫn đang mở tiếp tục gồng và ĐÃ bảo vệ)
        elif trade.get("status") == "OPEN":
            tp1_share_pct = int(trade.get('tp1_share', 0.35) * 100)
            msg = (
                f"🔔 *CẬP NHẬT {pos_badge} - {ex_name_upper}* 🔔\n\n"
                f"🏦 *Sàn giao dịch:* `{ex_name_upper}`\n"
                f"• *Cặp coin:* `{trade['symbol']}`\n"
                f"• *Sự kiện:* {result_title}\n"
                f"• *{entry_label}:* `${trade['entry_price']:,.2f}` ➔ *Đã chốt {tp1_share_pct}% tại:* `${trade.get('tp1_price', 0):,.2f}`\n"
                f"• *Mục tiêu tiếp theo (TP2):* `${trade.get('take_profit_2', 0):,.2f}`\n\n"
                f"🛡️ *Stop Loss đã được dời về Entry: Rủi ro bằng 0%!*"
            )
        else:
            pnl_usd_val = trade.get('pnl_usd')
            usd_str = f" (${pnl_usd_val:+,.2f})" if pnl_usd_val is not None else ""
            pnl_val = trade.get('pnl_pct', 0)
            pnl_icon = "🟢" if pnl_val >= 0 else "🔴"
            msg = (
                f"🔔 *KẾT QUẢ ĐÓNG {pos_badge} - {ex_name_upper}* 🔔\n\n"
                f"🏦 *Sàn giao dịch:* `{ex_name_upper}`\n"
                f"• *Cặp coin:* `{trade['symbol']}`\n"
                f"• *Kết quả:* {result_title}\n"
                f"• *{entry_label}:* `${trade['entry_price']:,.2f}`\n"
                f"• *Giá Khớp Đóng:* `${trade.get('close_price', 0):,.2f}`\n"
                f"• *Tổng PnL:* {pnl_icon} `{pnl_val:+.2f}%`{usd_str}\n"
                f"• *Điểm AI ban đầu:* `{trade.get('ai_score', 0)}/10`\n\n"
                f"📊 *Dữ liệu đã được lưu vào nhật ký Paper Trading ({ex_name_upper}).*"
            )
        print(f"📢 [PAPER TRADE EVENT {ex_name_upper}] {trade['symbol']} -> {result_title}")
        send_telegram_alert(msg)

    if closed_events:
        # Đối soát lại sàn ngay sau khi có vị thế đóng
        run_periodic_reconciliation()

def main():
    model_name = getattr(config, 'GEMINI_PRIMARY_MODEL', 'gemini-3.6-flash')
    print("==================================================")
    print(f"🤖 HYBRID CRYPTO TRADING BOT (PYTHON + {model_name}) ")
    print("==================================================")
    print(f"📊 Danh sách coin theo dõi: {config.SYMBOLS}")
    print(f"⏱️ Chu kỳ quét: Mỗi {config.SLEEP_INTERVAL_SECONDS // 60} phút.")
    print("==================================================")

    # 🛡️ BƯỚC KHỞI ĐỘNG BẮT BUỘC: ĐỐI SOÁT TRẠNG THÁI VÀ PHỤC HỒI SỰ CỐ (STARTUP BARRIER)
    print("🛡️ [STARTUP RECOVERY & EXCHANGE RECONCILIATION] Đang kiểm tra đối soát an toàn...")
    from paper_trader import get_current_trades_file
    trades_path = get_current_trades_file()
    if not getattr(config, "USE_TESTNET", False) and not getattr(config, "ENABLE_LIVE_TRADING", False):
        try:
            local_paper_trades = AtomicStateManager.safe_load_json(trades_path, allow_missing=True)
            if not isinstance(local_paper_trades, list):
                raise ValueError(f"Paper trades state {trades_path} must be a list, got {type(local_paper_trades).__name__}")
            rec_ok = True
        except Exception as paper_err:
            rec_ok = False
            kill_switch.trigger(
                trigger_code=KillSwitchTrigger.CORRUPTED_LOCAL_STATE,
                severity=Severity.CRITICAL,
                reason=f"Pure Paper Mode startup state check failed for {trades_path}: {paper_err}",
                details={"file": trades_path, "error": str(paper_err)},
            )
    else:
        rec_ok, _ = crash_recovery_manager.perform_startup_recovery(
            environment=resolve_exchange_environment(),
            local_trades_file=trades_path,
        )
    if not rec_ok:
        print("🚨 [STARTUP CRITICAL]: Startup Recovery THẤT BẠI! Hệ thống bị khóa giao dịch.")
        send_telegram_alert(
            "🚨 *STARTUP BARRIER REJECTED* 🚨\n\n"
            "• *Trạng thái:* `TRADING_HALTED`\n"
            "• *Nguyên nhân:* Phát hiện sai lệch trạng thái giữa Local và Exchange hoặc file state hỏng.\n"
            "• *Hành động:* Đã khóa toàn bộ lệnh mở mới để bảo vệ an toàn vốn!"
        )
    else:
        print("✅ [STARTUP RECOVERY]: Đối soát khởi động THÀNH CÔNG. Cho phép kích hoạt giao dịch.")
        send_telegram_alert("🚀 *Hệ thống khởi động thành công! Đã vượt qua kiểm định an toàn đối soát sàn.*")

    # Kích hoạt luồng tương tác 2 chiều với Telegram
    start_telegram_listener(scan_callback=run_bot_cycle)

    last_reconciliation_time = time.time()

    while True:
        try:
            # 1. Kiểm tra khớp lệnh các vị thế đang mở
            monitor_paper_trades()

            # 2. Phân tích quét tín hiệu mới
            run_bot_cycle()

            # 3. Đối soát định kỳ (RECONCILIATION_INTERVAL_SEC - mặc định 300s)
            rec_interval = getattr(config, 'RECONCILIATION_INTERVAL_SEC', 300)
            if time.time() - last_reconciliation_time >= rec_interval:
                run_periodic_reconciliation()
                last_reconciliation_time = time.time()

        except Exception as e:
            print(f"❌ Lỗi hệ thống: {e}")
        finally:
            # 4. Thu hồi và giải phóng 100% RAM dư thừa về cho hệ điều hành
            release_system_memory()

        print(f"😴 Chờ {config.SLEEP_INTERVAL_SECONDS // 60} phút cho lần quét tiếp theo...")
        time.sleep(config.SLEEP_INTERVAL_SECONDS)

if __name__ == "__main__":
    main()