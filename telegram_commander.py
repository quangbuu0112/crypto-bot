"""
Module tương tác 2 chiều với Telegram Bot (Interactive Telegram Commander).
Cho phép người dùng gửi lệnh điều khiển qua Telegram để:
  - /balance  : Xem số dư ví Binance & Bybit Testnet
  - /orders   : Xem các lệnh đang mở (OPEN) và lịch sử khớp lệnh
  - /market   : Xem đánh giá Macro Gatekeeper (BTC + Fear & Greed)
  - /scan     : Kích hoạt quét thị trường ngay lập tức
  - /status   : Xem trạng thái vận hành của bot
  - /help     : Xem danh sách lệnh điều khiển
"""

import json
import os
import threading
import time
import ctypes
from datetime import datetime, timezone
import requests
from concurrent.futures import ThreadPoolExecutor
import config
from market_gatekeeper import check_market_health
from paper_trader import load_trades
import multi_exchange_trader

_start_time = datetime.now()

# Persistent HTTP Session với Connection Pooling cố định
_http_session = requests.Session()
adapter = requests.adapters.HTTPAdapter(pool_connections=5, pool_maxsize=10, max_retries=2)
_http_session.mount('https://', adapter)
_http_session.mount('http://', adapter)

# Giới hạn tối đa 3 worker thread xử lý lệnh (thay vì spawn vô hạn thread)
_thread_pool = ThreadPoolExecutor(max_workers=3, thread_name_prefix="TgWorker")

def reply_telegram(chat_id: str, text: str):
    """Gửi tin nhắn phản hồi về Telegram của người dùng (có fallback plain text nếu lỗi Markdown)"""
    token = str(config.TELEGRAM_BOT_TOKEN).strip() if config.TELEGRAM_BOT_TOKEN else ""
    if not token:
        return
    url = f"https://api.telegram.org/bot{token}/sendMessage"
    payload = {
        "chat_id": chat_id,
        "text": text,
        "parse_mode": "Markdown"
    }
    try:
        res = _http_session.post(url, json=payload, timeout=10)
        # Nếu Telegram báo lỗi 400 (lỗi entity Markdown parse), tự động gửi lại dưới dạng plain text
        if res.status_code != 200:
            plain_text = text.replace("*", "").replace("`", "").replace("_", "")
            _http_session.post(url, json={"chat_id": chat_id, "text": plain_text}, timeout=10)
    except Exception as e:
        print(f"❌ [Telegram Commander] Lỗi gửi tin nhắn: {e}")

def send_telegram_document(chat_id: str, file_path: str, caption: str = "") -> bool:
    """Gửi file đính kèm (CSV, JSON, LOG...) trực tiếp về Telegram chat của người dùng"""
    token = str(config.TELEGRAM_BOT_TOKEN).strip() if config.TELEGRAM_BOT_TOKEN else ""
    if not token or not os.path.exists(file_path):
        return False
    url = f"https://api.telegram.org/bot{token}/sendDocument"
    try:
        with open(file_path, 'rb') as f:
            files = {'document': f}
            data = {'chat_id': chat_id, 'caption': caption, 'parse_mode': 'Markdown'}
            res = requests.post(url, data=data, files=files, timeout=30)
            return res.status_code == 200
    except Exception as e:
        print(f"❌ [Telegram Commander] Lỗi gửi file {file_path}: {e}")
        return False

def get_help_message() -> str:
    return (
        "🤖 *DANH SÁCH LỆNH ĐIỀU KHIỂN BOT* 🤖\n\n"
        "🎯 `/risk [số_%]` hoặc `/ruiro [số_%]`\n"
        "└─ Xem hoặc chỉnh % rủi ro mỗi lệnh theo ATR (VD: `/risk 1.5` hoặc `/risk 2.0`)\n\n"
        "💵 `/amount [số_tiền]` hoặc `/tien [số_tiền]`\n"
        "└─ Xem hoặc chuyển sang đi vốn cố định (VD: `/amount 100`)\n\n"
        "💰 `/balance` hoặc `/sodu`\n"
        "└─ Kiểm tra số dư ví trên Binance & Bybit Testnet\n\n"
        "📜 `/orders` hoặc `/lenh`\n"
        "└─ Xem các vị thế đang chạy & lịch sử chốt lời/cắt lỗ\n\n"
        "📊 `/report` hoặc `/thongke`\n"
        "└─ Báo cáo tổng hợp hiệu suất (Win Rate %, Tổng PnL %, Lãi/Lỗ trung bình)\n\n"
        "📥 `/export` hoặc `/taive`\n"
        "└─ Tải toàn bộ file thống kê CSV & JSON trực tiếp về máy\n\n"
        "🌐 `/market` hoặc `/vimo`\n"
        "└─ Xem báo cáo Macro Gatekeeper (BTC & Fear & Greed)\n\n"
        "⚡ `/scan` hoặc `/quet`\n"
        "└─ Kích hoạt quét 5 đồng coin ngay lập tức\n\n"
        "ℹ️ `/status`\n"
        "└─ Xem trạng thái hệ thống, model AI, cấu hình Quản trị Vốn\n\n"
        "🗑️ `/reset_paper` hoặc `/reset`\n"
        "└─ Xóa sạch lịch sử giao dịch & reset số dư về $500/sàn (có sao lưu backup)\n\n"
        "🛑 `/kill` hoặc `/halt`\n"
        "└─ Kích hoạt khẩn cấp Global Kill Switch, chặn toàn bộ lệnh mở mới ngay lập tức\n\n"
        "▶️ `/resume`\n"
        "└─ Khôi phục giao dịch an toàn (sau khi kiểm định đối soát sàn thành công)\n\n"
        "⚖️ `/reconcile` hoặc `/doisoat`\n"
        "└─ Đối soát tức thì vị thế, số dư, lệnh treo giữa Local và Exchange\n\n"
        "💡 *Mẹo:* Bạn chỉ cần gõ tên lệnh (VD: `kill`, `resume`, `reconcile`, `report`) mà không cần dấu `/` cũng được!"
    )


def handle_balance_command(chat_id: str):
    from paper_trader import get_current_paper_balance, load_trades, get_live_exchange_price

    bal_data = get_current_paper_balance()
    initial_cap_per_ex = float(getattr(config, 'INITIAL_PAPER_BALANCE_PER_EXCHANGE', 500.0))
    exchanges = getattr(config, 'PAPER_EXCHANGES', ['binance', 'bybit'])
    total_initial = initial_cap_per_ex * len(exchanges)

    bal_binance = bal_data.get('binance', initial_cap_per_ex)
    bal_bybit = bal_data.get('bybit', initial_cap_per_ex)
    bal_total = bal_data.get('total', total_initial)

    binance_realized = bal_binance - initial_cap_per_ex
    binance_roi = (binance_realized / initial_cap_per_ex) * 100.0 if initial_cap_per_ex > 0 else 0.0

    bybit_realized = bal_bybit - initial_cap_per_ex
    bybit_roi = (bybit_realized / initial_cap_per_ex) * 100.0 if initial_cap_per_ex > 0 else 0.0

    total_realized = bal_total - total_initial
    total_roi = (total_realized / total_initial) * 100.0 if total_initial > 0 else 0.0

    trades = load_trades()
    open_binance = [t for t in trades if t.get("status") == "OPEN" and t.get("exchange", "binance").lower() == "binance"]
    open_bybit = [t for t in trades if t.get("status") == "OPEN" and t.get("exchange", "binance").lower() == "bybit"]

    def format_exchange_portfolio(ex_name, total_equity, open_trades):
        in_trade_usd = sum(float(t.get('position_size_usdt', getattr(config, 'ORDER_AMOUNT_USDT', 50.0))) for t in open_trades)
        free_cash_usd = max(0.0, total_equity - in_trade_usd)
        
        ex_realized = total_equity - initial_cap_per_ex
        ex_roi = (ex_realized / initial_cap_per_ex) * 100.0 if initial_cap_per_ex > 0 else 0.0

        res = (
            f"🏦 *SÀN {ex_name.upper()} PAPER:*\n"
            f"• *Tổng tài sản:* `💵 ${total_equity:,.2f} USDT` (Realized: `{ex_realized:+,.2f} USDT` / `{ex_roi:+.2f}%`)\n"
            f"• *Số dư USDT còn lại (Free Cash):* `🟢 ${free_cash_usd:,.2f} USDT`\n"
            f"• *Vốn đang giữ trong coin (In-Trade):* `💼 ${in_trade_usd:,.2f} USDT` ({len(open_trades)} coin)\n"
        )

        if not open_trades:
            res += "  └─ _Đang giữ 100% Tiền mặt USDT (Chưa mua coin nào)_\n\n"
        else:
            res += "• *Chi tiết các coin đang nắm giữ:*\n"
            for t in open_trades:
                sym = t['symbol']
                entry_p = float(t.get('entry_price', 0))
                pos_usd = float(t.get('position_size_usdt', getattr(config, 'ORDER_AMOUNT_USDT', 50.0)))
                coin_qty = (pos_usd / entry_p) if entry_p > 0 else 0.0
                curr_p = get_live_exchange_price(sym, ex_name) or entry_p
                
                is_short = t.get('strategy_type') == 'FUTURES_SHORT' or t.get('side') in ('SHORT', 'SELL')
                if is_short:
                    unrealized_pct = ((entry_p - curr_p) / entry_p * 100.0) if entry_p > 0 else 0.0
                    strat_tag = "📉 Short"
                    action_label = "Đã bán (Short)"
                else:
                    unrealized_pct = ((curr_p - entry_p) / entry_p * 100.0) if entry_p > 0 else 0.0
                    strat_tag = "🎯 Trend" if t.get('strategy_type') == 'SNIPER_TREND' else "📦 Sideway"
                    action_label = "Đã mua (Long)"

                unrealized_usd = pos_usd * (unrealized_pct / 100.0)
                pnl_icon = "🟢" if unrealized_pct >= 0 else "🔴"
                tp1_info = " (✅ Đã chốt TP1)" if t.get('tp1_hit') else ""
                target_tp_val = float(t.get('take_profit_2', t.get('take_profit', 0)))

                res += (
                    f"  {pnl_icon} *{sym}* `[{strat_tag}]`{tp1_info}\n"
                    f"    ├─ {action_label}: `💵 ${pos_usd:,.2f} USDT` ({coin_qty:.4f} {sym.split('/')[0]} @ `${entry_p:,.2f}`)\n"
                    f"    ├─ Giá hiện tại: `${curr_p:,.2f}` | Lãi/Lỗ: *`{unrealized_pct:+.2f}%`* (`{unrealized_usd:+,.2f} USDT`)\n"
                    f"    └─ Cắt lỗ (SL): `${float(t.get('stop_loss', 0)):,.2f}` | TP: `${target_tp_val:,.2f}`\n"
                )
            res += "\n"
        return res, in_trade_usd, free_cash_usd

    binance_str, in_trade_binance, free_binance = format_exchange_portfolio("binance", bal_binance, open_binance)
    bybit_str, in_trade_bybit, free_bybit = format_exchange_portfolio("bybit", bal_bybit, open_bybit)

    total_in_trade = in_trade_binance + in_trade_bybit
    total_free_cash = free_binance + free_bybit

    msg = (
        "💰 *BÁO CÁO CHI TIẾT SỐ DƯ & DANH MỤC COIN* 💰\n"
        "📄 *Chế độ:* `Live Dual-Exchange Paper Trading`\n\n"
        f"{binance_str}"
        f"{bybit_str}"
        "💼 *TỔNG HỢP DANH MỤC TOÀN HỆ THỐNG:*\n"
        f"• *Tổng vốn ban đầu:* `${total_initial:,.2f} USDT`\n"
        f"• *Tổng tài sản hiện tại:* `💵 ${bal_total:,.2f} USDT`\n"
        f"• *Tổng USDT tiền mặt khả dụng:* `🟢 ${total_free_cash:,.2f} USDT`\n"
        f"• *Tổng vốn đang nằm trong coin:* `💼 ${total_in_trade:,.2f} USDT` ({len(open_binance) + len(open_bybit)} vị thế)\n"
        f"• *Tổng Lợi nhuận đã chốt (Realized PnL):* `{total_realized:+,.2f} USDT` (`{total_roi:+.2f}%`)\n\n"
    )

    # Nếu có cấu hình Testnet thì truy vấn thêm số dư sàn Testnet
    if getattr(config, 'USE_TESTNET', False) or (getattr(config, 'BINANCE_TESTNET_API_KEY', '') and getattr(config, 'BINANCE_TESTNET_SECRET', '')):
        try:
            balances = multi_exchange_trader.check_all_testnet_balances()
            msg += "🏦 *SỐ DƯ SÀN TESTNET THỰC TẾ (API TESTNET):*\n"
            for ex_name, data in balances.items():
                msg += f"• *Sàn {ex_name.upper()}:* "
                if data.get("success"):
                    assets = data.get("assets", {})
                    usdt_info = assets.get("USDT", {})
                    usdt_total = usdt_info.get("total", 0)
                    msg += f"`{usdt_total:,.2f} USDT`\n"
                else:
                    msg += "`Chưa kết nối / Lỗi API`\n"
            msg += "\n"
        except Exception:
            pass

    msg += "💡 *Mẹo:* Bạn có thể gõ `/orders` để xem lịch sử lệnh, hoặc `/report` để xem thống kê hiệu suất."
    reply_telegram(chat_id, msg)

def handle_orders_command(chat_id: str):
    trades = load_trades()
    open_binance = [t for t in trades if t.get("status") == "OPEN" and t.get("exchange", "binance") == "binance"]
    open_bybit = [t for t in trades if t.get("status") == "OPEN" and t.get("exchange", "binance") == "bybit"]
    closed_trades = [t for t in trades if t.get("status") != "OPEN"]

    msg = "📜 *BÁO CÁO VỊ THẾ & LỊCH SỬ LỆNH (DUAL-EXCHANGE)* 📜\n\n"

    def format_open_trade(t):
        is_short = t.get("strategy_type") == "FUTURES_SHORT" or t.get("side") in ("SHORT", "SELL")
        if is_short:
            strat_icon = "📉"
            strat_label = "FUTURES SHORT"
        elif t.get("strategy_type") == "SIDEWAY_RANGE":
            strat_icon = "📦"
            strat_label = "SIDEWAY RANGE"
        else:
            strat_icon = "🎯"
            strat_label = "SNIPER TREND"

        pos_sz = t.get('position_size_usdt', getattr(config, 'ORDER_AMOUNT_USDT', 50.0))
        risk_u = t.get('risk_usd', 0.0)
        risk_p = t.get('risk_pct', 0.0)
        size_desc = f"${pos_sz:,.2f} USDT (Rủi ro: ${risk_u:,.2f} ~ {risk_p:.1f}%)" if risk_u > 0 else f"${pos_sz:,.2f} USDT"

        if t.get("strategy_type") == "SIDEWAY_RANGE":
            return (
                f"• {strat_icon} *{t['symbol']}* `[{strat_label}]` (AI: `{t.get('ai_score', 'N/A')}/10`)\n"
                f"  ├─ Khối lượng vào: `{size_desc}`\n"
                f"  ├─ Giá Mua (Entry): `${t['entry_price']:,.2f}`\n"
                f"  ├─ TP: `${t.get('take_profit', 0):,.2f}` (+{t.get('tp_pct', 0):.1f}%)\n"
                f"  ├─ Cắt lỗ SL: `${t.get('stop_loss', 0):,.2f}` (-{t.get('sl_pct', 0):.1f}%)\n"
                f"  └─ Mở lúc: `{t.get('opened_at', 'N/A')}`\n"
            )
        elif is_short:
            tp1_share_pct = int(t.get('tp1_share', 0.35) * 100)
            tp2_share_pct = int(t.get('tp2_share', 0.65) * 100)
            tp1_status = f"✅ ĐÃ CHỐT {tp1_share_pct}%" if t.get("tp1_hit") else f"${t.get('take_profit_1', t.get('take_profit', 0)):,.2f} (+{t.get('tp1_pct', 0):.1f}%)"
            sl_desc = f"${t.get('stop_loss', 0):,.2f} (🛡️ Hòa vốn Entry)" if t.get("tp1_hit") else f"${t.get('stop_loss', 0):,.2f} (-{t.get('sl_pct', 0):.1f}%)"
            return (
                f"• {strat_icon} *{t['symbol']}* `[{strat_label}]` (AI: `{t.get('ai_score', 'N/A')}/10`)\n"
                f"  ├─ Khối lượng vào: `{size_desc}`\n"
                f"  ├─ Giá Bán (Short Entry): `${t['entry_price']:,.2f}`\n"
                f"  ├─ TP1 (Chốt {tp1_share_pct}%): `{tp1_status}`\n"
                f"  ├─ TP2 (Gồng {tp2_share_pct}%): `${t.get('take_profit_2', t.get('take_profit', 0)):,.2f}` (+{t.get('tp2_pct', t.get('tp_pct', 0)):.1f}%)\n"
                f"  ├─ Cắt lỗ SL: `{sl_desc}`\n"
                f"  └─ Mở lúc: `{t.get('opened_at', 'N/A')}`\n"
            )
        else:
            tp1_share_pct = int(t.get('tp1_share', 0.35) * 100)
            tp2_share_pct = int(t.get('tp2_share', 0.65) * 100)
            tp1_status = f"✅ ĐÃ CHỐT {tp1_share_pct}%" if t.get("tp1_hit") else f"${t.get('take_profit_1', t.get('take_profit', 0)):,.2f} (+{t.get('tp1_pct', 0):.1f}%)"
            sl_desc = f"${t.get('stop_loss', 0):,.2f} (🛡️ Hòa vốn Entry)" if t.get("tp1_hit") else f"${t.get('stop_loss', 0):,.2f} (-{t.get('sl_pct', 0):.1f}%)"
            return (
                f"• {strat_icon} *{t['symbol']}* `[{strat_label}]` (AI: `{t.get('ai_score', 'N/A')}/10`)\n"
                f"  ├─ Khối lượng vào: `{size_desc}`\n"
                f"  ├─ Giá Mua (Entry): `${t['entry_price']:,.2f}`\n"
                f"  ├─ TP1 (Chốt {tp1_share_pct}%): `{tp1_status}`\n"
                f"  ├─ TP2 (Gồng {tp2_share_pct}%): `${t.get('take_profit_2', t.get('take_profit', 0)):,.2f}` (+{t.get('tp2_pct', t.get('tp_pct', 0)):.1f}%)\n"
                f"  ├─ Cắt lỗ SL: `{sl_desc}`\n"
                f"  └─ Mở lúc: `{t.get('opened_at', 'N/A')}`\n"
            )

    msg += f"🏦 *SÀN BINANCE ({len(open_binance)} vị thế OPEN):*\n"
    if open_binance:
        for t in open_binance:
            msg += format_open_trade(t)
    else:
        msg += "• _Hiện không có vị thế nào đang mở trên Binance._\n"

    msg += f"\n🏦 *SÀN BYBIT ({len(open_bybit)} vị thế OPEN):*\n"
    if open_bybit:
        for t in open_bybit:
            msg += format_open_trade(t)
    else:
        msg += "• _Hiện không có vị thế nào đang mở trên Bybit._\n"

    msg += f"\n🏁 *6 LỆNH ĐÃ ĐÓNG GẦN NHẤT:*\n"
    if closed_trades:
        for t in closed_trades[-6:]:
            ex_tag = t.get('exchange', 'binance').upper()
            status_icon = "🟢" if "TP" in t.get("status", "") or "BE" in t.get("status", "") else "🔴"
            pnl = t.get("pnl_pct", 0)
            pnl_sign = f"+{pnl:.1f}%" if pnl >= 0 else f"{pnl:.1f}%"
            pnl_usd_val = t.get("pnl_usd")
            usd_sign = f" (+${pnl_usd_val:,.2f})" if (pnl_usd_val is not None and pnl_usd_val >= 0) else (f" (-${abs(pnl_usd_val):,.2f})" if pnl_usd_val is not None else "")
            if t.get("strategy_type") == "FUTURES_SHORT" or t.get("side") in ("SHORT", "SELL"):
                s_type = "📉 Short"
            elif t.get("strategy_type") == "SIDEWAY_RANGE":
                s_type = "📦 Sideway"
            else:
                s_type = "🎯 Trend"
            msg += (
                f"{status_icon} `[{ex_tag}]` *{t['symbol']}* ({s_type}) | `{t.get('status')}`\n"
                f"  ├─ PnL: *{pnl_sign}*{usd_sign} | Entry: `${t['entry_price']:,.2f}` -> Đóng: `${t.get('close_price', 0):,.2f}`\n"
                f"  └─ Thời gian: `{t.get('closed_at', t.get('opened_at', 'N/A'))}`\n"
            )
    else:
        msg += "• _Chưa có lịch sử lệnh đã đóng._\n"

    reply_telegram(chat_id, msg)

def handle_market_command(chat_id: str):
    reply_telegram(chat_id, "⏳ *Đang gửi yêu cầu phân tích bối cảnh BTC & Fear & Greed...*")
    market_health = check_market_health(force_refresh=True)
    if not market_health:
        reply_telegram(chat_id, "❌ Không thể lấy dữ liệu bối cảnh thị trường.")
        return

    can_long = market_health.can_open_trades
    can_short = getattr(market_health, 'can_open_short', True)
    status_long = "🟢 AN TOÀN VÀO LỆNH LONG" if can_long else "🔴 KHÓA LỆNH LONG (RỦI RO CAO)"
    status_short = "🟢 CHO PHÉP SHORT HEDGE" if can_short else "⚪ TẮT SHORT"
    min_score_long = market_health.min_confidence_score
    min_score_short = getattr(market_health, 'min_confidence_score_short', 7)

    msg = (
        "🌐 *BÁO CÁO MACRO GATEKEEPER* 🌐\n\n"
        f"• *Lệnh Mua (Long):* *{status_long}*\n"
        f"• *Lệnh Bán (Short):* *{status_short}*\n"
        f"• *Chế độ thị trường:* `{market_health.market_regime}`\n"
        f"• *Tâm lý F&G:* {market_health.fng_summary}\n"
        f"• *Điểm AI tối thiểu:* `Long >={min_score_long}/10` | `Short >={min_score_short}/10`\n\n"
        f"🧠 *Nhận định BTC:* {market_health.summary}"
    )
    reply_telegram(chat_id, msg)

def update_env_variable(key: str, value: str):
    """Cập nhật hoặc thêm biến môi trường vào file .env để lưu vĩnh viễn trên Server"""
    env_path = os.path.join(os.path.dirname(__file__), ".env")
    if not os.path.exists(env_path):
        try:
            with open(env_path, "w", encoding="utf-8") as f:
                f.write(f"{key}={value}\n")
        except Exception as e:
            print(f"❌ Lỗi ghi file .env: {e}")
        return

    lines = []
    found = False
    try:
        with open(env_path, "r", encoding="utf-8") as f:
            for line in f:
                if line.strip().startswith(f"{key}="):
                    lines.append(f"{key}={value}\n")
                    found = True
                else:
                    lines.append(line)
        if not found:
            lines.append(f"{key}={value}\n")

        with open(env_path, "w", encoding="utf-8") as f:
            f.writelines(lines)
    except Exception as e:
        print(f"❌ Lỗi cập nhật file .env: {e}")

def handle_risk_command(chat_id: str, tokens: list):
    """Xử lý lệnh xem và điều chỉnh % rủi ro mỗi lệnh theo ATR"""
    current_mode = getattr(config, "POSITION_SIZING_MODE", "ATR_RISK")
    current_risk_pct = getattr(config, "RISK_PER_TRADE_PCT", 0.015) * 100
    max_cap = getattr(config, "MAX_POSITION_CAP_PCT", 0.25) * 100
    if len(tokens) == 1:
        import portfolio_risk_engine
        heat = portfolio_risk_engine.get_portfolio_heat()
        max_total = getattr(config, "MAX_TOTAL_OPEN_RISK", 0.04) * 100
        max_pos = getattr(config, "MAX_OPEN_POSITIONS", 3)
        max_long = getattr(config, "MAX_LONG_RISK", 0.03) * 100
        max_short = getattr(config, "MAX_SHORT_RISK", 0.03) * 100
        max_daily = getattr(config, "MAX_DAILY_LOSS", 0.03) * 100
        max_weekly = getattr(config, "MAX_WEEKLY_LOSS", 0.06) * 100

        msg = (
            "🎯 *QUẢN TRỊ RỦI RO & NHIỆT LƯỢNG DANH MỤC (PORTFOLIO HEAT)* 🎯\n\n"
            f"• *Chế độ:* `{current_mode}`\n"
            f"• *Rủi ro đơn lệnh (Trade Risk):* `{current_risk_pct:.1f}%` (Trần vị thế: `{max_cap:.0f}%`)\n"
            f"• *Tổng rủi ro đang mở:* `{heat['total_open_risk_pct']*100:.2f}%` / Trần `{max_total:.1f}%`\n"
            f"• *Ngân sách rủi ro còn lại:* `{heat['available_risk_budget_pct']*100:.2f}%`\n"
            f"• *Số vị thế đang mở:* `{heat['open_positions']}` / Tối đa `{max_pos}`\n"
            f"• *Rủi ro chiều LONG:* `{heat['long_risk_pct']*100:.2f}%` / Trần `{max_long:.1f}%`\n"
            f"• *Rủi ro chiều SHORT:* `{heat['short_risk_pct']*100:.2f}%` / Trần `{max_short:.1f}%`\n"
            f"• *Tổng giá trị vị thế (Gross):* `${heat['gross_exposure_usd']:,.2f}`\n\n"
            "🛡️ *Mạch ngắt bảo vệ tài khoản (Circuit Breakers):*\n"
            f"• Giới hạn lỗ ngày (Daily Loss): `{max_daily:.1f}%` tài khoản\n"
            f"• Giới hạn lỗ tuần (Weekly Loss): `{max_weekly:.1f}%` tài khoản\n\n"
            "👉 *Đổi mức rủi ro:* Gõ `/risk <số_%>` (Ví dụ: `/risk 1.5` hoặc `/risk 2.0`)"
        )
        reply_telegram(chat_id, msg)
        return

    try:
        val_str = tokens[1].replace("%", "").strip()
        val = float(val_str)
        if val < 0.1 or val > 10.0:
            reply_telegram(chat_id, "⚠️ Mức rủi ro mỗi lệnh hợp lệ từ 0.1% đến 10.0% tài khoản.")
            return

        risk_decimal = val / 100.0
        config.POSITION_SIZING_MODE = "ATR_RISK"
        config.RISK_PER_TRADE_PCT = risk_decimal

        update_env_variable("POSITION_SIZING_MODE", "ATR_RISK")
        update_env_variable("RISK_PER_TRADE_PCT", str(risk_decimal))

        msg = (
            "✅ *CẬP NHẬT MỨC RỦI RO ATR THÀNH CÔNG!* ✅\n\n"
            f"• *Chế độ:* `ATR_RISK (Động theo biến động)`\n"
            f"• *Mức rủi ro mới:* `{val:.1f}% tài khoản / lệnh`\n"
            f"• *Trần an toàn:* Tối đa 25% vốn / lệnh\n\n"
            "🎯 Mọi vị thế mới sẽ tự động tính toán khối lượng theo mức rủi ro này!"
        )
        reply_telegram(chat_id, msg)
    except ValueError:
        reply_telegram(chat_id, f"❌ Giá trị `{tokens[1]}` không hợp lệ. Vui lòng nhập số, ví dụ: `/risk 1.5`.")

def handle_amount_command(chat_id: str, tokens: list):
    current_mode = getattr(config, "POSITION_SIZING_MODE", "ATR_RISK")
    current_amt = getattr(config, "ORDER_AMOUNT_USDT", 50.0)

    if len(tokens) == 1:
        mode_desc = f"`ATR_RISK ({getattr(config, 'RISK_PER_TRADE_PCT', 0.015)*100:.1f}% vốn/lệnh)`" if current_mode == "ATR_RISK" else f"`FIXED (${current_amt:,.2f} USDT/lệnh)`"
        msg = (
            "💵 *CẤU HÌNH VỐN ĐI LỆNH (POSITION SIZING)* 💵\n\n"
            f"• *Chế độ hiện tại:* {mode_desc}\n"
            f"• *Số tiền cố định dự phòng:* `${current_amt:,.2f} USDT`\n\n"
            "💡 *Cách thay đổi:*\n"
            "• Gõ `/risk <số_%>` để dùng Quản trị rủi ro ATR (Khuyên dùng: `/risk 1.5`)\n"
            "• Gõ `/amount <số_tiền>` để chuyển sang đi tiền cố định (VD: `/amount 100`)"
        )
        reply_telegram(chat_id, msg)
        return

    try:
        new_amt_str = tokens[1].replace("$", "").replace(",", "").strip()
        new_amt = float(new_amt_str)
        if new_amt <= 0:
            reply_telegram(chat_id, "❌ Số tiền vào lệnh phải lớn hơn 0 USDT.")
            return
        if new_amt > 100000:
            reply_telegram(chat_id, "⚠️ Số tiền vào lệnh quá lớn (> $100,000). Vui lòng kiểm tra lại.")
            return

        config.POSITION_SIZING_MODE = "FIXED"
        config.ORDER_AMOUNT_USDT = new_amt

        update_env_variable("POSITION_SIZING_MODE", "FIXED")
        update_env_variable("ORDER_AMOUNT_USDT", str(new_amt))

        msg = (
            "✅ *CHUYỂN SANG ĐI VỐN CỐ ĐỊNH THÀNH CÔNG!* ✅\n\n"
            f"• *Chế độ:* `FIXED (Cố định)`\n"
            f"• *Số tiền mới:* `${new_amt:,.2f} USDT / lệnh`\n\n"
            "🎯 Từ chu kỳ tới, bot sẽ vào đúng số tiền cố định này cho mỗi lệnh."
        )
        reply_telegram(chat_id, msg)
    except ValueError:
        reply_telegram(chat_id, f"❌ Giá trị `{tokens[1]}` không hợp lệ. Vui lòng nhập số, ví dụ: `/amount 100`.")

def handle_status_command(chat_id: str):
    uptime_delta = datetime.now() - _start_time
    hours, remainder = divmod(int(uptime_delta.total_seconds()), 3600)
    minutes, seconds = divmod(remainder, 60)

    model_name = getattr(config, 'GEMINI_PRIMARY_MODEL', 'gemini-3.6-flash')
    fallback_name = getattr(config, 'GEMINI_FALLBACK_MODEL', 'gemini-3.5-flash-lite')
    dual_mode = "BẬT (Trend + Sideway)" if getattr(config, 'ENABLE_DUAL_REGIME', True) else "TẮT (Chỉ Trend)"
    sizing_mode = getattr(config, 'POSITION_SIZING_MODE', 'ATR_RISK')
    if sizing_mode == "ATR_RISK":
        sizing_desc = f"ATR_RISK ({getattr(config, 'RISK_PER_TRADE_PCT', 0.015)*100:.1f}%/lệnh | Trần {getattr(config, 'MAX_POSITION_CAP_PCT', 0.25)*100:.0f}%)"
    else:
        sizing_desc = f"FIXED (${getattr(config, 'ORDER_AMOUNT_USDT', 50.0):,.2f} USDT/lệnh)"

    exchanges_str = ", ".join([e.upper() for e in getattr(config, 'PAPER_EXCHANGES', ['binance', 'bybit'])])
    cap_per_ex = getattr(config, 'INITIAL_PAPER_BALANCE_PER_EXCHANGE', 500.0)

    msg = (
        "📊 *THÔNG TIN HỆ THỐNG BOT (DUAL-EXCHANGE)* 📊\n\n"
        f"• *Chế độ giao dịch:* `Dual-Exchange Parallel Paper Trading`\n"
        f"  ├─ 🏦 *Sàn chạy song song:* `{exchanges_str}`\n"
        f"  └─ 💵 *Vốn giả lập:* `${cap_per_ex:,.0f} USDT / sàn` (Tổng `$1,000 USDT`)\n"
        f"• *Chiến lược:* `TRI-MODE: Trend + Sideway + Futures Short`\n"
        f"  ├─ 🎯 *Trend:* `35% TP1 (Hòa vốn) / 65% TP2 (Trailing EMA20)`\n"
        f"  ├─ 📦 *Sideway:* `Spring / Confirmed Bounce / Box Range (TP 1-1.5x ATR)`\n"
        f"  └─ 📉 *Short:* `Futures Short khi Downtrend / Bearish Engulfing`\n"
        f"• *Quản trị Vốn:* `{sizing_desc}`\n"
        f"• *Portfolio Risk Engine:* `BẬT (Trần 4.0% rủi ro | Max 3 vị thế | Guard 3% ngày)`\n"
        f"• *Thời gian chạy (Uptime):* `{hours}h {minutes}m {seconds}s`\n"
        f"• *Chu kỳ quét:* Mỗi `{config.SLEEP_INTERVAL_SECONDS // 60} phút`\n"
        f"• *Danh mục theo dõi:* `{', '.join(config.SYMBOLS)}`\n"
        f"• *Ngưỡng duyệt Gemini AI:* `>= {getattr(config, 'MIN_AI_CONFIDENCE_SCORE', 8)}/10 điểm`\n"
        f"• *Model AI:* `{model_name}` (Dự phòng: `{fallback_name}`)\n\n"
        "✅ *Trạng thái: Hoạt động bình thường 24/7!*"
    )
    reply_telegram(chat_id, msg)

def handle_report_command(chat_id: str):
    trades = load_trades()
    open_trades = [t for t in trades if t.get("status") == "OPEN"]
    closed_trades = [t for t in trades if t.get("status") != "OPEN"]

    if not closed_trades:
        info = "📊 *BÁO CÁO HIỆU SUẤT PAPER TRADING (DUAL-EXCHANGE)* 📊\n\n"
        if open_trades:
            info += (
                f"• _Chưa có lệnh nào đóng (TP/SL) để tính toán thống kê PnL._\n"
                f"• Hiện đang có *{len(open_trades)} vị thế đang mở* trên Binance & Bybit.\n\n"
                f"👉 Gõ `/orders` để theo dõi các lệnh đang chạy!"
            )
        else:
            info += (
                "• _Chưa có lịch sử giao dịch nào được ghi nhận._\n"
                "• Bot đang theo dõi và quét thị trường song song cả Binance & Bybit.\n\n"
                "👉 Gõ `/scan` để yêu cầu bot quét thị trường ngay lập tức!"
            )
        reply_telegram(chat_id, info)
        return

    def calc_stats(trade_list):
        if not trade_list:
            return {
                "count": 0, "wins": 0, "losses": 0, "win_rate": 0.0,
                "total_pnl": 0.0, "total_usd": 0.0, "avg_win": 0.0, "avg_loss": 0.0
            }
        wins = [t for t in trade_list if float(t.get("pnl_pct", 0)) > 0]
        losses = [t for t in trade_list if float(t.get("pnl_pct", 0)) <= 0]
        count = len(trade_list)
        win_rate = (len(wins) / count) * 100.0 if count > 0 else 0.0
        total_pnl = sum(float(t.get("pnl_pct", 0)) for t in trade_list)
        total_usd = sum(float(t.get("pnl_usd", 0.0)) for t in trade_list)
        avg_win = sum(float(t.get("pnl_pct", 0)) for t in wins) / len(wins) if wins else 0.0
        avg_loss = sum(float(t.get("pnl_pct", 0)) for t in losses) / len(losses) if losses else 0.0
        return {
            "count": count, "wins": len(wins), "losses": len(losses), "win_rate": win_rate,
            "total_pnl": total_pnl, "total_usd": total_usd, "avg_win": avg_win, "avg_loss": avg_loss
        }

    binance_trades = [t for t in closed_trades if t.get("exchange", "binance") == "binance"]
    bybit_trades = [t for t in closed_trades if t.get("exchange", "binance") == "bybit"]

    b_stat = calc_stats(binance_trades)
    by_stat = calc_stats(bybit_trades)
    tot_stat = calc_stats(closed_trades)

    msg = (
        "📊 *BÁO CÁO TỔNG HỢP HIỆU SUẤT (DUAL-EXCHANGE)* 📊\n\n"
        "🏦 *SÀN BINANCE ($500 khởi điểm):*\n"
        f"• *Lệnh đã đóng:* `{b_stat['count']} lệnh` | *Thắng:* `{b_stat['wins']}` | *Thua:* `{b_stat['losses']}`\n"
        f"• *Tỷ lệ thắng (Win Rate):* `🏆 {b_stat['win_rate']:.1f}%`\n"
        f"• *Realized PnL:* *{b_stat['total_pnl']:+.2f}%* (*{b_stat['total_usd']:+,.2f} USDT*)\n"
        f"• *Lãi TB/WIN:* `+{b_stat['avg_win']:.2f}%` | *Lỗ TB/LOSS:* `{b_stat['avg_loss']:.2f}%`\n\n"
        "🏦 *SÀN BYBIT ($500 khởi điểm):*\n"
        f"• *Lệnh đã đóng:* `{by_stat['count']} lệnh` | *Thắng:* `{by_stat['wins']}` | *Thua:* `{by_stat['losses']}`\n"
        f"• *Tỷ lệ thắng (Win Rate):* `🏆 {by_stat['win_rate']:.1f}%`\n"
        f"• *Realized PnL:* *{by_stat['total_pnl']:+.2f}%* (*{by_stat['total_usd']:+,.2f} USDT*)\n"
        f"• *Lãi TB/WIN:* `+{by_stat['avg_win']:.2f}%` | *Lỗ TB/LOSS:* `{by_stat['avg_loss']:.2f}%`\n\n"
        "💼 *TỔNG DANH MỤC TOÀN HỆ THỐNG ($1,000 khởi điểm):*\n"
        f"• *Tổng số lệnh đã đóng:* `{tot_stat['count']} lệnh`\n"
        f"• *Win Rate tổng:* `🏆 {tot_stat['win_rate']:.1f}%` ({tot_stat['wins']}W / {tot_stat['losses']}L)\n"
        f"• *Tổng Lợi nhuận:* *{tot_stat['total_usd']:+,.2f} USDT* (*{tot_stat['total_pnl']:+.2f}%*)\n\n"
        "📁 _Toàn bộ dữ liệu được cập nhật thời gian thực từ Binance & Bybit._"
    )
    reply_telegram(chat_id, msg)

def handle_export_command(chat_id: str):
    """
    Tự động xuất và gửi các file báo cáo thống kê (.csv, .json) về Telegram chat
    """
    from paper_trader import load_trades, TRADES_FILE, get_current_trades_file
    import csv

    trades_file_path = get_current_trades_file() if callable(get_current_trades_file) else TRADES_FILE

    reply_telegram(chat_id, "⏳ *Đang chuẩn bị và đóng gói file dữ liệu thống kê...*")

    trades = load_trades()
    reports_dir = os.path.join(os.path.dirname(os.path.abspath(__file__)), "reports")
    os.makedirs(reports_dir, exist_ok=True)
    live_csv_path = os.path.join(reports_dir, "live_paper_trades.csv")

    # Xuất danh sách lệnh thực tế ra file CSV chuẩn
    try:
        with open(live_csv_path, 'w', newline='', encoding='utf-8-sig') as f:
            writer = csv.writer(f)
            writer.writerow([
                "Trade_ID", "Exchange", "Symbol", "Strategy", "Status",
                "Position_USDT", "Entry_Price", "Close_Price", "SL_Target",
                "TP1_Target", "TP2_Target", "PnL_Pct", "PnL_USD", "Opened_At", "Closed_At", "AI_Score"
            ])
            for t in trades:
                writer.writerow([
                    t.get("id", ""),
                    t.get("exchange", "binance").upper(),
                    t.get("symbol", ""),
                    t.get("strategy_type", "SNIPER_TREND"),
                    t.get("status", ""),
                    t.get("position_size_usdt", ""),
                    t.get("entry_price", ""),
                    t.get("close_price", ""),
                    t.get("stop_loss", ""),
                    t.get("take_profit_1", ""),
                    t.get("take_profit_2", ""),
                    t.get("pnl_pct", ""),
                    t.get("pnl_usd", ""),
                    t.get("opened_at", ""),
                    t.get("closed_at", ""),
                    t.get("ai_score", "")
                ])
    except Exception as e:
        print(f"⚠️ [Export CSV Error]: {e}")

    sent_count = 0

    # 1. Gửi file Live CSV
    if os.path.exists(live_csv_path):
        if send_telegram_document(chat_id, live_csv_path, f"📊 *File CSV Lịch sử Lệnh Paper Trading ({len(trades)} lệnh)*"):
            sent_count += 1

    # 2. Gửi file Live JSON gốc
    if os.path.exists(trades_file_path):
        if send_telegram_document(chat_id, trades_file_path, "📄 *File JSON Gốc (paper_trades.json)*"):
            sent_count += 1

    # 3. Gửi file Backtest CSV nếu có
    backtest_csv = os.path.join(reports_dir, "backtest_trades.csv")
    if os.path.exists(backtest_csv):
        if send_telegram_document(chat_id, backtest_csv, "🎯 *File CSV Lịch sử Backtest Chiến Lược (215 lệnh)*"):
            sent_count += 1

    # 4. Gửi file HTML Biểu đồ Nến Tương tác 5 Coin nếu có
    html_chart = os.path.join(reports_dir, "backtest_chart_dashboard.html")
    if os.path.exists(html_chart):
        if send_telegram_document(chat_id, html_chart, "📈 *File HTML Biểu Đồ Nến Tương Tác 5 Coin (Mở trên Chrome/Safari/Edge)*"):
            sent_count += 1

    if sent_count > 0:
        reply_telegram(chat_id, f"✅ *Đã xuất và gửi thành công {sent_count} file dữ liệu về Telegram của bạn!*")
    else:
        reply_telegram(chat_id, "❌ Chưa có dữ liệu giao dịch hoặc file báo cáo để xuất.")

def handle_reset_paper_command(chat_id: str, tokens: list):
    """
    Xử lý lệnh xóa/reset dữ liệu Paper Trading với cơ chế xác nhận an toàn
    """
    from paper_trader import reset_paper_trades, load_trades, get_current_paper_balance

    if len(tokens) < 2 or tokens[1].lower() not in ['confirm', 'yes', 'xacnhan', 'ok']:
        trades = load_trades()
        open_cnt = len([t for t in trades if t.get("status") == "OPEN"])
        closed_cnt = len([t for t in trades if t.get("status") != "OPEN"])
        msg = (
            "⚠️ *XÁC NHẬN RESET DỮ LIỆU PAPER TRADING* ⚠️\n\n"
            f"Hiện hệ thống đang có: *{open_cnt} vị thế OPEN* và *{closed_cnt} lệnh đã đóng*.\n\n"
            "🚨 *Hành động này sẽ:*\n"
            "• Xóa sạch toàn bộ lịch sử lệnh giao dịch.\n"
            "• Tự động sao lưu bản cũ vào file `paper_trades_backup.json`.\n"
            "• Reset số dư ví khả dụng về lại `$500.00 USDT / sàn` (Tổng `$1,000 USDT`).\n"
            "• Đặt lại toàn bộ tỷ lệ thắng (Win Rate) và PnL về 0.\n\n"
            "👉 Để xác nhận thực hiện, vui lòng gõ:\n"
            "`/reset_paper confirm` (hoặc `/reset confirm`)"
        )
        reply_telegram(chat_id, msg)
        return

    # Tiến hành reset
    old_count = reset_paper_trades()
    bal = get_current_paper_balance()
    msg = (
        "✅ *ĐÃ RESET DỮ LIỆU PAPER TRADING THÀNH CÔNG!* ✅\n\n"
        f"• *Số lệnh đã dọn sạch:* `{old_count} lệnh`\n"
        "• *Bản sao lưu dự phòng:* `paper_trades_backup.json`\n"
        f"• *Số dư sàn Binance:* `${bal.get('binance', 500.0):,.2f} USDT`\n"
        f"• *Số dư sàn Bybit:* `${bal.get('bybit', 500.0):,.2f} USDT`\n"
        f"• *Tổng tài sản:* `${bal.get('total', 1000.0):,.2f} USDT`\n"
        "• *Vị thế OPEN:* `0 vị thế`\n\n"
        "🎯 *Hệ thống đã sẵn sàng cho chu kỳ giao dịch mới với tài khoản sạch!*"
    )
    reply_telegram(chat_id, msg)

def handle_kill_command(chat_id: str):
    """
    Kích hoạt khẩn cấp Global Kill Switch qua Telegram
    """
    from exchange_reconciliation import kill_switch, KillSwitchTrigger, Severity
    kill_switch.trigger(
        trigger_code=KillSwitchTrigger.MANUAL_HALT,
        severity=Severity.CRITICAL,
        reason=f"Kích hoạt dừng khẩn cấp thủ công qua Telegram bởi người quản trị",
        details={"triggered_by": chat_id}
    )
    msg = (
        "🛑 *GLOBAL KILL SWITCH ĐÃ ĐƯỢC KÍCH HOẠT!* 🛑\n\n"
        "• *Trạng thái:* `TRADING_HALTED`\n"
        "• *Hành động:* Đã chặn toàn bộ lệnh mở mới (Long / Short / Sideway).\n"
        "• *Vị thế hiện tại:* Vẫn duy trì giám sát và bảo vệ Stop Loss / Take Profit.\n\n"
        "👉 Để khôi phục sau khi kiểm tra xong, gõ `/resume`."
    )
    reply_telegram(chat_id, msg)

def _is_pure_paper_mode() -> bool:
    """Trả về True khi bot chạy Paper Trading thuần túy (tắt cả Testnet và Live)."""
    return (
        not getattr(config, "USE_TESTNET", False)
        and not getattr(config, "ENABLE_LIVE_TRADING", False)
    )

def handle_resume_command(chat_id: str):
    """
    Khôi phục giao dịch sau khi kiểm định an toàn
    """
    from exchange_reconciliation import kill_switch, reconciliation_engine, AtomicStateManager

    if _is_pure_paper_mode():
        try:
            from paper_trader import get_current_trades_file
            trades_path = get_current_trades_file()
            local_trades = AtomicStateManager.safe_load_json(trades_path, allow_missing=True)
            if not isinstance(local_trades, list):
                raise ValueError(f"Paper state {trades_path} must be a list, got {type(local_trades).__name__}")
        except Exception as err:
            msg = (
                "⚠️ *CHƯA THỂ KHÔI PHỤC GIAO DỊCH!* ⚠️\n\n"
                f"• *Nguyên nhân chặn:* File dữ liệu Paper Trading bị hỏng hoặc không hợp lệ ({err}).\n"
                "• *Yêu cầu:* Hãy kiểm tra lại trạng thái local bằng `/reconcile` trước khi mở lại."
            )
            reply_telegram(chat_id, msg)
            return

        kill_switch.resume_trading(reason="Phê duyệt khôi phục bởi người quản trị qua Telegram (Paper Mode)")
        msg = (
            "✅ *ĐÃ KHÔI PHỤC GIAO DỊCH THÀNH CÔNG!* ✅\n\n"
            "• *Chế độ:* `PURE PAPER MODE`\n"
            "• *Trạng thái:* `RUNNING`\n"
            "• *Kiểm tra file local:* ĐÃ ĐẠT (PASS)\n\n"
            "🎯 *Bot đã sẵn sàng tiếp tục quét và mở vị thế mô phỏng bình thường.*"
        )
        reply_telegram(chat_id, msg)
        return

    can_resume, reason = kill_switch.can_resume_trading(reconciliation_engine)
    if not can_resume:
        msg = (
            "⚠️ *CHƯA THỂ KHÔI PHỤC GIAO DỊCH!* ⚠️\n\n"
            f"• *Nguyên nhân chặn:* {reason}\n"
            "• *Yêu cầu:* Hãy kiểm tra lại trạng thái sàn bằng `/reconcile` trước khi mở lại."
        )
        reply_telegram(chat_id, msg)
        return

    kill_switch.resume_trading(reason="Phê duyệt khôi phục bởi người quản trị qua Telegram")
    msg = (
        "✅ *ĐÃ KHÔI PHỤC GIAO DỊCH THÀNH CÔNG!* ✅\n\n"
        "• *Trạng thái:* `RUNNING`\n"
        "• *Toàn bộ chốt chặn an toàn:* ĐÃ ĐẠT (PASS)\n\n"
        "🎯 *Bot đã sẵn sàng tiếp tục quét và mở vị thế bình thường.*"
    )
    reply_telegram(chat_id, msg)

def handle_reconcile_command(chat_id: str):
    """
    Chạy đối soát tức thì giữa Local và Exchange theo chuẩn Fail-Closed.
    Ở Pure Paper Mode, chỉ kiểm tra toàn vẹn file state local (không gọi API Testnet/Live).
    """
    from exchange_reconciliation import (
        reconciliation_engine, AtomicStateManager, TRADES_FILE, fetch_live_exchange_state,
        ExchangeLiveState, ReconciliationStatus, kill_switch, KillSwitchTrigger, Severity
    )
    try:
        from paper_trader import get_current_trades_file
        trades_path = get_current_trades_file()
    except Exception:
        trades_path = TRADES_FILE

    if _is_pure_paper_mode():
        reply_telegram(chat_id, "⏳ *Đang kiểm tra tính toàn vẹn dữ liệu Paper Trading local...*")
        try:
            local_trades = AtomicStateManager.safe_load_json(trades_path, allow_missing=True)
            if not isinstance(local_trades, list):
                raise ValueError(f"Paper state {trades_path} must be a list, got {type(local_trades).__name__}")
            open_cnt = len([t for t in local_trades if t.get("status") == "OPEN"])
            ks_state = kill_switch.state.value
            msg = (
                "⚖️ *KẾT QUẢ ĐỐI SOÁT (PURE PAPER MODE)* ⚖️\n\n"
                "✅ *Trạng thái:* `PASS` (Bỏ qua đối soát API Testnet/Live trong chế độ Paper thuần túy)\n"
                f"• *File state:* `{trades_path}`\n"
                f"• *Tổng lệnh lưu trữ:* `{len(local_trades)}` (`{open_cnt}` OPEN)\n"
                f"• *Global Kill Switch:* `{ks_state}`"
            )
            reply_telegram(chat_id, msg)
        except Exception as err:
            try:
                kill_switch.trigger(
                    trigger_code=KillSwitchTrigger.CORRUPTED_LOCAL_STATE,
                    severity=Severity.CRITICAL,
                    reason=f"Pure Paper Mode /reconcile failed for {trades_path}: {err}",
                    details={"file": trades_path, "error": str(err)},
                )
            except Exception:
                pass
            msg = (
                "⚖️ *KẾT QUẢ ĐỐI SOÁT EXCHANGE RECONCILIATION* ⚖️\n\n"
                "🚨 *RECONCILIATION: UNVERIFIED*\n\n"
                f"• *Check:* Local Paper State (`{trades_path}`)\n"
                f"• *Result:* `ERROR` ({err})\n\n"
                "🛑 *New orders:* `BLOCKED`\n\n"
                "🛡️ _Bot đã chặn toàn bộ lệnh mở mới do file state local bị hỏng._"
            )
            reply_telegram(chat_id, msg)
        return

    reply_telegram(chat_id, "⏳ *Đang tiến hành đối soát toàn diện giữa Local State và Exchange...*")
    try:
        local_trades = AtomicStateManager.safe_load_json(trades_path, allow_missing=True)
        live_state = fetch_live_exchange_state()

        if isinstance(live_state, ExchangeLiveState) and not live_state.is_verified:
            err_lines = []
            for ex, f_dict in live_state.fetch_results.items():
                for c_name, c_res in f_dict.items():
                    if not c_res.success:
                        err_lines.append(
                            f"• *Exchange:* `{ex.upper()}`\n"
                            f"• *Check:* Fetch {c_name}\n"
                            f"• *Result:* `ERROR` ({c_res.error_message})\n"
                        )
            msg = (
                "⚖️ *KẾT QUẢ ĐỐI SOÁT EXCHANGE RECONCILIATION* ⚖️\n\n"
                "🚨 *RECONCILIATION: UNVERIFIED*\n\n"
                + "\n".join(err_lines) + "\n"
                "🛑 *New orders:* `BLOCKED`\n\n"
                "🛡️ _Bot đã chặn toàn bộ lệnh mở mới để bảo vệ an toàn vốn._"
            )
            reply_telegram(chat_id, msg)
            return

        results = reconciliation_engine.reconcile_portfolio(
            local_positions=local_trades,
            exchange_positions_map=live_state,
            open_orders_map=live_state.ord_map if isinstance(live_state, ExchangeLiveState) else None
        )
        lines = []
        for k, v in results.items():
            icon = "✅" if v.status.value == "PASS" else ("⚠️" if v.status.value == "WARNING" else "🚨")
            lines.append(f"{icon} *{k}*: `{v.status.value}` ({v.action.value})")

        msg = (
            "⚖️ *KẾT QUẢ ĐỐI SOÁT EXCHANGE RECONCILIATION* ⚖️\n\n"
            + "\n".join(lines) + "\n\n"
            "🛡️ _Kiểm tra: Vị thế, Khối lượng, Entry, SL, TP, Đòn bẩy, Orphan Orders._"
        )
        reply_telegram(chat_id, msg)
    except Exception as e:
        reply_telegram(chat_id, f"❌ Lỗi đối soát: {e}")

def process_message(chat_id: str, text: str, scan_callback=None):
    if not text:
        return
    tokens = text.strip().split()
    raw_cmd = tokens[0].lower() if tokens else ""
    # Tự động loại bỏ đuôi mention @bot_name (ví dụ /report@my_crypto_bot -> /report)
    cmd = raw_cmd.split('@')[0]

    if cmd in ['/start', '/help', 'help', 'menu', 'trogiup']:
        reply_telegram(chat_id, get_help_message())

    elif cmd in ['/risk', '/ruiro', 'risk', 'ruiro']:
        handle_risk_command(chat_id, tokens)

    elif cmd in ['/amount', '/setamount', '/tien', '/von', 'amount', 'setamount', 'tien', 'von']:
        handle_amount_command(chat_id, tokens)

    elif cmd in ['/balance', '/sodu', 'balance', 'sodu', 'vi']:
        handle_balance_command(chat_id)

    elif cmd in ['/orders', '/lenh', 'orders', 'lenh', 'positions']:
        handle_orders_command(chat_id)

    elif cmd in ['/report', '/thongke', 'report', 'thongke', 'pnl']:
        handle_report_command(chat_id)

    elif cmd in ['/export', '/taive', '/download', '/csv', 'export', 'taive', 'download', 'csv']:
        handle_export_command(chat_id)

    elif cmd in ['/reset_paper', '/reset', '/xoadulieu', 'reset_paper', 'reset', 'xoadulieu']:
        handle_reset_paper_command(chat_id, tokens)

    elif cmd in ['/kill', '/halt', '/stop', 'kill', 'halt', 'stop']:
        handle_kill_command(chat_id)

    elif cmd in ['/resume', '/tieptuc', 'resume', 'tieptuc']:
        handle_resume_command(chat_id)

    elif cmd in ['/reconcile', '/doisoat', 'reconcile', 'doisoat']:
        handle_reconcile_command(chat_id)

    elif cmd in ['/market', '/vimo', 'market', 'vimo', 'btc']:
        handle_market_command(chat_id)

    elif cmd in ['/status', 'status', 'tt', 'hethong']:
        handle_status_command(chat_id)

    elif cmd in ['/scan', '/quet', 'scan', 'quet']:
        if scan_callback:
            reply_telegram(chat_id, "⚡ *Đang kích hoạt quét toàn bộ 5 đồng coin ngay lập tức...*")
            try:
                scan_callback()
                reply_telegram(chat_id, "✅ *Đã hoàn tất chu kỳ quét theo yêu cầu!*")
            except Exception as e:
                reply_telegram(chat_id, f"❌ Lỗi khi thực hiện quét: {e}")
        else:
            reply_telegram(chat_id, "⚠️ Chức năng quét tức thời chưa được gắn callback.")

    else:
        reply_telegram(chat_id, f"❓ Lệnh `{text}` không hợp lệ.\n\nGõ `/help` để xem danh sách lệnh hỗ trợ.")

def _listener_worker(scan_callback=None):
    token = str(config.TELEGRAM_BOT_TOKEN).strip() if config.TELEGRAM_BOT_TOKEN else ""
    authorized_chat_id = str(config.TELEGRAM_CHAT_ID).strip() if config.TELEGRAM_CHAT_ID else ""

    if not token or not authorized_chat_id:
        print("⚠️ [Telegram Commander] Chưa cấu hình TELEGRAM_BOT_TOKEN hoặc TELEGRAM_CHAT_ID.")
        return

    print("🎮 [Telegram Commander] Đã kích hoạt bộ lắng nghe lệnh (Tối ưu RAM ThreadPool)!")
    offset = None
    poll_count = 0

    while True:
        try:
            url = f"https://api.telegram.org/bot{token}/getUpdates"
            params = {"timeout": 20}
            if offset:
                params["offset"] = offset

            res = _http_session.get(url, params=params, timeout=25)
            if res.status_code == 200:
                data = res.json()
                if data.get("ok"):
                    for update in data.get("result", []):
                        offset = update["update_id"] + 1
                        msg_obj = update.get("message")
                        if not msg_obj:
                            continue

                        sender_chat_id = str(msg_obj.get("chat", {}).get("id"))
                        msg_text = msg_obj.get("text", "")

                        if not msg_text:
                            continue

                        # Bảo mật: Chỉ người sở hữu (authorized_chat_id) mới có quyền điều khiển
                        if sender_chat_id != authorized_chat_id:
                            reply_telegram(sender_chat_id, "⛔ *Quyền truy cập bị từ chối.* Bạn không phải chủ sở hữu của Bot này.")
                            print(f"⚠️ [Telegram Commander] Từ chối truy cập từ chat_id lạ: {sender_chat_id}")
                            continue

                        # Xử lý lệnh qua ThreadPool thay vì spawn thread mới
                        _thread_pool.submit(process_message, sender_chat_id, msg_text, scan_callback)

            # Cứ mỗi 50 chu kỳ polling (~15 phút), thu hồi RAM arena của thread
            poll_count += 1
            if poll_count >= 50:
                poll_count = 0
                try:
                    libc = ctypes.CDLL("libc.so.6")
                    libc.malloc_trim(0)
                except Exception:
                    pass

        except requests.exceptions.Timeout:
            pass
        except Exception as e:
            # Ngủ nhẹ khi mất mạng để tránh spam vòng lặp
            time.sleep(3)

def start_telegram_listener(scan_callback=None):
    """Khởi động luồng chạy ngầm lắng nghe tin nhắn từ Telegram"""
    t = threading.Thread(target=_listener_worker, args=(scan_callback,), daemon=True)
    t.start()
    return t
