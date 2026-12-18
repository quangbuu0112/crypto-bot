import os
from dotenv import load_dotenv

# Nạp biến môi trường từ file .env
load_dotenv()

GEMINI_API_KEY = os.getenv("GEMINI_API_KEY")
TELEGRAM_BOT_TOKEN = os.getenv("TELEGRAM_BOT_TOKEN")
TELEGRAM_CHAT_ID = os.getenv("TELEGRAM_CHAT_ID")

# Cấu hình Model AI Gemini (Chính & Dự phòng)
GEMINI_PRIMARY_MODEL = 'gemini-3.5-flash-lite'   # Model chính: Hạn mức cao (1,500 req/ngày), siêu nhẹ, tốc độ cao
GEMINI_FALLBACK_MODEL = 'gemini-3.6-flash'        # Model phụ: Dự phòng khi cần thẩm định nâng cao

# Cấu hình sàn giao dịch Testnet
BINANCE_TESTNET_API_KEY = os.getenv("BINANCE_TESTNET_API_KEY")
BINANCE_TESTNET_SECRET = os.getenv("BINANCE_TESTNET_SECRET")

BYBIT_TESTNET_API_KEY = os.getenv("BYBIT_TESTNET_API_KEY")
BYBIT_TESTNET_SECRET = os.getenv("BYBIT_TESTNET_SECRET")

USE_TESTNET = False                               # False: Paper Trading 100% (Giá thực tế từ sàn, không đặt lệnh tiền thật)
ACTIVE_TESTNET_EXCHANGES = ['binance', 'bybit']   # Dùng khi bật USE_TESTNET = True

# Cấu hình Song song 2 Sàn Paper Trading
PAPER_EXCHANGES = ['binance', 'bybit']            # Chạy mô phỏng đồng thời trên cả Binance và Bybit
INITIAL_PAPER_BALANCE_PER_EXCHANGE = 500.0        # Vốn khởi điểm $500 USDT cho MỖI sàn
INITIAL_PAPER_BALANCE = 500.0                     # Fallback

# Cấu hình Quản trị Vốn & Khối lượng vào lệnh (Position Sizing Mode)
POSITION_SIZING_MODE = os.getenv("POSITION_SIZING_MODE", "ATR_RISK")  # "ATR_RISK" (mặc định) hoặc "FIXED"
RISK_PER_TRADE_PCT = float(os.getenv("RISK_PER_TRADE_PCT", 0.015))    # Chấp nhận rủi ro 1.5% tài khoản / lệnh
MAX_POSITION_CAP_PCT = float(os.getenv("MAX_POSITION_CAP_PCT", 0.25)) # Khống chế tối đa không quá 25% tài khoản / lệnh
MIN_POSITION_AMOUNT_USDT = 10.0                                        # Mức vào lệnh tối thiểu sàn Binance
ORDER_AMOUNT_USDT = float(os.getenv("ORDER_AMOUNT_USDT", 50.0))        # Số vốn cố định khi chuyển sang chế độ "FIXED"

# ==============================================================================
# 🛡️ CẤU HÌNH QUẢN TRỊ RỦI RO DANH MỤC (PORTFOLIO RISK ENGINE)
# ==============================================================================
MAX_RISK_PER_TRADE = float(os.getenv("MAX_RISK_PER_TRADE", RISK_PER_TRADE_PCT)) # 1.5% rủi ro tối đa / lệnh
MAX_TOTAL_OPEN_RISK = float(os.getenv("MAX_TOTAL_OPEN_RISK", 0.040))            # 4.0% tổng rủi ro mở toàn danh mục
MAX_OPEN_POSITIONS = int(os.getenv("MAX_OPEN_POSITIONS", 3))                    # Tối đa 3 vị thế mở cùng lúc
MAX_LONG_RISK = float(os.getenv("MAX_LONG_RISK", 0.030))                        # 3.0% rủi ro tối đa chiều LONG
MAX_SHORT_RISK = float(os.getenv("MAX_SHORT_RISK", 0.030))                      # 3.0% rủi ro tối đa chiều SHORT
MAX_DAILY_LOSS = float(os.getenv("MAX_DAILY_LOSS", 0.030))                      # 3.0% mạch ngắt lỗ ngày (Daily Loss Guard)
MAX_WEEKLY_LOSS = float(os.getenv("MAX_WEEKLY_LOSS", 0.060))                    # 6.0% mạch ngắt lỗ tuần (Weekly Loss Guard)
MAX_CORRELATION_RISK = float(os.getenv("MAX_CORRELATION_RISK", 0.035))          # 3.5% rủi ro tương quan thị trường

# Danh sách coin quét tín hiệu
SYMBOLS = ['BTC/USDT', 'ETH/USDT', 'SOL/USDT', 'BNB/USDT', 'XRP/USDT']

# Cấu hình Chiến lược Bắn Tỉa Tối Ưu (Sniper Boost Quality Mode - Mặc định)
MIN_AI_CONFIDENCE_SCORE = 8       # Điểm AI tối thiểu để duyệt lệnh (>= 8/10)
USE_PARTIAL_TP = True             # Bật cơ chế chốt lời 2 giai đoạn (TP1 + TP2)
USE_ATR_STOPS = True              # Sử dụng SL/TP động theo biến động thị trường ATR
ATR_LENGTH = 14                   # Chu kỳ tính ATR

ATR_SL_MULTIPLIER = 1.4           # Cắt lỗ Trend mặc định (1.4x ATR)
ATR_TP1_MULTIPLIER = 1.5          # TP1 Trend mặc định (1.5x ATR - Chốt 35%)
ATR_TP2_MULTIPLIER = 5.5          # TP2 Trend Runner mặc định (5.5x ATR - Gồng 65%)
TP1_SHARE = 0.35                  # Tỷ trọng chốt ở TP1: 35%
TP2_SHARE = 0.65                  # Tỷ trọng chốt ở TP2: 65%

# ==============================================================================
# 🛡️ CẤU HÌNH AN TOÀN ĐỐI SOÁT SÀN (EXCHANGE SAFETY & RECONCILIATION)
# ==============================================================================
REQUIRE_NATIVE_EXCHANGE_SL = True  # Bắt buộc phải có lệnh native SL treo trên sàn khi mở vị thế
REQUIRE_NATIVE_EXCHANGE_TP = True  # Bắt buộc phải có lệnh native TP treo trên sàn khi mở vị thế
CHECK_EXCHANGE_LEVERAGE = True     # Bắt buộc kiểm tra trùng khớp đòn bẩy sàn với cấu hình
RECONCILIATION_INTERVAL_SEC = 300  # Chu kỳ đối soát định kỳ (5 phút)

# ==============================================================================
# 🚀 CẤU HÌNH GỒNG LÃI RUNNER NÂNG CAO: TRAILING STOP EMA20 & AI GEMINI AUDIT
# ==============================================================================
ENABLE_EMA20_TRAILING_RUNNER = True   # Bật dời Stop Loss bám theo đường EMA20 (4H) sau khi chạm TP1
ENABLE_AI_RUNNER_AUDIT = True         # Bật AI Gemini thẩm định phát hiện đỉnh sớm để chốt lời trước khi gãy EMA20
AI_RUNNER_AUDIT_INTERVAL_SEC = 1800   # Tần suất AI thẩm định vị thế đang gồng (mỗi 30 phút)
AI_RUNNER_EXIT_SCORE_THRESHOLD = 8    # Điểm tin cậy tối thiểu (>= 8/10) để AI kích hoạt lệnh chốt lời sớm


# Cấu hình bộ lọc kỹ thuật vùng mua Sniper mặc định
RSI_MIN = 42
RSI_MAX = 65
ADX_MIN = 20
VOL_RATIO_MIN = 1.0

# Cấu hình Cơ chế Kép Thích Ứng (Dual-Regime Engine: Trend + Sideway)
ENABLE_DUAL_REGIME = True         # Bật tự động chuyển chế độ và bắt đáy Sideway khi thị trường tích lũy
SIDEWAY_ADX_MAX = 20              # ADX < 20: Chuyển sang chế độ Sideway Mean-Reversion
SIDEWAY_RSI_MAX = 35              # Ngưỡng RSI quá bán bắt đáy biên dưới Sideway (<= 35)
SIDEWAY_BBW_MIN = 3.0             # Độ rộng dải Bollinger Bands tối thiểu (>= 3.0%) để có biên độ lợi nhuận
SIDEWAY_SL_ATR_MULT = 1.2         # Cắt lỗ chặt 1.2x ATR khi đánh Sideway (cắt lỗ sớm)
SIDEWAY_TP_ATR_MULT = 1.3         # Chốt lời mục tiêu 1.3x ATR hoặc tại SMA20 trục giữa
SIDEWAY_TP_MIN_PCT = 0.022        # Chốt lời tối thiểu +2.2%
SIDEWAY_MAX_HOLD_BARS = 16        # Giới hạn giữ lệnh tối đa 16 nến 1H (~16 giờ)

# ==============================================================================
# 📉 CẤU HÌNH GIAO DỊCH BÁN KHỐNG FUTURES (FUTURES SHORT DOWNTREND REGIME)
# ==============================================================================
ENABLE_FUTURES_SHORT = True       # Bật nhánh Bán Khống (Short) trong Backtest
ENABLE_FUTURES_SHORT_LIVE = True  # Bật nhánh Bán Khống (Short) trong Bot Live (Paper/Futures)
SHORT_ADX_MIN = 25                # ADX tối thiểu để xác nhận đà giảm mạnh (ADX >= 25)
SHORT_RSI_MIN = 35                # RSI tối thiểu (tránh short đuổi khi đã quá bán)
SHORT_RSI_MAX = 58                # RSI tối đa (bắt nhịp pullback hồi phục lên kháng cự)
SHORT_ATR_SL_MULT = 1.4           # Cắt lỗ SL = Entry + 1.4x ATR (nằm trên Entry)
SHORT_ATR_TP1_MULT = 1.2          # TP1 = Entry - 1.2x ATR (Chốt 35%, dời SL về Entry hòa vốn)
SHORT_ATR_TP2_MULT = 2.0          # TP2 = Entry - 2.0x ATR hoặc Trailing Stop EMA20 xuống
SHORT_TP1_SHARE = 0.35            # Tỷ trọng chốt TP1 Short: 35%
SHORT_TP2_SHARE = 0.65            # Tỷ trọng chốt TP2 Short: 65%

# ==============================================================================
# 💸 CẤU HÌNH CHI PHÍ GIAO DỊCH & TRƯỢT GIÁ (FEES & SLIPPAGE FRICTION)
# ==============================================================================
ENABLE_FEE_AND_SLIPPAGE = True     # Bật tính phí và trượt giá vào PnL thực tế
TAKER_FEE_PCT = 0.05               # Phí Taker 0.05% mỗi chiều (chuẩn Binance Futures Taker)
SLIPPAGE_PCT = 0.05                # Trượt giá ước tính 0.05% mỗi chiều khi vào/ra lệnh thị trường
ROUND_TRIP_FRICTION_PCT = (TAKER_FEE_PCT + SLIPPAGE_PCT) * 2.0 # Tổng chi phí 2 chiều = 0.20% (20 bps)

# ==============================================================================
# 🛡️ CẤU HÌNH BỘ 3 LỚP GIÁP BẢO VỆ PHÒNG THỦ (DEFENSIVE SHIELDS)
# ==============================================================================
ENABLE_BTC_MACRO_FILTER = True         # Giáp 1: BTC 1D < EMA50 & RSI < 45 -> Cấm bắt đáy Altcoin
ENABLE_PANIC_VOLUME_FILTER = True      # Giáp 2: Nến đỏ xả > 2.2x Volume -> Chặn bắt dao rơi
ENABLE_CONSECUTIVE_LOSS_COOLDOWN = True # Giáp 3: Tự động ngắt mạch bảo vệ tài khoản
SINGLE_SL_COOLDOWN_HOURS = 4           # Vừa dính 1 SL -> Tạm dừng coin đó 4 giờ để tránh bắt dao rơi liên tiếp
COOLDOWN_HOURS = 72                    # Dính 2 SL liên tiếp -> Tạm khóa coin 72 giờ (3 ngày)

# ==============================================================================
# 🎯 CẤU HÌNH TỐI ƯU HÓA ĐẶC THÙ RIÊNG CHO TỪNG ĐỒNG COIN (COIN-SPECIFIC TUNING)
# ==============================================================================
COIN_CUSTOM_CONFIG = {
    'BTC/USDT': {
        'desc': 'Top 1 Macro: Long Dual-Frame SL=2.0x TP2=4.5x ADX_1D>=15 WR 69%, Sideway Box cứng, Short bảo vệ',
        'long': {'atr_sl': 2.0, 'tp1_mult': 1.2, 'tp2_mult': 4.5, 'rsi_min': 40, 'rsi_max': 65, 'adx_min': 20, 'vol_mult': 1.0, 'tp1_share': 0.35, 'tp2_share': 0.65, 'require_ema20_gt_ema50': True, 'adx_1d_min': 15},
        'sideway': {'enabled': True, 'mode': 'BOX_RANGE', 'rsi_max': 35, 'bbw_min': 3.0, 'tp_mult': 1.2, 'sl_mult': 1.2},
        'short': {'mode': 'TREND_PULLBACK', 'adx_min': 28, 'rsi_min': 42, 'rsi_max': 58, 'atr_sl': 1.6, 'tp1_mult': 1.0, 'tp2_mult': 3.0, 'tp1_share': 0.35, 'tp2_share': 0.65}
    },
    'ETH/USDT': {
        'desc': 'Top 2 Market: Long Trend Runner TP2=5x, Sideway Confirmed Bounce WR 73%, Short RSI Rollover Deep Wave WR 69%',
        'long': {'atr_sl': 1.8, 'tp1_mult': 1.5, 'tp2_mult': 5.0, 'rsi_min': 40, 'rsi_max': 65, 'adx_min': 20, 'vol_mult': 0.9, 'tp1_share': 0.35, 'tp2_share': 0.65},
        'sideway': {'enabled': True, 'mode': 'CONFIRMED_BOUNCE', 'rsi_max': 38, 'bbw_min': 2.5, 'vol_mult': 0.9, 'sl_mult': 1.2, 'tp_mult': 1.2, 'desc': 'Bắt đáy BBL xác nhận nến xanh 4H + Volume gom (WR 73%, Net +53.1%)'},
        'short': {'mode': 'RSI_ROLLOVER', 'atr_sl': 1.8, 'tp1_mult': 1.2, 'tp2_mult': 3.5, 'tp1_share': 0.35, 'tp2_share': 0.65}
    },
    'SOL/USDT': {
        'desc': 'High-Beta Momentum: Long bùng nổ TP2=5x, Short ăn sóng xả, Sideway Deep Spring (WR 62.5%, Buffer 0.8x)',
        'long': {'atr_sl': 1.6, 'tp1_mult': 1.0, 'tp2_mult': 5.0, 'rsi_min': 40, 'rsi_max': 66, 'adx_min': 20, 'vol_mult': 1.0, 'tp1_share': 0.35, 'tp2_share': 0.65},
        'sideway': {'enabled': True, 'mode': 'SWEEP_SPRING', 'rsi_max': 28, 'pinbar_min': 0.40, 'bbw_min': 3.0, 'tp_mult': 1.5, 'sl_wick_buf': 0.8, 'require_not_1d_downtrend': True},
        'short': {'mode': 'TREND_PULLBACK', 'adx_min': 25, 'rsi_min': 35, 'rsi_max': 58, 'atr_sl': 1.4, 'tp1_mult': 1.2, 'tp2_mult': 2.0, 'tp1_share': 0.35, 'tp2_share': 0.65}
    },
    'XRP/USDT': {
        'desc': 'High Volatility: Long Trend ADX>=28 lọc nhiễu, Sideway Confirmed Bounce nến xanh, Short ADX>=30',
        'long': {'atr_sl': 1.6, 'tp1_mult': 1.5, 'tp2_mult': 3.5, 'rsi_min': 40, 'rsi_max': 65, 'adx_min': 28, 'vol_mult': 0.9, 'tp1_share': 0.35, 'tp2_share': 0.65},
        'sideway': {'enabled': True, 'mode': 'CONFIRMED_BOUNCE', 'rsi_max': 30, 'bbw_min': 2.5, 'vol_mult': 0.9, 'tp_mult': 1.5, 'sl_mult': 1.2, 'desc': 'Bắt đáy BBL xác nhận nến xanh 4H (WR 63.2%, Net +65.1%)'},
        'short': {'mode': 'TREND_PULLBACK', 'adx_min': 30, 'rsi_min': 35, 'rsi_max': 58, 'atr_sl': 1.6, 'tp1_mult': 1.0, 'tp2_mult': 3.0, 'tp1_share': 0.35, 'tp2_share': 0.65}
    },
    'BNB/USDT': {
        'desc': 'Exchange Defensive: Long Trend Dual-Frame, Sideway Confirmed Bullish Bounce (WR 85%), Short Bearish Engulfing',
        'long': {'atr_sl': 1.8, 'tp1_mult': 1.4, 'tp2_mult': 3.5, 'rsi_min': 40, 'rsi_max': 65, 'adx_min': 24, 'vol_mult': 1.0, 'tp1_share': 0.35, 'tp2_share': 0.65, 'require_ema20_gt_ema50': True, 'adx_1d_min': 18},
        'sideway': {'enabled': True, 'mode': 'CONFIRMED_BOUNCE', 'rsi_max': 32, 'bbw_min': 2.5, 'vol_mult': 0.9, 'tp_mult': 1.2, 'sl_mult': 1.2, 'desc': 'Bắt đáy BBL xác nhận nến xanh 4H (Close > Open) + Volume gom đáy (WR 85%, Net PnL +31.2%)'},
        'short': {'mode': 'BEARISH_ENGULFING', 'atr_sl': 1.2, 'tp1_mult': 1.3, 'tp2_mult': 2.5, 'tp1_share': 0.50, 'tp2_share': 0.50, 'vol_mult': 1.05}
    }
}

def get_coin_config(symbol: str) -> dict:
    """Trả về cấu hình tối ưu riêng của từng đồng coin (nếu có) hoặc cấu hình chung"""
    custom = COIN_CUSTOM_CONFIG.get(symbol, {})
    long_c = custom.get('long', {})
    def pick(key, default):
        return long_c.get(key, custom.get(key, default))
    return {
        'atr_sl': pick('atr_sl', ATR_SL_MULTIPLIER),
        'tp1_mult': pick('tp1_mult', ATR_TP1_MULTIPLIER),
        'tp2_mult': pick('tp2_mult', ATR_TP2_MULTIPLIER),
        'rsi_min': pick('rsi_min', RSI_MIN),
        'rsi_max': pick('rsi_max', RSI_MAX),
        'adx_min': pick('adx_min', ADX_MIN),
        'vol_mult': pick('vol_mult', VOL_RATIO_MIN),
        'tp1_share': pick('tp1_share', TP1_SHARE),
        'tp2_share': pick('tp2_share', TP2_SHARE),
        'desc': custom.get('desc', 'Cấu hình Sniper mặc định'),
        'long': long_c,
        'sideway': custom.get('sideway', {}),
        'short': custom.get('short', {}),
    }

# Cấu hình dự phòng cố định (khi không có ATR)
STOP_LOSS_PCT = 0.02              # Cắt lỗ 2.0%
TAKE_PROFIT_PCT = 0.04            # Chốt lời 4.0%

# Cấu hình Phí giao dịch và Trượt giá (Trading Friction & Slippage)
ENABLE_FEE_AND_SLIPPAGE = True
TAKER_FEE_PCT = 0.05              # 0.05% phí Taker mỗi chiều (mở/đóng lệnh Futures VIP0)
SLIPPAGE_PCT = 0.05               # 0.05% trượt giá mỗi chiều ước tính
# Tổng chi phí 2 chiều (Round-trip friction) = (0.05 + 0.05) * 2 = 0.20% (20 bps)
ROUND_TRIP_FRICTION_PCT = (TAKER_FEE_PCT + SLIPPAGE_PCT) * 2.0

# Cấu hình thời gian
SLEEP_INTERVAL_SECONDS = 900      # Quét lại sau mỗi 15 phút

def calculate_position_size(account_balance: float, sl_pct: float) -> dict:
    """
    Tính toán khối lượng vào lệnh (Position Sizing) theo chuẩn Quản trị Rủi ro ATR:
    Khối lượng = (Tài khoản * Risk %) / SL %
    Có khống chế trần tối đa (MAX_POSITION_CAP_PCT) và sàn tối thiểu (MIN_POSITION_AMOUNT_USDT).
    """
    mode = getattr(config, "POSITION_SIZING_MODE", "ATR_RISK") if 'config' in globals() else POSITION_SIZING_MODE
    if mode == "FIXED" or sl_pct <= 0:
        fixed_val = getattr(config, "ORDER_AMOUNT_USDT", 50.0) if 'config' in globals() else ORDER_AMOUNT_USDT
        actual_sl = sl_pct if sl_pct > 0 else 0.02
        return {
            "mode": "FIXED",
            "position_size_usdt": fixed_val,
            "risk_usd": round(fixed_val * actual_sl, 2),
            "risk_pct": round((fixed_val * actual_sl) / max(account_balance, 1.0) * 100, 2),
            "is_capped": False
        }

    risk_pct = getattr(config, "RISK_PER_TRADE_PCT", 0.015) if 'config' in globals() else RISK_PER_TRADE_PCT
    max_cap_pct = getattr(config, "MAX_POSITION_CAP_PCT", 0.25) if 'config' in globals() else MAX_POSITION_CAP_PCT
    min_amt = getattr(config, "MIN_POSITION_AMOUNT_USDT", 10.0) if 'config' in globals() else MIN_POSITION_AMOUNT_USDT

    safe_balance = max(account_balance, 50.0)
    risk_usd = safe_balance * risk_pct
    raw_pos = risk_usd / sl_pct
    max_pos = safe_balance * max_cap_pct

    is_capped = raw_pos > max_pos
    final_pos = min(raw_pos, max_pos)
    final_pos = max(final_pos, min_amt)

    actual_risk_usd = final_pos * sl_pct
    actual_risk_pct = (actual_risk_usd / safe_balance) * 100

    return {
        "mode": "ATR_RISK",
        "position_size_usdt": round(final_pos, 2),
        "risk_usd": round(actual_risk_usd, 2),
        "risk_pct": round(actual_risk_pct, 2),
        "is_capped": is_capped
    }


# ==============================================================================
# 🌐 CẤU HÌNH MÔI TRƯỜNG THỰC THI (EXECUTION ENVIRONMENT & MODE ISOLATION)
# ==============================================================================
ENABLE_LIVE_TRADING = os.getenv("ENABLE_LIVE_TRADING", "false").lower() == "true"
BINANCE_LIVE_API_KEY = os.getenv("BINANCE_LIVE_API_KEY", "")
BINANCE_LIVE_SECRET = os.getenv("BINANCE_LIVE_SECRET", "")
BYBIT_LIVE_API_KEY = os.getenv("BYBIT_LIVE_API_KEY", "")
BYBIT_LIVE_SECRET = os.getenv("BYBIT_LIVE_SECRET", "")