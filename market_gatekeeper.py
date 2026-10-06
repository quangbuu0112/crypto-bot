import time
import requests
import ccxt
import pandas as pd
import pandas_ta as ta
from google import genai
from google.genai import types
from pydantic import BaseModel, Field
import config

# Khởi tạo Singleton Client & Exchange
_client = genai.Client(api_key=config.GEMINI_API_KEY)
_exchange = ccxt.binance({'enableRateLimit': True})

# Persistent HTTP Session
_session = requests.Session()
adapter = requests.adapters.HTTPAdapter(pool_connections=2, pool_maxsize=5, max_retries=2)
_session.mount('https://', adapter)
_session.mount('http://', adapter)

# Cache kết quả kiểm tra thị trường để tránh gọi API liên tục
_cached_market_health = None
_last_check_time = 0
CACHE_DURATION_SECONDS = 900  # 15 phút


class MarketHealthReport(BaseModel):
    market_regime: str = Field(
        description="Chế độ thị trường: 'BULLISH_SAFE', 'CHOPPY_CAUTION', hoặc 'BEARISH_DANGER'"
    )
    can_open_trades: bool = Field(
        description="True nếu an toàn để mở vị thế MUA (Long Trend / Sideway Bounce), False nếu BTC sập rủi ro cao"
    )
    can_open_short: bool = Field(
        default=True,
        description="True nếu an toàn và thuận lợi để mở vị thế BÁN KHỐNG (Futures Short)"
    )
    min_confidence_score: int = Field(
        description="Ngưỡng điểm tin cậy AI tối thiểu cho lệnh Mua Altcoin (7 nếu BULLISH_SAFE, 8 nếu CHOPPY_CAUTION, 10 nếu BEARISH_DANGER)"
    )
    min_confidence_score_short: int = Field(
        default=7,
        description="Ngưỡng điểm tin cậy AI tối thiểu cho lệnh Bán Khống Short (7 nếu BEARISH_DANGER/CHOPPY, 8 nếu BULLISH)"
    )
    fng_summary: str = Field(
        description="Đánh giá ngắn gọn về chỉ số Fear & Greed"
    )
    summary: str = Field(
        description="Tóm tắt 1-2 câu về bối cảnh BTC và quyết định điều phối lệnh"
    )


def fetch_fear_and_greed() -> dict:
    """Lấy chỉ số Crypto Fear & Greed Index từ Alternative.me"""
    try:
        url = "https://api.alternative.me/fng/?limit=1"
        res = _session.get(url, timeout=5)
        if res.status_code == 200:
            data = res.json().get("data", [])
            if data:
                return {
                    "value": int(data[0].get("value", 50)),
                    "classification": data[0].get("value_classification", "Neutral")
                }
    except Exception as e:
        print(f"⚠️ Không thể lấy chỉ số Fear & Greed: {e}")
    return {"value": 50, "classification": "Neutral"}


def fetch_btc_overview() -> dict:
    """Lấy dữ liệu nến 4H và 1H của BTC/USDT để phân tích bối cảnh (Tối ưu RAM)"""
    df_4h = None
    df_1h = None
    try:
        ohlcv_4h = _exchange.fetch_ohlcv('BTC/USDT', timeframe='4h', limit=250)
        df_4h = pd.DataFrame(ohlcv_4h, columns=['timestamp', 'open', 'high', 'low', 'close', 'volume'])
        del ohlcv_4h

        ema20_s = ta.ema(df_4h['close'], length=20)
        ema50_s = ta.ema(df_4h['close'], length=50)
        ema200_s = ta.ema(df_4h['close'], length=200)
        rsi_s = ta.rsi(df_4h['close'], length=14)
        adx_df = ta.adx(df_4h['high'], df_4h['low'], df_4h['close'], length=14)

        ohlcv_1h = _exchange.fetch_ohlcv('BTC/USDT', timeframe='1h', limit=10)
        df_1h = pd.DataFrame(ohlcv_1h, columns=['timestamp', 'open', 'high', 'low', 'close', 'volume'])
        df_1h['timestamp'] = pd.to_datetime(df_1h['timestamp'], unit='ms')
        del ohlcv_1h

        close_4h = float(df_4h['close'].iloc[-2])
        ema20_4h = float(ema20_s.iloc[-2]) if ema20_s is not None else close_4h
        ema50_4h = float(ema50_s.iloc[-2])
        ema200_4h = float(ema200_s.iloc[-2])
        rsi_4h = float(rsi_s.iloc[-2]) if rsi_s is not None else 50.0
        adx_4h = float(adx_df['ADX_14'].iloc[-2]) if (adx_df is not None and 'ADX_14' in adx_df) else 20.0
        latest_close_1h = float(df_1h['close'].iloc[-2])

        is_uptrend = (close_4h > ema20_4h) and (ema20_4h > ema50_4h) and (ema50_4h > ema200_4h)
        is_downtrend = (close_4h < ema20_4h) and (ema20_4h < ema50_4h) and (ema50_4h < ema200_4h)

        trend_desc = "UPTREND MẠNH (Giá > EMA20 > EMA50 > EMA200)" if is_uptrend else (
            "DOWNTREND RÕ NÉT (Giá < EMA20 < EMA50 < EMA200)" if is_downtrend else (
                "HỒI PHỤC KỸ THUẬT (Giá > EMA20 nhưng < EMA200)" if close_4h > ema20_4h else "SIDEWAY / PHÂN KỲ"
            )
        )

        candles_summary = "".join([
            f"- Nến {df_1h['timestamp'].iloc[k].strftime('%H:%M')}: O={df_1h['open'].iloc[k]:.2f}, H={df_1h['high'].iloc[k]:.2f}, L={df_1h['low'].iloc[k]:.2f}, C={df_1h['close'].iloc[k]:.2f}\n"
            for k in range(-5, -1)
        ])

        return {
            "btc_price": latest_close_1h,
            "trend_4h": trend_desc,
            "ema20_4h": ema20_4h,
            "ema50_4h": ema50_4h,
            "ema200_4h": ema200_4h,
            "rsi_4h": rsi_4h,
            "adx_4h": adx_4h,
            "candles_summary": candles_summary
        }
    except Exception as e:
        print(f"❌ Lỗi lấy dữ liệu BTC overview: {e}")
        return None
    finally:
        if df_4h is not None: del df_4h
        if df_1h is not None: del df_1h
        try:
            del ema20_s
            del ema50_s
            del ema200_s
            del rsi_s
            del adx_df
        except Exception:
            pass


def check_market_health(force_refresh: bool = False) -> MarketHealthReport:
    """
    Sử dụng Gemini làm Macro Gatekeeper:
    Đánh giá sức khỏe thị trường BTC và tâm lý Fear & Greed trước khi cho phép bot quét Altcoin.
    """
    global _cached_market_health, _last_check_time

    now = time.time()
    if not force_refresh and _cached_market_health and (now - _last_check_time < CACHE_DURATION_SECONDS):
        return _cached_market_health

    btc_data = fetch_btc_overview()
    fng_data = fetch_fear_and_greed()

    if not btc_data:
        return MarketHealthReport(
            market_regime="CHOPPY_CAUTION",
            can_open_trades=True,
            can_open_short=True,
            min_confidence_score=7,
            min_confidence_score_short=7,
            fng_summary=f"F&G: {fng_data['value']}/100 ({fng_data['classification']})",
            summary="Không lấy được dữ liệu nến BTC, sử dụng chế độ dự phòng."
        )

    prompt = f"""
    Bạn là Giám đốc Quản lý Quỹ Crypto Định lượng (Crypto Portfolio Risk Manager).
    Hệ thống bot giao dịch tự động của chúng ta hoạt động với 3 nhánh chiến lược chuyên biệt:
    1. SNIPER_TREND: Bắt sóng tăng (Long Trend theo xu hướng).
    2. SIDEWAY_RANGE: Bắt đáy biên dưới Bollinger Band khi thị trường đi ngang (Confirmed Bounce / Sweep Spring).
    3. FUTURES_SHORT: Bán khống theo xu hướng giảm hoặc sóng hồi suy yếu (RSI Rollover / Bearish Engulfing / Trend Pullback).

    Nhiệm vụ của bạn là đánh giá BỐI CẢNH VĨ MÔ TOÀN THỊ TRƯỜNG từ BTC để điều phối trạng thái an toàn.

    === THÔNG SỐ VĨ MÔ BTC HIỆN TẠI ===
    • Giá BTC hiện tại: ${btc_data['btc_price']:.2f}
    • Xu hướng BTC khung 4H: {btc_data['trend_4h']}
    • Các đường EMA 4H: EMA20=${btc_data['ema20_4h']:.2f} | EMA50=${btc_data['ema50_4h']:.2f} | EMA200=${btc_data['ema200_4h']:.2f}
    • Chỉ số động lượng BTC: RSI(4H)={btc_data['rsi_4h']:.1f} | ADX(4H)={btc_data['adx_4h']:.1f}
    • Diễn biến 4 nến 1H gần nhất của BTC:
{btc_data['candles_summary']}
    • Chỉ số Crypto Fear & Greed Index: {fng_data['value']}/100 ({fng_data['classification']})

    === QUY TẮC PHÂN LOẠI THỊ TRƯỜNG & ĐIỀU PHỐI LỆNH ===
    1. 'BEARISH_DANGER':
       - Điều kiện: BTC đang xuất hiện nến xả mạnh (nến đỏ thân dài biên độ lớn, volume bán tháo đột biến, hoặc nằm dưới cả EMA20, EMA50, EMA200).
       - Hành động điều phối:
         • can_open_trades = False (KHÓA TOÀN BỘ LỆNH MUA LONG để tránh bắt dao rơi).
         • can_open_short = True (BẬT ĐÈN XANH CHO BÁN KHỐNG FUTURES SHORT: Đây là thời điểm vàng để các chiến lược Short chuyên biệt như ETH RSI Rollover, BNB Bearish Engulfing kiếm lời).
         • min_confidence_score = 10, min_confidence_score_short = 7.

    2. 'CHOPPY_CAUTION':
       - Điều kiện: BTC đang giằng co đi ngang (Sideway), nến doji râu hai đầu, biên độ hẹp, hoặc chỉ số F&G ở mức Quá Tham Lam (> 80) dễ rung lắc.
       - Hành động điều phối:
         • can_open_trades = True (RẤT THUẬN LỢI CHO CHIẾN LƯỢC SIDEWAY_RANGE BẮT ĐÁY BIÊN DƯỚI, nhưng thận trọng với Long Trend).
         • can_open_short = True.
         • min_confidence_score = 8, min_confidence_score_short = 7.

    3. 'BULLISH_SAFE':
       - Điều kiện: BTC giữ vững cấu trúc tăng (Uptrend 4H) hoặc tích lũy lành mạnh trên EMA20/EMA50, không có dấu hiệu xả hàng.
       - Hành động điều phối:
         • can_open_trades = True (Mở cửa tự do cho Long Trend Sniper và Sideway Bounce).
         • can_open_short = False (hoặc hạn chế Short khi thị trường đang Uptrend mạnh).
         • min_confidence_score = 7, min_confidence_score_short = 8.
    """

    models_to_try = [
        getattr(config, 'GEMINI_PRIMARY_MODEL', 'gemini-3.5-flash-lite'),
        getattr(config, 'GEMINI_FALLBACK_MODEL', 'gemini-3.6-flash')
    ]

    last_error_str = ""
    for model_name in models_to_try:
        try:
            response = _client.models.generate_content(
                model=model_name,
                contents=prompt,
                config=types.GenerateContentConfig(
                    response_mime_type="application/json",
                    response_schema=MarketHealthReport,
                    temperature=0.1,
                ),
            )
            raw_text = str(response.text)
            del response
            report = MarketHealthReport.model_validate_json(raw_text)
            _cached_market_health = report
            _last_check_time = now
            return report
        except Exception as e:
            last_error_str = str(e)
            e = None
            print(f"⚠️ [Gatekeeper] Model {model_name} gặp sự cố: {last_error_str}. Đang chuyển model...")
            time.sleep(1)

    print(f"❌ [Gatekeeper] Không thể gọi bất kỳ Gemini Macro Gatekeeper model nào: {last_error_str}")
    return MarketHealthReport(
        market_regime="CHOPPY_CAUTION",
        can_open_trades=True,
        min_confidence_score=7,
        fng_summary=f"F&G: {fng_data['value']}/100 ({fng_data['classification']})",
        summary=f"Lỗi gọi AI Gatekeeper: {last_error_str}"
    )
