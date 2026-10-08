import ccxt
import pandas as pd
import pandas_ta as ta
import config
import gc

# Khởi tạo Singleton Exchange instances cho Binance & Bybit
_binance_exchange = ccxt.binance({'enableRateLimit': True})
_bybit_exchange = ccxt.bybit({'enableRateLimit': True})

def _get_exchange(exchange_name: str = 'binance'):
    name = (exchange_name or 'binance').lower().strip()
    return _bybit_exchange if name == 'bybit' else _binance_exchange

def fetch_ohlcv_data(symbol: str, timeframe: str, limit: int = 220, exchange_name: str = 'binance') -> pd.DataFrame:
    """Lấy dữ liệu nến từ sàn cụ thể (Binance hoặc Bybit) và chuyển thành Pandas DataFrame (Tối ưu RAM)"""
    try:
        exchange = _get_exchange(exchange_name)
        ohlcv = exchange.fetch_ohlcv(symbol, timeframe=timeframe, limit=limit)
        df = pd.DataFrame(ohlcv, columns=['timestamp', 'open', 'high', 'low', 'close', 'volume'])
        df['timestamp'] = pd.to_datetime(df['timestamp'], unit='ms')
        del ohlcv  # Giải phóng raw list lập tức
        return df
    except Exception as e:
        print(f"❌ Lỗi kết nối API {exchange_name.upper()} ({symbol} - {timeframe}): {e}")
        return None

def check_btc_macro_health(exchange_name: str = 'binance') -> dict:
    """
    🛡️ GIÁP 1: BỘ LỌC VĨ MÔ BITCOIN (BTC MACRO FILTER)
    Kiểm tra trạng thái nến 1D của BTC theo từng sàn:
    - Nếu BTC 1D < EMA50 VÀ RSI 1D < 45 -> Thị trường đang trong pha Bearish Shock (Cấm bắt đáy Altcoin).
    """
    df_btc_1d = fetch_ohlcv_data("BTC/USDT", timeframe="1d", limit=60, exchange_name=exchange_name)
    if df_btc_1d is None or len(df_btc_1d) < 50:
        if df_btc_1d is not None:
            del df_btc_1d
        return {"is_bearish": False, "detail": f"Không đủ dữ liệu BTC 1D trên {exchange_name.upper()}"}

    try:
        ema50_series = ta.ema(df_btc_1d['close'], length=50)
        rsi_series = ta.rsi(df_btc_1d['close'], length=14)

        close_btc = float(df_btc_1d['close'].iloc[-2])
        ema50_btc = float(ema50_series.iloc[-2])
        rsi_btc = float(rsi_series.iloc[-2])

        is_bearish = bool((close_btc < ema50_btc) and (rsi_btc < 45))
        return {
            "is_bearish": is_bearish,
            "close": close_btc,
            "ema50": ema50_btc,
            "rsi": rsi_btc,
            "detail": f"BTC 1D ({exchange_name.upper()}): Close=${close_btc:,.0f} {'<' if close_btc < ema50_btc else '>'} EMA50(${ema50_btc:,.0f}), RSI={rsi_btc:.1f}"
        }
    except Exception as e:
        return {"is_bearish": False, "detail": f"Lỗi tính BTC Macro trên {exchange_name.upper()}: {e}"}
    finally:
        del df_btc_1d
        try:
            del ema50_series
            del rsi_series
        except Exception:
            pass

def analyze_technical_signal(symbol: str, exchange_name: str = 'binance') -> tuple:
    """
    Phân tích kỹ thuật Đa khung thời gian Độc lập trên từng sàn (Binance / Bybit).
    Tự động chọn 1 trong 2 chế độ:
      1. 🎯 SNIPER_TREND  : Khi 4H có Trend mạnh (Pullback EMA20, RSI tối ưu, gồng TP1/TP2 Runner)
      2. 📦 SIDEWAY_RANGE : Khi thị trường đi ngang (Bắt đáy dải dưới Lower BB, RSI quá bán <= 38, nến rút chân)
    Được bảo vệ bởi 3 Lớp Giáp Phòng Thủ (BTC Macro, Panic Dump, Cooldown).
    Trả về: (tech_signal_dict, diagnostics_dict)
    """
    ex_tag = exchange_name.upper()
    diagnostics = {
        "step2_trend_4h": None,
        "step3_trigger_1h": None
    }

    df_4h = fetch_ohlcv_data(symbol, timeframe="4h", limit=220, exchange_name=exchange_name)
    df_1h = fetch_ohlcv_data(symbol, timeframe="1h", limit=60, exchange_name=exchange_name)

    if df_4h is None or df_1h is None:
        if df_4h is not None: del df_4h
        if df_1h is not None: del df_1h
        diagnostics["step2_trend_4h"] = {
            "status": "ERROR",
            "detail": f"Không thể kết nối lấy dữ liệu nến từ sàn {ex_tag}"
        }
        return None, diagnostics

    # Khởi tạo các biến indicator để giải phóng trong finally
    ema50_4h_s = None
    ema200_4h_s = None
    ema20_1h_s = None
    sma20_1h_s = None
    rsi_1h_s = None
    adx_df = None
    vol_ma20_s = None
    atr_s = None
    bb = None

    try:
        # 1. TÍNH TOÁN CHỈ BÁO KHUNG 4H
        ema50_4h_s = ta.ema(df_4h['close'], length=50)
        ema200_4h_s = ta.ema(df_4h['close'], length=200)
        close_4h = float(df_4h['close'].iloc[-2])
        ema50_4h = float(ema50_4h_s.iloc[-2])
        ema200_4h = float(ema200_4h_s.iloc[-2])

        is_uptrend_4h = bool((close_4h > ema50_4h) and (ema50_4h > ema200_4h))
        is_downtrend_4h = bool((close_4h < ema50_4h) and (ema50_4h < ema200_4h))

        # 2. TÍNH TOÁN CHỈ BÁO KHUNG 1H
        ema20_1h_s = ta.ema(df_1h['close'], length=20)
        sma20_1h_s = ta.sma(df_1h['close'], length=20)
        rsi_1h_s = ta.rsi(df_1h['close'], length=14)
        adx_df = ta.adx(df_1h['high'], df_1h['low'], df_1h['close'], length=14)
        vol_ma20_s = df_1h['volume'].rolling(20).mean()
        atr_s = ta.atr(df_1h['high'], df_1h['low'], df_1h['close'], length=config.ATR_LENGTH)
        bb = ta.bbands(df_1h['close'], length=20, std=2.0)

        open_1h = float(df_1h['open'].iloc[-2])
        high_1h = float(df_1h['high'].iloc[-2])
        low_1h = float(df_1h['low'].iloc[-2])
        close_1h = float(df_1h['close'].iloc[-2])
        vol_1h = float(df_1h['volume'].iloc[-2])
        closed_time_str = df_1h['timestamp'].iloc[-2].strftime('%Y-%m-%d %H:%M UTC')

        ema20_1h = float(ema20_1h_s.iloc[-2])
        sma20_1h = float(sma20_1h_s.iloc[-2])
        rsi_1h = float(rsi_1h_s.iloc[-2])
        adx_1h = float(adx_df['ADX_14'].iloc[-2])
        vol_ma20 = float(vol_ma20_s.iloc[-2]) if pd.notna(vol_ma20_s.iloc[-2]) else 1.0
        vol_ratio = float((vol_1h / vol_ma20) if vol_ma20 > 0 else 0.0)
        atr_val = float(atr_s.iloc[-2]) if pd.notna(atr_s.iloc[-2]) else (close_1h * 0.02)
        bbl_1h = float(bb.iloc[-2, 0])
        bbm_1h = float(bb.iloc[-2, 1])
        bbu_1h = float(bb.iloc[-2, 2])
        bbw_1h = float((bbu_1h - bbl_1h) / bbm_1h * 100.0) if bbm_1h > 0 else 0.0

        candles_summary = "".join([
            f"- Nến {df_1h['timestamp'].iloc[k].strftime('%H:%M')}: O={df_1h['open'].iloc[k]:.2f}, H={df_1h['high'].iloc[k]:.2f}, L={df_1h['low'].iloc[k]:.2f}, C={df_1h['close'].iloc[k]:.2f}\n"
            for k in range(-6, -1)
        ])

        coin_cfg = config.get_coin_config(symbol) if hasattr(config, 'get_coin_config') else {}
        long_cfg = coin_cfg.get('long', {})
        sw_cfg = coin_cfg.get('sideway', {})
        short_cfg = coin_cfg.get('short', {})

        # Tham số Long
        rsi_min = long_cfg.get('rsi_min', coin_cfg.get('rsi_min', getattr(config, 'RSI_MIN', 42)))
        rsi_max = long_cfg.get('rsi_max', coin_cfg.get('rsi_max', getattr(config, 'RSI_MAX', 65)))
        adx_min = long_cfg.get('adx_min', coin_cfg.get('adx_min', getattr(config, 'ADX_MIN', 20)))
        vol_min = long_cfg.get('vol_mult', coin_cfg.get('vol_mult', getattr(config, 'VOL_RATIO_MIN', 1.0)))
        sl_mult = long_cfg.get('atr_sl', coin_cfg.get('atr_sl', getattr(config, 'ATR_SL_MULTIPLIER', 1.4)))
        tp1_mult = long_cfg.get('tp1_mult', coin_cfg.get('tp1_mult', getattr(config, 'ATR_TP1_MULTIPLIER', 1.5)))
        tp2_mult = long_cfg.get('tp2_mult', coin_cfg.get('tp2_mult', getattr(config, 'ATR_TP2_MULTIPLIER', 3.5)))
        tp1_share = long_cfg.get('tp1_share', coin_cfg.get('tp1_share', getattr(config, 'TP1_SHARE', 0.35)))
        tp2_share = long_cfg.get('tp2_share', coin_cfg.get('tp2_share', getattr(config, 'TP2_SHARE', 0.65)))

        strategy_type = None
        order_side = "BUY"

        # =========================================================================
        # NHÁNH 1: CHIẾN LƯỢC SNIPER TREND FOLLOWING (LONG KHI 4H UPTREND)
        # =========================================================================
        require_ema20_gt_ema50 = long_cfg.get('require_ema20_gt_ema50', False)
        ema20_4h_s = ta.ema(df_4h['close'], length=20)
        ema20_4h_val = float(ema20_4h_s.iloc[-2]) if ema20_4h_s is not None else close_4h
        if require_ema20_gt_ema50 and not (ema20_4h_val > ema50_4h):
            is_uptrend_4h = False

        if is_uptrend_4h:
            cond_ema = close_1h > ema20_1h
            cond_rsi = rsi_min <= rsi_1h <= rsi_max
            cond_adx = adx_1h >= adx_min
            cond_vol = vol_ratio >= vol_min
            cond_not_extended = (atr_val == 0) or ((close_1h - ema20_1h) <= 1.5 * atr_val)

            if cond_ema and cond_rsi and cond_adx and cond_vol and cond_not_extended:
                strategy_type = "SNIPER_TREND"
                order_side = "BUY"
                diagnostics["step2_trend_4h"] = {
                    "status": "PASS",
                    "detail": f"Giá 4H (${close_4h:,.2f}) > EMA50 > EMA200 -> Uptrend chuẩn."
                }
                diagnostics["step3_trigger_1h"] = {
                    "status": "PASS",
                    "detail": f"🎯 [SNIPER TREND] Giá > EMA20, RSI={rsi_1h:.1f}, ADX={adx_1h:.1f}, Volume={vol_ratio:.2f}x."
                }

        # =========================================================================
        # NHÁNH 2: CHIẾN LƯỢC FUTURES BÁN KHỐNG (SHORT ĐƯỢC ƯU TIÊN TRƯỚC SIDEWAY!)
        # =========================================================================
        enable_short = getattr(config, 'ENABLE_FUTURES_SHORT_LIVE', getattr(config, 'ENABLE_FUTURES_SHORT', True))
        short_mode = short_cfg.get('mode', 'TREND_PULLBACK')
        if strategy_type is None and enable_short:
            btc_macro = check_btc_macro_health(exchange_name=exchange_name)
            is_macro_bearish = btc_macro["is_bearish"] or (symbol == "BTC/USDT")

            if short_mode == 'BEARISH_ENGULFING':
                # BNB Dedicated Short: 4H EMA50 < EMA200 + Bearish Engulfing
                if ema50_4h < ema200_4h:
                    prev_c_1h = float(df_1h['close'].iloc[-3])
                    prev_o_1h = float(df_1h['open'].iloc[-3])
                    is_engulf = (prev_c_1h > prev_o_1h) and (close_1h < prev_o_1h) and (open_1h >= prev_c_1h * 0.998)
                    v_req = short_cfg.get('vol_mult', 1.05)
                    if is_engulf and (close_1h < ema20_1h) and ((ema20_1h - close_1h) <= 1.5 * atr_val) and (vol_ratio >= v_req):
                        strategy_type = "FUTURES_SHORT"
                        order_side = "SELL"
                        diagnostics["step2_trend_4h"] = {
                            "status": "PASS",
                            "detail": f"📉 [BNB SHORT] 4H EMA50 (${ema50_4h:,.2f}) < EMA200 (${ema200_4h:,.2f}) -> Cấu trúc giảm."
                        }
                        diagnostics["step3_trigger_1h"] = {
                            "status": "PASS",
                            "detail": f"📉 [BEARISH ENGULFING] Nến nhấn chìm giảm thủng nến xanh, Vol={vol_ratio:.2f}x >= {v_req}x."
                        }

            elif short_mode == 'RSI_ROLLOVER':
                # ETH Dedicated Short: 4H Close < EMA200 + Sóng hồi suy yếu
                if close_4h < ema200_4h:
                    prev_rsi_1h = float(rsi_1h_s.iloc[-3])
                    if prev_rsi_1h >= 52 and rsi_1h < 50 and close_1h < open_1h and close_1h < ema20_1h:
                        strategy_type = "FUTURES_SHORT"
                        order_side = "SELL"
                        diagnostics["step2_trend_4h"] = {
                            "status": "PASS",
                            "detail": f"📉 [ETH SHORT] 4H Close (${close_4h:,.2f}) < EMA200 -> Downtrend vĩ mô."
                        }
                        diagnostics["step3_trigger_1h"] = {
                            "status": "PASS",
                            "detail": f"📉 [RSI ROLLOVER] Sóng hồi suy yếu: RSI trước={prev_rsi_1h:.1f} >= 52 -> RSI nay={rsi_1h:.1f} < 50, nến đỏ < EMA20."
                        }

            else:
                # Standard Trend-Pullback Short (SOL, XRP, BTC)
                if is_downtrend_4h and is_macro_bearish:
                    short_adx_min = short_cfg.get('adx_min', getattr(config, 'SHORT_ADX_MIN', 25))
                    short_rsi_min = short_cfg.get('rsi_min', getattr(config, 'SHORT_RSI_MIN', 35))
                    short_rsi_max = short_cfg.get('rsi_max', getattr(config, 'SHORT_RSI_MAX', 58))

                    cond_short_ema = close_1h < ema20_1h
                    cond_short_rsi = short_rsi_min <= rsi_1h <= short_rsi_max
                    cond_short_adx = adx_1h >= short_adx_min
                    cond_short_vol = vol_ratio >= vol_min
                    cond_short_not_extended = (atr_val == 0) or ((ema20_1h - close_1h) <= 1.5 * atr_val)

                    if cond_short_ema and cond_short_rsi and cond_short_adx and cond_short_vol and cond_short_not_extended:
                        strategy_type = "FUTURES_SHORT"
                        order_side = "SELL"
                        diagnostics["step2_trend_4h"] = {
                            "status": "PASS",
                            "detail": f"📉 [FUTURES SHORT ({ex_tag})] Giá 4H (${close_4h:,.2f}) < EMA50 < EMA200 & BTC 1D Bearish -> Downtrend rõ ràng."
                        }
                        diagnostics["step3_trigger_1h"] = {
                            "status": "PASS",
                            "detail": f"📉 [SHORT TRIGGER] Nến 1H Pullback dưới EMA20, RSI={rsi_1h:.1f}, ADX={adx_1h:.1f} >= {short_adx_min}, Volume={vol_ratio:.2f}x."
                        }

        # =========================================================================
        # NHÁNH 3: CHIẾN LƯỢC SIDEWAY MEAN-REVERSION (ĐƯỢC BẢO VỆ BỞI GIÁP DOWNTREND & ADX)
        # =========================================================================
        enable_dual = getattr(config, 'ENABLE_DUAL_REGIME', True) and sw_cfg.get('enabled', True)
        is_hard_downtrend = bool((close_4h < ema50_4h and ema50_4h < ema200_4h) or (close_4h < ema200_4h and ema20_1h < ema50_4h))
        is_strong_trend_adx = bool(adx_1h >= 28)  # ADX >= 28: Xu hướng xả mạnh, CẤM BẮT ĐÁY!

        if strategy_type is None and enable_dual and not is_hard_downtrend and not is_strong_trend_adx:
            sw_mode = sw_cfg.get('mode', 'BOX_RANGE')

            if sw_mode == 'SWEEP_SPRING':
                # Chiến lược Liquidity Sweep Spring chuyên biệt cho SOL, XRP
                pinbar_min = sw_cfg.get('pinbar_min', 0.45)
                sw_rsi_max = sw_cfg.get('rsi_max', 30)
                sw_bbw_min = sw_cfg.get('bbw_min', 3.5)
                lower_wick = min(close_1h, open_1h) - low_1h
                total_candle = high_1h - low_1h + 1e-8
                is_sweep_spring = (low_1h <= bbl_1h) and (lower_wick / total_candle >= pinbar_min) and (rsi_1h <= sw_rsi_max) and (bbw_1h >= sw_bbw_min)

                if is_sweep_spring:
                    strategy_type = "SIDEWAY_RANGE"
                    order_side = "BUY"
                    diagnostics["step2_trend_4h"] = {
                        "status": "PASS",
                        "detail": f"📦 [SWEEP SPRING ({ex_tag})] Nến rút chân quét thanh khoản đáy BBL (Râu dưới {lower_wick/total_candle*100:.0f}%)."
                    }
                    diagnostics["step3_trigger_1h"] = {
                        "status": "PASS",
                        "detail": f"📦 [SPRING BOUNCE] RSI cực độ quá bán={rsi_1h:.1f} <= {sw_rsi_max}, BB Width={bbw_1h:.1f}%, Chốt lời +1.5x ATR."
                    }
            elif sw_mode == 'CONFIRMED_BOUNCE':
                # Chiến lược Confirmed Bullish Reversal cho BNB, ETH, XRP (Nến xanh xác nhận + Volume + R:R chuẩn)
                sw_rsi_max = sw_cfg.get('rsi_max', 32)
                sw_bbw_min = sw_cfg.get('bbw_min', 2.5)
                sw_vol_mult = sw_cfg.get('vol_mult', 0.9)
                is_touch = (low_1h <= bbl_1h * 1.002) or (close_1h <= bbl_1h * 1.005)
                is_green_reversal = (close_1h > open_1h)
                is_vol_confirmed = (vol_ratio >= sw_vol_mult)
                is_valid_bounce = is_touch and (rsi_1h <= sw_rsi_max) and is_green_reversal and is_vol_confirmed and (bbw_1h >= sw_bbw_min)

                if is_valid_bounce:
                    strategy_type = "SIDEWAY_RANGE"
                    order_side = "BUY"
                    diagnostics["step2_trend_4h"] = {
                        "status": "PASS",
                        "detail": f"📦 [CONFIRMED BOUNCE ({ex_tag})] Chạm đáy dải BBL (${bbl_1h:,.2f}), RSI quá bán={rsi_1h:.1f} <= {sw_rsi_max}."
                    }
                    diagnostics["step3_trigger_1h"] = {
                        "status": "PASS",
                        "detail": f"📦 [BULLISH CONFIRMED] Nến xanh xác nhận đảo chiều (Close > Open), Vol={vol_ratio:.2f}x >= {sw_vol_mult}x."
                    }
            else:
                # Chiến lược Box Range Mean-Reversion cho BTC
                sideway_adx_max = sw_cfg.get('adx_max', getattr(config, 'SIDEWAY_ADX_MAX', 20))
                sideway_rsi_max = sw_cfg.get('rsi_max', getattr(config, 'SIDEWAY_RSI_MAX', 35))
                sideway_bbw_min = sw_cfg.get('bbw_min', getattr(config, 'SIDEWAY_BBW_MIN', 3.0))

                is_low_adx = adx_1h < sideway_adx_max
                is_touch_bbl = (low_1h <= bbl_1h * 1.002) or (close_1h <= bbl_1h * 1.005)
                is_oversold = rsi_1h < sideway_rsi_max
                is_enough_width = bbw_1h >= sideway_bbw_min
                is_bullish_reversal = (close_1h >= open_1h) or ((close_1h - low_1h) >= 0.35 * (high_1h - low_1h + 1e-8))

                if is_low_adx and is_touch_bbl and is_oversold and is_enough_width and is_bullish_reversal:
                    strategy_type = "SIDEWAY_RANGE"
                    order_side = "BUY"
                    diagnostics["step2_trend_4h"] = {
                        "status": "PASS",
                        "detail": f"📦 [BOX RANGE ({ex_tag})] ADX={adx_1h:.1f} < {sideway_adx_max} (Thị trường đi ngang tích lũy)."
                    }
                    diagnostics["step3_trigger_1h"] = {
                        "status": "PASS",
                        "detail": f"📦 [BBL BOUNCE] Chạm đáy Lower BB (${bbl_1h:,.2f}), RSI={rsi_1h:.1f} < {sideway_rsi_max}, Chốt lời trục giữa SMA20."
                    }

        # =========================================================================
        # TỔNG HỢP VÀ ĐÓNG GÓI TÍN HIỆU
        # =========================================================================
        if strategy_type is None:
            if diagnostics["step2_trend_4h"] is None:
                diagnostics["step2_trend_4h"] = {
                    "status": "REJECT",
                    "detail": f"[{ex_tag}] Không có Uptrend/Downtrend 4H rõ nét và không thỏa mãn điều kiện Sideway Mean-Reversion."
                }
            if diagnostics["step3_trigger_1h"] is None:
                diagnostics["step3_trigger_1h"] = {
                    "status": "REJECT",
                    "detail": f"[{ex_tag}] RSI={rsi_1h:.1f}, ADX={adx_1h:.1f}, Giá=${close_1h:,.2f}, Lower BB=${bbl_1h:,.2f} -> Chưa có điểm vào lệnh đạt chuẩn."
                }
            return None, diagnostics

        entry_price = close_1h
        if strategy_type == "SNIPER_TREND":
            stop_loss = entry_price - (sl_mult * atr_val)
            take_profit_1 = entry_price + (tp1_mult * atr_val)
            take_profit_2 = entry_price + (tp2_mult * atr_val)
            take_profit = take_profit_2
            sl_pct = (entry_price - stop_loss) / entry_price
            tp1_pct = (take_profit_1 - entry_price) / entry_price
            tp2_pct = (take_profit_2 - entry_price) / entry_price
            tp_pct = tp2_pct
            act_tp1_share = tp1_share
            act_tp2_share = tp2_share
            strategy_desc = f"🎯 SNIPER TREND ({ex_tag}): {coin_cfg.get('desc', 'Trend Pullback')} (TP1: {tp1_mult:.1f}x, TP2: {tp2_mult:.1f}x ATR)"
        elif strategy_type == "SIDEWAY_RANGE":
            if sw_cfg.get('mode') == 'SWEEP_SPRING':
                sw_tp_mult = sw_cfg.get('tp_mult', 1.5)
                sw_wick_buf = sw_cfg.get('sl_wick_buf', 0.2)
                stop_loss = low_1h - (sw_wick_buf * atr_val)
                target_tp = entry_price + (sw_tp_mult * atr_val)
                take_profit_1 = target_tp
                take_profit_2 = target_tp
                take_profit = target_tp
                sl_pct = (entry_price - stop_loss) / entry_price
                tp_pct = (take_profit - entry_price) / entry_price
                tp1_pct = tp_pct
                tp2_pct = tp_pct
                act_tp1_share = 1.0
                act_tp2_share = 0.0
                strategy_desc = f"📦 SWEEP SPRING ({ex_tag}): Bắt đáy quét râu BBL + RSI cực thấp, Chốt lời {sw_tp_mult:.1f}x ATR"
            elif sw_cfg.get('mode') == 'CONFIRMED_BOUNCE':
                sw_tp_mult = sw_cfg.get('tp_mult', 1.0)
                sw_sl_mult = sw_cfg.get('sl_mult', 1.4)
                stop_loss = entry_price - (sw_sl_mult * atr_val)
                target_tp = entry_price + (sw_tp_mult * atr_val)
                take_profit_1 = target_tp
                take_profit_2 = target_tp
                take_profit = target_tp
                sl_pct = (entry_price - stop_loss) / entry_price
                tp_pct = (take_profit - entry_price) / entry_price
                tp1_pct = tp_pct
                tp2_pct = tp_pct
                act_tp1_share = 1.0
                act_tp2_share = 0.0
                strategy_desc = f"📦 SIDEWAY CONFIRMED ({ex_tag}): Bắt đáy BBL nến xanh xác nhận + Volume (TP: {sw_tp_mult:.1f}x, SL: {sw_sl_mult:.1f}x ATR)"
            else:
                sideway_sl_mult = sw_cfg.get('sl_mult', getattr(config, 'SIDEWAY_SL_ATR_MULT', 1.2))
                sideway_tp_mult = sw_cfg.get('tp_mult', getattr(config, 'SIDEWAY_TP_ATR_MULT', 1.3))
                sideway_tp_min = getattr(config, 'SIDEWAY_TP_MIN_PCT', 0.022)
                stop_loss = entry_price - (sideway_sl_mult * atr_val)
                target_tp = max(sma20_1h, entry_price + sideway_tp_mult * atr_val, entry_price * (1 + sideway_tp_min))
                take_profit_1 = target_tp
                take_profit_2 = target_tp
                take_profit = target_tp
                sl_pct = (entry_price - stop_loss) / entry_price
                tp_pct = (take_profit - entry_price) / entry_price
                tp1_pct = tp_pct
                tp2_pct = tp_pct
                act_tp1_share = 1.0
                act_tp2_share = 0.0
                strategy_desc = f"📦 BOX RANGE ({ex_tag}): Bắt đáy BBL + RSI quá bán, Chốt lời trục giữa SMA20"
        else: # FUTURES_SHORT
            short_sl_mult = short_cfg.get('atr_sl', getattr(config, 'SHORT_ATR_SL_MULT', 1.4))
            short_tp1_mult = short_cfg.get('tp1_mult', getattr(config, 'SHORT_ATR_TP1_MULT', 1.2))
            short_tp2_mult = short_cfg.get('tp2_mult', getattr(config, 'SHORT_ATR_TP2_MULT', 2.0))
            stop_loss = entry_price + (short_sl_mult * atr_val)
            take_profit_1 = entry_price - (short_tp1_mult * atr_val)
            take_profit_2 = entry_price - (short_tp2_mult * atr_val)
            take_profit = take_profit_2
            sl_pct = (stop_loss - entry_price) / entry_price
            tp1_pct = (entry_price - take_profit_1) / entry_price
            tp2_pct = (entry_price - take_profit_2) / entry_price
            tp_pct = tp2_pct
            act_tp1_share = short_cfg.get('tp1_share', getattr(config, 'SHORT_TP1_SHARE', 0.35))
            act_tp2_share = short_cfg.get('tp2_share', getattr(config, 'SHORT_TP2_SHARE', 0.65))
            strategy_desc = f"📉 FUTURES SHORT ({ex_tag}): Short Downtrend (SL: +{short_sl_mult:.1f}x, TP1: -{short_tp1_mult:.1f}x, TP2: -{short_tp2_mult:.1f}x ATR)"

        signal_data = {
            "symbol": symbol,
            "exchange": exchange_name.lower().strip(),
            "side": order_side,
            "strategy_type": strategy_type,
            "strategy_desc": strategy_desc,
            "entry_price": entry_price,
            "rsi": rsi_1h,
            "adx": adx_1h,
            "vol_ratio": float(vol_ratio),
            "atr": atr_val,
            "stop_loss": float(stop_loss),
            "take_profit_1": float(take_profit_1),
            "take_profit_2": float(take_profit_2),
            "take_profit": float(take_profit),
            "sl_pct": float(sl_pct),
            "tp1_pct": float(tp1_pct),
            "tp2_pct": float(tp2_pct),
            "tp_pct": float(tp_pct),
            "tp1_share": float(act_tp1_share),
            "tp2_share": float(act_tp2_share),
            "coin_strategy_desc": strategy_desc,
            "candles_summary": candles_summary,
            "closed_time": closed_time_str
        }
        return signal_data, diagnostics

    finally:
        del df_4h
        del df_1h
        if ema50_4h_s is not None: del ema50_4h_s
        if ema200_4h_s is not None: del ema200_4h_s
        if ema20_1h_s is not None: del ema20_1h_s
        if sma20_1h_s is not None: del sma20_1h_s
        if rsi_1h_s is not None: del rsi_1h_s
        if adx_df is not None: del adx_df
        if vol_ma20_s is not None: del vol_ma20_s
        if atr_s is not None: del atr_s
        if bb is not None: del bb


def get_runner_technical_context(symbol: str, exchange_name: str = 'binance') -> dict:
    """
    Lấy thông số kỹ thuật 4H (EMA20, RSI, ADX, Tóm tắt 5 nến 4H) phục vụ cho Trailing Stop EMA20 và AI Runner Audit.
    Đảm bảo giải phóng bộ nhớ (No memory leak).
    """
    df_4h = fetch_ohlcv_data(symbol, timeframe="4h", limit=50, exchange_name=exchange_name)
    if df_4h is None or len(df_4h) < 30:
        if df_4h is not None: del df_4h
        return None

    try:
        ema20_series = ta.ema(df_4h['close'], length=20)
        rsi_series = ta.rsi(df_4h['close'], length=14)
        adx_res = ta.adx(df_4h['high'], df_4h['low'], df_4h['close'], length=14)
        adx_series = adx_res['ADX_14'] if 'ADX_14' in adx_res.columns else None

        current_ema20 = float(ema20_series.iloc[-2])
        current_rsi = float(rsi_series.iloc[-2]) if rsi_series is not None else 50.0
        current_adx = float(adx_series.iloc[-2]) if adx_series is not None else 25.0

        candles_summary_lines = []
        for i in range(5, 0, -1):
            row = df_4h.iloc[-1 - i]
            t_str = row['timestamp'].strftime('%H:%M %d/%m')
            candles_summary_lines.append(
                f"[{t_str}] Mở: {row['open']:.2f}, Cao: {row['high']:.2f}, Thấp: {row['low']:.2f}, Đóng: {row['close']:.2f}, Vol: {row['volume']:.1f}"
            )
        candles_summary = "\n    ".join(candles_summary_lines)

        return {
            "ema20_4h": current_ema20,
            "rsi_4h": current_rsi,
            "adx_4h": current_adx,
            "candles_summary": candles_summary
        }
    except Exception as e:
        print(f"⚠️ Lỗi lấy Runner Context {symbol} ({exchange_name}): {e}")
        return None
    finally:
        del df_4h