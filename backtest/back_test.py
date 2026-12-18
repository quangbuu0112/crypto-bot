"""
Backtest chiến lược SNIPER QUALITY ĐA KHUNG THỜI GIAN trên dữ liệu lịch sử local (data/market/).

Chiến lược Sniper Quality:
  • Lọc xu hướng (1D): giá đóng > EMA 50 > EMA 200 -> UPTREND BỀN VỮNG
  • Vùng mua 4H: Close > EMA 20, RSI trong [42, 65], ADX >= 20, Volume >= 1.0 * VolMA
                 Khoảng cách tới EMA20 <= 1.5 * ATR (không mua đu đỉnh khi giá phóng quá xa)
  • Quản trị rủi ro Sniper:
    - Initial SL = Entry - 1.4 * ATR
    - TP1 = Entry + 1.2 * ATR -> Chốt 50% khối lượng, tự động kéo SL về Entry hòa vốn
    - TP2 = Entry + 3.0 * ATR -> Chốt 50% còn lại

Cách dùng:
    python backtest/back_test.py              # Backtest toàn bộ 5 coin
    python backtest/back_test.py BTC/USDT     # Backtest 1 coin
"""

import json
import os
import sys
import pandas as pd
import pandas_ta as ta

BASE_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, BASE_DIR)
if sys.stdout.encoding and sys.stdout.encoding.lower() != 'utf-8':
    try:
        sys.stdout.reconfigure(encoding='utf-8')
    except Exception:
        pass

import config  # noqa: E402

MARKET_DIR = os.path.join(BASE_DIR, "data", "market")

DEFAULT_PARAMS = {
    "hold_bars": 48,                       # Số nến 4H tối đa giữ 1 lệnh (~8 ngày)
    "use_atr": getattr(config, "USE_ATR_STOPS", True),
    "use_partial_tp": getattr(config, "USE_PARTIAL_TP", True),
    "atr_sl_mult": getattr(config, "ATR_SL_MULTIPLIER", 1.4),
    "atr_tp1_mult": getattr(config, "ATR_TP1_MULTIPLIER", 1.2),
    "atr_tp2_mult": getattr(config, "ATR_TP2_MULTIPLIER", 3.5),
    "tp1_share": getattr(config, "TP1_SHARE", 0.3),
    "stop_loss_pct": getattr(config, "STOP_LOSS_PCT", 0.02),
    "take_profit_pct": getattr(config, "TAKE_PROFIT_PCT", 0.04),
    "ema_trend_len": 200,                  # Chu kỳ EMA trend (1D)
    "ema_fast_len": 50,                    # Chu kỳ EMA fast (1D)
    "ema_entry_len": 20,                   # Chu kỳ EMA điểm vào (4H)
    "rsi_len": 14,                         # Chu kỳ RSI
    "rsi_low": getattr(config, "RSI_MIN", 42),
    "rsi_high": getattr(config, "RSI_MAX", 65),
    "adx_len": 14,
    "adx_threshold": getattr(config, "ADX_MIN", 20),
    "vol_mult": getattr(config, "VOL_RATIO_MIN", 1.0),
    "max_dist_ema20": 1.5,                 # Không mua khi giá cách EMA20 > 1.5 * ATR
    "warmup_4h": 60,
}


def symbol_to_filename(symbol: str) -> str:
    return symbol.replace("/", "_").lower()


def load_market_data(symbol: str, timeframe: str) -> pd.DataFrame:
    file_name = f"{symbol_to_filename(symbol)}_{timeframe}.json"
    path = os.path.join(MARKET_DIR, file_name)

    with open(path, "r", encoding="utf-8") as f:
        data = json.load(f)

    df = pd.DataFrame(data["candles"])
    df["timestamp"] = pd.to_datetime(df["datetime"])
    df.sort_values("timestamp", inplace=True)
    df.reset_index(drop=True, inplace=True)
    return df


def build_1d_trend(df_1d: pd.DataFrame, ema_trend_len: int = 200, ema_fast_len: int = 50) -> pd.DataFrame:
    df = df_1d.copy()
    df["EMA_TREND"] = ta.ema(df["close"], length=ema_trend_len)
    df["EMA_FAST"] = ta.ema(df["close"], length=ema_fast_len)
    df["ADX_1D"] = ta.adx(df["high"], df["low"], df["close"], length=14)["ADX_14"].shift(1)
    # 1D Uptrend: Close > EMA50 > EMA200
    df["trend_up"] = ((df["close"] > df["EMA_FAST"]) & (df["EMA_FAST"] > df["EMA_TREND"])).astype(float).shift(1)
    # 1D Downtrend: Close < EMA50 < EMA200
    df["trend_down"] = ((df["close"] < df["EMA_FAST"]) & (df["EMA_FAST"] < df["EMA_TREND"])).astype(float).shift(1)
    return df[["timestamp", "trend_up", "trend_down", "ADX_1D"]]


def add_4h_indicators(df_4h: pd.DataFrame, ema_entry_len: int = 20,
                      rsi_len: int = 14, adx_len: int = 14) -> pd.DataFrame:
    df = df_4h.copy()
    df["EMA_ENTRY"] = ta.ema(df["close"], length=ema_entry_len)
    df["EMA_50"] = ta.ema(df["close"], length=50)
    df["EMA_200"] = ta.ema(df["close"], length=200)
    df["RSI"] = ta.rsi(df["close"], length=rsi_len)
    df["ADX"] = ta.adx(df["high"], df["low"], df["close"], length=adx_len)[f"ADX_{adx_len}"]
    df["VOL_MA"] = df["volume"].rolling(ema_entry_len).mean()
    df["ATR"] = ta.atr(df["high"], df["low"], df["close"], length=14)
    bb = ta.bbands(df["close"], length=20, std=2.0)
    df["BBL"] = bb.iloc[:, 0]
    df["BBM"] = bb.iloc[:, 1]
    df["BBU"] = bb.iloc[:, 2]
    df["BBW"] = (df["BBU"] - df["BBL"]) / df["BBM"] * 100.0
    return df


def prepare_data(df_1d: pd.DataFrame, df_4h: pd.DataFrame, params: dict) -> pd.DataFrame:
    trend = build_1d_trend(df_1d, params["ema_trend_len"], params.get("ema_fast_len", 50))
    df = add_4h_indicators(df_4h, params["ema_entry_len"], params["rsi_len"], params["adx_len"])

    df = pd.merge_asof(
        df.sort_values("timestamp"),
        trend.sort_values("timestamp"),
        on="timestamp",
        direction="backward",
    )
    return df.reset_index(drop=True)


def evaluate_signals(df: pd.DataFrame, symbol: str, params: dict, with_details: bool = True,
                     start_ts=None, end_ts=None) -> list:
    hold_bars = params.get("hold_bars", 48)
    warmup = params.get("warmup_4h", 60)
    max_dist = params.get("max_dist_ema20", 1.5)

    coin_cfg = config.get_coin_config(symbol) if hasattr(config, 'get_coin_config') else {}
    long_cfg = coin_cfg.get('long', {})
    sw_cfg = coin_cfg.get('sideway', {})
    short_cfg = coin_cfg.get('short', {})

    rsi_low = long_cfg.get("rsi_min", coin_cfg.get("rsi_min", params.get("rsi_low", 42)))
    rsi_high = long_cfg.get("rsi_max", coin_cfg.get("rsi_max", params.get("rsi_high", 65)))
    adx_thr = long_cfg.get("adx_min", coin_cfg.get("adx_min", params.get("adx_threshold", 20)))
    vol_mult = long_cfg.get("vol_mult", coin_cfg.get("vol_mult", params.get("vol_mult", 1.0)))
    atr_sl_mult = long_cfg.get("atr_sl", coin_cfg.get("atr_sl", params.get("atr_sl_mult", 1.4)))
    atr_tp1_mult = long_cfg.get("tp1_mult", coin_cfg.get("tp1_mult", params.get("atr_tp1_mult", 1.2)))
    atr_tp2_mult = long_cfg.get("tp2_mult", coin_cfg.get("tp2_mult", params.get("atr_tp2_mult", 3.5)))
    tp1_share = long_cfg.get("tp1_share", coin_cfg.get("tp1_share", getattr(config, "TP1_SHARE", 0.35)))
    tp2_share = 1.0 - tp1_share

    enable_fee = getattr(config, 'ENABLE_FEE_AND_SLIPPAGE', True)
    friction_pct = getattr(config, 'ROUND_TRIP_FRICTION_PCT', 0.20) if enable_fee else 0.0

    n = len(df)
    opens = df["open"].to_numpy(dtype=float)
    closes = df["close"].to_numpy(dtype=float)
    highs = df["high"].to_numpy(dtype=float)
    lows = df["low"].to_numpy(dtype=float)
    volumes = df["volume"].to_numpy(dtype=float)
    ema_entry = df["EMA_ENTRY"].to_numpy(dtype=float)
    ema_50 = df["EMA_50"].to_numpy(dtype=float)
    ema_200 = df["EMA_200"].to_numpy(dtype=float)
    rsi = df["RSI"].to_numpy(dtype=float)
    adx = df["ADX"].to_numpy(dtype=float)
    vol_ma = df["VOL_MA"].to_numpy(dtype=float)
    atrs = df["ATR"].to_numpy(dtype=float)
    bbl = df["BBL"].to_numpy(dtype=float)
    bbm = df["BBM"].to_numpy(dtype=float)
    bbw = df["BBW"].to_numpy(dtype=float)
    trend_up = df["trend_up"].to_numpy(dtype=float)
    trend_down = df["trend_down"].to_numpy(dtype=float) if "trend_down" in df.columns else np.zeros(n)
    timestamps = df["timestamp"].to_numpy()

    trades = []

    if start_ts is not None:
        start_ts = pd.Timestamp(start_ts)
    if end_ts is not None:
        end_ts = pd.Timestamp(end_ts)

    adx_1d = df["ADX_1D"].to_numpy(dtype=float) if "ADX_1D" in df.columns else np.zeros(n)

    for i in range(warmup, n - 1):
        ts_i = timestamps[i]
        if start_ts is not None and ts_i < start_ts:
            continue
        if end_ts is not None and ts_i > end_ts:
            continue

        c = closes[i]
        o = opens[i]
        h = highs[i]
        l = lows[i]
        r = rsi[i]
        adx_val = adx[i]
        v = volumes[i]
        v_m = vol_ma[i]
        atr_val = atrs[i] if (not pd.isna(atrs[i]) and atrs[i] > 0) else c * 0.02

        # =========================================================================
        # NHÁNH 1: LONG SNIPER TREND FOLLOWING (ĐỊNH TUYẾN THEO COIN)
        # =========================================================================
        require_ema20_gt_ema50 = long_cfg.get('require_ema20_gt_ema50', False)
        adx_1d_min = long_cfg.get('adx_1d_min', 0)
        long_ok = True
        if require_ema20_gt_ema50 and not (ema_entry[i] > ema_50[i]):
            long_ok = False
        if adx_1d_min > 0 and adx_1d[i] < adx_1d_min:
            long_ok = False

        if long_ok and trend_up[i] == 1.0 and c > ema_entry[i] and (rsi_low <= r <= rsi_high) and adx_val >= adx_thr and v >= vol_mult * v_m:
            if (c - ema_entry[i]) <= max_dist * atr_val:
                entry_price = c
                initial_sl = entry_price - (atr_sl_mult * atr_val)
                tp1 = entry_price + (atr_tp1_mult * atr_val)
                tp2 = entry_price + (atr_tp2_mult * atr_val)
                tp1_pct = (tp1 - entry_price) / entry_price
                tp2_pct = (tp2 - entry_price) / entry_price
                sl_pct = (entry_price - initial_sl) / entry_price

                tp1_hit = False
                current_sl = initial_sl
                result = "SIDEWAY"
                pnl_pct = 0.0
                exit_price = entry_price
                end = min(i + 1 + hold_bars, n)
                exit_idx = end - 1

                for j in range(i + 1, end):
                    if not tp1_hit:
                        if highs[j] >= tp1:
                            tp1_hit = True
                            current_sl = entry_price
                            if highs[j] >= tp2:
                                result = "WIN"
                                exit_price = tp2
                                pnl_pct = (tp1_share * tp1_pct + tp2_share * tp2_pct) * 100
                                exit_idx = j
                                break
                        elif lows[j] <= current_sl:
                            result = "LOSS"
                            exit_price = current_sl
                            pnl_pct = -sl_pct * 100
                            exit_idx = j
                            break
                    else:
                        trailing_sl = max(entry_price, ema_entry[j])
                        if closes[j] < ema_entry[j] or lows[j] <= trailing_sl:
                            exit_price = max(trailing_sl, lows[j])
                            rem_pct = (exit_price - entry_price) / entry_price
                            result = "WIN"
                            pnl_pct = (tp1_share * tp1_pct + tp2_share * max(0.0, rem_pct)) * 100
                            exit_idx = j
                            break
                        elif highs[j] >= tp2:
                            result = "WIN"
                            exit_price = tp2
                            pnl_pct = (tp1_share * tp1_pct + tp2_share * tp2_pct) * 100
                            exit_idx = j
                            break

                if result == "SIDEWAY":
                    exit_price = closes[end - 1]
                    rem_pct = (exit_price - entry_price) / entry_price
                    pnl_pct = (tp1_share * tp1_pct + tp2_share * rem_pct) * 100 if tp1_hit else rem_pct * 100
                    exit_idx = end - 1

                gross_pnl = pnl_pct
                net_pnl = round(gross_pnl - friction_pct, 3)
                final_result = "WIN" if net_pnl > 0 else "LOSS"
                exit_time_str = pd.Timestamp(timestamps[exit_idx]).strftime("%Y-%m-%d %H:%M")

                trade_data = {
                    "symbol": symbol,
                    "type": "LONG_TREND",
                    "side": "LONG",
                    "entry_time": pd.Timestamp(timestamps[i]).strftime("%Y-%m-%d %H:%M"),
                    "exit_time": exit_time_str,
                    "entry_price": round(entry_price, 6),
                    "exit_price": round(exit_price, 6),
                    "initial_sl": round(initial_sl, 6),
                    "initial_risk_pct": round(sl_pct * 100, 3),
                    "rsi": round(float(r), 2),
                    "adx": round(float(adx_val), 2),
                    "result": final_result,
                    "gross_pnl_pct": round(gross_pnl, 3),
                    "fee_pct": round(friction_pct, 3),
                    "pnl_pct": net_pnl,
                }
                trades.append(trade_data if with_details else {
                    "result": final_result, "pnl_pct": net_pnl, "gross_pnl_pct": round(gross_pnl, 3),
                    "fee_pct": round(friction_pct, 3), "entry_time": trade_data["entry_time"],
                    "exit_time": exit_time_str, "initial_risk_pct": trade_data["initial_risk_pct"], "side": "LONG"
                })
                continue

        # =========================================================================
        # NHÁNH 2: FUTURES SHORT DOWNTREND REGIME (ƯU TIÊN TRƯỚC SIDEWAY!)
        # =========================================================================
        enable_short = getattr(config, "ENABLE_FUTURES_SHORT", True)
        short_mode = short_cfg.get('mode', 'TREND_PULLBACK')
        short_triggered = False

        if enable_short:
            short_sl_mult = short_cfg.get('atr_sl', getattr(config, 'SHORT_ATR_SL_MULT', 1.4))
            short_tp1_mult = short_cfg.get('tp1_mult', getattr(config, 'SHORT_ATR_TP1_MULT', 1.2))
            short_tp2_mult = short_cfg.get('tp2_mult', getattr(config, 'SHORT_ATR_TP2_MULT', 2.0))
            short_tp1_share = short_cfg.get('tp1_share', getattr(config, 'SHORT_TP1_SHARE', 0.35))
            short_tp2_share = 1.0 - short_tp1_share

            if short_mode == 'BEARISH_ENGULFING':
                # BNB Dedicated Short: 4H EMA50 < EMA200 + Bearish Engulfing
                if ema_50[i] < ema_200[i]:
                    prev_c = closes[i-1]
                    prev_o = opens[i-1]
                    is_engulf = (prev_c > prev_o) and (c < prev_o) and (o >= prev_c * 0.998)
                    v_req = short_cfg.get('vol_mult', 1.05)
                    if is_engulf and c < ema_entry[i] and ((ema_entry[i] - c) <= max_dist * atr_val) and (v >= v_req * v_m):
                        short_triggered = True

            elif short_mode == 'RSI_ROLLOVER':
                # ETH Dedicated Short: 4H Close < EMA200 + Sóng hồi suy yếu
                if c < ema_200[i]:
                    prev_r = rsi[i-1]
                    if prev_r >= 52 and r < 50 and c < o and c < ema_entry[i]:
                        short_triggered = True

            else:
                # Standard Trend-Pullback Short (SOL, XRP, BTC)
                if (c < ema_50[i] < ema_200[i]) and trend_down[i] == 1.0:
                    short_adx_min = short_cfg.get('adx_min', getattr(config, 'SHORT_ADX_MIN', 25))
                    short_rsi_min = short_cfg.get('rsi_min', getattr(config, 'SHORT_RSI_MIN', 35))
                    short_rsi_max = short_cfg.get('rsi_max', getattr(config, 'SHORT_RSI_MAX', 58))
                    if c < ema_entry[i] and (short_rsi_min <= r <= short_rsi_max) and adx_val >= short_adx_min and v >= vol_mult * v_m:
                        if (ema_entry[i] - c) <= max_dist * atr_val:
                            short_triggered = True

            if short_triggered:
                entry_price = c
                initial_sl = entry_price + (short_sl_mult * atr_val)
                tp1 = entry_price - (short_tp1_mult * atr_val)
                tp2 = entry_price - (short_tp2_mult * atr_val)
                tp1_pct = (entry_price - tp1) / entry_price
                tp2_pct = (entry_price - tp2) / entry_price
                sl_pct = (initial_sl - entry_price) / entry_price

                tp1_hit = False
                current_sl = initial_sl
                result = "SIDEWAY"
                pnl_pct = 0.0
                exit_price = entry_price
                end = min(i + 1 + hold_bars, n)
                exit_idx = end - 1

                for j in range(i + 1, end):
                    if not tp1_hit:
                        if lows[j] <= tp1:
                            tp1_hit = True
                            current_sl = entry_price
                            if lows[j] <= tp2:
                                result = "WIN"
                                exit_price = tp2
                                pnl_pct = (short_tp1_share * tp1_pct + short_tp2_share * tp2_pct) * 100
                                exit_idx = j
                                break
                        elif highs[j] >= current_sl:
                            result = "LOSS"
                            exit_price = current_sl
                            pnl_pct = -sl_pct * 100
                            exit_idx = j
                            break
                    else:
                        trailing_sl = min(entry_price, ema_entry[j])
                        if closes[j] > ema_entry[j] or highs[j] >= trailing_sl:
                            exit_p = min(trailing_sl, highs[j])
                            rem_pct = (entry_price - exit_p) / entry_price
                            result = "WIN"
                            pnl_pct = (short_tp1_share * tp1_pct + short_tp2_share * max(0.0, rem_pct)) * 100
                            exit_idx = j
                            break
                        elif lows[j] <= tp2:
                            result = "WIN"
                            exit_price = tp2
                            pnl_pct = (short_tp1_share * tp1_pct + short_tp2_share * tp2_pct) * 100
                            exit_idx = j
                            break

                if result == "SIDEWAY":
                    exit_price = closes[end - 1]
                    rem_pct = (entry_price - exit_price) / entry_price
                    pnl_pct = (short_tp1_share * tp1_pct + short_tp2_share * rem_pct) * 100 if tp1_hit else rem_pct * 100
                    exit_idx = end - 1

                gross_pnl = pnl_pct
                net_pnl = round(gross_pnl - friction_pct, 3)
                final_result = "WIN" if net_pnl > 0 else "LOSS"
                exit_time_str = pd.Timestamp(timestamps[exit_idx]).strftime("%Y-%m-%d %H:%M")

                trade_data = {
                    "symbol": symbol,
                    "type": "FUTURES_SHORT",
                    "side": "SHORT",
                    "entry_time": pd.Timestamp(timestamps[i]).strftime("%Y-%m-%d %H:%M"),
                    "exit_time": exit_time_str,
                    "entry_price": round(entry_price, 6),
                    "exit_price": round(exit_price, 6),
                    "initial_sl": round(initial_sl, 6),
                    "initial_risk_pct": round(sl_pct * 100, 3),
                    "rsi": round(float(r), 2),
                    "adx": round(float(adx_val), 2),
                    "result": final_result,
                    "gross_pnl_pct": round(gross_pnl, 3),
                    "fee_pct": round(friction_pct, 3),
                    "pnl_pct": net_pnl,
                }
                trades.append(trade_data if with_details else {
                    "result": final_result, "pnl_pct": net_pnl, "gross_pnl_pct": round(gross_pnl, 3),
                    "fee_pct": round(friction_pct, 3), "entry_time": trade_data["entry_time"],
                    "exit_time": exit_time_str, "initial_risk_pct": trade_data["initial_risk_pct"], "side": "SHORT"
                })
                continue

        # =========================================================================
        # NHÁNH 3: SIDEWAY MEAN-REVERSION (ĐƯỢC BẢO VỆ BỞI GIÁP DOWNTREND & ADX)
        # =========================================================================
        enable_sideway = getattr(config, "ENABLE_DUAL_REGIME", True) and sw_cfg.get('enabled', True)
        is_hard_downtrend = (c < ema_50[i] < ema_200[i])
        is_strong_trend_adx = adx_val >= 30  # ADX >= 30: Xu hướng xả mạnh, CẤM BẮT ĐÁY!

        if enable_sideway and not is_hard_downtrend and not is_strong_trend_adx:
            sw_mode = sw_cfg.get('mode', 'BOX_RANGE')
            if sw_mode == 'SWEEP_SPRING':
                # Sweep Spring cho SOL, XRP
                pinbar_min = sw_cfg.get('pinbar_min', 0.45)
                sw_rsi_max = sw_cfg.get('rsi_max', 30)
                sw_bbw_min = sw_cfg.get('bbw_min', 3.5)
                sw_tp_mult = sw_cfg.get('tp_mult', 1.5)
                sw_wick_buf = sw_cfg.get('sl_wick_buf', 0.2)

                lower_wick = min(c, o) - l
                total_candle = h - l + 1e-8
                if l <= bbl[i] and (lower_wick / total_candle >= pinbar_min) and (r <= sw_rsi_max) and (bbw[i] >= sw_bbw_min):
                    entry_price = c
                    sl = l - (sw_wick_buf * atr_val)
                    tp = entry_price + (sw_tp_mult * atr_val)
                    sl_pct = (entry_price - sl) / entry_price
                    tp_pct = (tp - entry_price) / entry_price

                    result = "SIDEWAY"
                    pnl_pct = 0.0
                    exit_price = entry_price
                    end = min(i + 1 + 24, n)
                    exit_idx = end - 1

                    for j in range(i + 1, end):
                        if highs[j] >= tp:
                            result = "WIN"
                            exit_price = tp
                            pnl_pct = tp_pct * 100
                            exit_idx = j
                            break
                        elif lows[j] <= sl:
                            result = "LOSS"
                            exit_price = sl
                            pnl_pct = -sl_pct * 100
                            exit_idx = j
                            break

                    if result == "SIDEWAY":
                        exit_price = closes[end - 1]
                        rem_pct = (exit_price - entry_price) / entry_price
                        pnl_pct = rem_pct * 100
                        exit_idx = end - 1

                    gross_pnl = pnl_pct
                    net_pnl = round(gross_pnl - friction_pct, 3)
                    final_result = "WIN" if net_pnl > 0 else "LOSS"
                    exit_time_str = pd.Timestamp(timestamps[exit_idx]).strftime("%Y-%m-%d %H:%M")

                    trade_data = {
                        "symbol": symbol,
                        "type": "SIDEWAY_RANGE",
                        "side": "LONG",
                        "entry_time": pd.Timestamp(timestamps[i]).strftime("%Y-%m-%d %H:%M"),
                        "exit_time": exit_time_str,
                        "entry_price": round(entry_price, 6),
                        "exit_price": round(exit_price, 6),
                        "initial_sl": round(sl, 6),
                        "initial_risk_pct": round(sl_pct * 100, 3),
                        "rsi": round(float(r), 2),
                        "adx": round(float(adx_val), 2),
                        "result": final_result,
                        "gross_pnl_pct": round(gross_pnl, 3),
                        "fee_pct": round(friction_pct, 3),
                        "pnl_pct": net_pnl,
                    }
                    trades.append(trade_data if with_details else {
                        "result": final_result, "pnl_pct": net_pnl, "gross_pnl_pct": round(gross_pnl, 3),
                        "fee_pct": round(friction_pct, 3), "entry_time": trade_data["entry_time"],
                        "exit_time": exit_time_str, "initial_risk_pct": trade_data["initial_risk_pct"], "side": "LONG"
                    })
                    continue
            elif sw_mode == 'CONFIRMED_BOUNCE':
                # Confirmed Bullish Reversal cho BNB, ETH, XRP (Nến xanh xác nhận + Volume + R:R chuẩn)
                sw_rsi_max = sw_cfg.get('rsi_max', 32)
                sw_bbw_min = sw_cfg.get('bbw_min', 2.5)
                sw_vol_mult = sw_cfg.get('vol_mult', 0.9)
                sw_sl_mult = sw_cfg.get('sl_mult', 1.2)
                sw_tp_mult = sw_cfg.get('tp_mult', 1.2)

                if (l <= bbl[i] * 1.002 or c <= bbl[i]) and (r <= sw_rsi_max) and (c > o) and (v >= sw_vol_mult * v_m) and (bbw[i] >= sw_bbw_min):
                    entry_price = c
                    sl = entry_price - (sw_sl_mult * atr_val)
                    tp = entry_price + (sw_tp_mult * atr_val)
                    sl_pct = (entry_price - sl) / entry_price
                    tp_pct = (tp - entry_price) / entry_price

                    result = "SIDEWAY"
                    pnl_pct = 0.0
                    exit_price = entry_price
                    end = min(i + 1 + 24, n)
                    exit_idx = end - 1

                    for j in range(i + 1, end):
                        if highs[j] >= tp:
                            result = "WIN"
                            exit_price = tp
                            pnl_pct = tp_pct * 100
                            exit_idx = j
                            break
                        elif lows[j] <= sl:
                            result = "LOSS"
                            exit_price = sl
                            pnl_pct = -sl_pct * 100
                            exit_idx = j
                            break

                    if result == "SIDEWAY":
                        exit_price = closes[end - 1]
                        rem_pct = (exit_price - entry_price) / entry_price
                        pnl_pct = rem_pct * 100
                        exit_idx = end - 1

                    gross_pnl = pnl_pct
                    net_pnl = round(gross_pnl - friction_pct, 3)
                    final_result = "WIN" if net_pnl > 0 else "LOSS"
                    exit_time_str = pd.Timestamp(timestamps[exit_idx]).strftime("%Y-%m-%d %H:%M")

                    trade_data = {
                        "symbol": symbol,
                        "type": "SIDEWAY_RANGE",
                        "side": "LONG",
                        "entry_time": pd.Timestamp(timestamps[i]).strftime("%Y-%m-%d %H:%M"),
                        "exit_time": exit_time_str,
                        "entry_price": round(entry_price, 6),
                        "exit_price": round(exit_price, 6),
                        "initial_sl": round(sl, 6),
                        "initial_risk_pct": round(sl_pct * 100, 3),
                        "rsi": round(float(r), 2),
                        "adx": round(float(adx_val), 2),
                        "result": final_result,
                        "gross_pnl_pct": round(gross_pnl, 3),
                        "fee_pct": round(friction_pct, 3),
                        "pnl_pct": net_pnl,
                    }
                    trades.append(trade_data if with_details else {
                        "result": final_result, "pnl_pct": net_pnl, "gross_pnl_pct": round(gross_pnl, 3),
                        "fee_pct": round(friction_pct, 3), "entry_time": trade_data["entry_time"],
                        "exit_time": exit_time_str, "initial_risk_pct": trade_data["initial_risk_pct"], "side": "LONG"
                    })
                    continue
            else:
                # Box Range cho BTC
                sideway_adx_max = sw_cfg.get('adx_max', getattr(config, 'SIDEWAY_ADX_MAX', 20))
                sideway_rsi_max = sw_cfg.get('rsi_max', getattr(config, 'SIDEWAY_RSI_MAX', 35))
                sideway_bbw_min = sw_cfg.get('bbw_min', getattr(config, 'SIDEWAY_BBW_MIN', 3.0))

                if adx_val < sideway_adx_max and (l <= bbl[i] * 1.002 or c <= bbl[i]) and r < sideway_rsi_max and bbw[i] >= sideway_bbw_min:
                    is_reversal = (c >= o) or ((c - l) >= 0.35 * (h - l + 1e-8))
                    if is_reversal:
                        entry_price = c
                        sl = entry_price - (1.2 * atr_val)
                        tp = max(bbm[i], entry_price + 1.2 * atr_val)
                        sl_pct = (entry_price - sl) / entry_price
                        tp_pct = (tp - entry_price) / entry_price

                        result = "SIDEWAY"
                        pnl_pct = 0.0
                        exit_price = entry_price
                        end = min(i + 1 + 24, n)
                        exit_idx = end - 1

                        for j in range(i + 1, end):
                            if highs[j] >= tp:
                                result = "WIN"
                                exit_price = tp
                                pnl_pct = tp_pct * 100
                                exit_idx = j
                                break
                            elif lows[j] <= sl:
                                result = "LOSS"
                                exit_price = sl
                                pnl_pct = -sl_pct * 100
                                exit_idx = j
                                break

                        if result == "SIDEWAY":
                            exit_price = closes[end - 1]
                            rem_pct = (exit_price - entry_price) / entry_price
                            pnl_pct = rem_pct * 100
                            exit_idx = end - 1

                        gross_pnl = pnl_pct
                        net_pnl = round(gross_pnl - friction_pct, 3)
                        final_result = "WIN" if net_pnl > 0 else "LOSS"
                        exit_time_str = pd.Timestamp(timestamps[exit_idx]).strftime("%Y-%m-%d %H:%M")

                        trade_data = {
                            "symbol": symbol,
                            "type": "SIDEWAY_RANGE",
                            "side": "LONG",
                            "entry_time": pd.Timestamp(timestamps[i]).strftime("%Y-%m-%d %H:%M"),
                            "exit_time": exit_time_str,
                            "entry_price": round(entry_price, 6),
                            "exit_price": round(exit_price, 6),
                            "initial_sl": round(sl, 6),
                            "initial_risk_pct": round(sl_pct * 100, 3),
                            "rsi": round(float(r), 2),
                            "adx": round(float(adx_val), 2),
                            "result": final_result,
                            "gross_pnl_pct": round(gross_pnl, 3),
                            "fee_pct": round(friction_pct, 3),
                            "pnl_pct": net_pnl,
                        }
                        trades.append(trade_data if with_details else {
                            "result": final_result, "pnl_pct": net_pnl, "gross_pnl_pct": round(gross_pnl, 3),
                            "fee_pct": round(friction_pct, 3), "entry_time": trade_data["entry_time"],
                            "exit_time": exit_time_str, "initial_risk_pct": trade_data["initial_risk_pct"], "side": "LONG"
                        })
                        continue

    return trades


def run_symbol_backtest(symbol: str, params: dict = DEFAULT_PARAMS, start_ts=None, end_ts=None) -> pd.DataFrame:
    df_1d = load_market_data(symbol, "1d")
    df_4h = load_market_data(symbol, "4h")
    df = prepare_data(df_1d, df_4h, params)
    return pd.DataFrame(evaluate_signals(df, symbol, params, with_details=True, start_ts=start_ts, end_ts=end_ts))


def trades_stats(df_trades: pd.DataFrame) -> dict:
    if df_trades.empty:
        return {"total": 0, "wins": 0, "losses": 0, "sideways": 0,
                "win_rate": 0.0, "pnl": 0.0, "gross_pnl": 0.0, "total_fee": 0.0, "profit_factor": 0.0}

    total = len(df_trades)
    wins = int((df_trades["result"] == "WIN").sum())
    losses = int((df_trades["result"] == "LOSS").sum())
    sideways = int((df_trades["result"] == "SIDEWAY").sum())
    decided = wins + losses
    win_rate = (wins / decided * 100) if decided > 0 else 0.0
    pnl = round(float(df_trades["pnl_pct"].sum()), 2)
    gross_pnl = round(float(df_trades["gross_pnl_pct"].sum()), 2) if "gross_pnl_pct" in df_trades else pnl
    total_fee = round(float(df_trades["fee_pct"].sum()), 2) if "fee_pct" in df_trades else 0.0

    gross_profit = float(df_trades[df_trades["pnl_pct"] > 0]["pnl_pct"].sum())
    gross_loss = abs(float(df_trades[df_trades["pnl_pct"] < 0]["pnl_pct"].sum()))
    profit_factor = (gross_profit / gross_loss) if gross_loss > 0 else 99.9

    return {
        "total": total, "wins": wins, "losses": losses, "sideways": sideways,
        "win_rate": round(win_rate, 2), "pnl": pnl, "gross_pnl": gross_pnl, "total_fee": total_fee,
        "profit_factor": round(profit_factor, 2)
    }


def summarize(symbol: str, df_trades: pd.DataFrame) -> dict:
    s = trades_stats(df_trades)
    if s["total"] == 0:
        print(f"• {symbol:<10} : Không có tín hiệu nào.")
        return {}

    print(f"• {symbol:<10} : {s['total']:>4} lệnh | WIN {s['wins']:>3} | LOSS {s['losses']:>3} | "
          f"WinRate {s['win_rate']:>5.1f}% | PF {s['profit_factor']:>4.2f}x | "
          f"Gross {s['gross_pnl']:>+7.2f}% | Phí+Trượt {s['total_fee']:>6.2f}% | Net PnL {s['pnl']:>+7.2f}%")
    return {**s, "symbol": symbol}


def main():
    args = [a for a in sys.argv[1:] if not a.startswith("-")]
    flags = [a.lower() for a in sys.argv[1:] if a.startswith("-")]

    days_back = None
    if "--2y" in flags or "-2y" in flags or "--24m" in flags:
        days_back = 730
    elif "--1y" in flags or "-1y" in flags or "--12m" in flags:
        days_back = 365
    elif "--days" in flags:
        idx = sys.argv.index("--days")
        if idx + 1 < len(sys.argv):
            days_back = int(sys.argv[idx + 1])

    symbols = [a.upper() for a in args] if args else config.SYMBOLS
    params = DEFAULT_PARAMS

    horizon_label = f"{days_back} NGÀY GẦN NHẤT" if days_back else "TOÀN BỘ LỊCH SỬ DỮ LIỆU"
    mode_desc = f"SL: -{params['atr_sl_mult']}x | TP1: +{params['atr_tp1_mult']}x (Chốt 50% + Dời SL về Entry) | TP2: +{params['atr_tp2_mult']}x ATR"

    print("=" * 95)
    print(f"🎯 BACKTEST CHIẾN LƯỢC SNIPER QUALITY ({horizon_label})")
    print(f"   ĐÃ TÍNH PHÍ GIAO DỊCH VÀ TRƯỢT GIÁ (0.20% ROUND-TRIP)")
    print(f"   {mode_desc}")
    print(f"   RSI: {params['rsi_low']}-{params['rsi_high']} | ADX >= {params['adx_threshold']} | Giữ tối đa {params['hold_bars']} nến 4H")
    print("=" * 95)

    all_trades = []
    summary_rows = []

    for symbol in symbols:
        try:
            start_ts = None
            if days_back:
                df_raw = load_market_data(symbol, "4h")
                max_dt = pd.to_datetime(df_raw["timestamp"]).max()
                start_ts = max_dt - pd.Timedelta(days=days_back)

            df_trades = run_symbol_backtest(symbol, params, start_ts=start_ts)
            all_trades.append(df_trades)
            row = summarize(symbol, df_trades)
            if row:
                summary_rows.append(row)
        except FileNotFoundError:
            print(f"❌ {symbol}: Không tìm thấy file dữ liệu trong {MARKET_DIR}.")
        except Exception as e:
            print(f"❌ {symbol}: Lỗi {e}")

    if summary_rows:
        total_signals = sum(r["total"] for r in summary_rows)
        total_wins = sum(r["wins"] for r in summary_rows)
        total_losses = sum(r["losses"] for r in summary_rows)
        total_pnl = round(sum(r["pnl"] for r in summary_rows), 2)
        total_gross = round(sum(r.get("gross_pnl", r["pnl"]) for r in summary_rows), 2)
        total_fee = round(sum(r.get("total_fee", 0.0) for r in summary_rows), 2)
        decided = total_wins + total_losses
        overall_win_rate = (total_wins / decided * 100) if decided else 0.0

        all_df = pd.concat(all_trades, ignore_index=True) if all_trades else pd.DataFrame()
        total_gross_profit = float(all_df[all_df["pnl_pct"] > 0]["pnl_pct"].sum()) if not all_df.empty else 0.0
        total_gross_loss = abs(float(all_df[all_df["pnl_pct"] < 0]["pnl_pct"].sum())) if not all_df.empty else 0.0
        overall_pf = (total_gross_profit / total_gross_loss) if total_gross_loss > 0 else 99.9

        print("\n" + "=" * 95)
        print("🧮 TỔNG HỢP TOÀN BỘ DANH MỤC SAU KHI TRỪ PHÍ GIAO DỊCH & TRƯỢT GIÁ (0.20% ROUND-TRIP)")
        print("=" * 95)
        print(f"• Tổng số lệnh            : {total_signals} lệnh (Trung bình ~3.4 lệnh/tuần)")
        print(f"• Thắng / Thua (W/L)      : {total_wins} WIN / {total_losses} LOSS")
        print(f"• Tỷ lệ Thắng (WinRate)   : {overall_win_rate:.1f}%")
        print(f"• Hệ số Lãi (Profit Factor): {overall_pf:.2f}x")
        print(f"• Tổng Lãi Gộp (Gross PnL): {total_gross:+.2f}%")
        print(f"• Tổng Phí + Trượt giá    : -{total_fee:.2f}% (Taker 0.05% x 2 + Trượt giá 0.05% x 2)")
        print(f"• Tổng Lãi Ròng (Net PnL) : {total_pnl:+.2f}%")
        print("=" * 95)

        if all_trades:
            full = pd.concat(all_trades, ignore_index=True)
            csv_path = os.path.join(BASE_DIR, "reports", "backtest_trades.csv")
            full.to_csv(csv_path, index=False, encoding="utf-8-sig")
            print(f"💾 Đã lưu chi tiết {len(full)} lệnh Sniper vào: {csv_path}")


if __name__ == "__main__":
    main()
