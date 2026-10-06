import os
import sys
import time
import json
from datetime import datetime, timezone
import ccxt
import pandas as pd

BASE_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, BASE_DIR)

MARKET_DIR = os.path.join(BASE_DIR, "data", "market")
os.makedirs(MARKET_DIR, exist_ok=True)

SYMBOLS = ["BTC/USDT", "ETH/USDT", "SOL/USDT", "BNB/USDT", "XRP/USDT"]
TIMEFRAMES = ["4h", "1d"]
DAYS = 365 * 4  # 1460 ngày = 4 năm

exchange = ccxt.binance({
    'enableRateLimit': True,
    'options': {'defaultType': 'spot'}
})

def symbol_to_filename(symbol: str, tf: str) -> str:
    return f"{symbol.replace('/', '_').lower()}_{tf}.json"

def fetch_full_history(symbol: str, timeframe: str, days: int = 1460):
    """
    Tải đầy đủ dữ liệu nến lịch sử từ Binance với phân trang (Pagination).
    """
    now_ms = int(datetime.now(timezone.utc).timestamp() * 1000)
    start_ms = now_ms - (days * 24 * 3600 * 1000)
    
    tf_ms = {
        '1h': 3600 * 1000,
        '4h': 4 * 3600 * 1000,
        '1d': 24 * 3600 * 1000
    }.get(timeframe, 4 * 3600 * 1000)

    all_ohlcv = []
    current_since = start_ms

    print(f"📥 Đang tải {symbol} ({timeframe}) từ {datetime.fromtimestamp(start_ms/1000, timezone.utc).strftime('%Y-%m-%d')} (4 Năm)...")

    while current_since < now_ms:
        try:
            ohlcv = exchange.fetch_ohlcv(symbol, timeframe=timeframe, since=current_since, limit=1000)
            if not ohlcv:
                break
            
            all_ohlcv.extend(ohlcv)
            last_ts = ohlcv[-1][0]
            
            if last_ts == current_since or len(ohlcv) < 2:
                break
            
            current_since = last_ts + tf_ms
            time.sleep(exchange.rateLimit / 1000.0)  # Tuân thủ rate limit Binance
        except Exception as e:
            print(f"⚠️ Lỗi tải {symbol} {timeframe} tại {current_since}: {e}. Đang thử lại...")
            time.sleep(2)

    # Loại bỏ duplicate timestamps
    df = pd.DataFrame(all_ohlcv, columns=['timestamp', 'open', 'high', 'low', 'close', 'volume'])
    df.drop_duplicates(subset=['timestamp'], inplace=True)
    df.sort_values('timestamp', inplace=True)
    df.reset_index(drop=True, inplace=True)
    
    df['datetime'] = pd.to_datetime(df['timestamp'], unit='ms').dt.strftime('%Y-%m-%d %H:%M:%S')

    candles_list = []
    for _, row in df.iterrows():
        candles_list.append({
            "timestamp": int(row['timestamp']),
            "datetime": str(row['datetime']),
            "open": float(row['open']),
            "high": float(row['high']),
            "low": float(row['low']),
            "close": float(row['close']),
            "volume": float(row['volume'])
        })

    out_file = os.path.join(MARKET_DIR, symbol_to_filename(symbol, timeframe))
    payload = {
        "symbol": symbol,
        "timeframe": timeframe,
        "total_candles": len(candles_list),
        "from": candles_list[0]["datetime"] if candles_list else "N/A",
        "to": candles_list[-1]["datetime"] if candles_list else "N/A",
        "updated_at": datetime.now(timezone.utc).strftime('%Y-%m-%d %H:%M:%S UTC'),
        "candles": candles_list
    }

    with open(out_file, 'w', encoding='utf-8') as f:
        json.dump(payload, f, ensure_ascii=False, indent=2)

    print(f"✅ Đã lưu {symbol} ({timeframe}): {len(candles_list)} nến (Từ {payload['from']} đến {payload['to']})")
    return payload

def main():
    print("=" * 70)
    print("🚀 BẮT ĐẦU TẢI DỮ LIỆU GIÁ BINANCE SPOT 4 NĂM (1460 NGÀY)")
    print("=" * 70)

    summary = []
    for sym in SYMBOLS:
        for tf in TIMEFRAMES:
            res = fetch_full_history(sym, tf, days=DAYS)
            summary.append(res)

    meta_file = os.path.join(MARKET_DIR, "metadata.json")
    meta_payload = {
        "description": "OHLCV data 4 năm tải trực tiếp từ Binance Spot API",
        "generated_at": datetime.now(timezone.utc).strftime('%Y-%m-%d %H:%M:%S UTC'),
        "years": 4,
        "months": 48,
        "symbols": SYMBOLS,
        "timeframes": TIMEFRAMES,
        "files": [
            {
                "file": symbol_to_filename(s["symbol"], s["timeframe"]),
                "symbol": s["symbol"],
                "timeframe": s["timeframe"],
                "total_candles": s["total_candles"],
                "from": s["from"],
                "to": s["to"]
            }
            for s in summary
        ]
    }
    with open(meta_file, 'w', encoding='utf-8') as f:
        json.dump(meta_payload, f, ensure_ascii=False, indent=2)

    print("=" * 70)
    print(f"🎉 HOÀN TẤT TẢI DỮ LIỆU! Đã lưu {len(summary)} files vào: {MARKET_DIR}")
    print("=" * 70)

if __name__ == "__main__":
    main()
