import os
import sys
import json
import pandas as pd
import numpy as np
import pandas_ta as ta

BASE_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, BASE_DIR)

import config

MARKET_DIR = os.path.join(BASE_DIR, "data", "market")
REPORTS_DIR = os.path.join(BASE_DIR, "reports")
OUTPUT_HTML = os.path.join(REPORTS_DIR, "backtest_chart_dashboard.html")

COINS = [
    {"symbol": "BTC/USDT", "name": "Bitcoin", "icon": "🪙", "color": "#f59e0b"},
    {"symbol": "ETH/USDT", "name": "Ethereum", "icon": "💎", "color": "#6366f1"},
    {"symbol": "SOL/USDT", "name": "Solana", "icon": "⚡", "color": "#14b8a6"},
    {"symbol": "BNB/USDT", "name": "BNB Chain", "icon": "🟡", "color": "#eab308"},
    {"symbol": "XRP/USDT", "name": "Ripple XRP", "icon": "🌐", "color": "#38bdf8"},
]

def load_and_process_coin(sym_dict):
    symbol = sym_dict["symbol"]
    file_prefix = symbol.replace("/", "_").lower()
    f_4h = os.path.join(MARKET_DIR, f"{file_prefix}_4h.json")
    f_1d = os.path.join(MARKET_DIR, f"{file_prefix}_1d.json")

    if not os.path.exists(f_4h) or not os.path.exists(f_1d):
        print(f"⚠️ Thiếu file dữ liệu cho {symbol}")
        return None

    with open(f_4h, "r", encoding="utf-8") as f:
        d_4h = json.load(f)["candles"]
    with open(f_1d, "r", encoding="utf-8") as f:
        d_1d = json.load(f)["candles"]

    df_4h = pd.DataFrame(d_4h)
    df_4h["timestamp"] = pd.to_datetime(df_4h["datetime"])
    df_4h.sort_values("timestamp", inplace=True)
    df_4h.reset_index(drop=True, inplace=True)

    df_1d = pd.DataFrame(d_1d)
    df_1d["timestamp"] = pd.to_datetime(df_1d["datetime"])
    df_1d.sort_values("timestamp", inplace=True)
    df_1d.reset_index(drop=True, inplace=True)

    # 1D Trend (EMA50 > EMA200)
    df_1d["EMA_TREND_200"] = ta.ema(df_1d["close"], length=200)
    df_1d["EMA_FAST_50"] = ta.ema(df_1d["close"], length=50)
    df_1d["trend_up"] = (
        (df_1d["close"] > df_1d["EMA_FAST_50"]) & (df_1d["EMA_FAST_50"] > df_1d["EMA_TREND_200"])
    ).astype(float).shift(1)
    
    trend = df_1d[["timestamp", "trend_up", "EMA_FAST_50", "EMA_TREND_200"]]

    # 4H Indicators
    df_4h["EMA_ENTRY_20"] = ta.ema(df_4h["close"], length=20)
    df_4h["EMA_50"] = ta.ema(df_4h["close"], length=50)
    df_4h["EMA_200"] = ta.ema(df_4h["close"], length=200)
    df_4h["RSI"] = ta.rsi(df_4h["close"], length=14)
    adx_df = ta.adx(df_4h["high"], df_4h["low"], df_4h["close"], length=14)
    df_4h["ADX"] = adx_df["ADX_14"] if "ADX_14" in adx_df else 20.0
    df_4h["VOL_MA"] = df_4h["volume"].rolling(20).mean()
    df_4h["ATR"] = ta.atr(df_4h["high"], df_4h["low"], df_4h["close"], length=14)

    # Chuẩn bị dữ liệu và đánh giá tín hiệu bằng back_test engine
    from backtest.back_test import prepare_data, evaluate_signals, DEFAULT_PARAMS
    df = prepare_data(df_1d, df_4h, DEFAULT_PARAMS)
    raw_trades = evaluate_signals(df, symbol, DEFAULT_PARAMS, with_details=True)

    trades = []
    markers = []

    for idx, t in enumerate(raw_trades):
        entry_ts = int(pd.to_datetime(t["entry_time"]).timestamp())
        is_win = t["result"] == "WIN"
        t_type = t.get("type", "LONG_TREND")
        pnl = t["pnl_pct"]
        sign = "+" if pnl >= 0 else ""

        # Ghi nhận trade
        trade_item = {
            "id": idx + 1,
            "symbol": symbol,
            "type": t_type,
            "entry_time": t["entry_time"],
            "entry_timestamp": entry_ts,
            "entry_price": t["entry_price"],
            "exit_time": "N/A",
            "exit_price": t["exit_price"],
            "rsi": t["rsi"],
            "adx": t["adx"],
            "result": t["result"],
            "gross_pnl_pct": t.get("gross_pnl_pct", pnl),
            "fee_pct": t.get("fee_pct", 0.20),
            "pnl_pct": pnl,
            "exit_reason": "TP/SL Target" if is_win else "Stop Loss Hit"
        }
        trades.append(trade_item)

        # Markers
        if t_type == "FUTURES_SHORT":
            marker_color = "#f97316" # Orange for Short
            markers.append({
                "time": entry_ts,
                "position": "aboveBar",
                "color": marker_color,
                "shape": "arrowDown",
                "text": f"SHORT #{idx+1} @ {t['entry_price']}",
                "tradeId": idx + 1,
                "type": "SHORT"
            })
        elif t_type == "SIDEWAY_RANGE":
            marker_color = "#a855f7" # Purple for Sideway
            markers.append({
                "time": entry_ts,
                "position": "belowBar",
                "color": marker_color,
                "shape": "circle",
                "text": f"SIDEWAY #{idx+1} @ {t['entry_price']}",
                "tradeId": idx + 1,
                "type": "SIDEWAY"
            })
        else:
            marker_color = "#10b981" # Green for Long
            markers.append({
                "time": entry_ts,
                "position": "belowBar",
                "color": marker_color,
                "shape": "arrowUp",
                "text": f"BUY #{idx+1} @ {t['entry_price']}",
                "tradeId": idx + 1,
                "type": "BUY"
            })

    # Sắp xếp markers theo thời gian tăng dần
    markers.sort(key=lambda x: x["time"])

    # Chuẩn bị dữ liệu nến 4H dạng chuẩn Lightweight Charts
    candles_data = []
    volume_data = []
    ema20_data = []
    ema50_data = []
    ema200_data = []

    for idx, row in df.iterrows():
        t_sec = int(pd.to_datetime(row["timestamp"]).timestamp())
        candles_data.append({
            "time": t_sec,
            "open": float(row["open"]),
            "high": float(row["high"]),
            "low": float(row["low"]),
            "close": float(row["close"]),
        })
        vol_color = "rgba(16, 185, 129, 0.4)" if row["close"] >= row["open"] else "rgba(239, 68, 68, 0.4)"
        volume_data.append({
            "time": t_sec,
            "value": float(row["volume"]),
            "color": vol_color
        })
        if not pd.isna(row["EMA_ENTRY_20"]):
            ema20_data.append({"time": t_sec, "value": float(row["EMA_ENTRY_20"])})
        if not pd.isna(row["EMA_50"]):
            ema50_data.append({"time": t_sec, "value": float(row["EMA_50"])})
        if not pd.isna(row["EMA_200"]):
            ema200_data.append({"time": t_sec, "value": float(row["EMA_200"])})

    # Tính toán số liệu thống kê cho coin
    wins = [t for t in trades if t["result"] == "WIN"]
    losses = [t for t in trades if t["result"] == "LOSS"]
    win_rate = (len(wins) / len(trades) * 100) if trades else 0.0
    total_pnl = sum(t["pnl_pct"] for t in trades)
    gross_pnl = sum(t.get("gross_pnl_pct", t["pnl_pct"]) for t in trades)
    total_fee = sum(t.get("fee_pct", 0.20) for t in trades)
    gross_profit = sum(t["pnl_pct"] for t in wins)
    gross_loss = abs(sum(t["pnl_pct"] for t in losses))
    pf = (gross_profit / gross_loss) if gross_loss > 0 else (99.0 if gross_profit > 0 else 0.0)

    stats = {
        "total_trades": len(trades),
        "wins": len(wins),
        "losses": len(losses),
        "win_rate": round(win_rate, 1),
        "total_pnl": round(total_pnl, 2),
        "gross_pnl": round(gross_pnl, 2),
        "total_fee": round(total_fee, 2),
        "profit_factor": round(pf, 2),
        "avg_trade_pnl": round(total_pnl / len(trades), 2) if trades else 0.0,
        "max_win": round(max([t["pnl_pct"] for t in trades], default=0.0), 2),
        "max_loss": round(min([t["pnl_pct"] for t in trades], default=0.0), 2),
    }

    return {
        "info": sym_dict,
        "stats": stats,
        "candles": candles_data,
        "volume": volume_data,
        "ema20": ema20_data,
        "ema50": ema50_data,
        "ema200": ema200_data,
        "trades": trades,
        "markers": markers
    }

def generate_dashboard():
    print("🚀 Bắt đầu trích xuất dữ liệu và xây dựng Biểu đồ Nến Tương tác 5 Coin...")
    all_data = {}
    for c in COINS:
        res = load_and_process_coin(c)
        if res:
            all_data[c["symbol"]] = res
            print(f"  ✓ Đã nạp thành công {c['symbol']}: {res['stats']['total_trades']} lệnh, {len(res['candles'])} nến 4H.")

    # Embed vào HTML Dashboard
    html_content = f"""<!DOCTYPE html>
<html lang="vi">
<head>
    <meta charset="UTF-8">
    <meta name="viewport" content="width=device-width, initial-scale=1.0">
    <title>Crypto Quant Backtest Candlestick Viewer (24M Binance)</title>
    <link rel="preconnect" href="https://fonts.googleapis.com">
    <link rel="preconnect" href="https://fonts.gstatic.com" crossorigin>
    <link href="https://fonts.googleapis.com/css2?family=Inter:wght@300;400;500;600;700;800&family=JetBrains+Mono:wght@400;500;600&display=swap" rel="stylesheet">
    <script src="https://unpkg.com/lightweight-charts@4.2.0/dist/lightweight-charts.standalone.production.js"></script>
    <style>
        :root {{
            --bg-base: #0a0d14;
            --bg-card: #121824;
            --bg-card-hover: #182232;
            --border-color: #1e293b;
            --border-highlight: #334155;
            --text-primary: #f8fafc;
            --text-secondary: #94a3b8;
            --text-muted: #64748b;
            --green: #10b981;
            --green-glow: rgba(16, 185, 129, 0.25);
            --red: #ef4444;
            --red-glow: rgba(239, 68, 68, 0.25);
            --cyan: #06b6d4;
            --yellow: #eab308;
            --purple: #a855f7;
            --blue: #3b82f6;
        }}

        * {{
            margin: 0;
            padding: 0;
            box-sizing: border-box;
            font-family: 'Inter', -apple-system, BlinkMacSystemFont, sans-serif;
        }}

        body {{
            background-color: var(--bg-base);
            color: var(--text-primary);
            min-height: 100vh;
            display: flex;
            flex-direction: column;
            overflow-x: hidden;
        }}

        /* Header Bar */
        header {{
            background: linear-gradient(180deg, rgba(18, 24, 36, 0.95) 0%, rgba(10, 13, 20, 0.9) 100%);
            border-bottom: 1px solid var(--border-color);
            padding: 16px 24px;
            display: flex;
            justify-content: space-between;
            align-items: center;
            backdrop-filter: blur(12px);
            position: sticky;
            top: 0;
            z-index: 100;
        }}

        .brand {{
            display: flex;
            align-items: center;
            gap: 12px;
        }}

        .brand-icon {{
            font-size: 28px;
            filter: drop-shadow(0 0 10px rgba(6, 182, 212, 0.5));
        }}

        .brand-title h1 {{
            font-size: 18px;
            font-weight: 700;
            background: linear-gradient(135deg, #fff 0%, #94a3b8 100%);
            -webkit-background-clip: text;
            -webkit-text-fill-color: transparent;
            letter-spacing: -0.5px;
        }}

        .brand-title p {{
            font-size: 12px;
            color: var(--text-secondary);
            font-family: 'JetBrains Mono', monospace;
        }}

        /* Coin Selector Tabs */
        .coin-tabs {{
            display: flex;
            gap: 8px;
            background: #0d121c;
            padding: 4px;
            border-radius: 12px;
            border: 1px solid var(--border-color);
        }}

        .coin-tab {{
            display: flex;
            align-items: center;
            gap: 8px;
            padding: 8px 16px;
            border-radius: 8px;
            border: none;
            background: transparent;
            color: var(--text-secondary);
            font-size: 13px;
            font-weight: 600;
            cursor: pointer;
            transition: all 0.2s cubic-bezier(0.4, 0, 0.2, 1);
        }}

        .coin-tab:hover {{
            background: rgba(255, 255, 255, 0.05);
            color: #fff;
        }}

        .coin-tab.active {{
            background: #1e293b;
            color: #fff;
            box-shadow: 0 4px 12px rgba(0, 0, 0, 0.3);
            border: 1px solid var(--border-highlight);
        }}

        .coin-tab.active.btc {{ border-color: #f59e0b; color: #f59e0b; }}
        .coin-tab.active.eth {{ border-color: #6366f1; color: #818cf8; }}
        .coin-tab.active.sol {{ border-color: #14b8a6; color: #2dd4bf; }}
        .coin-tab.active.bnb {{ border-color: #eab308; color: #facc15; }}
        .coin-tab.active.xrp {{ border-color: #38bdf8; color: #38bdf8; }}

        /* Main Container */
        .main-content {{
            display: flex;
            flex-direction: column;
            gap: 16px;
            padding: 20px 24px;
            flex: 1;
        }}

        /* Stats Strip */
        .stats-grid {{
            display: grid;
            grid-template-columns: repeat(auto-fit, minmax(180px, 1fr));
            gap: 12px;
        }}

        .stat-card {{
            background: var(--bg-card);
            border: 1px solid var(--border-color);
            border-radius: 12px;
            padding: 14px 18px;
            display: flex;
            flex-direction: column;
            gap: 4px;
            transition: transform 0.2s, border-color 0.2s;
        }}

        .stat-card:hover {{
            border-color: var(--border-highlight);
            transform: translateY(-2px);
        }}

        .stat-label {{
            font-size: 11px;
            font-weight: 600;
            text-transform: uppercase;
            letter-spacing: 0.5px;
            color: var(--text-muted);
        }}

        .stat-value {{
            font-size: 20px;
            font-weight: 700;
            font-family: 'JetBrains Mono', monospace;
        }}

        .val-green {{ color: var(--green); }}
        .val-red {{ color: var(--red); }}
        .val-cyan {{ color: var(--cyan); }}
        .val-yellow {{ color: var(--yellow); }}

        /* Chart Toolbar */
        .chart-toolbar {{
            display: flex;
            justify-content: space-between;
            align-items: center;
            background: var(--bg-card);
            border: 1px solid var(--border-color);
            border-bottom: none;
            border-radius: 12px 12px 0 0;
            padding: 10px 16px;
        }}

        .legend-items {{
            display: flex;
            align-items: center;
            gap: 16px;
            font-size: 12px;
            color: var(--text-secondary);
        }}

        .legend-item {{
            display: flex;
            align-items: center;
            gap: 6px;
            cursor: pointer;
            user-select: none;
        }}

        .legend-dot {{
            width: 8px;
            height: 8px;
            border-radius: 50%;
        }}

        .chart-controls {{
            display: flex;
            gap: 8px;
        }}

        .btn-ctrl {{
            background: #0d121c;
            border: 1px solid var(--border-color);
            color: var(--text-secondary);
            padding: 6px 12px;
            border-radius: 6px;
            font-size: 11px;
            font-weight: 600;
            cursor: pointer;
            transition: all 0.2s;
        }}

        .btn-ctrl:hover {{
            background: #1e293b;
            color: #fff;
        }}

        /* Chart Viewport */
        .chart-wrapper {{
            background: var(--bg-card);
            border: 1px solid var(--border-color);
            border-radius: 0 0 12px 12px;
            position: relative;
            height: 560px;
            width: 100%;
        }}

        #chart-container {{
            width: 100%;
            height: 100%;
        }}

        /* Tooltip */
        .floating-tooltip {{
            position: absolute;
            display: none;
            padding: 10px 14px;
            background: rgba(18, 24, 36, 0.95);
            border: 1px solid var(--cyan);
            border-radius: 8px;
            color: #fff;
            font-size: 11px;
            font-family: 'JetBrains Mono', monospace;
            pointer-events: none;
            z-index: 50;
            box-shadow: 0 8px 24px rgba(0, 0, 0, 0.5);
            backdrop-filter: blur(8px);
        }}

        /* Trade History Table */
        .table-section {{
            background: var(--bg-card);
            border: 1px solid var(--border-color);
            border-radius: 12px;
            overflow: hidden;
            display: flex;
            flex-direction: column;
        }}

        .table-header {{
            padding: 14px 20px;
            display: flex;
            justify-content: space-between;
            align-items: center;
            border-bottom: 1px solid var(--border-color);
            background: rgba(255, 255, 255, 0.01);
        }}

        .table-title {{
            font-size: 14px;
            font-weight: 700;
            display: flex;
            align-items: center;
            gap: 8px;
        }}

        .filter-group {{
            display: flex;
            gap: 6px;
        }}

        .filter-btn {{
            background: #0d121c;
            border: 1px solid var(--border-color);
            color: var(--text-secondary);
            padding: 4px 10px;
            border-radius: 6px;
            font-size: 11px;
            font-weight: 600;
            cursor: pointer;
        }}

        .filter-btn.active {{
            background: var(--blue);
            color: #fff;
            border-color: var(--blue);
        }}

        .table-container {{
            max-height: 380px;
            overflow-y: auto;
        }}

        table {{
            width: 100%;
            border-collapse: collapse;
            text-align: left;
            font-size: 12px;
        }}

        th {{
            background: #0d121c;
            color: var(--text-muted);
            font-weight: 600;
            padding: 10px 16px;
            font-size: 11px;
            text-transform: uppercase;
            letter-spacing: 0.5px;
            position: sticky;
            top: 0;
            z-index: 10;
            border-bottom: 1px solid var(--border-color);
        }}

        td {{
            padding: 10px 16px;
            border-bottom: 1px solid rgba(255, 255, 255, 0.03);
            font-family: 'JetBrains Mono', monospace;
            color: var(--text-secondary);
        }}

        tr:hover td {{
            background: var(--bg-card-hover);
            color: #fff;
            cursor: pointer;
        }}

        .pill {{
            display: inline-block;
            padding: 2px 8px;
            border-radius: 4px;
            font-size: 10px;
            font-weight: 700;
            text-transform: uppercase;
        }}

        .pill-win {{ background: rgba(16, 185, 129, 0.15); color: var(--green); border: 1px solid rgba(16, 185, 129, 0.3); }}
        .pill-loss {{ background: rgba(239, 68, 68, 0.15); color: var(--red); border: 1px solid rgba(239, 68, 68, 0.3); }}

        /* Scrollbar */
        ::-webkit-scrollbar {{
            width: 6px;
            height: 6px;
        }}
        ::-webkit-scrollbar-track {{
            background: var(--bg-base);
        }}
        ::-webkit-scrollbar-thumb {{
            background: var(--border-highlight);
            border-radius: 3px;
        }}
    </style>
</head>
<body>

    <!-- Header -->
    <header>
        <div class="brand">
            <span class="brand-icon">📈</span>
            <div class="brand-title">
                <h1>HỆ THỐNG TRỰC QUAN HÓA GIAO DỊCH ĐỊNH LƯỢNG (24 THÁNG BINANCE)</h1>
                <p>Khung 4H | 1D Trend Filter | Dual-Phase AI Gemini Audit | Trailing EMA20 Runner</p>
            </div>
        </div>

        <!-- Coin Selector Tabs -->
        <div class="coin-tabs" id="coin-tabs-container">
            <!-- Rendered by JS -->
        </div>
    </header>

    <!-- Main Container -->
    <main class="main-content">
        <!-- Stats Summary Bar -->
        <section class="stats-grid" id="stats-container">
            <!-- Dynamic Stats -->
        </section>

        <!-- Candlestick Chart Area -->
        <section>
            <div class="chart-toolbar">
                <div class="legend-items">
                    <div class="legend-item" onclick="toggleSeries('ema20')">
                        <span class="legend-dot" style="background: var(--cyan);"></span>
                        <span>EMA 20 (4H Entry/Trailing)</span>
                    </div>
                    <div class="legend-item" onclick="toggleSeries('ema50')">
                        <span class="legend-dot" style="background: var(--yellow);"></span>
                        <span>EMA 50 (1D/4H Fast)</span>
                    </div>
                    <div class="legend-item" onclick="toggleSeries('ema200')">
                        <span class="legend-dot" style="background: var(--purple);"></span>
                        <span>EMA 200 (1D Macro Trend)</span>
                    </div>
                </div>

                <div class="chart-controls">
                    <button class="btn-ctrl" onclick="zoomChart(90)">3 Tháng Gần Nhất</button>
                    <button class="btn-ctrl" onclick="zoomChart(180)">6 Tháng Gần Nhất</button>
                    <button class="btn-ctrl" onclick="zoomChart(365)">1 Năm Gần Nhất</button>
                    <button class="btn-ctrl" onclick="resetZoom()">Toàn Bộ 24 Tháng</button>
                </div>
            </div>

            <div class="chart-wrapper">
                <div id="chart-container"></div>
                <div id="floating-tooltip" class="floating-tooltip"></div>
            </div>
        </section>

        <!-- Detailed Trades Table -->
        <section class="table-section">
            <div class="table-header">
                <div class="table-title">
                    <span>📋 DANH SÁCH ĐIỂM VÀO / THOÁT LỆNH CHI TIẾT</span>
                    <span id="trade-count-badge" class="pill pill-win" style="margin-left: 8px;">0 Lệnh</span>
                </div>
                <div class="filter-group">
                    <button class="filter-btn active" onclick="filterTrades('ALL')">Tất Cả</button>
                    <button class="filter-btn" onclick="filterTrades('WIN')">Chỉ Lệnh Thắng (WIN)</button>
                    <button class="filter-btn" onclick="filterTrades('LOSS')">Chỉ Lệnh Thua (LOSS)</button>
                </div>
            </div>
            <div class="table-container">
                <table id="trades-table">
                    <thead>
                        <tr>
                            <th>#</th>
                            <th>Chiến Lược</th>
                            <th>Thời Gian Vào</th>
                            <th>Giá Vào ($)</th>
                            <th>Giá Thoát ($)</th>
                            <th>RSI / ADX</th>
                            <th>Lãi Gộp (%)</th>
                            <th>Phí + Trượt (%)</th>
                            <th>Lãi Ròng Net PnL (%)</th>
                            <th>Kết Quả</th>
                        </tr>
                    </thead>
                    <tbody id="trades-table-body">
                        <!-- Rendered by JS -->
                    </tbody>
                </table>
            </div>
        </section>
    </main>

    <!-- Embedded Data & Chart Engine -->
    <script>
        const ALL_DATA = {json.dumps(all_data)};
        let currentSymbol = "BTC/USDT";
        let currentFilter = "ALL";
        let chart = null;
        let candleSeries = null;
        let volumeSeries = null;
        let ema20Series = null;
        let ema50Series = null;
        let ema200Series = null;
        let showEma20 = true;
        let showEma50 = true;
        let showEma200 = true;

        // Khởi tạo Dashboard khi load trang
        window.addEventListener('DOMContentLoaded', () => {{
            renderCoinTabs();
            initChart();
            switchCoin("BTC/USDT");
        }});

        function renderCoinTabs() {{
            const container = document.getElementById('coin-tabs-container');
            container.innerHTML = '';
            
            Object.keys(ALL_DATA).forEach(sym => {{
                const item = ALL_DATA[sym];
                const btn = document.createElement('button');
                const slug = sym.split('/')[0].toLowerCase();
                btn.className = `coin-tab ${{slug}} ${{sym === currentSymbol ? 'active' : ''}}`;
                btn.innerHTML = `<span>${{item.info.icon}}</span><span>${{sym}}</span>`;
                btn.onclick = () => switchCoin(sym);
                container.appendChild(btn);
            }});
        }}

        function initChart() {{
            const container = document.getElementById('chart-container');
            chart = LightweightCharts.createChart(container, {{
                layout: {{
                    background: {{ type: 'solid', color: '#121824' }},
                    textColor: '#94a3b8',
                    fontFamily: 'JetBrains Mono',
                }},
                grid: {{
                    vertLines: {{ color: 'rgba(255, 255, 255, 0.04)' }},
                    horzLines: {{ color: 'rgba(255, 255, 255, 0.04)' }},
                }},
                crosshair: {{
                    mode: LightweightCharts.CrosshairMode.Normal,
                    vertLine: {{ color: '#38bdf8', width: 1, style: 2 }},
                    horzLine: {{ color: '#38bdf8', width: 1, style: 2 }},
                }},
                rightPriceScale: {{
                    borderColor: '#1e293b',
                    scaleMargins: {{ top: 0.1, bottom: 0.25 }},
                }},
                timeScale: {{
                    borderColor: '#1e293b',
                    timeVisible: true,
                    secondsVisible: false,
                }},
            }});

            // Volume Series
            volumeSeries = chart.addHistogramSeries({{
                priceFormat: {{ type: 'volume' }},
                priceScaleId: '',
                scaleMargins: {{ top: 0.8, bottom: 0 }},
            }});

            // Candlestick Series
            candleSeries = chart.addCandlestickSeries({{
                upColor: '#10b981',
                downColor: '#ef4444',
                borderVisible: false,
                wickUpColor: '#10b981',
                wickDownColor: '#ef4444',
            }});

            // Indicators Series
            ema20Series = chart.addLineSeries({{ color: '#06b6d4', lineWidth: 1.5, title: 'EMA 20' }});
            ema50Series = chart.addLineSeries({{ color: '#f59e0b', lineWidth: 1.5, title: 'EMA 50' }});
            ema200Series = chart.addLineSeries({{ color: '#a855f7', lineWidth: 2, title: 'EMA 200' }});

            // Resize Observer
            window.addEventListener('resize', () => {{
                chart.applyOptions({{ width: container.clientWidth, height: container.clientHeight }});
            }});
        }}

        function switchCoin(sym) {{
            currentSymbol = sym;
            const data = ALL_DATA[sym];
            if (!data) return;

            // Cập nhật Active Tab
            document.querySelectorAll('.coin-tab').forEach(t => {{
                t.classList.toggle('active', t.textContent.includes(sym));
            }});

            // Cập nhật Stats
            renderStats(data.stats);

            // Nạp dữ liệu vào Chart
            candleSeries.setData(data.candles);
            volumeSeries.setData(data.volume);
            ema20Series.setData(data.ema20);
            ema50Series.setData(data.ema50);
            ema200Series.setData(data.ema200);

            // Gắn Markers vào Nến
            candleSeries.setMarkers(data.markers);

            // Fit content
            chart.timeScale().fitContent();

            // Render Table
            renderTradeTable();
        }}

        function renderStats(st) {{
            const container = document.getElementById('stats-container');
            const pnlClass = st.total_pnl >= 0 ? 'val-green' : 'val-red';
            const sign = st.total_pnl >= 0 ? '+' : '';

            container.innerHTML = `
                <div class="stat-card">
                    <span class="stat-label">Tổng Số Lệnh</span>
                    <span class="stat-value val-cyan">${{st.total_trades}}</span>
                </div>
                <div class="stat-card">
                    <span class="stat-label">Tỷ Lệ Thắng (WinRate)</span>
                    <span class="stat-value val-green">${{st.win_rate}}% <small style="font-size: 12px; color: var(--text-muted);">(${{st.wins}}W / ${{st.losses}}L)</small></span>
                </div>
                <div class="stat-card">
                    <span class="stat-label">Lãi Ròng Sau Phí (Net PnL)</span>
                    <span class="stat-value ${{pnlClass}}">${{sign}}${{st.total_pnl}}%</span>
                </div>
                <div class="stat-card">
                    <span class="stat-label">Lãi Gộp / Phí & Trượt</span>
                    <span class="stat-value" style="font-size: 14px;"><span class="val-green">+${{st.gross_pnl}}%</span> / <span class="val-red">-${{st.total_fee}}%</span></span>
                </div>
                <div class="stat-card">
                    <span class="stat-label">Profit Factor</span>
                    <span class="stat-value val-yellow">${{st.profit_factor}}x</span>
                </div>
                <div class="stat-card">
                    <span class="stat-label">PnL TB / Lệnh (Net)</span>
                    <span class="stat-value">${{st.avg_trade_pnl > 0 ? '+' : ''}}${{st.avg_trade_pnl}}%</span>
                </div>
            `;
        }}

        function renderTradeTable() {{
            const data = ALL_DATA[currentSymbol];
            if (!data) return;

            const tbody = document.getElementById('trades-table-body');
            tbody.innerHTML = '';

            const filtered = data.trades.filter(t => {{
                if (currentFilter === 'ALL') return true;
                return t.result === currentFilter;
            }});

            document.getElementById('trade-count-badge').textContent = `${{filtered.length}} Lệnh`;

            filtered.forEach(t => {{
                const tr = document.createElement('tr');
                const isWin = t.result === 'WIN';
                const pnlSign = t.pnl_pct >= 0 ? '+' : '';
                const pnlColor = isWin ? 'var(--green)' : 'var(--red)';
                const grossSign = (t.gross_pnl_pct || t.pnl_pct) >= 0 ? '+' : '';
                const grossColor = (t.gross_pnl_pct || t.pnl_pct) >= 0 ? 'var(--green)' : 'var(--red)';

                tr.innerHTML = `
                    <td style="font-weight: 700; color: #fff;">#${{t.id}}</td>
                    <td><span class="pill ${{t.type.includes('SHORT') ? 'pill-loss' : (t.type.includes('SIDEWAY') ? 'pill-win' : 'pill-win')}}">${{t.type}}</span></td>
                    <td>${{t.entry_time}}</td>
                    <td style="color: var(--cyan); font-weight: 600;">$${{t.entry_price}}</td>
                    <td style="font-weight: 600;">$${{t.exit_price}}</td>
                    <td>${{t.rsi}} / ${{t.adx}}</td>
                    <td style="color: ${{grossColor}}; font-weight: 600;">${{grossSign}}${{t.gross_pnl_pct || t.pnl_pct}}%</td>
                    <td style="color: var(--text-muted); font-size: 11px;">-${{t.fee_pct || 0.20}}%</td>
                    <td style="color: ${{pnlColor}}; font-weight: 700;">${{pnlSign}}${{t.pnl_pct}}%</td>
                    <td><span class="pill ${{isWin ? 'pill-win' : 'pill-loss'}}">${{t.result}}</span></td>
                `;

                // Click vào dòng tự zoom tới lệnh trên chart
                tr.onclick = () => focusTradeOnChart(t);
                tbody.appendChild(tr);
            }});
        }}

        function filterTrades(filterType) {{
            currentFilter = filterType;
            document.querySelectorAll('.filter-btn').forEach(btn => {{
                btn.classList.toggle('active', btn.textContent.includes(filterType) || (filterType === 'ALL' && btn.textContent === 'Tất Cả'));
            }});
            renderTradeTable();
        }}

        function focusTradeOnChart(trade) {{
            if (!chart || !trade.entry_timestamp) return;
            const from = trade.entry_timestamp - 86400 * 4; // Lùi 4 ngày
            const to = (trade.exit_timestamp || trade.entry_timestamp) + 86400 * 6; // Tiến 6 ngày
            chart.timeScale().setVisibleRange({{ from: from, to: to }});
            window.scrollTo({{ top: 120, behavior: 'smooth' }});
        }}

        function zoomChart(days) {{
            if (!chart) return;
            const data = ALL_DATA[currentSymbol];
            if (!data || data.candles.length === 0) return;
            const lastCandle = data.candles[data.candles.length - 1];
            const to = lastCandle.time;
            const from = to - days * 86400;
            chart.timeScale().setVisibleRange({{ from: from, to: to }});
        }}

        function resetZoom() {{
            if (chart) chart.timeScale().fitContent();
        }}

        function toggleSeries(name) {{
            if (name === 'ema20' && ema20Series) {{
                showEma20 = !showEma20;
                ema20Series.applyOptions({{ visible: showEma20 }});
            }} else if (name === 'ema50' && ema50Series) {{
                showEma50 = !showEma50;
                ema50Series.applyOptions({{ visible: showEma50 }});
            }} else if (name === 'ema200' && ema200Series) {{
                showEma200 = !showEma200;
                ema200Series.applyOptions({{ visible: showEma200 }});
            }}
        }}
    </script>
</body>
</html>
"""

    with open(OUTPUT_HTML, "w", encoding="utf-8") as f:
        f.write(html_content)

    print(f"\n🎉 ĐÃ TẠO THÀNH CÔNG BÁO CÁO BIỂU ĐỒ NẾN TƯƠNG TÁC TẠI:")
    print(f"👉 {OUTPUT_HTML}")

if __name__ == "__main__":
    generate_dashboard()
