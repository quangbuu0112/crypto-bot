import json
import os
import sys
import pandas as pd
import numpy as np
from datetime import datetime, timedelta

BASE_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, BASE_DIR)

import config
from backtest.back_test import (
    load_market_data,
    prepare_data,
    evaluate_signals,
    DEFAULT_PARAMS
)

SYMBOLS = ["BTC/USDT", "ETH/USDT", "SOL/USDT", "BNB/USDT", "XRP/USDT"]

def simulate_portfolio_horizon(trades_df, cutoff_dt, initial_cap=500.0, risk_pct=0.015):
    sub = trades_df[trades_df["entry_time_dt"] >= cutoff_dt].sort_values("entry_time_dt").reset_index(drop=True)
    if sub.empty:
        return {"trades": 0, "final_balance": initial_cap, "net_profit": 0.0, "roi": 0.0, "max_dd": 0.0}

    balance = initial_cap
    curve = [balance]
    wins = 0
    losses = 0

    for _, r in sub.iterrows():
        pnl_pct = float(r["pnl_pct"])
        sl_d = 0.025 # default approx SL
        risk_usd = balance * risk_pct
        pos_size = min(risk_usd / sl_d, balance * 0.25)
        pos_size = max(pos_size, 10.0)

        pnl_usd = pos_size * (pnl_pct / 100.0)
        balance += pnl_usd
        curve.append(balance)
        if pnl_pct > 0:
            wins += 1
        else:
            losses += 1

    peaks = np.maximum.accumulate(curve)
    drawdowns = (peaks - curve) / peaks * 100.0
    max_dd = round(float(np.max(drawdowns)), 2)
    net_profit = round(balance - initial_cap, 2)
    roi = round((net_profit / initial_cap) * 100.0, 2)

    return {
        "trades": len(sub),
        "wins": wins,
        "losses": losses,
        "win_rate": round(wins / len(sub) * 100.0, 1),
        "final_balance": round(balance, 2),
        "net_profit": net_profit,
        "roi": roi,
        "max_dd": max_dd
    }

def main():
    all_trades_df_list = []
    for sym in SYMBOLS:
        df_1d = load_market_data(sym, "1d")
        df_4h = load_market_data(sym, "4h")
        df_prepared = prepare_data(df_1d, df_4h, DEFAULT_PARAMS)
        trades = evaluate_signals(df_prepared, sym, DEFAULT_PARAMS, with_details=True)
        df_t = pd.DataFrame(trades)
        if not df_t.empty:
            df_t["entry_time_dt"] = pd.to_datetime(df_t["entry_time"])
            all_trades_df_list.append(df_t)

    full_df = pd.concat(all_trades_df_list, ignore_index=True)
    max_dt = full_df["entry_time_dt"].max()

    horizons = [
        {"name": "24 Tháng (2 Năm)", "days": 730},
        {"name": "12 Tháng (1 Năm)", "days": 365},
        {"name": "9 Tháng", "days": 270},
        {"name": "6 Tháng", "days": 180},
        {"name": "3 Tháng", "days": 90},
    ]

    print("\n" + "=" * 90)
    print("💼 BÁO CÁO TĂNG TRƯỞNG VỐN THỰC TẾ ($500 KHỞI ĐIỂM + LÃI KÉP COMPOUNDING)")
    print("=" * 90)
    print(f"{'Khung Thời Gian':<22} | {'Số Lệnh':<8} | {'WinRate':<8} | {'Vốn Ban Đầu':<12} | {'Vốn Sau Cùng':<13} | {'Lãi Ròng (ROI)':<16} | {'Max DD':<7}")
    print("-" * 90)

    for h in horizons:
        cutoff_dt = max_dt - timedelta(days=h["days"])
        res = simulate_portfolio_horizon(full_df, cutoff_dt, initial_cap=500.0, risk_pct=0.015)
        print(f"{h['name']:<22} | {res['trades']:<8} | {res['win_rate']:>5.1f}%  | ${500.0:>10.2f} | ${res['final_balance']:>11.2f} | +${res['net_profit']:>5.2f} ({res['roi']:>+5.1f}%)  | {res['max_dd']:>5.2f}%")
    print("=" * 90)

if __name__ == "__main__":
    main()
