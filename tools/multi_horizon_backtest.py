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
    build_1d_trend,
    add_4h_indicators,
    prepare_data,
    evaluate_signals,
    trades_stats,
    DEFAULT_PARAMS
)

SYMBOLS = ["BTC/USDT", "ETH/USDT", "SOL/USDT", "BNB/USDT", "XRP/USDT"]

def run_multi_horizon_backtest():
    print("=" * 95)
    print("🎯 BÁO CÁO BACKTEST ĐA KHUNG THỜI GIAN (24, 12, 9, 6, 3 THÁNG) TỪ BINANCE SPOT")
    print("=" * 95)

    # 1. Nạp và đánh giá tín hiệu toàn bộ 24 tháng cho 5 coin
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

    if not all_trades_df_list:
        print("❌ Không có dữ liệu giao dịch nào.")
        return

    full_df = pd.concat(all_trades_df_list, ignore_index=True)
    max_dt = full_df["entry_time_dt"].max()

    horizons = [
        {"name": "24 Tháng (2 Năm Lịch Sử)", "days": 730},
        {"name": "12 Tháng (1 Năm Gần Nhất)", "days": 365},
        {"name": "9 Tháng Gần Nhất", "days": 270},
        {"name": "6 Tháng Gần Nhất", "days": 180},
        {"name": "3 Tháng Gần Nhất", "days": 90},
    ]

    report_summary = []

    print(f"\n📅 Dữ liệu cập nhật mới nhất từ: {full_df['entry_time_dt'].min().strftime('%Y-%m-%d')} đến {max_dt.strftime('%Y-%m-%d')}\n")

    for h in horizons:
        cutoff_dt = max_dt - timedelta(days=h["days"])
        sub_df = full_df[full_df["entry_time_dt"] >= cutoff_dt].copy().reset_index(drop=True)
        
        stats = trades_stats(sub_df)
        
        # Tính chi tiết từng coin trong horizon này
        coin_details = {}
        for sym in SYMBOLS:
            coin_df = sub_df[sub_df["symbol"] == sym]
            c_stats = trades_stats(coin_df)
            coin_details[sym] = c_stats

        report_summary.append({
            "horizon": h["name"],
            "days": h["days"],
            "from": cutoff_dt.strftime('%Y-%m-%d'),
            "to": max_dt.strftime('%Y-%m-%d'),
            "stats": stats,
            "coins": coin_details
        })

    # In Bảng Tổng Hợp So Sánh 5 Khung Thời Gian
    print(f"{'Khung Thời Gian':<28} | {'Số Lệnh':<8} | {'Thắng/Thua':<12} | {'WinRate':<9} | {'Profit Factor':<14} | {'Tổng PnL':<10}")
    print("-" * 95)
    for r in report_summary:
        st = r["stats"]
        wl_str = f"{st['wins']}W / {st['losses']}L"
        print(f"{r['horizon']:<28} | {st['total']:<8} | {wl_str:<12} | {st['win_rate']:>6.1f}%  | {st['profit_factor']:>10.2f}x    | {st['pnl']:>+8.2f}%")
    print("=" * 95)

    # In Chi Tiết Từng Coin Cho Từng Khung Thời Gian
    for r in report_summary:
        st = r["stats"]
        print(f"\n📈 CHI TIẾT HIỆU QUẢ: {r['horizon'].upper()} ({r['from']} -> {r['to']})")
        print("-" * 80)
        for sym, c_st in r["coins"].items():
            if c_st["total"] > 0:
                print(f"  • {sym:<10}: {c_st['total']:>3} lệnh | WIN {c_st['wins']:>2} / LOSS {c_st['losses']:>2} | WinRate: {c_st['win_rate']:>5.1f}% | PF: {c_st['profit_factor']:>4.2f}x | PnL: {c_st['pnl']:>+7.2f}%")
            else:
                print(f"  • {sym:<10}: Không có tín hiệu.")

    # Lưu báo cáo JSON
    out_json = os.path.join(BASE_DIR, "reports", "multi_horizon_backtest_report.json")
    with open(out_json, "w", encoding="utf-8") as f:
        json.dump(report_summary, f, ensure_ascii=False, indent=2)
    print(f"\n💾 Đã lưu báo cáo chi tiết vào: {out_json}")

if __name__ == "__main__":
    run_multi_horizon_backtest()
