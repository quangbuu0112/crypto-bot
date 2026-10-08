"""
Module điều phối giao dịch đa sàn (Multi-Exchange Trader).
Cho phép bot kết nối và đặt lệnh song song trên nhiều sàn cùng lúc (Binance, Bybit).
Tối ưu hóa bộ nhớ: Sử dụng Singleton Exchange Instances thay vì khởi tạo mới liên tục.
"""

import ccxt
import config

_cached_clients = {}

def get_exchange_client(exchange_name: str):
    """Lấy CCXT client Singleton cho sàn tương ứng ở chế độ Testnet/Sandbox"""
    global _cached_clients
    name = exchange_name.lower().strip()

    if name in _cached_clients:
        return _cached_clients[name]

    if name == 'binance':
        client = ccxt.binance({
            'apiKey': config.BINANCE_TESTNET_API_KEY,
            'secret': config.BINANCE_TESTNET_SECRET,
            'enableRateLimit': True,
            'options': {
                'defaultType': 'spot',
                'adjustForTimeDifference': True,
            }
        })
        client.set_sandbox_mode(True)
        _cached_clients[name] = client
        return client

    elif name == 'bybit':
        client = ccxt.bybit({
            'apiKey': config.BYBIT_TESTNET_API_KEY,
            'secret': config.BYBIT_TESTNET_SECRET,
            'enableRateLimit': True,
            'options': {
                'defaultType': 'spot',
                'adjustForTimeDifference': True,
                'recvWindow': 10000,
            }
        })
        client.set_sandbox_mode(True)
        _cached_clients[name] = client
        return client

    else:
        raise ValueError(f"Sàn {exchange_name} chưa được hỗ trợ.")

def check_all_testnet_balances() -> dict:
    """Kiểm tra số dư trên toàn bộ các sàn đang kích hoạt (Tối ưu RAM)"""
    results = {}
    active_exchanges = getattr(config, 'ACTIVE_TESTNET_EXCHANGES', ['binance', 'bybit'])

    for name in active_exchanges:
        try:
            client = get_exchange_client(name)
            balance = client.fetch_balance()
            assets = {}
            for curr, val in balance.get('total', {}).items():
                if val and val > 0:
                    assets[curr] = {
                        'free': balance.get('free', {}).get(curr, 0),
                        'total': val
                    }
            results[name] = {"success": True, "assets": assets}
        except Exception as e:
            results[name] = {"success": False, "error": str(e)}

    return results

from exchange_reconciliation import (
    IdempotentOrderManager, kill_switch, ExchangePosition, ExchangeOrder
)

def place_multi_market_buy(symbol: str, usdt_amount: float = None) -> dict:
    """
    Gửi lệnh MUA MARKET đồng thời lên tất cả các sàn được kích hoạt.
    Sử dụng IdempotentOrderManager chống duplicate order và tra cứu timeout.
    """
    if not kill_switch.is_trading_allowed():
        print(f"⛔ [GLOBAL KILL SWITCH]: Bị chặn mở lệnh Mua do trạng thái {kill_switch.state.value}.")
        return {"error": "GLOBAL_KILL_SWITCH_ENGAGED", "kill_switch_blocked": True}

    amount_to_spend = usdt_amount if usdt_amount else getattr(config, 'ORDER_AMOUNT_USDT', 50.0)
    active_exchanges = getattr(config, 'ACTIVE_TESTNET_EXCHANGES', ['binance', 'bybit'])
    results = {}

    for name in active_exchanges:
        try:
            client = get_exchange_client(name)
            if not client.markets:
                client.load_markets()

            ticker = client.fetch_ticker(symbol)
            price = ticker['last']
            raw_amount = amount_to_spend / price
            amount = float(client.amount_to_precision(symbol, raw_amount))

            print(f"🚀 [{name.upper()} TESTNET] Gửi lệnh MUA IDEMPOTENT MARKET {amount} {symbol} (~${amount_to_spend:.1f} USDT)...")
            exec_res = IdempotentOrderManager.execute_market_order_safely(
                exchange_client=client,
                exchange_name=name,
                symbol=symbol,
                side="BUY",
                amount=amount,
                price_hint=price
            )

            if exec_res.get("success"):
                results[name] = {
                    "success": True,
                    "order_id": exec_res.get('order_id'),
                    "client_order_id": exec_res.get('client_order_id'),
                    "amount": exec_res.get('filled_amount', amount),
                    "price": exec_res.get('average_price', price),
                    "cost": round(exec_res.get('filled_amount', amount) * exec_res.get('average_price', price), 2),
                    "status": exec_res.get('status')
                }
                print(f"✅ [{name.upper()} TESTNET] Khớp MUA thành công! Order ID: {exec_res.get('order_id')}")
            else:
                print(f"❌ [{name.upper()} TESTNET] Lỗi đặt lệnh Mua: {exec_res.get('error')}")
                results[name] = {"success": False, "error": exec_res.get('error')}
        except Exception as e:
            print(f"❌ [{name.upper()} TESTNET] Lỗi ngoại lệ Mua: {e}")
            results[name] = {"success": False, "error": str(e)}

    return results

def place_multi_market_sell(symbol: str) -> dict:
    """
    Gửi lệnh BÁN MARKET trên tất cả các sàn để chốt lời / cắt lỗ.
    (Lệnh đóng luôn được phép thực thi ngay cả khi Kill Switch đang bật)
    """
    active_exchanges = getattr(config, 'ACTIVE_TESTNET_EXCHANGES', ['binance', 'bybit'])
    results = {}
    base_asset = symbol.split('/')[0]

    for name in active_exchanges:
        try:
            client = get_exchange_client(name)
            if not client.markets:
                client.load_markets()

            balance = client.fetch_balance()
            free_amount = balance.get('free', {}).get(base_asset, 0)
            formatted_amount = float(client.amount_to_precision(symbol, free_amount))

            if formatted_amount <= 0:
                results[name] = {"success": False, "error": f"Số dư {base_asset} = 0"}
                continue

            print(f"🔻 [{name.upper()} TESTNET] Gửi lệnh BÁN MARKET {formatted_amount} {symbol}...")
            order = client.create_market_sell_order(symbol, formatted_amount)

            results[name] = {
                "success": True,
                "order_id": order.get('id'),
                "amount": formatted_amount,
                "status": order.get('status')
            }
            print(f"✅ [{name.upper()} TESTNET] Khớp BÁN thành công! Order ID: {order.get('id')}")
        except Exception as e:
            print(f"❌ [{name.upper()} TESTNET] Lỗi đặt lệnh Bán: {e}")
            results[name] = {"success": False, "error": str(e)}

    return results

def fetch_exchange_positions(exchange_name: str) -> list:
    """
    Lấy danh sách vị thế thực tế trực tiếp từ sàn giao dịch (Source of Truth).
    """
    positions = []
    try:
        client = get_exchange_client(exchange_name)
        if hasattr(client, "fetch_positions"):
            raw_positions = client.fetch_positions()
            for rp in raw_positions:
                contracts = float(rp.get('contracts', 0.0) or rp.get('amount', 0.0) or 0.0)
                if abs(contracts) > 0:
                    positions.append(ExchangePosition(
                        symbol=rp.get('symbol', ''),
                        side=rp.get('side', 'LONG'),
                        quantity=abs(contracts),
                        entry_price=float(rp.get('entryPrice', 0.0) or 0.0),
                        leverage=float(rp.get('leverage', 1.0) or 1.0),
                        exchange=exchange_name,
                        liquidation_price=rp.get('liquidationPrice'),
                        unrealized_pnl=float(rp.get('unrealizedPnl', 0.0) or 0.0),
                        raw_data=rp
                    ))
    except Exception as e:
        print(f"⚠️ Không thể fetch positions từ {exchange_name}: {e}")
    return positions

def fetch_exchange_open_orders(exchange_name: str, symbol: str = None) -> list:
    """
    Lấy danh sách các lệnh đang mở (SL, TP, Limit) trên sàn.
    """
    orders = []
    try:
        client = get_exchange_client(exchange_name)
        if hasattr(client, "fetch_open_orders"):
            raw_orders = client.fetch_open_orders(symbol)
            for ro in raw_orders:
                orders.append(ExchangeOrder(
                    id=str(ro.get('id')),
                    symbol=ro.get('symbol', ''),
                    type=ro.get('type', 'limit'),
                    side=ro.get('side', 'BUY'),
                    amount=float(ro.get('amount', 0.0)),
                    price=ro.get('price'),
                    stop_price=ro.get('stopPrice'),
                    status=ro.get('status', 'open'),
                    client_order_id=ro.get('clientOrderId'),
                    exchange=exchange_name,
                    is_reduce_only=bool(ro.get('reduceOnly', False))
                ))
    except Exception as e:
        print(f"⚠️ Không thể fetch open orders từ {exchange_name}: {e}")
    return orders
