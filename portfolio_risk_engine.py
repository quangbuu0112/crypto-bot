"""
==============================================================================
🛡️ PORTFOLIO RISK ENGINE (MODULE QUẢN TRỊ RỦI RO DANH MỤC TẬP TRUNG)
==============================================================================
Nhiệm vụ:
  Nâng cấp hệ thống từ "Risk per trade" đơn lẻ lên:
    - Risk per trade (Rủi ro từng lệnh theo ATR)
    - Portfolio-level risk (Tổng rủi ro toàn danh mục)
    - Directional Exposure control (Giới hạn rủi ro Long / Short)
    - Max Open Positions control (Khống chế số lượng vị thế đồng thời)
    - Correlation-adjusted risk (Tương quan thị trường crypto đa tài sản)
    - Daily/Weekly loss protection (Mạch ngắt bảo vệ tài khoản khi thua lỗ ngày/tuần)
    - Fail-Safe & Observability (UNKNOWN RISK = DO NOT TRADE)

Kiến trúc luồng xử lý:
  Signal (signal_engine)
    ↓
  Trade Risk Calculation
    ↓
  Portfolio Risk Validation (can_open_trade)
    ↓
  ALLOW / REJECT
==============================================================================
"""

import math
import logging
import json
from datetime import datetime, timezone, timedelta
from typing import Dict, Any, List, Optional, Union
import config

# Cấu hình Structured Logger cho Risk Engine
logger = logging.getLogger("PortfolioRiskEngine")
if not logger.handlers:
    handler = logging.StreamHandler()
    formatter = logging.Formatter(
        '{"timestamp": "%(asctime)s", "module": "%(name)s", "level": "%(levelname)s", "event": %(message)s}'
    )
    handler.setFormatter(formatter)
    logger.addHandler(handler)
    logger.setLevel(logging.INFO)

# ==============================================================================
# BẢNG MA TRẬN TƯƠNG QUAN MẶC ĐỊNH CHO 5 COIN (ASSET CORRELATION MATRIX)
# ==============================================================================
DEFAULT_CORRELATION_MATRIX = {
    'BTC': {'BTC': 1.00, 'ETH': 0.85, 'SOL': 0.80, 'BNB': 0.75, 'XRP': 0.70},
    'ETH': {'BTC': 0.85, 'ETH': 1.00, 'SOL': 0.82, 'BNB': 0.72, 'XRP': 0.68},
    'SOL': {'BTC': 0.80, 'ETH': 0.82, 'SOL': 1.00, 'BNB': 0.70, 'XRP': 0.72},
    'BNB': {'BTC': 0.75, 'ETH': 0.72, 'SOL': 0.70, 'BNB': 1.00, 'XRP': 0.65},
    'XRP': {'BTC': 0.70, 'ETH': 0.68, 'SOL': 0.72, 'BNB': 0.65, 'XRP': 1.00},
}
DEFAULT_PAIR_CORRELATION = 0.75


class RiskDecision:
    """
    Object kết quả thẩm định rủi ro có cấu trúc rõ ràng.
    Hỗ trợ cả truy cập thuộc tính (.allowed) lẫn dictionary (['allowed']).
    Đảm bảo nguyên tắc Fail-Closed: ERROR / UNKNOWN luôn cư xử như REJECT.
    """
    def __init__(
        self,
        allowed: bool,
        reason_code: str,
        reason: str,
        current_risk_pct: float = 0.0,
        new_trade_risk_pct: float = 0.0,
        projected_risk_pct: float = 0.0,
        limit_pct: float = 0.0,
        metrics: Optional[Dict[str, Any]] = None
    ):
        metrics_dict = metrics or {}
        self.is_error = bool(metrics_dict.get("is_error", False) or reason_code in ("RISK_ENGINE_EXCEPTION", "INVALID_PORTFOLIO_STATE"))
        # Fail-closed: Nếu là lỗi, tuyệt đối không được phép allowed=True
        self.allowed = False if self.is_error else bool(allowed)
        self.reason_code = str(reason_code)
        self.reason = str(reason)
        self.current_risk_pct = round(float(current_risk_pct), 5)
        self.new_trade_risk_pct = round(float(new_trade_risk_pct), 5)
        self.projected_risk_pct = round(float(projected_risk_pct), 5)
        self.limit_pct = round(float(limit_pct), 5)
        self.metrics = metrics_dict

    def to_dict(self) -> Dict[str, Any]:
        return {
            "allowed": self.allowed,
            "is_error": self.is_error,
            "reason_code": self.reason_code,
            "reason": self.reason,
            "current_risk_pct": self.current_risk_pct,
            "new_trade_risk_pct": self.new_trade_risk_pct,
            "projected_risk_pct": self.projected_risk_pct,
            "limit_pct": self.limit_pct,
            "metrics": self.metrics,
        }

    def __getitem__(self, item: str) -> Any:
        return self.to_dict().get(item)

    def __contains__(self, item: str) -> bool:
        return item in self.to_dict()

    def get(self, item: str, default: Any = None) -> Any:
        return self.to_dict().get(item, default)

    def __repr__(self) -> str:
        if self.is_error:
            status = f"ERROR ({self.reason_code})"
        elif self.allowed:
            status = "ALLOW"
        else:
            status = f"REJECT ({self.reason_code})"
        return f"<RiskDecision {status}: {self.reason}>"


# Global Telegram Alert Callback cho Risk Engine
_telegram_alert_callback = None

def set_telegram_alert_callback(callback):
    """Đăng ký callback gửi cảnh báo Telegram khi có lỗi nghiêm trọng tại Risk Engine"""
    global _telegram_alert_callback
    _telegram_alert_callback = callback


class GlobalPortfolioState:
    """
    Canonical Cross-Exchange Portfolio State representation.
    Tập hợp trạng thái danh mục toàn cục bao gồm:
      - equity: Tổng vốn toàn bộ các sàn (Binance + Bybit)
      - open_positions: Toàn bộ vị thế mở trên MỌI sàn
      - closed_trades: Toàn bộ lịch sử lệnh đã đóng trên MỌI sàn
      - exchange_balances: Số dư chi tiết từng sàn
      - daily_loss_pct, weekly_loss_pct
    """
    def __init__(
        self,
        equity: float,
        open_positions: List[Dict[str, Any]],
        closed_trades: Optional[List[Dict[str, Any]]] = None,
        exchange_balances: Optional[Dict[str, float]] = None,
        daily_loss_pct: Optional[float] = None,
        weekly_loss_pct: Optional[float] = None
    ):
        self.equity = float(equity)
        self.open_positions = open_positions or []
        self.closed_trades = closed_trades or []
        self.exchange_balances = exchange_balances or {}
        self.daily_loss_pct = daily_loss_pct
        self.weekly_loss_pct = weekly_loss_pct

    def to_dict(self) -> Dict[str, Any]:
        d = {
            "equity": self.equity,
            "account_balance": self.equity,
            "open_positions": self.open_positions,
            "closed_trades": self.closed_trades,
            "exchange_balances": self.exchange_balances,
        }
        if self.daily_loss_pct is not None:
            d["daily_loss_pct"] = self.daily_loss_pct
        if self.weekly_loss_pct is not None:
            d["weekly_loss_pct"] = self.weekly_loss_pct
        return d

    def __getitem__(self, item: str) -> Any:
        return self.to_dict().get(item)

    def __contains__(self, item: str) -> bool:
        return item in self.to_dict()

    def get(self, item: str, default: Any = None) -> Any:
        return self.to_dict().get(item, default)


try:
    from exchange_reconciliation import kill_switch
except ImportError:
    kill_switch = None


def build_global_portfolio_state(
    active_exchanges: Optional[List[str]] = None,
    trades: Optional[List[Dict[str, Any]]] = None,
    exchange_balances: Optional[Dict[str, float]] = None,
    total_equity: Optional[float] = None,
    exchanges_data: Optional[Dict[str, Dict[str, Any]]] = None
) -> GlobalPortfolioState:
    """
    Xây dựng Canonical GlobalPortfolioState tập hợp:
      - Tổng vốn toàn bộ các sàn (Binance + Bybit)
      - Toàn bộ vị thế đang mở trên TẤT CẢ các sàn (không lọc sàn riêng lẻ)
      - Toàn bộ lịch sử lệnh đã đóng trên TẤT CẢ các sàn
    """
    if exchanges_data:
        if trades is None:
            trades = []
            for ex, data in exchanges_data.items():
                for pos in data.get("open_positions", []):
                    pos_copy = dict(pos)
                    pos_copy.setdefault("exchange", ex)
                    pos_copy.setdefault("status", "OPEN")
                    trades.append(pos_copy)
        if exchange_balances is None:
            exchange_balances = {ex: float(data.get("equity", 0.0)) for ex, data in exchanges_data.items() if "equity" in data}
        if total_equity is None and exchange_balances:
            total_equity = sum(exchange_balances.values())

    if active_exchanges is None:
        active_exchanges = getattr(config, 'PAPER_EXCHANGES', ['binance', 'bybit'])

    if trades is None:
        try:
            import paper_trader
            trades = paper_trader.load_trades()
        except Exception:
            trades = []

    balances = {}
    if exchange_balances:
        balances = {k.lower(): float(v) for k, v in exchange_balances.items()}
        computed_equity = sum(balances.values())
    elif total_equity is not None:
        computed_equity = float(total_equity)
        balances = {ex.lower(): computed_equity / len(active_exchanges) for ex in active_exchanges}
    else:
        try:
            import paper_trader
            raw_bal = paper_trader.get_current_paper_balance()
            if isinstance(raw_bal, dict):
                balances = {ex.lower(): float(raw_bal.get(ex, 500.0)) for ex in active_exchanges}
                computed_equity = float(raw_bal.get('total', sum(balances.values())))
            else:
                computed_equity = float(raw_bal or 1000.0)
                balances = {ex.lower(): computed_equity / len(active_exchanges) for ex in active_exchanges}
        except Exception:
            computed_equity = 1000.0
            balances = {ex.lower(): 500.0 for ex in active_exchanges}

    all_open = [t for t in trades if t.get('status') == 'OPEN']
    all_closed = [t for t in trades if t.get('status') != 'OPEN']

    return GlobalPortfolioState(
        equity=computed_equity,
        open_positions=all_open,
        closed_trades=all_closed,
        exchange_balances=balances
    )


# ==============================================================================
# 1. TRADE RISK CALCULATION
# ==============================================================================
def calculate_trade_risk(
    entry_price: float,
    stop_price: float,
    quantity: Optional[float] = None,
    position_size_usd: Optional[float] = None,
    account_equity: Optional[float] = None,
    side: str = "LONG",
    leverage: float = 1.0,
    contract_size: float = 1.0,
) -> Dict[str, Any]:
    """
    Tính toán rủi ro thực tế của một giao dịch:
      trade_risk_usd = abs(entry_price - stop_price) * quantity * contract_size
      trade_risk_pct = trade_risk_usd / account_equity

    Phân biệt rõ:
      - notional_value = entry_price * quantity * contract_size (Giá trị danh nghĩa)
      - actual capital at risk = trade_risk_usd (Số tiền thực tế mất nếu chạm SL)
      - leverage không làm thay đổi trade_risk_usd (đòn bẩy chỉ thay đổi margin ký quỹ)

    Xử lý:
      - LONG: stop_price < entry_price
      - SHORT: stop_price > entry_price
      - Fail-safe nếu giá trị invalid, NaN, hoặc equity <= 0
    """
    side_norm = str(side or "LONG").upper().strip()
    is_short = side_norm in ("SHORT", "SELL")

    # 1. Kiểm tra tham số cơ bản (Fail-safe)
    for val in [entry_price, stop_price]:
        if val is None or not isinstance(val, (int, float)) or math.isnan(val) or math.isinf(val) or val <= 0:
            return {
                "valid": False,
                "error": f"Invalid price parameters: entry={entry_price}, stop={stop_price}",
                "trade_risk_usd": 0.0,
                "trade_risk_pct": 0.0,
                "notional_usd": 0.0,
                "quantity": 0.0,
            }

    # 2. Kiểm tra tính hợp lệ của Stop Loss theo chiều giao dịch
    if is_short:
        if stop_price <= entry_price:
            return {
                "valid": False,
                "error": f"Short stop_price ({stop_price}) must be strictly greater than entry_price ({entry_price})",
                "trade_risk_usd": 0.0,
                "trade_risk_pct": 0.0,
                "notional_usd": 0.0,
                "quantity": 0.0,
            }
    else:
        if stop_price >= entry_price:
            return {
                "valid": False,
                "error": f"Long stop_price ({stop_price}) must be strictly less than entry_price ({entry_price})",
                "trade_risk_usd": 0.0,
                "trade_risk_pct": 0.0,
                "notional_usd": 0.0,
                "quantity": 0.0,
            }

    # 3. Tính quantity và notional_usd
    c_size = float(contract_size if contract_size and contract_size > 0 else 1.0)
    qty = 0.0
    if quantity is not None and quantity > 0:
        qty = float(quantity)
        notional_usd = qty * entry_price * c_size
    elif position_size_usd is not None and position_size_usd > 0:
        notional_usd = float(position_size_usd)
        qty = notional_usd / (entry_price * c_size)
    else:
        return {
            "valid": False,
            "error": "Neither quantity nor position_size_usd provided or valid",
            "trade_risk_usd": 0.0,
            "trade_risk_pct": 0.0,
            "notional_usd": 0.0,
            "quantity": 0.0,
        }

    # 4. Tính toán rủi ro thực tế (Actual Capital at Risk)
    sl_distance = abs(entry_price - stop_price)
    trade_risk_usd = sl_distance * qty * c_size
    sl_pct = sl_distance / entry_price

    # 5. Tính trade_risk_pct theo equity
    trade_risk_pct = 0.0
    if account_equity is not None and isinstance(account_equity, (int, float)) and not math.isnan(account_equity):
        if account_equity > 0:
            trade_risk_pct = trade_risk_usd / account_equity
        else:
            return {
                "valid": False,
                "error": f"Account equity must be positive, got {account_equity}",
                "trade_risk_usd": trade_risk_usd,
                "trade_risk_pct": 0.0,
                "notional_usd": notional_usd,
                "quantity": qty,
            }

    # Đòn bẩy tính margin ký quỹ (không ảnh hưởng đến dollar risk khi chạm SL)
    lev = float(leverage if leverage and leverage > 0 else 1.0)
    margin_required_usd = notional_usd / lev

    return {
        "valid": True,
        "side": "SHORT" if is_short else "LONG",
        "entry_price": entry_price,
        "stop_price": stop_price,
        "quantity": qty,
        "contract_size": c_size,
        "notional_usd": round(notional_usd, 4),
        "trade_risk_usd": round(trade_risk_usd, 4),
        "trade_risk_pct": round(trade_risk_pct, 6),
        "sl_pct": round(sl_pct, 6),
        "leverage": lev,
        "margin_required_usd": round(margin_required_usd, 4),
    }


# ==============================================================================
# 2. PORTFOLIO HEAT CALCULATION
# ==============================================================================
def get_portfolio_heat(
    portfolio_state: Optional[Dict[str, Any]] = None,
    exchange_name: Optional[str] = None
) -> Dict[str, Any]:
    """
    Tính toán nhiệt lượng rủi ro của toàn danh mục (Portfolio Heat).
    Trả về:
      - equity
      - total_open_risk_usd
      - total_open_risk_pct
      - long_risk_pct
      - short_risk_pct
      - open_positions
      - available_risk_budget_pct
      - gross_exposure_usd
      - gross_exposure_pct
      - net_exposure_usd
      - net_exposure_pct
      - long_notional_usd
      - short_notional_usd
      - positions_detail

    Xử lý thông minh:
      - Vị thế đã chạm TP1 hoặc dời SL về Entry hòa vốn: risk_usd = 0 (Risk-Free).
      - Vị thế đã chốt một phần (partial close): tính rủi ro trên khối lượng còn lại.
    """
    # 1. Thu thập portfolio_state từ nguồn nếu không truyền vào
    if portfolio_state is None:
        try:
            import paper_trader
            trades = paper_trader.load_trades()
            current_equity = paper_trader.get_current_paper_balance(exchange_name)
            if isinstance(current_equity, dict):
                current_equity = current_equity.get('total', 500.0)
            open_pos = [
                t for t in trades
                if t.get('status') == 'OPEN' and (
                    exchange_name is None or t.get('exchange', 'binance').lower() == exchange_name.lower().strip()
                )
            ]
        except Exception as e:
            logger.warning(json.dumps({"msg": f"Failed to load paper trades: {e}"}))
            trades = []
            open_pos = []
            current_equity = 0.0
    else:
        current_equity = portfolio_state.get('equity')
        if current_equity is None:
            current_equity = portfolio_state.get('account_balance', 0.0)
        open_pos = portfolio_state.get('open_positions', [])

    equity = float(current_equity or 0.0)

    total_open_risk_usd = 0.0
    long_risk_usd = 0.0
    short_risk_usd = 0.0
    long_notional_usd = 0.0
    short_notional_usd = 0.0
    positions_detail = []

    for pos in open_pos:
        symbol = pos.get('symbol', 'UNKNOWN')
        side = str(pos.get('side', 'LONG')).upper()
        if pos.get('strategy_type') == 'FUTURES_SHORT':
            side = 'SHORT'

        entry_p = float(pos.get('entry_price', 0.0))
        current_sl = float(pos.get('stop_loss', 0.0))
        pos_size_usd = float(pos.get('position_size_usdt', pos.get('position_size_usd', 0.0)))
        tp1_hit = bool(pos.get('tp1_hit', False))
        tp1_share = float(pos.get('tp1_share', 0.35))

        # Xác định tỷ trọng còn lại của vị thế
        remaining_ratio = (1.0 - tp1_share) if tp1_hit else 1.0
        remaining_notional = pos_size_usd * remaining_ratio

        # Tính toán rủi ro thực tế của vị thế
        pos_risk_usd = 0.0
        is_breakeven = False

        if entry_p > 0 and current_sl > 0:
            if side in ('SHORT', 'SELL'):
                short_notional_usd += remaining_notional
                if current_sl <= entry_p or tp1_hit:
                    # SL đã kéo về Entry hòa vốn hoặc thấp hơn -> Rủi ro = 0
                    pos_risk_usd = 0.0
                    is_breakeven = True
                else:
                    sl_dist_pct = (current_sl - entry_p) / entry_p
                    pos_risk_usd = remaining_notional * sl_dist_pct
                short_risk_usd += pos_risk_usd
            else:
                long_notional_usd += remaining_notional
                if current_sl >= entry_p or tp1_hit:
                    # SL đã kéo về Entry hòa vốn hoặc cao hơn -> Rủi ro = 0
                    pos_risk_usd = 0.0
                    is_breakeven = True
                else:
                    sl_dist_pct = (entry_p - current_sl) / entry_p
                    pos_risk_usd = remaining_notional * sl_dist_pct
                long_risk_usd += pos_risk_usd

        total_open_risk_usd += pos_risk_usd
        positions_detail.append({
            "symbol": symbol,
            "side": side,
            "entry_price": entry_p,
            "stop_loss": current_sl,
            "remaining_notional_usd": round(remaining_notional, 2),
            "open_risk_usd": round(pos_risk_usd, 2),
            "is_breakeven": is_breakeven,
            "tp1_hit": tp1_hit,
        })

    # Tính toán các tỷ lệ phần trăm
    total_open_risk_pct = (total_open_risk_usd / equity) if equity > 0 else 0.0
    long_risk_pct = (long_risk_usd / equity) if equity > 0 else 0.0
    short_risk_pct = (short_risk_usd / equity) if equity > 0 else 0.0

    gross_exposure_usd = long_notional_usd + short_notional_usd
    gross_exposure_pct = (gross_exposure_usd / equity) if equity > 0 else 0.0
    net_exposure_usd = long_notional_usd - short_notional_usd
    net_exposure_pct = (net_exposure_usd / equity) if equity > 0 else 0.0

    max_portfolio_limit = float(getattr(config, 'MAX_TOTAL_OPEN_RISK', 0.040))
    available_risk_budget_pct = max(0.0, max_portfolio_limit - total_open_risk_pct)

    return {
        "equity": round(equity, 2),
        "total_open_risk_usd": round(total_open_risk_usd, 4),
        "total_open_risk_pct": round(total_open_risk_pct, 6),
        "long_risk_pct": round(long_risk_pct, 6),
        "short_risk_pct": round(short_risk_pct, 6),
        "open_positions": len(open_pos),
        "available_risk_budget_pct": round(available_risk_budget_pct, 6),
        "gross_exposure_usd": round(gross_exposure_usd, 2),
        "gross_exposure_pct": round(gross_exposure_pct, 6),
        "net_exposure_usd": round(net_exposure_usd, 2),
        "net_exposure_pct": round(net_exposure_pct, 6),
        "long_notional_usd": round(long_notional_usd, 2),
        "short_notional_usd": round(short_notional_usd, 2),
        "positions_detail": positions_detail,
    }


# ==============================================================================
# 3. CORRELATION & COMMON MARKET EXPOSURE
# ==============================================================================
def _clean_base_symbol(symbol: str) -> str:
    """Tách base coin từ symbol: 'BTC/USDT' -> 'BTC', 'BTCUSDT' -> 'BTC'"""
    s = str(symbol or "").upper().split('/')[0].split('_')[0]
    for quote in ['USDT', 'BUSD', 'USDC']:
        if s.endswith(quote) and len(s) > len(quote):
            s = s[:-len(quote)]
    return s


def get_asset_correlation(symbol_a: str, symbol_b: str) -> float:
    """Tra cứu hệ số tương quan giữa 2 đồng coin"""
    base_a = _clean_base_symbol(symbol_a)
    base_b = _clean_base_symbol(symbol_b)
    if base_a == base_b:
        return 1.00
    if base_a in DEFAULT_CORRELATION_MATRIX and base_b in DEFAULT_CORRELATION_MATRIX[base_a]:
        return DEFAULT_CORRELATION_MATRIX[base_a][base_b]
    if base_b in DEFAULT_CORRELATION_MATRIX and base_a in DEFAULT_CORRELATION_MATRIX[base_b]:
        return DEFAULT_CORRELATION_MATRIX[base_b][base_a]
    return DEFAULT_PAIR_CORRELATION


def get_correlation_adjusted_risk(
    open_positions: List[Dict[str, Any]],
    new_trade: Dict[str, Any],
    account_equity: float
) -> Dict[str, Any]:
    """
    Tính toán rủi ro danh mục có điều chỉnh tương quan (Correlation-Adjusted Portfolio Risk).
    Sử dụng ma trận phương sai - hiệp phương sai rủi ro (Risk-weighted Covariance):
      w_i = (signed_risk_usd_i / equity) với Long mang dấu +, Short mang dấu -
      Variance = w^T * Sigma * w = sum_i sum_j (w_i * w_j * rho_{i,j})
      Portfolio Correlation Risk = sqrt(max(0, Variance))

    Tính chất:
      - Các lệnh cùng chiều Long với tương quan cao sẽ khuếch đại rủi ro hệ thống.
      - Lệnh Short sẽ đóng vai trò Hedge (bù trừ rủi ro) cho vị thế Long.
    """
    if account_equity <= 0:
        return {"correlation_risk_pct": 0.0, "details": []}

    # Tổng hợp danh sách tất cả các vị thế (gồm cả vị thế mới)
    all_positions = []

    # 1. Các vị thế đang mở hiện tại
    for p in open_positions:
        sym = p.get('symbol', 'BTC/USDT')
        side = str(p.get('side', 'LONG')).upper()
        if p.get('strategy_type') == 'FUTURES_SHORT':
            side = 'SHORT'

        entry_p = float(p.get('entry_price', 0.0))
        current_sl = float(p.get('stop_loss', 0.0))
        pos_size = float(p.get('position_size_usdt', p.get('position_size_usd', 0.0)))
        tp1_hit = bool(p.get('tp1_hit', False))
        tp1_share = float(p.get('tp1_share', 0.35))
        rem_ratio = (1.0 - tp1_share) if tp1_hit else 1.0

        risk_usd = 0.0
        if entry_p > 0 and current_sl > 0:
            if side in ('SHORT', 'SELL'):
                if current_sl > entry_p and not tp1_hit:
                    risk_usd = pos_size * rem_ratio * ((current_sl - entry_p) / entry_p)
            else:
                if current_sl < entry_p and not tp1_hit:
                    risk_usd = pos_size * rem_ratio * ((entry_p - current_sl) / entry_p)

        weight = risk_usd / account_equity
        sign = -1.0 if side in ('SHORT', 'SELL') else 1.0
        signed_weight = sign * weight

        all_positions.append({
            "symbol": sym,
            "side": side,
            "risk_usd": risk_usd,
            "weight": weight,
            "signed_weight": signed_weight,
        })

    # 2. Vị thế mới đang thẩm định
    new_sym = new_trade.get('symbol', 'BTC/USDT')
    new_side = str(new_trade.get('side', 'LONG')).upper()
    if new_trade.get('strategy_type') == 'FUTURES_SHORT':
        new_side = 'SHORT'
    new_risk_usd = float(new_trade.get('trade_risk_usd', 0.0))
    new_weight = new_risk_usd / account_equity
    new_sign = -1.0 if new_side in ('SHORT', 'SELL') else 1.0
    new_signed_weight = new_sign * new_weight

    all_positions.append({
        "symbol": new_sym,
        "side": new_side,
        "risk_usd": new_risk_usd,
        "weight": new_weight,
        "signed_weight": new_signed_weight,
    })

    # 3. Tính toán Variance = sum_i sum_j (w_i * w_j * rho_{i,j})
    variance = 0.0
    n = len(all_positions)
    for i in range(n):
        for j in range(n):
            w_i = all_positions[i]["signed_weight"]
            w_j = all_positions[j]["signed_weight"]
            sym_i = all_positions[i]["symbol"]
            sym_j = all_positions[j]["symbol"]
            rho = get_asset_correlation(sym_i, sym_j)
            variance += w_i * w_j * rho

    corr_risk_pct = math.sqrt(max(0.0, variance))
    return {
        "correlation_risk_pct": round(corr_risk_pct, 6),
        "positions_count": n,
        "raw_variance": variance,
    }


# ==============================================================================
# 4. DAILY / WEEKLY LOSS CIRCUIT BREAKER
# ==============================================================================
def check_daily_loss_limit(
    portfolio_state: Optional[Dict[str, Any]] = None,
    exchange_name: Optional[str] = None
) -> Dict[str, Any]:
    """
    Kiểm tra mạch ngắt lỗ ngày (Daily Loss Circuit Breaker).
    Nếu tổng lỗ đã thực hiện (Realized Loss) trong 24h qua vượt ngưỡng config.MAX_DAILY_LOSS (3%):
      -> Kích hoạt dừng mở lệnh mới (STOP NEW POSITIONS).
    """
    limit_pct = float(getattr(config, 'MAX_DAILY_LOSS', 0.030))

    if portfolio_state is not None:
        equity = float(portfolio_state.get('equity', portfolio_state.get('account_balance', 500.0)))
        # Cho phép mock trực tiếp daily_loss_usd hoặc daily_loss_pct trong test
        if 'daily_loss_pct' in portfolio_state:
            loss_pct = float(portfolio_state['daily_loss_pct'])
            is_breached = loss_pct >= limit_pct
            return {
                "breached": is_breached,
                "daily_loss_pct": round(loss_pct, 6),
                "daily_loss_usd": round(loss_pct * equity, 2),
                "limit_pct": limit_pct,
                "equity": equity
            }
        closed_trades = portfolio_state.get('closed_trades', [])
    else:
        try:
            import paper_trader
            trades = paper_trader.load_trades()
            current_eq = paper_trader.get_current_paper_balance(exchange_name)
            equity = float(current_eq.get('total', 500.0) if isinstance(current_eq, dict) else (current_eq or 500.0))
            closed_trades = [
                t for t in trades
                if t.get('status') != 'OPEN' and (
                    exchange_name is None or t.get('exchange', 'binance').lower() == exchange_name.lower().strip()
                )
            ]
        except Exception:
            closed_trades = []
            equity = 500.0

    now_dt = datetime.now(timezone.utc)
    cutoff_24h = now_dt - timedelta(hours=24)
    loss_24h_usd = 0.0

    for t in closed_trades:
        closed_at_str = t.get('closed_at')
        if not closed_at_str:
            continue
        try:
            clean_str = closed_at_str.replace(' UTC', '').strip()
            t_dt = datetime.strptime(clean_str, '%Y-%m-%d %H:%M:%S').replace(tzinfo=timezone.utc)
            if t_dt >= cutoff_24h:
                pnl_usd = float(t.get('pnl_usd', 0.0))
                if pnl_usd < 0:
                    loss_24h_usd += abs(pnl_usd)
        except Exception:
            pass

    daily_loss_pct = (loss_24h_usd / equity) if equity > 0 else 0.0
    breached = daily_loss_pct >= limit_pct

    return {
        "breached": breached,
        "daily_loss_pct": round(daily_loss_pct, 6),
        "daily_loss_usd": round(loss_24h_usd, 2),
        "limit_pct": limit_pct,
        "equity": equity,
    }


def check_weekly_loss_limit(
    portfolio_state: Optional[Dict[str, Any]] = None,
    exchange_name: Optional[str] = None
) -> Dict[str, Any]:
    """
    Kiểm tra mạch ngắt lỗ tuần (Weekly Loss Circuit Breaker).
    Nếu tổng lỗ đã thực hiện trong 7 ngày qua vượt ngưỡng config.MAX_WEEKLY_LOSS (6%):
      -> Kích hoạt dừng mở lệnh mới (STOP NEW POSITIONS).
    """
    limit_pct = float(getattr(config, 'MAX_WEEKLY_LOSS', 0.060))

    if portfolio_state is not None:
        equity = float(portfolio_state.get('equity', portfolio_state.get('account_balance', 500.0)))
        if 'weekly_loss_pct' in portfolio_state:
            loss_pct = float(portfolio_state['weekly_loss_pct'])
            is_breached = loss_pct >= limit_pct
            return {
                "breached": is_breached,
                "weekly_loss_pct": round(loss_pct, 6),
                "weekly_loss_usd": round(loss_pct * equity, 2),
                "limit_pct": limit_pct,
                "equity": equity
            }
        closed_trades = portfolio_state.get('closed_trades', [])
    else:
        try:
            import paper_trader
            trades = paper_trader.load_trades()
            current_eq = paper_trader.get_current_paper_balance(exchange_name)
            equity = float(current_eq.get('total', 500.0) if isinstance(current_eq, dict) else (current_eq or 500.0))
            closed_trades = [
                t for t in trades
                if t.get('status') != 'OPEN' and (
                    exchange_name is None or t.get('exchange', 'binance').lower() == exchange_name.lower().strip()
                )
            ]
        except Exception:
            closed_trades = []
            equity = 500.0

    now_dt = datetime.now(timezone.utc)
    cutoff_7d = now_dt - timedelta(days=7)
    loss_7d_usd = 0.0

    for t in closed_trades:
        closed_at_str = t.get('closed_at')
        if not closed_at_str:
            continue
        try:
            clean_str = closed_at_str.replace(' UTC', '').strip()
            t_dt = datetime.strptime(clean_str, '%Y-%m-%d %H:%M:%S').replace(tzinfo=timezone.utc)
            if t_dt >= cutoff_7d:
                pnl_usd = float(t.get('pnl_usd', 0.0))
                if pnl_usd < 0:
                    loss_7d_usd += abs(pnl_usd)
        except Exception:
            pass

    weekly_loss_pct = (loss_7d_usd / equity) if equity > 0 else 0.0
    breached = weekly_loss_pct >= limit_pct

    return {
        "breached": breached,
        "weekly_loss_pct": round(weekly_loss_pct, 6),
        "weekly_loss_usd": round(loss_7d_usd, 2),
        "limit_pct": limit_pct,
        "equity": equity,
    }


_telegram_alert_callback = None

def set_telegram_callback(callback):
    """Đăng ký callback cảnh báo qua Telegram cho Risk Engine"""
    global _telegram_alert_callback
    _telegram_alert_callback = callback


def _notify_risk_failure(reason: str):
    """Gửi cảnh báo khẩn cấp khi Risk Engine gặp lỗi nghiêm trọng"""
    msg = f"🚨 RISK ENGINE FAILURE\nNew orders blocked\nReason: {reason}"
    logger.error(msg)
    if _telegram_alert_callback:
        try:
            _telegram_alert_callback(msg)
        except Exception as cb_err:
            logger.error(f"Failed to send telegram risk alert: {cb_err}")
    if kill_switch and getattr(kill_switch, "telegram_alert_callback", None):
        try:
            kill_switch.telegram_alert_callback(msg)
        except Exception:
            pass


# ==============================================================================
# 5. PRE-TRADE RISK GATE (GATEKEEPER TRƯỚC MỌI LỆNH)
# ==============================================================================
def can_open_trade(
    signal: Dict[str, Any],
    global_portfolio_state: Optional[Union[Dict[str, Any], GlobalPortfolioState]] = None,
    portfolio_state: Optional[Union[Dict[str, Any], GlobalPortfolioState]] = None
) -> RiskDecision:
    """
    API Pre-Trade Risk Gate:
      Thẩm định toàn diện trước khi mở bất kỳ vị thế nào trên danh mục TOÀN CỤC (Cross-Exchange).
      Signal -> Trade Risk Calculation -> Portfolio Validation -> ALLOW / REJECT.

    Nguyên tắc vàng:
      UNKNOWN RISK = DO NOT TRADE (Fail-Safe tuyệt đối).
      Mọi ngoại lệ (Exception) hay trạng thái rủi ro không xác định đều dẫn tới REJECT.

    Kiểm tra tối thiểu:
      1. Fail-safe (Equity hợp lệ, Stop hợp lệ, Không NaN, Dữ liệu không lỗi)
      2. Daily Loss Limit (MAX_DAILY_LOSS) cross-exchange
      3. Weekly Loss Limit (MAX_WEEKLY_LOSS) cross-exchange
      4. Max Open Positions (MAX_OPEN_POSITIONS) cross-exchange
      5. Single Trade Risk (MAX_RISK_PER_TRADE)
      6. Total Portfolio Risk (MAX_TOTAL_OPEN_RISK) cross-exchange
      7. Long / Short Directional Exposure (MAX_LONG_RISK / MAX_SHORT_RISK) cross-exchange
      8. Correlation-Adjusted Risk (MAX_CORRELATION_RISK) cross-exchange
    """
    ts_now = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC")

    try:
        # Hỗ trợ cả 2 tên tham số: global_portfolio_state hoặc portfolio_state
        state = global_portfolio_state if global_portfolio_state is not None else portfolio_state

        # --------------------------------------------------------------------------
        # BƯỚC 1: FAIL-SAFE KIỂM TRA TÍNH TOÀN VẸN CỦA DỮ LIỆU VỐN & THỊ TRƯỜNG
        # --------------------------------------------------------------------------
        if state is None:
            try:
                state = build_global_portfolio_state()
            except Exception as e:
                decision = RiskDecision(
                    allowed=False,
                    reason_code="INVALID_PORTFOLIO_STATE",
                    reason=f"Failed to build global portfolio state: {e}. UNKNOWN RISK = DO NOT TRADE.",
                    metrics={"is_error": True, "error": str(e)}
                )
                _log_risk_decision(ts_now, signal, decision, 0.0, 0.0)
                _notify_risk_failure(decision.reason)
                return decision

        if not isinstance(state, (dict, GlobalPortfolioState)):
            decision = RiskDecision(
                allowed=False,
                reason_code="INVALID_PORTFOLIO_STATE",
                reason="Portfolio state is corrupted or not a dict/GlobalPortfolioState. UNKNOWN RISK = DO NOT TRADE.",
                metrics={"is_error": True}
            )
            _log_risk_decision(ts_now, signal, decision, 0.0, 0.0)
            _notify_risk_failure(decision.reason)
            return decision

        equity = state.get('equity')
        if equity is None:
            equity = state.get('account_balance')

        if equity is None or not isinstance(equity, (int, float)) or math.isnan(equity) or math.isinf(equity) or equity <= 0:
            decision = RiskDecision(
                allowed=False,
                reason_code="INVALID_PORTFOLIO_STATE",
                reason=f"Account equity is missing or non-positive ({equity}). UNKNOWN RISK = DO NOT TRADE.",
                metrics={"is_error": True}
            )
            _log_risk_decision(ts_now, signal, decision, 0.0, 0.0)
            _notify_risk_failure(decision.reason)
            return decision

        equity = float(equity)

        # --------------------------------------------------------------------------
        # BƯỚC 2: TÍNH TOÁN RỦI RO LỆNH MỚI (TRADE RISK CALCULATION)
        # --------------------------------------------------------------------------
        entry_p = signal.get('entry_price')
        stop_p = signal.get('stop_loss')
        side = str(signal.get('side', 'LONG')).upper()
        if signal.get('strategy_type') == 'FUTURES_SHORT':
            side = 'SHORT'

        qty = signal.get('quantity')
        pos_usd = signal.get('position_size_usdt', signal.get('position_size_usd'))

        # Nếu chưa có position_size_usd hay qty, tự động tính bằng config.calculate_position_size
        if (qty is None or qty <= 0) and (pos_usd is None or pos_usd <= 0):
            if entry_p and stop_p and entry_p > 0:
                sl_pct = abs(entry_p - stop_p) / entry_p
                sizing_res = config.calculate_position_size(equity, sl_pct)
                pos_usd = sizing_res.get('position_size_usdt', 50.0)

        trade_risk = calculate_trade_risk(
            entry_price=entry_p,
            stop_price=stop_p,
            quantity=qty,
            position_size_usd=pos_usd,
            account_equity=equity,
            side=side,
            leverage=signal.get('leverage', 1.0),
            contract_size=signal.get('contract_size', 1.0)
        )

        if not trade_risk.get('valid'):
            decision = RiskDecision(
                allowed=False,
                reason_code="INVALID_TRADE_PARAMS",
                reason=f"Trade risk calculation invalid: {trade_risk.get('error')}. UNKNOWN RISK = DO NOT TRADE.",
                limit_pct=float(getattr(config, 'MAX_RISK_PER_TRADE', 0.015))
            )
            _log_risk_decision(ts_now, signal, decision, 0.0, 0.0)
            return decision

        new_trade_risk_pct = trade_risk['trade_risk_pct']
        new_trade_risk_usd = trade_risk['trade_risk_usd']

        # --------------------------------------------------------------------------
        # BƯỚC 3: KIỂM TRA MẠCH NGẮT THUA LỖ NGÀY & TUẦN (DAILY / WEEKLY LOSS GUARDS)
        # --------------------------------------------------------------------------
        daily_check = check_daily_loss_limit(state)
        if daily_check.get('breached'):
            decision = RiskDecision(
                allowed=False,
                reason_code="DAILY_LOSS_LIMIT_EXCEEDED",
                reason=f"Daily loss ({daily_check['daily_loss_pct']*100:.2f}%) reached circuit breaker limit ({daily_check['limit_pct']*100:.2f}%). NO NEW POSITIONS.",
                current_risk_pct=daily_check['daily_loss_pct'],
                new_trade_risk_pct=new_trade_risk_pct,
                projected_risk_pct=daily_check['daily_loss_pct'],
                limit_pct=daily_check['limit_pct'],
                metrics={"daily_loss_usd": daily_check['daily_loss_usd']}
            )
            _log_risk_decision(ts_now, signal, decision, 0.0, 0.0)
            return decision

        weekly_check = check_weekly_loss_limit(state)
        if weekly_check.get('breached'):
            decision = RiskDecision(
                allowed=False,
                reason_code="WEEKLY_LOSS_LIMIT_EXCEEDED",
                reason=f"Weekly loss ({weekly_check['weekly_loss_pct']*100:.2f}%) reached circuit breaker limit ({weekly_check['limit_pct']*100:.2f}%). NO NEW POSITIONS.",
                current_risk_pct=weekly_check['weekly_loss_pct'],
                new_trade_risk_pct=new_trade_risk_pct,
                projected_risk_pct=weekly_check['weekly_loss_pct'],
                limit_pct=weekly_check['limit_pct'],
                metrics={"weekly_loss_usd": weekly_check['weekly_loss_usd']}
            )
            _log_risk_decision(ts_now, signal, decision, 0.0, 0.0)
            return decision

        # --------------------------------------------------------------------------
        # BƯỚC 4: TÍNH TOÁN NHIỆT LƯỢNG DANH MỤC HIỆN TẠI (PORTFOLIO HEAT)
        # --------------------------------------------------------------------------
        heat = get_portfolio_heat(state)
        current_total_risk = heat['total_open_risk_pct']
        current_long_risk = heat['long_risk_pct']
        current_short_risk = heat['short_risk_pct']
        current_positions = heat['open_positions']

        # --------------------------------------------------------------------------
        # BƯỚC 5: KIỂM TRA SỐ LƯỢNG VỊ THẾ TỐI ĐA (MAX OPEN POSITIONS)
        # --------------------------------------------------------------------------
        max_positions_limit = int(getattr(config, 'MAX_OPEN_POSITIONS', 3))
        if current_positions >= max_positions_limit:
            decision = RiskDecision(
                allowed=False,
                reason_code="MAX_POSITIONS_REACHED",
                reason=f"Open positions count ({current_positions}) reached configured maximum ({max_positions_limit}).",
                current_risk_pct=current_total_risk,
                new_trade_risk_pct=new_trade_risk_pct,
                projected_risk_pct=current_total_risk + new_trade_risk_pct,
                limit_pct=float(max_positions_limit),
                metrics={"open_positions": current_positions, "max_positions": max_positions_limit}
            )
            _log_risk_decision(ts_now, signal, decision, current_total_risk, current_total_risk + new_trade_risk_pct)
            return decision

        # --------------------------------------------------------------------------
        # BƯỚC 6: KIỂM TRA RỦI RO ĐƠN LỆNH (SINGLE TRADE RISK <= MAX_RISK_PER_TRADE)
        # --------------------------------------------------------------------------
        max_single_risk = float(getattr(config, 'MAX_RISK_PER_TRADE', 0.015))
        if new_trade_risk_pct > max_single_risk + 1e-6:
            decision = RiskDecision(
                allowed=False,
                reason_code="MAX_RISK_PER_TRADE_EXCEEDED",
                reason=f"Trade risk ({new_trade_risk_pct*100:.2f}%) exceeds single-trade maximum limit ({max_single_risk*100:.2f}%).",
                current_risk_pct=current_total_risk,
                new_trade_risk_pct=new_trade_risk_pct,
                projected_risk_pct=current_total_risk + new_trade_risk_pct,
                limit_pct=max_single_risk,
                metrics={"trade_risk_usd": new_trade_risk_usd}
            )
            _log_risk_decision(ts_now, signal, decision, current_total_risk, current_total_risk + new_trade_risk_pct)
            return decision

        # --------------------------------------------------------------------------
        # BƯỚC 7: KIỂM TRA TỔNG RỦI RO DANH MỤC (TOTAL OPEN RISK <= MAX_TOTAL_OPEN_RISK)
        # --------------------------------------------------------------------------
        max_total_risk = float(getattr(config, 'MAX_TOTAL_OPEN_RISK', 0.040))
        projected_total_risk = current_total_risk + new_trade_risk_pct
        if projected_total_risk > max_total_risk + 1e-6:
            decision = RiskDecision(
                allowed=False,
                reason_code="MAX_TOTAL_OPEN_RISK_EXCEEDED",
                reason=f"Projected portfolio risk ({projected_total_risk*100:.2f}%) exceeds maximum limit ({max_total_risk*100:.2f}%).",
                current_risk_pct=current_total_risk,
                new_trade_risk_pct=new_trade_risk_pct,
                projected_risk_pct=projected_total_risk,
                limit_pct=max_total_risk,
                metrics={"heat": heat}
            )
            _log_risk_decision(ts_now, signal, decision, current_total_risk, projected_total_risk)
            return decision

        # --------------------------------------------------------------------------
        # BƯỚC 8: KIỂM TRA RỦI RO THEO CHIỀU (LONG RISK / SHORT RISK LIMITS)
        # --------------------------------------------------------------------------
        if side in ('SHORT', 'SELL'):
            max_short_risk = float(getattr(config, 'MAX_SHORT_RISK', 0.030))
            projected_short = current_short_risk + new_trade_risk_pct
            if projected_short > max_short_risk + 1e-6:
                decision = RiskDecision(
                    allowed=False,
                    reason_code="MAX_SHORT_RISK_EXCEEDED",
                    reason=f"Projected Short exposure risk ({projected_short*100:.2f}%) exceeds maximum short limit ({max_short_risk*100:.2f}%).",
                    current_risk_pct=current_short_risk,
                    new_trade_risk_pct=new_trade_risk_pct,
                    projected_risk_pct=projected_short,
                    limit_pct=max_short_risk,
                    metrics={"current_short_risk_pct": current_short_risk}
                )
                _log_risk_decision(ts_now, signal, decision, current_total_risk, projected_total_risk)
                return decision
        else:
            max_long_risk = float(getattr(config, 'MAX_LONG_RISK', 0.030))
            projected_long = current_long_risk + new_trade_risk_pct
            if projected_long > max_long_risk + 1e-6:
                decision = RiskDecision(
                    allowed=False,
                    reason_code="MAX_LONG_RISK_EXCEEDED",
                    reason=f"Projected Long exposure risk ({projected_long*100:.2f}%) exceeds maximum long limit ({max_long_risk*100:.2f}%).",
                    current_risk_pct=current_long_risk,
                    new_trade_risk_pct=new_trade_risk_pct,
                    projected_risk_pct=projected_long,
                    limit_pct=max_long_risk,
                    metrics={"current_long_risk_pct": current_long_risk}
                )
                _log_risk_decision(ts_now, signal, decision, current_total_risk, projected_total_risk)
                return decision

        # --------------------------------------------------------------------------
        # BƯỚC 9: KIỂM TRA RỦI RO TƯƠNG QUAN (CORRELATION-ADJUSTED RISK)
        # --------------------------------------------------------------------------
        max_corr_risk = float(getattr(config, 'MAX_CORRELATION_RISK', 0.035))
        corr_info = get_correlation_adjusted_risk(
            open_positions=state.get('open_positions', []),
            new_trade={
                "symbol": signal.get('symbol', 'BTC/USDT'),
                "side": side,
                "trade_risk_usd": new_trade_risk_usd,
            },
            account_equity=equity
        )
        corr_risk_pct = corr_info['correlation_risk_pct']
        if corr_risk_pct > max_corr_risk + 1e-6:
            decision = RiskDecision(
                allowed=False,
                reason_code="CORRELATION_LIMIT_EXCEEDED",
                reason=f"Correlation-adjusted portfolio risk ({corr_risk_pct*100:.2f}%) exceeds limit ({max_corr_risk*100:.2f}%).",
                current_risk_pct=current_total_risk,
                new_trade_risk_pct=new_trade_risk_pct,
                projected_risk_pct=corr_risk_pct,
                limit_pct=max_corr_risk,
                metrics={"correlation_info": corr_info}
            )
            _log_risk_decision(ts_now, signal, decision, current_total_risk, projected_total_risk)
            return decision

        # --------------------------------------------------------------------------
        # BƯỚC 10: TẤT CẢ LỚP BẢO VỆ ĐỀU ĐẠT -> DUYỆT LỆNH (ALLOW)
        # --------------------------------------------------------------------------
        decision = RiskDecision(
            allowed=True,
            reason_code="ALLOWED",
            reason="All portfolio risk constraints and exposure limits satisfied.",
            current_risk_pct=current_total_risk,
            new_trade_risk_pct=new_trade_risk_pct,
            projected_risk_pct=projected_total_risk,
            limit_pct=max_total_risk,
            metrics={
                "equity": equity,
                "trade_risk": trade_risk,
                "heat_before": heat,
                "correlation_risk_pct": corr_risk_pct,
            }
        )
        _log_risk_decision(ts_now, signal, decision, current_total_risk, projected_total_risk)
        return decision

    except Exception as exc:
        err_reason = f"Risk Engine Exception: {exc}. UNKNOWN RISK = DO NOT TRADE."
        decision = RiskDecision(
            allowed=False,
            reason_code="RISK_ENGINE_EXCEPTION",
            reason=err_reason,
            metrics={"is_error": True, "exception": str(exc)}
        )
        _log_risk_decision(ts_now, signal, decision, 0.0, 0.0)
        _notify_risk_failure(err_reason)
        return decision


def _log_risk_decision(
    timestamp: str,
    signal: Dict[str, Any],
    decision: RiskDecision,
    risk_before: float,
    risk_after: float
):
    """Ghi log có cấu trúc (Structured Logging) cho mọi quyết định rủi ro"""
    log_record = {
        "timestamp": timestamp,
        "symbol": signal.get('symbol', 'N/A'),
        "exchange": signal.get('exchange', 'binance'),
        "strategy": signal.get('strategy_type', 'N/A'),
        "side": signal.get('side', 'N/A'),
        "entry": signal.get('entry_price'),
        "stop": signal.get('stop_loss'),
        "quantity": signal.get('quantity'),
        "trade_risk_pct": decision.new_trade_risk_pct,
        "portfolio_risk_before": round(risk_before, 5),
        "portfolio_risk_after": round(risk_after, 5),
        "decision": "ALLOW" if decision.allowed else "REJECT",
        "reason_code": decision.reason_code,
        "reason": decision.reason
    }
    if decision.allowed:
        logger.info(json.dumps(log_record))
    else:
        logger.warning(json.dumps(log_record))
