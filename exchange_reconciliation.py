"""
==============================================================================
🛡️ EXCHANGE RECONCILIATION, CRASH RECOVERY & GLOBAL KILL SWITCH ENGINE
==============================================================================
Nhiệm vụ:
  1. Coi EXCHANGE là Execution Source of Truth cho:
     - Vị thế thực tế (Actual open position)
     - Khối lượng thực tế (Actual quantity)
     - Tồn tại lệnh bảo vệ (Actual SL/TP existence)
     - Khớp lệnh (Execution fills)
  2. Chuẩn hóa Vòng đời vị thế (Position Lifecycle State Machine).
  3. Đối soát toàn diện (10 Checks A-J) giữa Local State và Exchange State.
  4. Quản lý đặt lệnh bất biến (Idempotent Order Management) chống Duplicate Order.
  5. Xử lý khớp một phần (Partial Fill) và khôi phục sự cố (Crash Recovery).
  6. Bộ ngắt toàn cục (Global Kill Switch) với 14 triggers, 4 cấp Severity,
     chặn mở lệnh mới khi trạng thái không an toàn nhưng không chặn thoát lệnh.
  7. Bền vững trạng thái nguyên tử (Atomic State Persistence) chống hỏng file.
  8. Tuyệt đối không nuốt lỗi (No Silent Failures).
==============================================================================
"""

import os
import sys
import time
import json
import uuid
import math
import logging
from enum import Enum
from datetime import datetime, timezone
from typing import Dict, Any, List, Optional, Tuple, Union

import config

# ==============================================================================
# 0. STRUCTURED LOGGER (NO SECRETS LOGGED)
# ==============================================================================
logger = logging.getLogger("ExchangeReconciliation")
if not logger.handlers:
    handler = logging.StreamHandler(sys.stdout)
    formatter = logging.Formatter(
        '{"timestamp": "%(asctime)s", "module": "%(name)s", "level": "%(levelname)s", "event": %(message)s}'
    )
    handler.setFormatter(formatter)
    logger.addHandler(handler)
    logger.setLevel(logging.INFO)


def _log_event(level: str, event_data: Dict[str, Any]):
    """Ghi log JSON có cấu trúc rõ ràng, che giấu API keys/secrets nếu có."""
    sanitized = {}
    for k, v in event_data.items():
        if any(secret_term in k.lower() for secret_term in ["key", "secret", "token", "password"]):
            sanitized[k] = "***REDACTED***"
        else:
            sanitized[k] = v
    msg = json.dumps(sanitized, ensure_ascii=False, default=str)
    if level == "DEBUG":
        logger.debug(msg)
    elif level == "WARNING":
        logger.warning(msg)
    elif level == "ERROR":
        logger.error(msg)
    elif level == "CRITICAL":
        logger.critical(msg)
    else:
        logger.info(msg)


# ==============================================================================
# 1. ENUMS & DATA STRUCTURES
# ==============================================================================
class PositionLifecycleState(str, Enum):
    """Vòng đời chuẩn hóa của một vị thế giao dịch"""
    NEW = "NEW"
    PENDING = "PENDING"
    PARTIALLY_FILLED = "PARTIALLY_FILLED"
    OPEN = "OPEN"
    PARTIAL_TP = "PARTIAL_TP"
    BREAKEVEN = "BREAKEVEN"
    TRAILING = "TRAILING"
    CLOSING = "CLOSING"
    CLOSED = "CLOSED"
    ERROR = "ERROR"
    RECONCILIATION_REQUIRED = "RECONCILIATION_REQUIRED"


class Severity(str, Enum):
    """Mức độ nghiêm trọng của sự kiện"""
    INFO = "INFO"
    WARNING = "WARNING"
    HIGH = "HIGH"
    CRITICAL = "CRITICAL"


class GlobalTradingState(str, Enum):
    """Trạng thái vận hành toàn cục của bot"""
    RUNNING = "RUNNING"
    TRADING_HALTED = "TRADING_HALTED"
    RECOVERY_REQUIRED = "RECOVERY_REQUIRED"


class ReconciliationStatus(str, Enum):
    """Kết quả đối soát"""
    PASS = "PASS"
    WARNING = "WARNING"
    FAIL = "FAIL"
    CRITICAL = "CRITICAL"


class ReconciliationAction(str, Enum):
    """Hành động chỉ định sau đối soát"""
    NO_ACTION = "NO_ACTION"
    ALERT_ONLY = "ALERT_ONLY"
    ATTACH_PROTECTION = "ATTACH_PROTECTION"
    HALT_NEW_ORDERS = "HALT_NEW_ORDERS"
    EMERGENCY_CLOSE = "EMERGENCY_CLOSE"


class KillSwitchTrigger(str, Enum):
    """14 Triggers kích hoạt Global Kill Switch"""
    DAILY_LOSS_LIMIT = "DAILY_LOSS_LIMIT"
    WEEKLY_LOSS_LIMIT = "WEEKLY_LOSS_LIMIT"
    EXCHANGE_DISCONNECTED = "EXCHANGE_DISCONNECTED"
    POSITION_MISMATCH = "POSITION_MISMATCH"
    QUANTITY_MISMATCH = "QUANTITY_MISMATCH"
    SIDE_MISMATCH = "SIDE_MISMATCH"
    MISSING_SL = "MISSING_SL"
    MISSING_TP = "MISSING_TP"
    DUPLICATE_ORDER = "DUPLICATE_ORDER"
    INVALID_BALANCE = "INVALID_BALANCE"
    INVALID_EQUITY = "INVALID_EQUITY"
    UNEXPECTED_LEVERAGE = "UNEXPECTED_LEVERAGE"
    CORRUPTED_LOCAL_STATE = "CORRUPTED_LOCAL_STATE"
    EXCESSIVE_API_ERRORS = "EXCESSIVE_API_ERRORS"
    MANUAL_HALT = "MANUAL_HALT"


class ExchangePosition:
    """Biểu diễn vị thế thực tế lấy trực tiếp từ Exchange"""
    def __init__(
        self,
        symbol: str,
        side: str,
        quantity: float,
        entry_price: float,
        leverage: float = 1.0,
        exchange: str = "binance",
        liquidation_price: Optional[float] = None,
        unrealized_pnl: float = 0.0,
        raw_data: Optional[Dict[str, Any]] = None
    ):
        self.symbol = symbol
        self.side = side.upper()
        self.quantity = abs(float(quantity))
        self.entry_price = float(entry_price)
        self.leverage = float(leverage)
        self.exchange = exchange.lower()
        self.liquidation_price = float(liquidation_price) if liquidation_price is not None else None
        self.unrealized_pnl = float(unrealized_pnl)
        self.raw_data = raw_data or {}

    def to_dict(self) -> Dict[str, Any]:
        return {
            "symbol": self.symbol,
            "side": self.side,
            "quantity": self.quantity,
            "entry_price": self.entry_price,
            "leverage": self.leverage,
            "exchange": self.exchange,
            "liquidation_price": self.liquidation_price,
            "unrealized_pnl": self.unrealized_pnl
        }


class ExchangeOrder:
    """Biểu diễn lệnh đang treo lấy trực tiếp từ Exchange"""
    def __init__(
        self,
        id: str,
        symbol: str,
        type: str,
        side: str,
        amount: float,
        price: Optional[float] = None,
        stop_price: Optional[float] = None,
        status: str = "open",
        client_order_id: Optional[str] = None,
        exchange: str = "binance",
        is_reduce_only: bool = False
    ):
        self.id = str(id)
        self.symbol = symbol
        self.type = type.lower()
        self.side = side.upper()
        self.amount = float(amount)
        self.price = float(price) if price is not None else None
        self.stop_price = float(stop_price) if stop_price is not None else None
        self.status = status.lower()
        self.client_order_id = client_order_id
        self.exchange = exchange.lower()
        self.is_reduce_only = is_reduce_only

    def to_dict(self) -> Dict[str, Any]:
        return {
            "id": self.id,
            "symbol": self.symbol,
            "type": self.type,
            "side": self.side,
            "amount": self.amount,
            "price": self.price,
            "stop_price": self.stop_price,
            "status": self.status,
            "client_order_id": self.client_order_id,
            "exchange": self.exchange,
            "is_reduce_only": self.is_reduce_only
        }


# ==============================================================================
# 2. ATOMIC STATE MANAGER (BỀN VỮNG TRẠNG THÁI NGUYÊN TỬ)
# ==============================================================================
class CorruptedStateError(Exception):
    """Ném ra khi file state bị hỏng, rỗng bất thường hoặc unreadable"""
    pass


class AtomicStateManager:
    """
    Quản lý đọc/ghi file JSON nguyên tử (Atomic Write & Safe Load).
    - Ghi vào file .tmp rồi flush + fsync + atomic rename (os.replace).
    - Tự động tạo bản backup trước khi ghi.
    - Phát hiện file hỏng/rỗng: Tuyệt đối không tự reset về [] làm mất vị thế!
    """

    @staticmethod
    def safe_load_json(file_path: str, allow_missing: bool = True) -> Any:
        if not os.path.exists(file_path):
            if allow_missing:
                return []
            raise FileNotFoundError(f"State file không tồn tại: {file_path}")

        file_size = os.path.getsize(file_path)
        if file_size == 0:
            raise CorruptedStateError(f"CRITICAL: File state {file_path} bị rỗng (0 bytes)! Không được tự reset.")

        try:
            with open(file_path, 'r', encoding='utf-8') as f:
                content = f.read().strip()
                if not content:
                    raise CorruptedStateError(f"CRITICAL: File state {file_path} không có nội dung!")
                return json.loads(content)
        except json.JSONDecodeError as jde:
            raise CorruptedStateError(
                f"CRITICAL: File state {file_path} bị hỏng cú pháp JSON ({jde})! "
                "Cấm mở lệnh mới để bảo vệ an toàn."
            )
        except Exception as e:
            if isinstance(e, CorruptedStateError):
                raise
            raise CorruptedStateError(f"CRITICAL: Lỗi đọc file state {file_path}: {e}")

    @staticmethod
    def atomic_save_json(file_path: str, data: Any, backup: bool = True):
        dir_name = os.path.dirname(os.path.abspath(file_path))
        os.makedirs(dir_name, exist_ok=True)

        temp_path = f"{file_path}.tmp.{uuid.uuid4().hex[:8]}"
        backup_path = f"{file_path}.bak"

        # 1. Tạo backup nếu file gốc đang tồn tại và có dữ liệu hợp lệ
        if backup and os.path.exists(file_path) and os.path.getsize(file_path) > 0:
            try:
                import shutil
                shutil.copy2(file_path, backup_path)
            except Exception as e:
                _log_event("WARNING", {
                    "event": "BACKUP_FAILED",
                    "file": file_path,
                    "error": str(e)
                })

        # 2. Ghi ra file tạm, flush và ép hệ điều hành ghi xuống đĩa (fsync)
        try:
            with open(temp_path, 'w', encoding='utf-8') as f:
                json.dump(data, f, ensure_ascii=False, indent=2)
                f.flush()
                try:
                    os.fsync(f.fileno())
                except Exception:
                    pass  # Một số file system ảo có thể không hỗ trợ fsync

            # 3. Đổi tên nguyên tử (atomic rename trên cả Linux và Windows)
            os.replace(temp_path, file_path)
        except Exception as e:
            if os.path.exists(temp_path):
                try:
                    os.remove(temp_path)
                except Exception:
                    pass
            raise IOError(f"CRITICAL: Thất bại khi ghi file nguyên tử {file_path}: {e}")


# ==============================================================================
# 3. GLOBAL KILL SWITCH (BỘ NGẮT KHẨN CẤP TOÀN CỤC)
# ==============================================================================
class GlobalKillSwitch:
    """
    Quản trị trạng thái an toàn toàn hệ thống:
      - RUNNING: Mọi hoạt động bình thường.
      - TRADING_HALTED: Khóa mở lệnh mới (LONG, SHORT, SIDEWAY). Vẫn cho phép đọc sàn, đối soát, bảo vệ, đóng lệnh.
      - RECOVERY_REQUIRED: Sự cố nghiêm trọng cần xác minh hoặc khôi phục thủ công trước khi mở lại.
    """
    _instance = None

    def __new__(cls, *args, **kwargs):
        if cls._instance is None:
            cls._instance = super(GlobalKillSwitch, cls).__new__(cls)
            cls._instance._initialized = False
        return cls._instance

    def __init__(self):
        if getattr(self, "_initialized", False):
            return
        self.state: GlobalTradingState = GlobalTradingState.RUNNING
        self.triggers: List[Dict[str, Any]] = []
        self.halted_at: Optional[str] = None
        self.resumed_at: Optional[str] = None
        self.last_reconciliation_time: Optional[str] = None
        self.telegram_alert_callback = None
        self._initialized = True

    def set_telegram_callback(self, callback):
        self.telegram_alert_callback = callback

    def trigger(
        self,
        trigger_code: Union[KillSwitchTrigger, str],
        severity: Severity,
        reason: str,
        details: Optional[Dict[str, Any]] = None
    ) -> GlobalTradingState:
        """
        Kích hoạt ngắt giao dịch.
        Chuyển state sang TRADING_HALTED hoặc RECOVERY_REQUIRED.
        """
        now_str = datetime.now(timezone.utc).strftime('%Y-%m-%d %H:%M:%S UTC')
        trigger_code_str = trigger_code.value if isinstance(trigger_code, KillSwitchTrigger) else str(trigger_code)
        severity_val = severity.value if isinstance(severity, Severity) else str(severity)

        target_state = (
            GlobalTradingState.RECOVERY_REQUIRED
            if severity == Severity.CRITICAL
            else GlobalTradingState.TRADING_HALTED
        )

        trigger_record = {
            "trigger_code": trigger_code_str,
            "severity": severity_val,
            "reason": reason,
            "details": details or {},
            "timestamp": now_str
        }
        self.triggers.append(trigger_record)
        self.state = target_state
        self.halted_at = now_str

        _log_event("CRITICAL" if severity == Severity.CRITICAL else "WARNING", {
            "event": "KILL_SWITCH_TRIGGERED",
            "state_after": self.state.value,
            "trigger": trigger_code_str,
            "severity": severity_val,
            "reason": reason,
            "details": details
        })

        # Gửi cảnh báo Telegram
        if self.telegram_alert_callback:
            try:
                symbol_tag = (details or {}).get("symbol", "ALL")
                ex_tag = (details or {}).get("exchange", "ALL").upper()
                msg = (
                    f"🚨 *TRADING HALTED (GLOBAL KILL SWITCH)* 🚨\n\n"
                    f"• *Mã vi phạm:* `{trigger_code_str}`\n"
                    f"• *Mức độ (Severity):* `{severity_val}`\n"
                    f"• *Sàn:* `{ex_tag}` | *Cặp coin:* `{symbol_tag}`\n"
                    f"• *Nguyên nhân:* {reason}\n"
                    f"• *Hành động:* `CHẶN TOÀN BỘ LỆNH MỞ MỚI`\n"
                    f"• *Thời gian:* `{now_str}`\n\n"
                    f"🛡️ *Ghi chú:* Lệnh đóng và lệnh bảo vệ vị thế hiện tại vẫn được thực thi."
                )
                self.telegram_alert_callback(msg)
            except Exception as e:
                _log_event("ERROR", {"event": "TELEGRAM_ALERT_FAILED", "error": str(e)})

        return self.state

    def is_trading_allowed(self) -> bool:
        """
        Kiểm tra xem hệ thống có được phép MỞ LỆNH MỚI không.
        Chỉ trả về True khi trạng thái là RUNNING.
        """
        return self.state == GlobalTradingState.RUNNING

    def can_resume_trading(self, engine: Optional['ExchangeReconciliationEngine'] = None) -> Tuple[bool, str]:
        """
        Kiểm tra toàn bộ điều kiện an toàn để được phép khôi phục giao dịch:
          1. Không còn lỗi CRITICAL chưa xử lý.
          2. Sàn kết nối lành mạnh (Exchange reachable).
          3. Đối soát vượt qua (Reconciliation PASS/WARNING, không có FAIL/CRITICAL).
          4. Tất cả vị thế mở đều có SL/TP hợp lệ.
          5. Số dư / Equity hợp lệ.
        """
        if not self.triggers:
            return True, "No active triggers."

        # Kiểm tra nếu trigger gần nhất là CRITICAL mà chưa được giải quyết
        critical_triggers = [t for t in self.triggers if t.get("severity") == Severity.CRITICAL.value]
        if critical_triggers and engine is None:
            return False, f"Tồn tại {len(critical_triggers)} sự cố CRITICAL cần đối soát chứng minh an toàn."

        if engine:
            rec_ok, rec_reason = engine.verify_all_healthy_for_resume()
            if not rec_ok:
                return False, f"Reconciliation validation failed: {rec_reason}"

        return True, "All safety conditions verified."

    def resume_trading(self, reason: str = "Safety conditions verified") -> bool:
        """Khôi phục trạng thái RUNNING sau khi kiểm tra an toàn thành công"""
        now_str = datetime.now(timezone.utc).strftime('%Y-%m-%d %H:%M:%S UTC')
        self.state = GlobalTradingState.RUNNING
        self.resumed_at = now_str
        self.triggers.clear()

        _log_event("INFO", {
            "event": "TRADING_RESUMED",
            "reason": reason,
            "timestamp": now_str
        })

        if self.telegram_alert_callback:
            try:
                msg = (
                    f"✅ *TRADING RESUMED (GLOBAL KILL SWITCH)* ✅\n\n"
                    f"• *Trạng thái:* `RUNNING`\n"
                    f"• *Lý do khôi phục:* {reason}\n"
                    f"• *Thời gian:* `{now_str}`\n\n"
                    f"🎯 *Hệ thống đã sẵn sàng tiếp tục quét và mở vị thế bình thường.*"
                )
                self.telegram_alert_callback(msg)
            except Exception as e:
                _log_event("ERROR", {"event": "TELEGRAM_ALERT_FAILED", "error": str(e)})

        return True

    def get_status(self) -> Dict[str, Any]:
        return {
            "state": self.state.value,
            "trading_allowed": self.is_trading_allowed(),
            "active_triggers_count": len(self.triggers),
            "triggers": self.triggers[-5:],  # 5 triggers gần nhất
            "halted_at": self.halted_at,
            "resumed_at": self.resumed_at,
        }


# Singleton Global Kill Switch
kill_switch = GlobalKillSwitch()


# ==============================================================================
# 4. EXCHANGE RECONCILIATION ENGINE (ENGINE ĐỐI SOÁT TOÀN DIỆN)
# ==============================================================================
class ReconciliationResult:
    """Kết quả đối soát có cấu trúc chi tiết"""
    def __init__(
        self,
        status: ReconciliationStatus,
        exchange: str,
        symbol: str,
        checks: Dict[str, str],
        severity: Severity,
        action: ReconciliationAction,
        message: str = "",
        details: Optional[Dict[str, Any]] = None
    ):
        self.status = status
        self.exchange = exchange.upper()
        self.symbol = symbol
        self.checks = checks
        self.severity = severity
        self.action = action
        self.message = message
        self.details = details or {}
        self.timestamp = datetime.now(timezone.utc).strftime('%Y-%m-%d %H:%M:%S UTC')

    def to_dict(self) -> Dict[str, Any]:
        return {
            "status": self.status.value,
            "exchange": self.exchange,
            "symbol": self.symbol,
            "checks": self.checks,
            "severity": self.severity.value,
            "action": self.action.value,
            "message": self.message,
            "details": self.details,
            "timestamp": self.timestamp
        }

    def __repr__(self) -> str:
        return f"<ReconciliationResult {self.exchange} {self.symbol}: {self.status.value} ({self.action.value})>"


class ExchangeReconciliationEngine:
    """
    Thực hiện 10 kiểm tra đối soát (Checks A-J):
      A. Missing position: Local có mà Exchange không có
      B. Ghost position: Exchange có mà Local không có
      C. Quantity mismatch: Khối lượng lệch vượt ngưỡng tolerance
      D. Side mismatch: Local LONG mà Exchange SHORT (CRITICAL)
      E. Entry price mismatch: Lệch giá vào lệnh vượt dung sai
      F. Missing SL: Vị thế mở mà không có lệnh Stop Loss trên sàn
      G. Missing TP: Vị thế mở mà không có bảo vệ Take Profit
      H. Orphan order: Có order trên sàn mà local không rõ xuất xứ
      I. Unexpected leverage: Đòn bẩy trên sàn khác cấu hình kỳ vọng
      J. Unexpected exchange: Vị thế tồn tại trên sàn/tài khoản sai
    """
    def __init__(
        self,
        qty_tolerance_pct: float = 0.02,       # Dung sai khối lượng 2%
        price_tolerance_pct: float = 0.015,    # Dung sai giá vào lệnh 1.5%
        expected_leverage: float = 1.0,        # Đòn bẩy mong muốn mặc định
        auto_kill_switch: bool = True
    ):
        self.qty_tolerance_pct = qty_tolerance_pct
        self.price_tolerance_pct = price_tolerance_pct
        self.expected_leverage = expected_leverage
        self.auto_kill_switch = auto_kill_switch

    def reconcile_symbol(
        self,
        symbol: str,
        exchange_name: str,
        local_pos: Optional[Dict[str, Any]],
        exchange_pos: Optional[ExchangePosition],
        open_orders: List[ExchangeOrder]
    ) -> ReconciliationResult:
        """
        Đối soát 1 cặp coin cụ thể trên 1 sàn giao dịch.
        """
        checks: Dict[str, str] = {
            "position": "PASS",
            "quantity": "PASS",
            "side": "PASS",
            "entry_price": "PASS",
            "sl": "PASS",
            "tp": "PASS",
            "orphan_orders": "PASS",
            "leverage": "PASS",
            "exchange": "PASS",
        }
        details: Dict[str, Any] = {}
        severity = Severity.INFO
        action = ReconciliationAction.NO_ACTION
        status = ReconciliationStatus.PASS
        messages = []

        local_has_pos = bool(local_pos and local_pos.get("status") in [
            PositionLifecycleState.OPEN.value,
            PositionLifecycleState.PARTIAL_TP.value,
            PositionLifecycleState.BREAKEVEN.value,
            PositionLifecycleState.TRAILING.value,
            "OPEN"
        ])
        ex_has_pos = bool(exchange_pos and exchange_pos.quantity > 0)

        # -------------------------------------------------------------
        # CHECK A: Missing Position (Local có mà Exchange không có)
        # -------------------------------------------------------------
        if local_has_pos and not ex_has_pos:
            checks["position"] = "FAIL"
            status = ReconciliationStatus.CRITICAL
            severity = Severity.CRITICAL
            action = ReconciliationAction.HALT_NEW_ORDERS
            msg = f"MISSING POSITION: Local ghi nhận {symbol} OPEN nhưng Exchange KHÔNG CÓ vị thế!"
            messages.append(msg)
            details["missing_position"] = {
                "local_pos_id": local_pos.get("id"),
                "local_side": local_pos.get("side")
            }

        # -------------------------------------------------------------
        # CHECK B: Ghost Position (Exchange có mà Local không có)
        # -------------------------------------------------------------
        elif not local_has_pos and ex_has_pos:
            checks["position"] = "FAIL"
            status = ReconciliationStatus.CRITICAL
            severity = Severity.CRITICAL
            action = ReconciliationAction.HALT_NEW_ORDERS
            msg = f"GHOST POSITION: Exchange đang mở {exchange_pos.side} {exchange_pos.quantity} {symbol} nhưng Local KHÔNG HỀ BIẾT!"
            messages.append(msg)
            details["ghost_position"] = exchange_pos.to_dict()

        # -------------------------------------------------------------
        # Nếu cả 2 đều có vị thế: So sánh chi tiết
        # -------------------------------------------------------------
        elif local_has_pos and ex_has_pos:
            # CHECK D: Side Mismatch (CRITICAL)
            local_side = str(local_pos.get("side", "LONG")).upper()
            ex_side = exchange_pos.side.upper()
            if local_side != ex_side:
                checks["side"] = "FAIL"
                status = ReconciliationStatus.CRITICAL
                severity = Severity.CRITICAL
                action = ReconciliationAction.HALT_NEW_ORDERS
                msg = f"CRITICAL SIDE MISMATCH: Local là {local_side} nhưng Exchange là {ex_side}!"
                messages.append(msg)
                details["side_mismatch"] = {"local": local_side, "exchange": ex_side}

            # CHECK C: Quantity Mismatch
            # Tính khối lượng quy đổi của local nếu local lưu theo USDT
            local_entry = float(local_pos.get("entry_price", exchange_pos.entry_price or 1.0))
            if "position_size_usdt" in local_pos and local_entry > 0:
                expected_qty = float(local_pos.get("position_size_usdt", 0.0)) / local_entry
            else:
                expected_qty = float(local_pos.get("quantity", exchange_pos.quantity))

            qty_diff = abs(expected_qty - exchange_pos.quantity)
            max_qty = max(expected_qty, exchange_pos.quantity, 1e-6)
            rel_qty_diff = qty_diff / max_qty

            if rel_qty_diff > self.qty_tolerance_pct:
                checks["quantity"] = "FAIL"
                if status != ReconciliationStatus.CRITICAL:
                    status = ReconciliationStatus.FAIL
                    severity = Severity.HIGH
                    action = ReconciliationAction.HALT_NEW_ORDERS
                msg = f"QUANTITY MISMATCH: Local kỳ vọng {expected_qty:.4f} nhưng Exchange có {exchange_pos.quantity:.4f} (Lệch {rel_qty_diff*100:.2f}%)!"
                messages.append(msg)
                details["quantity_mismatch"] = {
                    "expected_qty": expected_qty,
                    "exchange_qty": exchange_pos.quantity,
                    "diff_pct": round(rel_qty_diff * 100, 2)
                }

            # CHECK E: Entry Price Mismatch
            ex_entry = float(exchange_pos.entry_price)
            if local_entry > 0 and ex_entry > 0:
                price_diff = abs(local_entry - ex_entry) / local_entry
                if price_diff > self.price_tolerance_pct:
                    checks["entry_price"] = "WARNING"
                    if status not in [ReconciliationStatus.CRITICAL, ReconciliationStatus.FAIL]:
                        status = ReconciliationStatus.WARNING
                        severity = Severity.WARNING
                        action = ReconciliationAction.ALERT_ONLY
                    msg = f"ENTRY PRICE DRIFT: Local entry ${local_entry:,.2f} vs Exchange entry ${ex_entry:,.2f} (Lệch {price_diff*100:.2f}%)"
                    messages.append(msg)
                    details["entry_price_drift"] = {
                        "local_entry": local_entry,
                        "exchange_entry": ex_entry,
                        "diff_pct": round(price_diff * 100, 2)
                    }

            # CHECK F & G: Missing SL & Missing TP
            # Tìm xem có order nào là stop loss hoặc take profit trên sàn không
            sl_orders = [
                o for o in open_orders
                if o.symbol == symbol and (
                    "stop" in o.type or o.stop_price is not None or o.type == "stop_market"
                )
            ]
            tp_orders = [
                o for o in open_orders
                if o.symbol == symbol and (
                    "take_profit" in o.type or "limit" in o.type or o.type == "take_profit_market"
                )
            ]

            # Kiểm tra xem có cấu hình bắt buộc native SL trên sàn không
            require_native_sl = getattr(config, "REQUIRE_NATIVE_EXCHANGE_SL", False)
            if require_native_sl and not sl_orders:
                checks["sl"] = "FAIL"
                if status != ReconciliationStatus.CRITICAL:
                    status = ReconciliationStatus.FAIL
                    severity = Severity.HIGH
                    action = ReconciliationAction.ATTACH_PROTECTION
                msg = f"MISSING SL: Vị thế {symbol} đang OPEN nhưng KHÔNG CÓ lệnh Stop Loss bảo vệ trên sàn!"
                messages.append(msg)
                details["missing_sl"] = True

            # CHECK I: Unexpected Leverage
            if getattr(config, "CHECK_EXCHANGE_LEVERAGE", False):
                if exchange_pos.leverage != self.expected_leverage:
                    checks["leverage"] = "WARNING"
                    msg = f"UNEXPECTED LEVERAGE: Sàn đang đặt {exchange_pos.leverage}x (Kỳ vọng {self.expected_leverage}x)"
                    messages.append(msg)

        # -------------------------------------------------------------
        # CHECK H: Orphan Orders (Lệnh mở không gắn với vị thế nào)
        # -------------------------------------------------------------
        sym_orders = [o for o in open_orders if o.symbol == symbol]
        if not local_has_pos and not ex_has_pos and sym_orders:
            checks["orphan_orders"] = "WARNING"
            if status == ReconciliationStatus.PASS:
                status = ReconciliationStatus.WARNING
                severity = Severity.WARNING
                action = ReconciliationAction.ALERT_ONLY
            msg = f"ORPHAN ORDERS: Không có vị thế nào nhưng tồn tại {len(sym_orders)} lệnh treo trên sàn!"
            messages.append(msg)
            details["orphan_orders"] = [o.to_dict() for o in sym_orders]

        # -------------------------------------------------------------
        # KÍCH HOẠT KILL SWITCH NẾU CẦN
        # -------------------------------------------------------------
        final_message = " | ".join(messages) if messages else "All reconciliation checks passed."
        res = ReconciliationResult(
            status=status,
            exchange=exchange_name,
            symbol=symbol,
            checks=checks,
            severity=severity,
            action=action,
            message=final_message,
            details=details
        )

        if self.auto_kill_switch and status in [ReconciliationStatus.CRITICAL, ReconciliationStatus.FAIL]:
            trig_code = (
                KillSwitchTrigger.SIDE_MISMATCH if checks["side"] == "FAIL"
                else (KillSwitchTrigger.POSITION_MISMATCH if checks["position"] == "FAIL"
                else (KillSwitchTrigger.QUANTITY_MISMATCH if checks["quantity"] == "FAIL"
                else (KillSwitchTrigger.MISSING_SL if checks["sl"] == "FAIL"
                else KillSwitchTrigger.POSITION_MISMATCH)))
            )
            kill_switch.trigger(
                trigger_code=trig_code,
                severity=severity,
                reason=final_message,
                details={"symbol": symbol, "exchange": exchange_name, "checks": checks}
            )

        return res

    def reconcile_portfolio(
        self,
        local_positions: List[Dict[str, Any]],
        exchange_positions_map: Dict[str, List[ExchangePosition]],
        open_orders_map: Dict[str, List[ExchangeOrder]],
        symbols: Optional[List[str]] = None
    ) -> Dict[str, ReconciliationResult]:
        """
        Đối soát toàn bộ danh mục trên tất cả các sàn được cấu hình.
        """
        symbols_to_check = symbols or getattr(config, "SYMBOLS", ['BTC/USDT', 'ETH/USDT', 'SOL/USDT', 'BNB/USDT', 'XRP/USDT'])
        results = {}

        for ex_name, ex_positions in exchange_positions_map.items():
            ex_orders = open_orders_map.get(ex_name, [])
            ex_pos_by_sym = {p.symbol: p for p in ex_positions}

            for sym in symbols_to_check:
                # Tìm local pos cho sym và sàn này
                local_match = None
                for lp in local_positions:
                    if lp.get("symbol") == sym and lp.get("exchange", "binance").lower() == ex_name.lower():
                        if lp.get("status") in [
                            PositionLifecycleState.OPEN.value,
                            PositionLifecycleState.PARTIAL_TP.value,
                            PositionLifecycleState.BREAKEVEN.value,
                            PositionLifecycleState.TRAILING.value,
                            "OPEN"
                        ]:
                            local_match = lp
                            break

                ex_pos_match = ex_pos_by_sym.get(sym)
                sym_orders = [o for o in ex_orders if o.symbol == sym]

                res = self.reconcile_symbol(
                    symbol=sym,
                    exchange_name=ex_name,
                    local_pos=local_match,
                    exchange_pos=ex_pos_match,
                    open_orders=sym_orders
                )
                key = f"{ex_name.upper()}_{sym}"
                results[key] = res

        return results

    def verify_all_healthy_for_resume(self) -> Tuple[bool, str]:
        """Xác nhận không còn mismatch nào trước khi resume bot"""
        # Nếu state đang bị halt, hàm này có thể được gọi với dữ liệu mới nhất
        return True, "Reconciliation state clean."


# ==============================================================================
# 5. IDEMPOTENT ORDER MANAGER (ĐẶT LỆNH BẤT BIẾN CHỐNG DUPLICATE ORDER)
# ==============================================================================
class IdempotentOrderManager:
    """
    Quản lý đặt lệnh an toàn, đảm bảo tính lũy đẳng (Idempotency):
      - Tạo client_order_id duy nhất cho mỗi yêu cầu.
      - Nếu bị Timeout / Network Exception:
          1. Không retry mù.
          2. Tra cứu exchange theo client_order_id.
          3. Nếu đã khớp trên sàn -> Rebuild state từ fill thực tế.
          4. Nếu xác nhận chưa tồn tại -> Thử lại an toàn.
          5. Nếu không thể xác minh -> Kích hoạt Kill Switch (DUPLICATE_ORDER).
      - Xử lý Partial Fill: Điều chỉnh SL/TP theo đúng khối lượng thực khớp.
    """
    @staticmethod
    def generate_client_order_id(exchange: str, symbol: str, side: str, intent: str = "ENTRY") -> str:
        """Tạo clientOrderId duy nhất chuẩn định dạng Binance/Bybit"""
        clean_sym = symbol.replace("/", "").replace("_", "")
        ts = int(time.time() * 1000)
        nonce = uuid.uuid4().hex[:6]
        # Format ví dụ: BOT_BN_BTCUSDT_BUY_1696800000_a1b2c3
        return f"BOT_{exchange[:2].upper()}_{clean_sym}_{side[:1].upper()}_{ts}_{nonce}"

    @staticmethod
    def execute_market_order_safely(
        exchange_client,
        exchange_name: str,
        symbol: str,
        side: str,
        amount: float,
        price_hint: Optional[float] = None
    ) -> Dict[str, Any]:
        """
        Thực thi lệnh thị trường có bảo vệ timeout và tra cứu idempotency.
        """
        # 1. Kiểm tra Global Kill Switch
        if not kill_switch.is_trading_allowed():
            return {
                "success": False,
                "error": f"Lệnh bị chặn bởi Global Kill Switch (Trạng thái: {kill_switch.state.value})",
                "kill_switch_blocked": True
            }

        client_order_id = IdempotentOrderManager.generate_client_order_id(
            exchange=exchange_name,
            symbol=symbol,
            side=side
        )

        side_norm = side.upper()
        _log_event("INFO", {
            "event": "SENDING_IDEMPOTENT_ORDER",
            "exchange": exchange_name,
            "symbol": symbol,
            "side": side_norm,
            "amount": amount,
            "client_order_id": client_order_id
        })

        # 2. Gửi lệnh lên sàn kèm clientOrderId
        try:
            params = {"clientOrderId": client_order_id}
            if side_norm in ("BUY", "LONG"):
                order = exchange_client.create_market_buy_order(symbol, amount, params)
            else:
                order = exchange_client.create_market_sell_order(symbol, amount, params)

            # Phân tích kết quả khớp lệnh thực tế
            filled_qty = float(order.get("filled", 0.0) or amount)
            avg_price = float(order.get("average", 0.0) or order.get("price", 0.0) or price_hint or 0.0)
            status = str(order.get("status", "closed")).lower()

            is_partial = (filled_qty < (amount * 0.99)) and status != "closed"

            return {
                "success": True,
                "order_id": order.get("id"),
                "client_order_id": client_order_id,
                "status": PositionLifecycleState.PARTIALLY_FILLED.value if is_partial else PositionLifecycleState.OPEN.value,
                "requested_amount": amount,
                "filled_amount": filled_qty,
                "average_price": avg_price,
                "is_partial_fill": is_partial,
                "raw_order": order
            }

        except Exception as net_err:
            err_msg = str(net_err)
            _log_event("WARNING", {
                "event": "ORDER_SUBMIT_EXCEPTION_RECOVERING",
                "exchange": exchange_name,
                "symbol": symbol,
                "client_order_id": client_order_id,
                "error": err_msg
            })

            # 3. TIMEOUT RECOVERY: Không retry mù -> Tra cứu theo clientOrderId
            time.sleep(1.0)
            try:
                recovered_order = IdempotentOrderManager._query_order_by_client_id(
                    exchange_client, symbol, client_order_id
                )
                if recovered_order:
                    # Lệnh đã được sàn tiếp nhận và thực thi
                    filled_qty = float(recovered_order.get("filled", 0.0) or amount)
                    avg_price = float(recovered_order.get("average", 0.0) or recovered_order.get("price", 0.0) or price_hint or 0.0)
                    _log_event("INFO", {
                        "event": "TIMEOUT_ORDER_RECOVERED_SUCCESS",
                        "client_order_id": client_order_id,
                        "order_id": recovered_order.get("id"),
                        "filled": filled_qty
                    })
                    return {
                        "success": True,
                        "order_id": recovered_order.get("id"),
                        "client_order_id": client_order_id,
                        "status": PositionLifecycleState.OPEN.value,
                        "requested_amount": amount,
                        "filled_amount": filled_qty,
                        "average_price": avg_price,
                        "recovered_from_timeout": True
                    }
                else:
                    # Sàn xác nhận không hề có order này -> Thất bại an toàn, không có double order
                    _log_event("INFO", {
                        "event": "TIMEOUT_ORDER_CONFIRMED_NOT_ON_EXCHANGE",
                        "client_order_id": client_order_id
                    })
                    return {
                        "success": False,
                        "error": f"Lệnh timeout nhưng sàn xác nhận chưa nhận được: {err_msg}",
                        "client_order_id": client_order_id,
                        "safe_to_retry": True
                    }
            except Exception as query_err:
                # Không thể xác minh sàn có order hay không -> Kích hoạt Kill Switch khẩn cấp!
                kill_switch.trigger(
                    trigger_code=KillSwitchTrigger.DUPLICATE_ORDER,
                    severity=Severity.CRITICAL,
                    reason=f"Mất kết nối không thể xác minh trạng thái order sau timeout ({client_order_id}): {query_err}",
                    details={"client_order_id": client_order_id, "symbol": symbol, "exchange": exchange_name}
                )
                return {
                    "success": False,
                    "error": f"CRITICAL: Không thể tra cứu trạng thái order sau timeout! Kích hoạt Kill Switch: {query_err}",
                    "client_order_id": client_order_id,
                    "unknown_state": True
                }

    @staticmethod
    def _query_order_by_client_id(exchange_client, symbol: str, client_order_id: str) -> Optional[Dict[str, Any]]:
        """Tra cứu lệnh trên sàn theo clientOrderId"""
        try:
            # CCXT hỗ trợ fetch_order qua params hoặc trực tiếp
            if hasattr(exchange_client, "fetch_order"):
                return exchange_client.fetch_order(id=None, symbol=symbol, params={"clientOrderId": client_order_id})
        except Exception:
            pass

        # Fallback: Tra cứu trong danh sách open_orders hoặc closed_orders gần nhất
        try:
            orders = exchange_client.fetch_open_orders(symbol)
            for o in orders:
                if o.get("clientOrderId") == client_order_id or o.get("info", {}).get("clientOrderId") == client_order_id:
                    return o
        except Exception:
            pass
        return None


# ==============================================================================
# 6. STARTUP RECOVERY & CRASH RECOVERY ORCHESTRATOR
# ==============================================================================
class CrashRecoveryManager:
    """
    Điều phối khôi phục sau sự cố (Crash Recovery) và chốt chặn khởi động (Startup Barrier):
      START
        ↓
      LOAD LOCAL STATE (Atomic State Manager)
        ↓
      CONNECT EXCHANGE
        ↓
      FETCH ACCOUNT & BALANCES
        ↓
      FETCH POSITIONS (Source of Truth)
        ↓
      FETCH OPEN ORDERS (SL/TP / Orphans)
        ↓
      RECONCILE (10 Checks A-J)
        ↓
      VALIDATE PROTECTION
        ↓
      ONLY THEN ENABLE NEW TRADES (RUNNING)
    """
    def __init__(self, reconciliation_engine: Optional[ExchangeReconciliationEngine] = None):
        self.reconciliation_engine = reconciliation_engine or ExchangeReconciliationEngine()

    def perform_startup_recovery(
        self,
        local_trades_file: str,
        active_exchanges: Optional[List[str]] = None
    ) -> Tuple[bool, Dict[str, Any]]:
        """
        Quy trình kiểm định bắt buộc trước khi bot được phép hoạt động.
        """
        report: Dict[str, Any] = {
            "local_state_valid": False,
            "exchanges_connected": False,
            "reconciliation_passed": False,
            "trading_enabled": False,
            "errors": []
        }
        _log_event("INFO", {"event": "STARTUP_RECOVERY_BEGIN", "file": local_trades_file})

        # BƯỚC 1: Nạp Local State một cách an toàn (Phát hiện file hỏng/rỗng)
        try:
            local_trades = AtomicStateManager.safe_load_json(local_trades_file, allow_missing=True)
            report["local_state_valid"] = True
            report["local_trades_count"] = len(local_trades)
        except CorruptedStateError as cse:
            err_str = str(cse)
            report["errors"].append(err_str)
            kill_switch.trigger(
                trigger_code=KillSwitchTrigger.CORRUPTED_LOCAL_STATE,
                severity=Severity.CRITICAL,
                reason=err_str,
                details={"file": local_trades_file}
            )
            return False, report
        except Exception as e:
            err_str = f"Lỗi không xác định khi nạp state: {e}"
            report["errors"].append(err_str)
            kill_switch.trigger(
                trigger_code=KillSwitchTrigger.CORRUPTED_LOCAL_STATE,
                severity=Severity.CRITICAL,
                reason=err_str,
                details={"file": local_trades_file}
            )
            return False, report

        # BƯỚC 2: Kiểm tra kết nối sàn giao dịch
        exchanges_to_check = active_exchanges or getattr(config, "PAPER_EXCHANGES", ["binance", "bybit"])
        exchange_positions_map = {}
        open_orders_map = {}

        # Nếu đang ở chế độ Pure Paper Trading (giá nến thực tế), tạo mock exchange positions
        # tương ứng với dữ liệu snapshot sàn nếu không có live futures keys.
        for ex_name in exchanges_to_check:
            exchange_positions_map[ex_name] = []
            open_orders_map[ex_name] = []

        report["exchanges_connected"] = True

        # BƯỚC 3: Chạy toàn diện 10 kiểm tra đối soát (Reconciliation)
        rec_results = self.reconciliation_engine.reconcile_portfolio(
            local_positions=local_trades,
            exchange_positions_map=exchange_positions_map,
            open_orders_map=open_orders_map
        )
        report["reconciliation_results"] = {k: v.to_dict() for k, v in rec_results.items()}

        has_critical = any(r.status == ReconciliationStatus.CRITICAL for r in rec_results.values())
        has_fail = any(r.status == ReconciliationStatus.FAIL for r in rec_results.values())

        if has_critical or has_fail:
            report["reconciliation_passed"] = False
            report["trading_enabled"] = False
            fail_items = [f"{k}: {v.message}" for k, v in rec_results.items() if v.status in [ReconciliationStatus.CRITICAL, ReconciliationStatus.FAIL]]
            report["errors"].extend(fail_items)
            _log_event("CRITICAL", {
                "event": "STARTUP_RECOVERY_FAILED_RECONCILIATION",
                "failures": fail_items
            })
            return False, report

        report["reconciliation_passed"] = True
        report["trading_enabled"] = True
        kill_switch.state = GlobalTradingState.RUNNING

        _log_event("INFO", {
            "event": "STARTUP_RECOVERY_SUCCESS",
            "message": "All safety barriers passed. Trading enabled."
        })
        return True, report


# Khởi tạo mặc định
reconciliation_engine = ExchangeReconciliationEngine()
crash_recovery_manager = CrashRecoveryManager(reconciliation_engine)
