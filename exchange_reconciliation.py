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
import threading
from decimal import Decimal, InvalidOperation, ROUND_DOWN, ROUND_HALF_UP
from enum import Enum
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Dict, Any, List, Optional, Tuple, Union, FrozenSet, Iterable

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
    msg = json.dumps(sanitized, ensure_ascii=True, default=str)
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
class FetchStatus(str, Enum):
    """Trạng thái kết quả truy vấn dữ liệu từ sàn giao dịch"""
    SUCCESS = "success"
    ERROR = "error"
    UNSUPPORTED = "unsupported"
    UNVERIFIED = "unverified"


class ExchangeEnvironment(str, Enum):
    """Môi trường thực thi"""
    PAPER = "paper"
    TESTNET = "testnet"
    DEMO = "demo"
    LIVE = "live"


def resolve_exchange_environment(
    explicit_environment: Optional[Union[ExchangeEnvironment, str]] = None,
) -> str:
    """Resolve exchange environment consistently without assuming 'testnet' when ENABLE_LIVE_TRADING=True (F-R6-5)."""
    if explicit_environment is not None:
        raw = explicit_environment.value if isinstance(explicit_environment, ExchangeEnvironment) else str(explicit_environment)
        cleaned = raw.lower().strip()
        if cleaned:
            return cleaned
    active_env = getattr(config, "ACTIVE_ENVIRONMENT", None)
    if active_env is not None:
        raw_active = active_env.value if isinstance(active_env, ExchangeEnvironment) else str(active_env)
        cleaned_active = raw_active.lower().strip()
        if cleaned_active:
            return cleaned_active
    if getattr(config, "ENABLE_LIVE_TRADING", False) is True:
        return ExchangeEnvironment.LIVE.value
    return ExchangeEnvironment.TESTNET.value


VALID_REPLACEMENT_RECOVERY_STATES: FrozenSet[str] = frozenset({
    "IN_PROGRESS",
    "COMPLETED",
    "ABORTED_SAFE",
    "RECOVERY_REQUIRED",
    "CANCEL_UNKNOWN",
    "OLD_CANCEL_UNKNOWN",
    "BLOCKED_OLD_ORDER_UNVERIFIABLE",
    "BLOCKED_OLD_STILL_OPEN",
    "NEW_SUBMISSION_UNRESOLVED",
})

VALID_POSITION_SIDES: FrozenSet[str] = frozenset({
    "LONG", "SHORT", "BUY", "SELL", "BOTH",
})

VALID_PROTECTION_TYPES: FrozenSet[str] = frozenset({
    "STOP_LOSS", "TAKE_PROFIT", "TRAILING_STOP", "TP1", "TP2", "SL", "TP",
})


def _parse_finite_float(val: Any, field_name: str, allow_none: bool = False) -> Optional[float]:
    if val is None:
        if allow_none:
            return None
        raise ExecutionStateCorruptedError(f"Missing numeric field '{field_name}'")
    if isinstance(val, bool):
        raise ExecutionStateCorruptedError(f"Invalid boolean for numeric field '{field_name}'")
    try:
        f = float(val)
    except (ValueError, TypeError) as exc:
        raise ExecutionStateCorruptedError(f"Invalid float for '{field_name}': {val!r}") from exc
    if not math.isfinite(f):
        raise ExecutionStateCorruptedError(f"Non-finite float for '{field_name}': {val!r}")
    return f


def _parse_finite_decimal(val: Any, field_name: str, allow_none: bool = False) -> Optional[Decimal]:
    if val is None:
        if allow_none:
            return None
        raise ExecutionStateCorruptedError(f"Missing decimal field '{field_name}'")
    if isinstance(val, bool) or str(val).strip() == "":
        raise ExecutionStateCorruptedError(f"Invalid decimal field '{field_name}': {val!r}")
    try:
        dec = Decimal(str(val))
    except (InvalidOperation, ValueError, TypeError) as exc:
        raise ExecutionStateCorruptedError(f"Invalid Decimal for '{field_name}': {val!r}") from exc
    if not dec.is_finite():
        raise ExecutionStateCorruptedError(f"Non-finite Decimal for '{field_name}': {val!r}")
    return dec


class MarketType(str, Enum):
    """Loại thị trường"""
    SPOT = "spot"
    FUTURES = "futures"


@dataclass(frozen=True)
class ExchangeClientKey:
    """Khóa định danh toàn diện cho CCXT Exchange Client Singleton"""
    exchange: str
    environment: ExchangeEnvironment
    market_type: MarketType
    account_id: str = "primary"

    def to_string(self) -> str:
        env_val = self.environment.value if isinstance(self.environment, ExchangeEnvironment) else str(self.environment)
        mkt_val = self.market_type.value if isinstance(self.market_type, MarketType) else str(self.market_type)
        return f"{self.exchange.lower()}:{env_val.lower()}:{mkt_val.lower()}:{self.account_id.lower()}"

    def __str__(self) -> str:
        return self.to_string()


@dataclass
class ExecutionEvidence:
    """Bằng chứng thực thi có cấu trúc từ sàn giao dịch (Fail-Closed, Precision-Safe)"""
    exchange_order_id: Optional[str]
    client_order_id: str
    raw_status: Optional[str]
    requested_quantity: Decimal
    confirmed_filled_quantity: Optional[Decimal]
    remaining_quantity: Optional[Decimal]
    average_fill_price: Optional[Decimal]
    evidence_source: str
    verified_at: Optional[datetime] = None

    def to_dict(self) -> Dict[str, Any]:
        return {
            "exchange_order_id": self.exchange_order_id,
            "client_order_id": self.client_order_id,
            "raw_status": self.raw_status,
            "requested_quantity": str(self.requested_quantity) if self.requested_quantity is not None else None,
            "confirmed_filled_quantity": str(self.confirmed_filled_quantity) if self.confirmed_filled_quantity is not None else None,
            "remaining_quantity": str(self.remaining_quantity) if self.remaining_quantity is not None else None,
            "average_fill_price": str(self.average_fill_price) if self.average_fill_price is not None else None,
            "evidence_source": self.evidence_source,
            "verified_at": self.verified_at.strftime('%Y-%m-%d %H:%M:%S UTC') if self.verified_at else None
        }


@dataclass
class VerifiedPosition:
    """Vị thế thực tế trên sàn đã qua cổng xác minh nghiêm ngặt (Fail-Closed)"""
    exchange: str
    environment: str
    account_id: str
    market_type: str
    symbol: str
    side: str
    quantity: Decimal
    entry_price: Decimal
    position_index: Optional[int]
    verified_at: datetime
    evidence_source: str = "exchange_position_snapshot"
    raw_position: Optional[Any] = None

    def to_dict(self) -> Dict[str, Any]:
        return {
            "exchange": self.exchange,
            "environment": self.environment,
            "account_id": self.account_id,
            "market_type": self.market_type,
            "symbol": self.symbol,
            "side": self.side,
            "quantity": str(self.quantity),
            "entry_price": str(self.entry_price) if self.entry_price is not None else None,
            "position_index": self.position_index,
            "verified_at": self.verified_at.strftime('%Y-%m-%d %H:%M:%S UTC') if self.verified_at else None,
            "evidence_source": self.evidence_source
        }


@dataclass
class MarketPrecisionContext:
    """Siêu dữ liệu độ chính xác sàn giao dịch (Fail-Closed Precision Context — Phase 9.4/9.5)"""
    amount_precision: Optional[int] = None
    price_precision: Optional[int] = None
    step_size: Optional[Decimal] = None
    tick_size: Optional[Decimal] = None
    min_quantity: Optional[Decimal] = None
    max_quantity: Optional[Decimal] = None
    min_notional: Optional[Decimal] = None
    contract_size: Optional[Decimal] = None
    market_type: str = "futures"
    exchange: Optional[str] = None
    symbol: Optional[str] = None
    account_id: Optional[str] = None
    source: str = "exchange_market"
    retrieved_at: Optional[str] = None
    metadata_version: str = "1.0"

    def __post_init__(self):
        for attr in ("step_size", "tick_size", "min_quantity", "max_quantity", "min_notional", "contract_size"):
            val = getattr(self, attr, None)
            if val is not None and not isinstance(val, Decimal):
                setattr(self, attr, Decimal(str(val)))
        if self.exchange is not None:
            self.exchange = str(self.exchange).lower().strip()
        if self.market_type is not None:
            self.market_type = str(self.market_type).lower().strip()
        if self.account_id is not None:
            self.account_id = str(self.account_id).lower().strip()

    def to_dict(self) -> Dict[str, Any]:
        return {
            "exchange": self.exchange,
            "symbol": self.symbol,
            "market_type": self.market_type,
            "account_id": self.account_id,
            "amount_precision": self.amount_precision,
            "price_precision": self.price_precision,
            "step_size": str(self.step_size) if self.step_size is not None else None,
            "tick_size": str(self.tick_size) if self.tick_size is not None else None,
            "min_quantity": str(self.min_quantity) if self.min_quantity is not None else None,
            "max_quantity": str(self.max_quantity) if self.max_quantity is not None else None,
            "min_notional": str(self.min_notional) if self.min_notional is not None else None,
            "contract_size": str(self.contract_size) if self.contract_size is not None else None,
            "source": self.source,
            "retrieved_at": self.retrieved_at,
            "metadata_version": self.metadata_version,
        }

    @classmethod
    def from_dict(cls, d: Dict[str, Any]) -> 'MarketPrecisionContext':
        if not isinstance(d, dict):
            raise ValueError("precision_context must be a dict")
        return cls(
            amount_precision=d.get("amount_precision"),
            price_precision=d.get("price_precision"),
            step_size=Decimal(str(d["step_size"])) if d.get("step_size") is not None else None,
            tick_size=Decimal(str(d["tick_size"])) if d.get("tick_size") is not None else None,
            min_quantity=Decimal(str(d["min_quantity"])) if d.get("min_quantity") is not None else None,
            max_quantity=Decimal(str(d["max_quantity"])) if d.get("max_quantity") is not None else None,
            min_notional=Decimal(str(d["min_notional"])) if d.get("min_notional") is not None else None,
            contract_size=Decimal(str(d["contract_size"])) if d.get("contract_size") is not None else None,
            market_type=d.get("market_type"),
            exchange=d.get("exchange"),
            symbol=d.get("symbol"),
            account_id=d.get("account_id"),
            source=d.get("source", "persisted_intent"),
            retrieved_at=d.get("retrieved_at"),
            metadata_version=str(d.get("metadata_version") or "1.0"),
        )

    def is_fresh(
        self,
        max_age_seconds: Optional[float] = 86400.0,
        require_timestamp: bool = True,
    ) -> Tuple[bool, str]:
        if not self.retrieved_at:
            if require_timestamp:
                return False, "MISSING_PRECISION_TIMESTAMP"
            return True, "OK"
        try:
            raw_ts = str(self.retrieved_at).strip()
            if raw_ts.endswith("Z"):
                raw_ts = raw_ts[:-1] + "+00:00"
            dt = datetime.fromisoformat(raw_ts)
            if dt.tzinfo is None:
                dt = dt.replace(tzinfo=timezone.utc)
        except Exception:
            return False, f"INVALID_PRECISION_TIMESTAMP: {self.retrieved_at!r}"
        if max_age_seconds is not None:
            age = (datetime.now(timezone.utc) - dt).total_seconds()
            if age > max_age_seconds or age < -10.0:
                return False, f"STALE_PRECISION_CONTEXT: age={age:.1f}s exceeds limit={max_age_seconds}s"
        return True, "OK"

    def validate_for(
        self,
        exchange_name: str,
        symbol: str,
        market_type: Optional[str] = None,
        account_id: Optional[str] = None,
        require_tick_and_step: bool = True,
        max_age_seconds: Optional[float] = 86400.0,
        require_freshness: bool = True,
    ) -> Tuple[bool, str]:
        src_norm = str(self.source or "").lower().strip()
        allowed_sources = {
            "exchange_market",
            "persisted_intent",
            "exchange_api",
            "ccxt_market",
            "authoritative_market",
            "authoritative_exchange",
            "supplied_tick_step",
        }
        if src_norm not in allowed_sources:
            return False, f"UNVERIFIED_PRECISION_SOURCE: {self.source!r}"
        ex_norm = str(exchange_name or "").lower().strip()
        if not self.exchange or (ex_norm and self.exchange != ex_norm):
            return False, f"PRECISION_EXCHANGE_MISMATCH: expected {ex_norm}, got {self.exchange}"
        if not self.symbol:
            return False, f"PRECISION_SYMBOL_MISSING: expected {symbol}"
        if symbol:
            c1 = str(self.symbol).replace("/", "").replace("_", "").replace(":USDT", "").upper()
            c2 = str(symbol).replace("/", "").replace("_", "").replace(":USDT", "").upper()
            if c1 != c2:
                return False, f"PRECISION_SYMBOL_MISMATCH: expected {symbol}, got {self.symbol}"
        if market_type:
            if not self.market_type:
                return False, f"PRECISION_MARKET_TYPE_MISSING: expected {market_type}"
            mt_norm = str(market_type).lower().strip()
            allowed_equiv = {"futures", "swap", "linear", "future"}
            if self.market_type != mt_norm and not (self.market_type in allowed_equiv and mt_norm in allowed_equiv):
                return False, f"PRECISION_MARKET_TYPE_MISMATCH: expected {mt_norm}, got {self.market_type}"
        if not self.account_id or not str(self.account_id).strip():
            return False, f"PRECISION_ACCOUNT_MISSING: expected {account_id}"
        if not account_id or not str(account_id).strip():
            return False, "PRECISION_EXPECTED_ACCOUNT_MISSING"
        if str(account_id).lower().strip() != str(self.account_id).lower().strip():
            return False, f"PRECISION_ACCOUNT_MISMATCH: expected {account_id}, got {self.account_id}"
        if require_tick_and_step:
            if self.tick_size is None or not self.tick_size.is_finite() or self.tick_size <= Decimal("0"):
                return False, "MISSING_OR_INVALID_TICK_SIZE"
            if self.step_size is None or not self.step_size.is_finite() or self.step_size <= Decimal("0"):
                return False, "MISSING_OR_INVALID_STEP_SIZE"
        fresh_ok, fresh_reason = self.is_fresh(max_age_seconds=max_age_seconds, require_timestamp=require_freshness)
        if not fresh_ok:
            return False, fresh_reason
        return True, "OK"

    @classmethod
    def from_market(
        cls,
        market_dict: Optional[Dict[str, Any]],
        exchange_name: Optional[str] = None,
        symbol: Optional[str] = None,
        market_type: Optional[str] = None,
        account_id: Optional[str] = None,
    ) -> 'MarketPrecisionContext':
        if not market_dict or not isinstance(market_dict, dict):
            return cls(exchange=exchange_name, symbol=symbol, market_type=market_type, account_id=account_id, source="missing_market")

        prec = market_dict.get("precision", {})
        amt_p = prec.get("amount") if isinstance(prec, dict) else None
        prc_p = prec.get("price") if isinstance(prec, dict) else None

        step = None
        amt_prec_int = None
        if amt_p is not None:
            try:
                p_dec = Decimal(str(amt_p))
                if p_dec >= Decimal("1") and p_dec == int(p_dec):
                    amt_prec_int = int(p_dec)
                    step = Decimal("10") ** (-amt_prec_int)
                elif Decimal("0") < p_dec < Decimal("1"):
                    step = p_dec
                    amt_prec_int = abs(step.as_tuple().exponent)
            except Exception:
                pass

        tick = None
        prc_prec_int = None
        if prc_p is not None:
            try:
                pv_dec = Decimal(str(prc_p))
                if pv_dec >= Decimal("1") and pv_dec == int(pv_dec):
                    prc_prec_int = int(pv_dec)
                    tick = Decimal("10") ** (-prc_prec_int)
                elif Decimal("0") < pv_dec < Decimal("1"):
                    tick = pv_dec
                    prc_prec_int = abs(tick.as_tuple().exponent)
            except Exception:
                pass

        # Inspect raw Binance/Bybit filters & dicts if available
        info = market_dict.get("info", {}) if isinstance(market_dict.get("info"), dict) else {}
        filters = info.get("filters", []) if isinstance(info.get("filters"), list) else []
        min_notional = None
        for flt in filters:
            if not isinstance(flt, dict):
                continue
            ftype = flt.get("filterType")
            if ftype == "PRICE_FILTER" and flt.get("tickSize"):
                try:
                    ts = Decimal(str(flt["tickSize"])).normalize()
                    if ts > Decimal("0"):
                        tick = ts
                except Exception:
                    pass
            elif ftype in ("LOT_SIZE", "MARKET_LOT_SIZE") and flt.get("stepSize") and step is None:
                try:
                    ss = Decimal(str(flt["stepSize"])).normalize()
                    if ss > Decimal("0"):
                        step = ss
                except Exception:
                    pass
            elif ftype in ("MIN_NOTIONAL", "NOTIONAL") and (flt.get("minNotional") or flt.get("notional")):
                try:
                    mn = Decimal(str(flt.get("minNotional") or flt.get("notional")))
                    if mn > Decimal("0"):
                        min_notional = mn
                except Exception:
                    pass

        # Bybit info priceFilter / lotSizeFilter
        pf_info = info.get("priceFilter")
        if isinstance(pf_info, dict) and pf_info.get("tickSize"):
            try:
                ts = Decimal(str(pf_info["tickSize"])).normalize()
                if ts > Decimal("0"):
                    tick = ts
            except Exception:
                pass
        lf_info = info.get("lotSizeFilter")
        if isinstance(lf_info, dict):
            if lf_info.get("qtyStep"):
                try:
                    qs = Decimal(str(lf_info["qtyStep"])).normalize()
                    if qs > Decimal("0"):
                        step = qs
                except Exception:
                    pass
            if min_notional is None and lf_info.get("minNotionalValue"):
                try:
                    mn = Decimal(str(lf_info["minNotionalValue"]))
                    if mn > Decimal("0"):
                        min_notional = mn
                except Exception:
                    pass

        limits = market_dict.get("limits", {})
        min_qty = None
        max_qty = None
        if isinstance(limits, dict):
            amt_limits = limits.get("amount", {})
            if isinstance(amt_limits, dict):
                if amt_limits.get("min") is not None:
                    try:
                        min_qty = Decimal(str(amt_limits.get("min")))
                    except Exception:
                        pass
                if amt_limits.get("max") is not None:
                    try:
                        max_qty = Decimal(str(amt_limits.get("max")))
                    except Exception:
                        pass
            prc_limits = limits.get("price", {})
            if tick is None and isinstance(prc_limits, dict) and prc_limits.get("min") is not None:
                try:
                    pmin = Decimal(str(prc_limits.get("min")))
                    if Decimal("0") < pmin < Decimal("1"):
                        tick = pmin
                except Exception:
                    pass
            cost_limits = limits.get("cost", {})
            if min_notional is None and isinstance(cost_limits, dict) and cost_limits.get("min") is not None:
                try:
                    cmin = Decimal(str(cost_limits.get("min")))
                    if cmin > Decimal("0"):
                        min_notional = cmin
                except Exception:
                    pass

        if market_dict.get("tickSize") is not None:
            try:
                tick = Decimal(str(market_dict["tickSize"]))
            except Exception:
                pass
        if market_dict.get("stepSize") is not None:
            try:
                step = Decimal(str(market_dict["stepSize"]))
            except Exception:
                pass

        lot = market_dict.get("lot")
        if lot is not None and step is None:
            try:
                step = Decimal(str(lot))
            except Exception:
                pass

        c_size = market_dict.get("contractSize")
        contract_size = None
        if c_size is not None:
            try:
                contract_size = Decimal(str(c_size))
            except Exception:
                pass

        mtype = market_type or market_dict.get("type", "futures")
        mkt_sym = symbol or market_dict.get("symbol") or market_dict.get("id")
        return cls(
            amount_precision=amt_prec_int,
            price_precision=prc_prec_int,
            step_size=step,
            tick_size=tick,
            min_quantity=min_qty,
            max_quantity=max_qty,
            min_notional=min_notional,
            contract_size=contract_size,
            market_type=mtype,
            exchange=exchange_name or market_dict.get("exchange"),
            symbol=mkt_sym,
            account_id=account_id,
            source="exchange_market",
            retrieved_at=datetime.now(timezone.utc).isoformat(),
            metadata_version=str(market_dict.get("metadata_version") or "1.0"),
        )


class ProtectionDetails(dict):
    """Dictionary subclass supporting dot-attribute access for verification results."""
    def __getattr__(self, name):
        try:
            return self[name]
        except KeyError:
            raise AttributeError(f"'ProtectionDetails' object has no attribute '{name}'")

    def __setattr__(self, name, value):
        self[name] = value


@dataclass
class ProtectionVerificationResult:
    """Kết quả xác minh bảo vệ Native SL/TP có cấu trúc chặt chẽ (Fail-Closed)"""
    status: str  # "PASS", "FAIL", "UNVERIFIED"
    position_verified: bool
    stop_loss_verified: bool
    take_profit_verified: bool
    quantity_coverage_verified: bool = False
    position_quantity_verified: bool = False
    position_side_verified: bool = False
    order_association_verified: bool = False
    overall_status: str = "UNVERIFIED"
    reason_codes: List[str] = field(default_factory=list)
    details: Dict[str, Any] = field(default_factory=dict)
    # Aliases for strict prompt compatibility
    side_verified: Optional[bool] = None
    quantity_verified: Optional[bool] = None
    coverage_verified: Optional[bool] = None
    association_verified: Optional[bool] = None

    def __post_init__(self):
        if not self.overall_status or self.overall_status == "UNVERIFIED":
            self.overall_status = self.status
        if self.side_verified is None:
            self.side_verified = self.position_side_verified
        else:
            self.position_side_verified = self.side_verified
        if self.quantity_verified is None:
            self.quantity_verified = self.position_quantity_verified
        else:
            self.position_quantity_verified = self.quantity_verified
        if self.coverage_verified is None:
            self.coverage_verified = self.quantity_coverage_verified
        else:
            self.quantity_coverage_verified = self.coverage_verified
        if self.association_verified is None:
            self.association_verified = self.order_association_verified
        else:
            self.order_association_verified = self.association_verified

        if not isinstance(self.details, ProtectionDetails):
            self.details = ProtectionDetails(self.details or {})
        self.details["status"] = self.status
        self.details["overall_status"] = self.overall_status
        self.details["position_verified"] = self.position_verified
        self.details["side_verified"] = self.side_verified
        self.details["quantity_verified"] = self.quantity_verified
        self.details["stop_loss_verified"] = self.stop_loss_verified
        self.details["take_profit_verified"] = self.take_profit_verified
        self.details["coverage_verified"] = self.coverage_verified
        self.details["association_verified"] = self.association_verified
        self.details["reason_codes"] = self.reason_codes
        self.details["is_protected"] = self.is_protected

    @property
    def is_protected(self) -> bool:
        return self.status == "PASS" or self.overall_status == "PASS"

    def __bool__(self) -> bool:
        return self.is_protected

    def __iter__(self):
        # Backward compatibility cho tuple unpacking: ok, details = verify_position_protection(...)
        return iter((self.is_protected, self.details))

    def __getitem__(self, idx):
        return (self.is_protected, self.details)[idx]


class ExecutionStatus(str, Enum):
    """Trạng thái thực thi lệnh chuẩn hóa theo bằng chứng từ sàn giao dịch (Fail-Closed)"""
    INTENT_CREATED = "intent_created"
    SUBMITTED = "submitted"
    EXECUTION_UNKNOWN = "execution_unknown"
    PARTIALLY_FILLED = "partially_filled"
    FILLED = "filled"
    CONFIRMED_REJECTED = "confirmed_rejected"
    CONFIRMED_CANCELED = "confirmed_canceled"


class ProtectionSubmissionStatus(str, Enum):
    """Trạng thái vòng đời lệnh bảo vệ Native SL/TP theo chuẩn Fail-Closed (Phase 9.3)"""
    INTENT_CREATED = "intent_created"
    SUBMITTING = "submitting"
    SUBMISSION_UNKNOWN = "submission_unknown"
    ACCEPTED_UNVERIFIED = "accepted_unverified"
    VERIFIED = "verified"
    CONFIRMED_REJECTED = "confirmed_rejected"
    RECOVERY_REQUIRED = "recovery_required"
    CANCEL_PENDING = "cancel_pending"
    CANCEL_UNKNOWN = "cancel_unknown"
    CANCELLED = "cancelled"
    SUPERSEDED = "superseded"
    FAILED = "failed"


@dataclass(frozen=True)
class StatePolicyRule:
    """Quy tắc chính sách tập trung duy nhất cho từng trạng thái ProtectionIntent (Phase 9.3 Task 1.3)"""
    allow_new_submission: bool
    require_reconciliation: bool
    allow_authorized_retry: bool
    allow_new_generation: bool
    allow_startup_resume: bool
    counts_as_protected: bool
    is_terminal: bool


PROTECTION_STATE_POLICY: Dict[ProtectionSubmissionStatus, StatePolicyRule] = {
    ProtectionSubmissionStatus.INTENT_CREATED: StatePolicyRule(
        allow_new_submission=False,  # Chỉ cho phép chính intent này chuyển sang SUBMITTING; cấm tạo generation khác!
        require_reconciliation=True,
        allow_authorized_retry=False,
        allow_new_generation=False,
        allow_startup_resume=False,
        counts_as_protected=False,
        is_terminal=False,
    ),
    ProtectionSubmissionStatus.SUBMITTING: StatePolicyRule(
        allow_new_submission=False,
        require_reconciliation=True,
        allow_authorized_retry=False,
        allow_new_generation=False,
        allow_startup_resume=False,
        counts_as_protected=False,
        is_terminal=False,
    ),
    ProtectionSubmissionStatus.SUBMISSION_UNKNOWN: StatePolicyRule(
        allow_new_submission=False,
        require_reconciliation=True,
        allow_authorized_retry=False,
        allow_new_generation=False,
        allow_startup_resume=False,
        counts_as_protected=False,
        is_terminal=False,
    ),
    ProtectionSubmissionStatus.ACCEPTED_UNVERIFIED: StatePolicyRule(
        allow_new_submission=False,
        require_reconciliation=True,
        allow_authorized_retry=False,
        allow_new_generation=False,
        allow_startup_resume=False,
        counts_as_protected=False,
        is_terminal=False,
    ),
    ProtectionSubmissionStatus.RECOVERY_REQUIRED: StatePolicyRule(
        allow_new_submission=False,
        require_reconciliation=True,
        allow_authorized_retry=False,
        allow_new_generation=False,
        allow_startup_resume=False,
        counts_as_protected=False,
        is_terminal=False,
    ),
    ProtectionSubmissionStatus.CANCEL_PENDING: StatePolicyRule(
        allow_new_submission=False,
        require_reconciliation=True,
        allow_authorized_retry=False,
        allow_new_generation=False,
        allow_startup_resume=False,
        counts_as_protected=False,
        is_terminal=False,
    ),
    ProtectionSubmissionStatus.CANCEL_UNKNOWN: StatePolicyRule(
        allow_new_submission=False,
        require_reconciliation=True,
        allow_authorized_retry=False,
        allow_new_generation=False,
        allow_startup_resume=False,
        counts_as_protected=False,
        is_terminal=False,
    ),
    ProtectionSubmissionStatus.VERIFIED: StatePolicyRule(
        allow_new_submission=False,
        require_reconciliation=False,
        allow_authorized_retry=False,
        allow_new_generation=True,  # Chỉ khi liên kết tường minh previous_protection_intent_id và version = prev + 1
        allow_startup_resume=True,
        counts_as_protected=True,
        is_terminal=False,
    ),
    ProtectionSubmissionStatus.CONFIRMED_REJECTED: StatePolicyRule(
        allow_new_submission=False,
        require_reconciliation=False,
        allow_authorized_retry=True,  # Chỉ trên CÙNG generation & client_order_id với retry authorization bền vững
        allow_new_generation=False,   # Cấm dùng client_order_id mới hoặc generation mới để lách trạng thái bị reject!
        allow_startup_resume=True,
        counts_as_protected=False,
        is_terminal=True,
    ),
    ProtectionSubmissionStatus.CANCELLED: StatePolicyRule(
        allow_new_submission=False,
        require_reconciliation=False,
        allow_authorized_retry=False,
        allow_new_generation=True,
        allow_startup_resume=True,
        counts_as_protected=False,
        is_terminal=True,
    ),
    ProtectionSubmissionStatus.SUPERSEDED: StatePolicyRule(
        allow_new_submission=False,
        require_reconciliation=False,
        allow_authorized_retry=False,
        allow_new_generation=True,
        allow_startup_resume=True,
        counts_as_protected=False,
        is_terminal=True,
    ),
    ProtectionSubmissionStatus.FAILED: StatePolicyRule(
        allow_new_submission=False,
        require_reconciliation=False,
        allow_authorized_retry=True,
        allow_new_generation=False,
        allow_startup_resume=True,
        counts_as_protected=False,
        is_terminal=True,
    ),
}

NON_TERMINAL_PROTECTION_STATES = frozenset(
    st for st, rule in PROTECTION_STATE_POLICY.items() if not rule.allow_startup_resume
)

BLOCK_RESUBMISSION_PROTECTION_STATES = frozenset(
    st for st, rule in PROTECTION_STATE_POLICY.items()
    if not rule.allow_new_submission and not rule.allow_authorized_retry
)

TERMINAL_PROTECTION_STATES = frozenset(
    st for st, rule in PROTECTION_STATE_POLICY.items() if rule.is_terminal
)

ALLOWED_PROTECTION_TRANSITIONS: Dict[ProtectionSubmissionStatus, FrozenSet[ProtectionSubmissionStatus]] = {
    ProtectionSubmissionStatus.INTENT_CREATED: frozenset({
        ProtectionSubmissionStatus.INTENT_CREATED,
        ProtectionSubmissionStatus.SUBMITTING,
        ProtectionSubmissionStatus.ACCEPTED_UNVERIFIED,
        ProtectionSubmissionStatus.SUBMISSION_UNKNOWN,
        ProtectionSubmissionStatus.CONFIRMED_REJECTED,
        ProtectionSubmissionStatus.RECOVERY_REQUIRED,
        ProtectionSubmissionStatus.CANCELLED,
        ProtectionSubmissionStatus.FAILED,
    }),
    ProtectionSubmissionStatus.SUBMITTING: frozenset({
        ProtectionSubmissionStatus.SUBMITTING,
        ProtectionSubmissionStatus.ACCEPTED_UNVERIFIED,
        ProtectionSubmissionStatus.SUBMISSION_UNKNOWN,
        ProtectionSubmissionStatus.VERIFIED,
        ProtectionSubmissionStatus.CONFIRMED_REJECTED,
        ProtectionSubmissionStatus.RECOVERY_REQUIRED,
        ProtectionSubmissionStatus.CANCEL_PENDING,
        ProtectionSubmissionStatus.CANCELLED,
        ProtectionSubmissionStatus.FAILED,
    }),
    ProtectionSubmissionStatus.SUBMISSION_UNKNOWN: frozenset({
        ProtectionSubmissionStatus.SUBMISSION_UNKNOWN,
        ProtectionSubmissionStatus.ACCEPTED_UNVERIFIED,
        ProtectionSubmissionStatus.VERIFIED,
        ProtectionSubmissionStatus.CONFIRMED_REJECTED,
        ProtectionSubmissionStatus.RECOVERY_REQUIRED,
        ProtectionSubmissionStatus.CANCEL_PENDING,
        ProtectionSubmissionStatus.CANCEL_UNKNOWN,
        ProtectionSubmissionStatus.CANCELLED,
        ProtectionSubmissionStatus.SUPERSEDED,
        ProtectionSubmissionStatus.FAILED,
    }),
    ProtectionSubmissionStatus.ACCEPTED_UNVERIFIED: frozenset({
        ProtectionSubmissionStatus.ACCEPTED_UNVERIFIED,
        ProtectionSubmissionStatus.VERIFIED,
        ProtectionSubmissionStatus.RECOVERY_REQUIRED,
        ProtectionSubmissionStatus.CANCEL_PENDING,
        ProtectionSubmissionStatus.CANCEL_UNKNOWN,
        ProtectionSubmissionStatus.CANCELLED,
        ProtectionSubmissionStatus.SUPERSEDED,
        ProtectionSubmissionStatus.FAILED,
    }),
    ProtectionSubmissionStatus.VERIFIED: frozenset({
        ProtectionSubmissionStatus.VERIFIED,
        ProtectionSubmissionStatus.RECOVERY_REQUIRED,
        ProtectionSubmissionStatus.CANCEL_PENDING,
        ProtectionSubmissionStatus.CANCEL_UNKNOWN,
        ProtectionSubmissionStatus.CANCELLED,
        ProtectionSubmissionStatus.SUPERSEDED,
    }),
    ProtectionSubmissionStatus.RECOVERY_REQUIRED: frozenset({
        ProtectionSubmissionStatus.RECOVERY_REQUIRED,
        ProtectionSubmissionStatus.VERIFIED,
        ProtectionSubmissionStatus.ACCEPTED_UNVERIFIED,
        ProtectionSubmissionStatus.CONFIRMED_REJECTED,
        ProtectionSubmissionStatus.CANCEL_PENDING,
        ProtectionSubmissionStatus.CANCEL_UNKNOWN,
        ProtectionSubmissionStatus.CANCELLED,
        ProtectionSubmissionStatus.SUPERSEDED,
        ProtectionSubmissionStatus.FAILED,
    }),
    ProtectionSubmissionStatus.CANCEL_PENDING: frozenset({
        ProtectionSubmissionStatus.CANCEL_PENDING,
        ProtectionSubmissionStatus.CANCEL_UNKNOWN,
        ProtectionSubmissionStatus.CANCELLED,
        ProtectionSubmissionStatus.SUPERSEDED,
        ProtectionSubmissionStatus.RECOVERY_REQUIRED,
        ProtectionSubmissionStatus.VERIFIED,
        ProtectionSubmissionStatus.FAILED,
    }),
    ProtectionSubmissionStatus.CANCEL_UNKNOWN: frozenset({
        ProtectionSubmissionStatus.CANCEL_UNKNOWN,
        ProtectionSubmissionStatus.CANCEL_PENDING,
        ProtectionSubmissionStatus.CANCELLED,
        ProtectionSubmissionStatus.SUPERSEDED,
        ProtectionSubmissionStatus.RECOVERY_REQUIRED,
        ProtectionSubmissionStatus.VERIFIED,
        ProtectionSubmissionStatus.FAILED,
    }),
    ProtectionSubmissionStatus.CONFIRMED_REJECTED: frozenset({
        ProtectionSubmissionStatus.CONFIRMED_REJECTED,
        ProtectionSubmissionStatus.SUBMITTING,
        ProtectionSubmissionStatus.FAILED,
    }),
    ProtectionSubmissionStatus.CANCELLED: frozenset({
        ProtectionSubmissionStatus.CANCELLED,
        ProtectionSubmissionStatus.SUPERSEDED,
    }),
    ProtectionSubmissionStatus.SUPERSEDED: frozenset({
        ProtectionSubmissionStatus.SUPERSEDED,
    }),
    ProtectionSubmissionStatus.FAILED: frozenset({
        ProtectionSubmissionStatus.FAILED,
    }),
}


class PositionLifecycleState(str, Enum):
    """Vòng đời chuẩn hóa bền vững của một vị thế giao dịch"""
    INTENT_CREATED = "INTENT_CREATED"
    ORDER_SUBMITTED = "ORDER_SUBMITTED"
    EXECUTION_UNKNOWN = "EXECUTION_UNKNOWN"
    PARTIALLY_FILLED = "PARTIALLY_FILLED"
    FILLED_UNPROTECTED = "FILLED_UNPROTECTED"
    PROTECTION_PENDING = "PROTECTION_PENDING"
    PROTECTED = "PROTECTED"
    RECOVERY_REQUIRED = "RECOVERY_REQUIRED"
    # Legacy & strategy management states
    NEW = "NEW"
    PENDING = "PENDING"
    OPEN = "OPEN"
    PARTIAL_TP = "PARTIAL_TP"
    BREAKEVEN = "BREAKEVEN"
    TRAILING = "TRAILING"
    CLOSING = "CLOSING"
    CLOSED = "CLOSED"
    ERROR = "ERROR"
    RECONCILIATION_REQUIRED = "RECONCILIATION_REQUIRED"


VALID_ORDER_INTENT_STATES: FrozenSet[str] = frozenset(s.value for s in PositionLifecycleState)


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


@dataclass
class PositionModeContext:
    """Authoritative exchange position-mode evidence (Phase 9.5 Sec 5)."""
    mode: str  # "hedge", "one_way", "unknown"
    exchange: str
    account_id: str = "primary"
    environment: str = "testnet"
    market_type: str = "futures"
    provenance: str = "unresolved"
    retrieved_at: Optional[datetime] = None
    is_authoritative: bool = False
    error: Optional[str] = None

    def is_fresh(self, max_age_seconds: Optional[float] = 300.0) -> bool:
        if not self.is_authoritative or self.mode not in ("hedge", "one_way"):
            return False
        if self.provenance == "spot_market_semantics":
            return True
        if self.retrieved_at is None:
            return self.provenance in ("exchange_query", "explicit_validated_config")
        if max_age_seconds is None:
            return True
        now = datetime.now(timezone.utc)
        rt = self.retrieved_at if self.retrieved_at.tzinfo else self.retrieved_at.replace(tzinfo=timezone.utc)
        age = (now - rt).total_seconds()
        return -10.0 <= age <= max_age_seconds

    def to_dict(self) -> Dict[str, Any]:
        return {
            "mode": self.mode,
            "exchange": self.exchange,
            "account_id": self.account_id,
            "environment": self.environment,
            "market_type": self.market_type,
            "provenance": self.provenance,
            "retrieved_at": self.retrieved_at.isoformat() if self.retrieved_at else None,
            "is_authoritative": self.is_authoritative,
            "error": self.error,
        }


def classify_protective_order_semantics(order: 'ExchangeOrder') -> Tuple[str, Optional[str]]:
    """
    Phase 9.5 Sec 6: Tách biệt tuyệt đối execution type (market/limit) với semantic protection type
    (STOP_LOSS / TAKE_PROFIT / TRAILING_STOP / UNVERIFIED / NONE).
    CẤM suy diễn SL chỉ từ triggerPrice/stopPrice trên Bybit khi thiếu stopOrderType!
    """
    ex = str(getattr(order, "exchange", "") or "").lower().strip()
    o_type = str(getattr(order, "type", "") or "").lower().replace("-", "_").strip()
    exec_type = str(getattr(order, "execution_type", "") or "").lower().strip()
    explicit_sem = getattr(order, "protection_semantic_type", None)
    raw = getattr(order, "raw_data", None)
    raw_info = raw.get("info", {}) if (isinstance(raw, dict) and isinstance(raw.get("info"), dict)) else {}

    raw_sot = None
    if isinstance(raw, dict):
        for cand in (raw_info.get("stopOrderType"), raw.get("stopOrderType")):
            if cand is not None and str(cand).strip() != "":
                raw_sot = str(cand).strip()
                break

    sot_norm = raw_sot.lower().replace("-", "").replace("_", "").replace(" ", "") if raw_sot else ""
    sot_sem: Optional[str] = None
    if raw_sot:
        if sot_norm in ("takeprofit", "partialtakeprofit"):
            sot_sem = "TAKE_PROFIT"
        elif sot_norm in ("stoploss", "partialstoploss", "stop", "tpslorder"):
            # Note: Bybit conditional StopLoss / PartialStopLoss / Stop -> STOP_LOSS; generic TpSlOrder requires type check
            if sot_norm == "tpslorder":
                return "UNVERIFIED", f"AMBIGUOUS_BYBIT_STOP_ORDER_TYPE:{raw_sot}"
            sot_sem = "STOP_LOSS"
        elif sot_norm == "trailingstop":
            sot_sem = "TRAILING_STOP"
        else:
            return "UNVERIFIED", f"UNKNOWN_BYBIT_STOP_ORDER_TYPE:{raw_sot}"

    # Semantic derived solely from explicit protective order type names (not bare market/limit!)
    type_sem: Optional[str] = None
    if o_type in ("stop_loss", "stop_loss_limit", "stop_market", "stop_limit", "stop"):
        type_sem = "STOP_LOSS"
    elif o_type in ("take_profit", "take_profit_limit", "take_profit_market"):
        type_sem = "TAKE_PROFIT"
    elif o_type in ("trailing_stop", "trailing_stop_market"):
        type_sem = "TRAILING_STOP"

    # Conflict check between stopOrderType and normalized order type / explicit semantic
    if sot_sem and type_sem and sot_sem != type_sem and not (sot_sem == "TRAILING_STOP" and type_sem == "STOP_LOSS"):
        return "UNVERIFIED", f"CONFLICTING_PROTECTION_SEMANTIC_TYPE:stopOrderType={raw_sot}/type={o_type}"

    if explicit_sem:
        exp_u = str(explicit_sem).upper().strip()
        if exp_u == "UNVERIFIED":
            return "UNVERIFIED", "UNVERIFIED_PROTECTION_SEMANTIC_TYPE"
        if exp_u in ("STOP_LOSS", "TAKE_PROFIT", "TRAILING_STOP"):
            if sot_sem and exp_u != sot_sem and not (exp_u == "TRAILING_STOP" and sot_sem == "STOP_LOSS"):
                return "UNVERIFIED", f"CONFLICTING_PROTECTION_SEMANTIC_TYPE:semantic={exp_u}/stopOrderType={raw_sot}"
            if type_sem and exp_u != type_sem and not (exp_u == "TRAILING_STOP" and type_sem == "STOP_LOSS"):
                return "UNVERIFIED", f"CONFLICTING_PROTECTION_SEMANTIC_TYPE:semantic={exp_u}/type={o_type}"
            return exp_u, None
        return "UNVERIFIED", f"UNKNOWN_PROTECTION_SEMANTIC_TYPE:{explicit_sem}"

    if sot_sem:
        return sot_sem, None
    if type_sem:
        return type_sem, None

    has_trig = (
        getattr(order, "stop_price", None) is not None
        or getattr(order, "trigger_price", None) is not None
    )
    if ex == "bybit" and has_trig:
        return "UNVERIFIED", "MISSING_BYBIT_STOP_ORDER_TYPE"

    if has_trig:
        return "UNVERIFIED", f"AMBIGUOUS_CONDITIONAL_ORDER_TYPE:{o_type or 'MISSING'}"

    return "NONE", None


def validate_bybit_trigger_direction(
    order: 'ExchangeOrder',
    expected_position_side: str,
    protection_type: str,
    require_direction: bool = True,
) -> Tuple[bool, str, bool]:
    """
    Phase 9.5 Sec 7: Chính sách triggerDirection tập trung cho Bybit V5 Conditional Orders.
      1 = rises to triggerPrice
      2 = falls to triggerPrice
    LONG SL/TRAILING_STOP -> 2, SHORT SL/TRAILING_STOP -> 1
    LONG TP -> 1, SHORT TP -> 2
    Returns (ok, reason_code, is_unverified)
    """
    ex = str(getattr(order, "exchange", "") or "").lower().strip()
    if ex != "bybit":
        return True, "OK", False

    ptype_u = str(protection_type or "").upper().strip()
    is_sl = ptype_u in ("STOP_LOSS", "SL", "TRAILING_STOP", "TRAILING_SL")
    is_tp = ptype_u in ("TAKE_PROFIT", "TP", "TP1", "TP2")
    if not (is_sl or is_tp):
        return True, "OK", False

    pos_u = str(expected_position_side or "").upper().strip()
    pos_norm = "LONG" if pos_u in ("LONG", "BUY") else ("SHORT" if pos_u in ("SHORT", "SELL") else pos_u)
    if pos_norm not in ("LONG", "SHORT"):
        return False, f"INVALID_POSITION_SIDE_FOR_TRIGGER_DIRECTION:{expected_position_side}", True

    expected_td = (2 if pos_norm == "LONG" else 1) if is_sl else (1 if pos_norm == "LONG" else 2)

    o_td = getattr(order, "trigger_direction", None)
    raw = getattr(order, "raw_data", None)
    raw_info = raw.get("info", {}) if (isinstance(raw, dict) and isinstance(raw.get("info"), dict)) else {}
    if o_td is None and isinstance(raw, dict):
        raw_td = raw.get("triggerDirection") if "triggerDirection" in raw else raw_info.get("triggerDirection")
        if raw_td not in (None, ""):
            try:
                o_td = int(raw_td)
            except (ValueError, TypeError):
                return False, f"INVALID_BYBIT_TRIGGER_DIRECTION:{raw_td!r}", True

    if o_td is None:
        if require_direction:
            return False, "MISSING_BYBIT_TRIGGER_DIRECTION", True
        return True, "OK", False

    try:
        td_int = int(o_td)
    except (ValueError, TypeError):
        return False, f"INVALID_BYBIT_TRIGGER_DIRECTION:{o_td!r}", True

    if td_int not in (1, 2):
        return False, f"INVALID_BYBIT_TRIGGER_DIRECTION:{td_int}", True

    if td_int != expected_td:
        return False, f"TRIGGER_DIRECTION_MISMATCH:expected={expected_td},actual={td_int}", False

    return True, "OK", False


def is_verified_close_all_order(order: 'ExchangeOrder') -> Tuple[bool, str]:
    """
    Phase 9.5 Sec 4: Tách biệt tuyệt đối Bybit closeOnTrigger với verified full-position close-all.
    Bybit closeOnTrigger=True CHỈ ưu tiên giảm margin khi kích hoạt, KHÔNG đồng nghĩa đóng 100% vị thế!
    Chỉ cho phép bỏ qua kiểm tra qty khi Exchange Order có close-all semantics ĐÃ ĐƯỢC XÁC MINH.
    """
    if not getattr(order, "parse_verified", True):
        return False, "UNVERIFIED_CLOSE_ALL_ORDER_PARSE"

    ex = str(getattr(order, "exchange", "") or "").lower().strip()
    close_pos = bool(getattr(order, "close_position", False))
    close_all_ver = bool(getattr(order, "close_all_verified", False))
    close_on_trig = bool(getattr(order, "close_on_trigger", False))

    raw = getattr(order, "raw_data", None)
    raw_info = raw.get("info", {}) if (isinstance(raw, dict) and isinstance(raw.get("info"), dict)) else {}

    if ex == "bybit":
        # Bybit V5: closeOnTrigger is NOT full close-all! Only explicit tpslMode=Full position TP/SL is full close-all
        tpsl_mode = str(raw_info.get("tpslMode") or (raw.get("tpslMode") if isinstance(raw, dict) else "") or "").strip()
        if tpsl_mode.lower() == "full" and close_all_ver and not close_on_trig:
            return True, "VERIFIED_BYBIT_FULL_TPSL"
        if close_pos or close_all_ver:
            return False, "INVALID_BYBIT_CLOSE_ALL_SEMANTICS"
        return False, "QTY_BASED_ORDER"

    if ex == "binance":
        o_type = str(getattr(order, "type", "") or "").lower().strip()
        if close_pos:
            if o_type not in ("stop_market", "take_profit_market", "trailing_stop_market"):
                return False, f"INVALID_BINANCE_CLOSE_POSITION_TYPE:{o_type}"
            raw_cp = raw.get("closePosition") if isinstance(raw, dict) and "closePosition" in raw else raw_info.get("closePosition")
            if isinstance(raw, dict) and raw_cp is not None and str(raw_cp).lower() != "true" and raw_cp is not True:
                return False, "CONTRADICTORY_CLOSE_POSITION_METADATA"
            if not getattr(order, "raw_metadata_complete", True):
                return False, "UNVERIFIED_CLOSE_ALL_METADATA"
            return True, "VERIFIED_BINANCE_CLOSE_POSITION"
        return False, "QTY_BASED_ORDER"

    if close_pos and close_all_ver:
        return True, "VERIFIED_CLOSE_ALL"
    if close_pos and not close_all_ver:
        return False, "UNVERIFIED_CLOSE_ALL_METADATA"
    return False, "QTY_BASED_ORDER"


def validate_protective_order_position_association(
    order: 'ExchangeOrder',
    exchange_name: str,
    symbol: str,
    expected_position_side: str,
    market_type: str = "futures",
    position_mode: Optional[str] = None,
    expected_position_index: Optional[int] = None,
    environment: Optional[str] = None,
    account_id: Optional[str] = None,
    strict_position_metadata: bool = True,
    require_env_and_account: bool = False,
    require_active_status: bool = True
) -> Tuple[bool, str, bool]:
    """
    Phase 9.4/9.5 Sec 5: Cổng xác thực gắn kết vị thế - lệnh bảo vệ TẬP TRUNG DUY NHẤT,
    dùng chung cho verify_position_protection(), reconcile_symbol(), và _reconcile_protection_intent_against_open_orders().

    Returns: (is_valid, reason_code_or_msg, is_unverified_metadata)
      - Mặc định strict_position_metadata=True (Fail-Closed).
      - KHÔNG BAO GIỜ chấp nhận Binance futures khi position_mode là None hoặc 'unknown'.
      - KHÔNG BAO GIỜ chấp nhận lệnh SHORT bảo vệ cho vị thế LONG (hoặc ngược lại).
    """
    if not getattr(order, "parse_verified", True):
        errs = getattr(order, "parse_errors", None) or ["MALFORMED_OR_INCOMPLETE_ORDER_METADATA"]
        return False, f"ORDER_PARSE_UNVERIFIED: {'; '.join(errs)}", True

    ex_norm = str(exchange_name or "").lower().strip()
    o_ex = str(getattr(order, "exchange", "") or "").lower().strip()
    if o_ex and ex_norm and o_ex != ex_norm:
        return False, f"EXCHANGE_MISMATCH: expected {ex_norm}, got {o_ex}", False

    target_sym_clean = str(symbol or "").replace("/", "").replace("_", "").replace(":USDT", "").upper()
    o_sym_clean = str(getattr(order, "symbol", "") or "").replace("/", "").replace("_", "").replace(":USDT", "").upper()
    if target_sym_clean and o_sym_clean != target_sym_clean:
        return False, f"SYMBOL_MISMATCH: expected {symbol}, got {getattr(order, 'symbol', '')}", False

    if environment is not None:
        env_norm = str(environment).lower().strip()
        o_env = getattr(order, "environment", None)
        if o_env is None or not str(o_env).strip():
            if require_env_and_account:
                return False, f"MISSING_ORDER_ENVIRONMENT: expected {env_norm}, got None", True
        elif str(o_env).lower().strip() != env_norm:
            return False, f"ENVIRONMENT_MISMATCH: expected {env_norm}, got {o_env}", False

    if account_id is not None:
        acc_norm = str(account_id).lower().strip()
        o_acc = getattr(order, "account_id", None)
        if o_acc is None or not str(o_acc).strip():
            if require_env_and_account:
                return False, f"MISSING_ORDER_ACCOUNT: expected {acc_norm}, got None", True
        elif str(o_acc).lower().strip() != acc_norm:
            return False, f"ACCOUNT_MISMATCH: expected {acc_norm}, got {o_acc}", False

    if require_active_status:
        o_status = str(getattr(order, "status", "") or "").lower().strip()
        if o_status not in ("open", "new", "partially_filled", "untriggered"):
            return False, f"INVALID_ORDER_STATUS: {o_status or 'MISSING'}", True

    exp_pos_norm = "LONG" if str(expected_position_side).upper().strip() in ("LONG", "BUY") else (
        "SHORT" if str(expected_position_side).upper().strip() in ("SHORT", "SELL") else str(expected_position_side).upper().strip()
    )
    expected_close_side = "SELL" if exp_pos_norm == "LONG" else "BUY"

    o_side = str(getattr(order, "side", "") or "").upper().strip()
    if not o_side:
        return False, "MISSING_ORDER_SIDE", True
    if o_side != expected_close_side:
        return False, f"ORDER_SIDE_MISMATCH: expected {expected_close_side} for {exp_pos_norm}, got {o_side}", False

    pos_mode_norm = str(position_mode).lower().strip() if position_mode is not None else None
    if pos_mode_norm == "":
        pos_mode_norm = None
    if pos_mode_norm == "unknown":
        return False, "UNKNOWN_POSITION_MODE", True

    is_hedge = (pos_mode_norm == "hedge") if pos_mode_norm in ("hedge", "one_way") else None
    mtype_norm = str(market_type or "futures").lower().strip()

    raw_data = getattr(order, "raw_data", None)
    raw_info = raw_data.get("info", {}) if (isinstance(raw_data, dict) and isinstance(raw_data.get("info"), dict)) else {}

    # 1. Binance Futures Position Association (`positionSide`)
    o_pos_side = getattr(order, "position_side", None)
    if o_pos_side is None and isinstance(raw_data, dict):
        o_pos_side = raw_data.get("positionSide") or raw_info.get("positionSide")
    o_ps_norm = str(o_pos_side).upper().strip() if (o_pos_side is not None and str(o_pos_side).strip()) else None

    if ex_norm == "binance" and mtype_norm == "futures":
        if is_hedge is True:
            if o_ps_norm is None:
                return False, "MISSING_POSITION_SIDE_IN_HEDGE_MODE", True
            if o_ps_norm == "BOTH":
                return False, f"HEDGE_MODE_REJECTS_BOTH_POSITION_SIDE: expected {exp_pos_norm}, got BOTH", False
            if o_ps_norm != exp_pos_norm:
                return False, f"POSITION_ASSOCIATION_MISMATCH: expected {exp_pos_norm}, got positionSide={o_ps_norm}", False
        elif is_hedge is False:
            if o_ps_norm in ("LONG", "SHORT"):
                return False, f"ONE_WAY_MODE_REJECTS_HEDGE_POSITION_SIDE: got {o_ps_norm}", False
            if o_ps_norm is not None and o_ps_norm != "BOTH":
                return False, f"INVALID_ONE_WAY_POSITION_SIDE: got {o_ps_norm}", False
            if strict_position_metadata and o_ps_norm != "BOTH":
                return False, "MISSING_POSITION_SIDE_IN_ONE_WAY_MODE", True
        else:
            # Fail-closed (Phase 9.5 Sec 5): UNKNOWN/missing position mode cannot pass Binance Futures validation!
            if o_ps_norm in ("LONG", "SHORT") and o_ps_norm != exp_pos_norm:
                return False, f"POSITION_ASSOCIATION_MISMATCH: expected {exp_pos_norm}, got positionSide={o_ps_norm}", False
            return False, "UNKNOWN_OR_MISSING_BINANCE_POSITION_MODE", True
    elif o_ps_norm in ("LONG", "SHORT") and o_ps_norm != exp_pos_norm:
        return False, f"POSITION_ASSOCIATION_MISMATCH: expected {exp_pos_norm}, got {o_ps_norm}", False

    # 2. Bybit Futures Position Association (`positionIdx`)
    o_pos_idx = getattr(order, "position_index", None)
    if o_pos_idx is None and isinstance(raw_data, dict):
        raw_pidx = raw_data.get("positionIdx") if "positionIdx" in raw_data else raw_info.get("positionIdx")
        if raw_pidx is not None:
            try:
                o_pos_idx = int(raw_pidx)
            except (ValueError, TypeError):
                return False, f"INVALID_POSITION_INDEX: {raw_pidx!r}", True

    if ex_norm == "bybit" and mtype_norm == "futures":
        if is_hedge is None and expected_position_index is None:
            return False, "UNKNOWN_OR_MISSING_BYBIT_POSITION_MODE", True
        if is_hedge is False and expected_position_index is not None and int(expected_position_index) != 0:
            return False, f"ONE_WAY_MODE_CONFLICTS_WITH_EXPECTED_POSITION_INDEX: expected 0, caller_supplied={expected_position_index}", False
        if is_hedge is True and expected_position_index is not None:
            exp_hedge_idx = 1 if exp_pos_norm == "LONG" else 2
            if int(expected_position_index) != exp_hedge_idx:
                return False, f"HEDGE_MODE_CONFLICTS_WITH_EXPECTED_POSITION_INDEX: expected {exp_hedge_idx} for {exp_pos_norm}, caller_supplied={expected_position_index}", False
        if expected_position_index is not None:
            if o_pos_idx is None:
                return False, f"MISSING_POSITION_INDEX: expected {expected_position_index}, got None", True
            if int(o_pos_idx) != int(expected_position_index):
                return False, f"POSITION_INDEX_MISMATCH: expected {expected_position_index}, got {o_pos_idx}", False
        elif is_hedge is True:
            if o_pos_idx is None:
                return False, "MISSING_POSITION_INDEX_IN_BYBIT_HEDGE_MODE", True
            exp_idx = 1 if exp_pos_norm == "LONG" else 2
            if int(o_pos_idx) != exp_idx:
                return False, f"POSITION_INDEX_MISMATCH: expected {exp_idx} for {exp_pos_norm}, got {o_pos_idx}", False
        elif is_hedge is False:
            if o_pos_idx is None:
                if strict_position_metadata:
                    return False, "MISSING_POSITION_INDEX_IN_ONE_WAY_MODE", True
            elif int(o_pos_idx) != 0:
                return False, f"ONE_WAY_MODE_REJECTS_HEDGE_POSITION_INDEX: got {o_pos_idx}", False
        else:
            if o_pos_idx is not None:
                if (exp_pos_norm == "LONG" and int(o_pos_idx) == 2) or (exp_pos_norm == "SHORT" and int(o_pos_idx) == 1):
                    return False, f"POSITION_INDEX_SIDE_CONFLICT: idx={o_pos_idx}, side={exp_pos_norm}", False
            elif strict_position_metadata:
                return False, "MISSING_POSITION_INDEX", True
    elif expected_position_index is not None and ex_norm != "binance":
        if o_pos_idx is None:
            return False, f"MISSING_POSITION_INDEX: expected {expected_position_index}, got None", True
        if int(o_pos_idx) != int(expected_position_index):
            return False, f"POSITION_INDEX_MISMATCH: expected {expected_position_index}, got {o_pos_idx}", False
    elif o_pos_idx is not None:
        if (exp_pos_norm == "LONG" and int(o_pos_idx) == 2) or (exp_pos_norm == "SHORT" and int(o_pos_idx) == 1):
            return False, f"POSITION_INDEX_SIDE_CONFLICT: idx={o_pos_idx}, side={exp_pos_norm}", False

    # 3. Closing / Reduce-Only Semantics (P1-B)
    # Futures One-way (Binance BOTH) and Bybit Futures require explicit reduceOnly or verified close-all semantics.
    if mtype_norm == "futures":
        is_close_all_ok, _ = is_verified_close_all_order(order)
        is_ro = getattr(order, "is_reduce_only", False) is True
        if ex_norm == "binance" and is_hedge is False:
            if not (is_ro or is_close_all_ok):
                return False, "MISSING_CLOSING_OR_REDUCE_ONLY_SEMANTICS: Binance One-way protection requires reduceOnly or closePosition", False
        elif ex_norm == "bybit":
            if not (is_ro or is_close_all_ok):
                return False, "MISSING_CLOSING_OR_REDUCE_ONLY_SEMANTICS: Bybit Futures protection requires reduceOnly or verified tpslMode=Full", False

    return True, "OK", False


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
    UNKNOWN_PROTECTION_STATE = "UNKNOWN_PROTECTION_STATE"
    MANUAL_HALT = "MANUAL_HALT"


class ExchangePosition:
    """Biểu diễn vị thế thực tế lấy trực tiếp từ Exchange (Phase 9.5 position metadata & provenance)"""
    def __init__(
        self,
        symbol: str,
        side: str,
        quantity: float,
        entry_price: float = 0.0,
        leverage: float = 1.0,
        exchange: str = "binance",
        liquidation_price: Optional[float] = None,
        unrealized_pnl: float = 0.0,
        stop_loss: Optional[float] = None,
        take_profit: Optional[float] = None,
        raw_data: Optional[Dict[str, Any]] = None,
        position_idx: Optional[int] = None,
        environment: Optional[str] = None,
        account_id: Optional[str] = None,
        market_type: str = "futures",
        position_mode: Optional[str] = None,
        metadata_provenance: Optional[str] = None,
        fetched_at: Optional[datetime] = None,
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
        self.position_idx = position_idx
        self.environment = str(environment).lower().strip() if environment else None
        self.account_id = str(account_id).lower().strip() if account_id else None
        self.market_type = str(market_type or "futures").lower().strip()
        self.position_mode = str(position_mode).lower().strip() if position_mode else None
        self.metadata_provenance = metadata_provenance
        self.fetched_at = fetched_at
        if position_idx is not None and "positionIdx" not in self.raw_data:
            self.raw_data["positionIdx"] = position_idx

        # Trích xuất hoặc lưu native SL / TP
        self.stop_loss = float(stop_loss) if stop_loss is not None else None
        self.take_profit = float(take_profit) if take_profit is not None else None
        if self.stop_loss is None and self.raw_data:
            info = self.raw_data.get("info", {}) if isinstance(self.raw_data, dict) else {}
            sl_val = self.raw_data.get("stopLoss") or info.get("stopLoss") or info.get("stop_loss")
            if sl_val:
                try:
                    self.stop_loss = float(sl_val)
                except Exception:
                    pass
        if self.take_profit is None and self.raw_data:
            info = self.raw_data.get("info", {}) if isinstance(self.raw_data, dict) else {}
            tp_val = self.raw_data.get("takeProfit") or info.get("takeProfit") or info.get("take_profit")
            if tp_val:
                try:
                    self.take_profit = float(tp_val)
                except Exception:
                    pass

    def to_dict(self) -> Dict[str, Any]:
        return {
            "symbol": self.symbol,
            "side": self.side,
            "quantity": self.quantity,
            "entry_price": self.entry_price,
            "leverage": self.leverage,
            "exchange": self.exchange,
            "environment": self.environment,
            "account_id": self.account_id,
            "market_type": self.market_type,
            "position_mode": self.position_mode,
            "position_idx": self.position_idx,
            "metadata_provenance": self.metadata_provenance,
            "fetched_at": self.fetched_at.isoformat() if isinstance(self.fetched_at, datetime) else None,
            "liquidation_price": self.liquidation_price,
            "unrealized_pnl": self.unrealized_pnl,
            "stop_loss": self.stop_loss,
            "take_profit": self.take_profit
        }


class OrderPresenceState(str, Enum):
    """Phân tách rạch ròi trạng thái HIỆN DIỆN vs TÍNH HỢP LỆ của lệnh trên sàn (Phase 9.4 Sec 6)"""
    ORDER_PRESENT_VERIFIED = "order_present_verified"
    ORDER_PRESENT_UNVERIFIABLE = "order_present_unverifiable"
    ORDER_ABSENT_VERIFIED = "order_absent_verified"
    SNAPSHOT_UNVERIFIED = "snapshot_unverified"


@dataclass
class OrderReconciliationResult:
    """Kết quả đối soát lệnh bảo vệ có cấu trúc, giữ tương thích ngược unpacking 3-tuple (ok, matched, reason)."""
    presence_state: OrderPresenceState
    is_valid_protection: bool
    matched_order: Optional['ExchangeOrder']
    reason: str
    reason_codes: List[str] = field(default_factory=list)
    candidate_orders: List['ExchangeOrder'] = field(default_factory=list)

    def __bool__(self) -> bool:
        return bool(self.is_valid_protection)

    def __iter__(self):
        return iter((self.is_valid_protection, self.matched_order, self.reason))

    def __getitem__(self, idx):
        return (self.is_valid_protection, self.matched_order, self.reason)[idx]


class ExchangeOrder:
    """Biểu diễn lệnh đang treo lấy trực tiếp từ Exchange (Phase 9.4/9.5 metadata-preserving & semantic separation)"""
    def __init__(
        self,
        id: str,
        symbol: str,
        type: str,
        side: str,
        amount: Optional[float],
        price: Optional[float] = None,
        stop_price: Optional[float] = None,
        status: str = "open",
        client_order_id: Optional[str] = None,
        exchange: str = "binance",
        is_reduce_only: bool = False,
        environment: Optional[str] = None,
        account_id: Optional[str] = None,
        position_side: Optional[str] = None,
        position_index: Optional[int] = None,
        trigger_price: Optional[float] = None,
        raw_data: Optional[Dict[str, Any]] = None,
        fetched_at: Optional[datetime] = None,
        is_algo_order: bool = False,
        algo_order_id: Optional[str] = None,
        close_position: bool = False,
        trigger_direction: Optional[int] = None,
        working_type: Optional[str] = None,
        parse_verified: bool = True,
        parse_errors: Optional[List[str]] = None,
        raw_metadata_complete: bool = True,
        raw_amount_decimal: Optional[Decimal] = None,
        raw_remaining_decimal: Optional[Decimal] = None,
        raw_stop_price_decimal: Optional[Decimal] = None,
        execution_type: Optional[str] = None,
        protection_semantic_type: Optional[str] = None,
        close_on_trigger: bool = False,
        close_all_verified: Optional[bool] = None,
        position_mode: Optional[str] = None,
    ):
        self.id = str(id)
        self.symbol = str(symbol) if symbol is not None else ""
        self.type = str(type or "").lower()
        self.side = str(side or "").upper()
        self.amount = float(amount) if amount is not None else 0.0
        self.price = float(price) if price is not None else None
        self.stop_price = float(stop_price) if stop_price is not None else None
        self.trigger_price = float(trigger_price) if trigger_price is not None else self.stop_price
        self.status = str(status or "").lower()
        self.client_order_id = client_order_id
        self.exchange = str(exchange or "binance").lower()
        self.is_reduce_only = bool(is_reduce_only)
        self.environment = str(environment).lower().strip() if environment else None
        self.account_id = str(account_id).lower().strip() if account_id else None
        self.position_side = str(position_side).upper().strip() if position_side else None
        self.position_index = int(position_index) if position_index is not None else None
        self.raw_data = raw_data or {}
        self.fetched_at = fetched_at
        self.is_algo_order = bool(is_algo_order)
        self.algo_order_id = str(algo_order_id) if algo_order_id is not None else None
        self.close_on_trigger = bool(close_on_trigger)
        # Never treat Bybit closeOnTrigger as close_position!
        self.close_position = bool(close_position) and not (self.exchange == "bybit" and self.close_on_trigger)
        if close_all_verified is None:
            self.close_all_verified = bool(
                self.close_position
                and self.exchange == "binance"
                and self.type in ("stop_market", "take_profit_market", "trailing_stop_market")
                and bool(parse_verified)
                and bool(raw_metadata_complete)
            )
        else:
            self.close_all_verified = bool(close_all_verified)
        self.execution_type = str(execution_type).lower().strip() if execution_type else None
        self.protection_semantic_type = str(protection_semantic_type).upper().strip() if protection_semantic_type else None
        self.position_mode = str(position_mode).lower().strip() if position_mode else None
        self.trigger_direction = int(trigger_direction) if trigger_direction is not None else None
        self.working_type = str(working_type) if working_type is not None else None
        self.parse_verified = bool(parse_verified)
        self.parse_errors = list(parse_errors or [])
        self.raw_metadata_complete = bool(raw_metadata_complete)
        self.raw_amount_decimal = (
            raw_amount_decimal if isinstance(raw_amount_decimal, Decimal)
            else (Decimal(str(amount)) if amount is not None else None)
        )
        self.raw_remaining_decimal = (
            raw_remaining_decimal if isinstance(raw_remaining_decimal, Decimal)
            else self.raw_amount_decimal
        )
        self.raw_stop_price_decimal = (
            raw_stop_price_decimal if isinstance(raw_stop_price_decimal, Decimal)
            else (Decimal(str(trigger_price if trigger_price is not None else stop_price))
                  if (trigger_price is not None or stop_price is not None) else None)
        )

    def to_dict(self) -> Dict[str, Any]:
        return {
            "id": self.id,
            "algo_order_id": self.algo_order_id,
            "is_algo_order": self.is_algo_order,
            "symbol": self.symbol,
            "type": self.type,
            "execution_type": self.execution_type,
            "protection_semantic_type": self.protection_semantic_type,
            "side": self.side,
            "amount": self.amount,
            "price": self.price,
            "stop_price": self.stop_price,
            "trigger_price": self.trigger_price,
            "trigger_direction": self.trigger_direction,
            "working_type": self.working_type,
            "close_position": self.close_position,
            "close_on_trigger": self.close_on_trigger,
            "close_all_verified": self.close_all_verified,
            "status": self.status,
            "client_order_id": self.client_order_id,
            "exchange": self.exchange,
            "environment": self.environment,
            "account_id": self.account_id,
            "position_side": self.position_side,
            "position_index": self.position_index,
            "position_mode": self.position_mode,
            "is_reduce_only": self.is_reduce_only,
            "parse_verified": self.parse_verified,
            "parse_errors": self.parse_errors,
            "raw_metadata_complete": self.raw_metadata_complete,
        }


def build_complete_snapshot_coverage(
    exchange: str,
    market_type: str = "futures",
    environment: str = "testnet",
    account_id: str = "primary",
    symbol_scope: str = "ALL_SYMBOLS",
    snapshot_kind: str = "open_orders",
    conditional_required: Optional[bool] = None,
    fetched_at: Optional[datetime] = None,
) -> Dict[str, Any]:
    """Tạo metadata snapshot_coverage đầy đủ, có thẩm quyền (P1-D)."""
    ex = str(exchange or "").lower().strip()
    mt = str(market_type or "futures").lower().strip()
    env = str(environment or "testnet").lower().strip()
    acc = str(account_id or "primary").lower().strip()
    kind = str(snapshot_kind or "open_orders").lower().strip()
    if conditional_required is None:
        conditional_required = bool(kind != "positions" and ex in ("binance", "bybit") and mt in ("futures", "swap", "linear"))
    ts_val = (fetched_at or datetime.now(timezone.utc)).isoformat()
    return {
        "exchange": ex,
        "account_id": acc,
        "environment": env,
        "market_type": mt,
        "symbol_scope": str(symbol_scope or "ALL_SYMBOLS").strip() or "ALL_SYMBOLS",
        "snapshot_kind": kind,
        "standard_endpoint_status": "OK",
        "conditional_endpoint_required": bool(conditional_required),
        "conditional_endpoint_status": "OK" if conditional_required else "NOT_APPLICABLE",
        "pagination_complete": True,
        "fetched_at": ts_val,
        "is_complete": True,
    }


@dataclass
class ExchangeFetchResult:
    """
    Kết quả truy vấn dữ liệu từ sàn giao dịch theo chuẩn Fail-Closed.
    SUCCESS + [] = Đã xác minh thành công, không có position/order.
    SUCCESS + [...] = Đã lấy thành công dữ liệu position/order.
    ERROR = Không thể xác minh trạng thái exchange do lỗi mạng/API/Auth.
    UNSUPPORTED = Endpoint hoặc chức năng không được sàn hỗ trợ.
    UNVERIFIED = Dữ liệu trả về sai cấu trúc, phân trang dở hoặc thiếu endpoint điều kiện.
    """
    success: bool
    status: FetchStatus = FetchStatus.SUCCESS
    data: Optional[Any] = None
    error_code: Optional[str] = None
    error_message: Optional[str] = None
    exchange: str = ""
    market_type: str = "futures"
    environment: str = "testnet"
    account_id: str = "primary"
    fetched_at: Optional[datetime] = None
    provenance: Optional[str] = None
    evidence_source: Optional[str] = None
    untrusted: bool = False
    snapshot_coverage: Optional[Dict[str, Any]] = None

    @property
    def is_complete(self) -> bool:
        if not self.success or self.status != FetchStatus.SUCCESS or self.untrusted:
            return False
        if self.fetched_at is None or not isinstance(self.fetched_at, datetime):
            return False
        cov = self.snapshot_coverage
        if not isinstance(cov, dict):
            return False
        if cov.get("is_complete") is not True:
            return False
        if cov.get("standard_endpoint_status") != "OK":
            return False
        if cov.get("pagination_complete") is not True:
            return False

        # Mandatory snapshot provenance scope
        cov_ex = str(cov.get("exchange") or "").lower().strip()
        cov_mt = str(cov.get("market_type") or "").lower().strip()
        cov_env = str(cov.get("environment") or "").lower().strip()
        cov_acc = str(cov.get("account_id") or "").lower().strip()
        if not (cov_ex and cov_mt and cov_env and cov_acc):
            return False
        self_ex = str(self.exchange or "").lower().strip()
        if self_ex and cov_ex != self_ex:
            return False
        self_mt = str(self.market_type or "").lower().strip()
        if self_mt and cov_mt != self_mt:
            return False
        self_env = str(self.environment or "").lower().strip()
        if self_env and cov_env != self_env:
            return False
        self_acc = str(self.account_id or "").lower().strip()
        if self_acc and cov_acc != self_acc:
            return False

        if cov.get("conditional_endpoint_required") is True:
            if cov.get("conditional_endpoint_status") != "OK":
                return False

        snap_kind = str(cov.get("snapshot_kind") or "").lower().strip()
        is_orders_snapshot = (snap_kind != "positions")
        if is_orders_snapshot and cov_ex in ("binance", "bybit") and cov_mt in ("futures", "swap", "linear"):
            if cov.get("conditional_endpoint_required") is not True or cov.get("conditional_endpoint_status") != "OK":
                return False
            if not str(cov.get("symbol_scope") or "").strip():
                return False

        return True

    def __post_init__(self):
        if not self.success and self.status == FetchStatus.SUCCESS:
            err_code_upper = str(self.error_code or "").upper()
            err_msg_lower = str(self.error_message or "").lower()
            if err_code_upper in ("UNSUPPORTED", "UNSUPPORTED_API", "MISSING_ADAPTER_METHOD", "CONDITIONAL_ENDPOINT_UNSUPPORTED") or "unsupported" in err_msg_lower:
                self.status = FetchStatus.UNSUPPORTED
            elif err_code_upper in ("INVALID_SCHEMA", "UNVERIFIED", "PAGINATION_INCOMPLETE", "ORDER_PARSE_UNVERIFIED") or "invalid" in err_msg_lower:
                self.status = FetchStatus.UNVERIFIED
            else:
                self.status = FetchStatus.ERROR


class ExchangeLiveState:
    """Biểu diễn trạng thái toàn cục lấy từ sàn thời gian thực, có xác thực lỗi Fail-Closed"""
    def __init__(
        self,
        pos_map: Dict[str, List[ExchangePosition]],
        ord_map: Dict[str, List[ExchangeOrder]],
        fetch_results: Optional[Dict[str, Dict[str, ExchangeFetchResult]]] = None,
        is_verified: bool = True,
        unverified_reasons: Optional[List[str]] = None
    ):
        self.pos_map = pos_map
        self.ord_map = ord_map
        self.fetch_results = fetch_results or {}
        self.is_verified = is_verified
        self.unverified_reasons = unverified_reasons or []

    def __iter__(self):
        return iter((self.pos_map, self.ord_map))

    def __getitem__(self, idx):
        return (self.pos_map, self.ord_map)[idx]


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
# 2B. DURABLE EXECUTION & ENVIRONMENT STORAGE ISOLATION
# ==============================================================================
def get_environment_storage_path(environment: Union[ExchangeEnvironment, str], filename: str) -> str:
    """Trả về đường dẫn file bền vững được phân tách tuyệt đối theo môi trường"""
    env_str = environment.value if isinstance(environment, ExchangeEnvironment) else str(environment).lower().strip()
    base_dir = os.path.dirname(os.path.abspath(__file__))
    target_dir = os.path.join(base_dir, "state", env_str)
    os.makedirs(target_dir, exist_ok=True)
    return os.path.join(target_dir, filename)


def is_first_time_initialization(
    environment: Union[ExchangeEnvironment, str],
    data_dir: Optional[str] = None,
    verify_exchange: bool = False
) -> bool:
    """
    Kiểm tra xem môi trường này là khởi tạo lần đầu thực sự hay đã từng vận hành.
    Fail-Closed: Thiếu .init_marker KHÔNG đồng nghĩa là khởi tạo lần đầu nếu tồn tại
    dữ liệu giao dịch, journal ý định lệnh, bản sao lưu, hoặc vị thế đang mở trên sàn.
    """
    env_str = environment.value if isinstance(environment, ExchangeEnvironment) else str(environment).lower().strip()
    target_dir = os.path.join(data_dir or os.path.join(os.path.dirname(os.path.abspath(__file__)), "state"), env_str)
    
    if not os.path.exists(target_dir):
        # Kiểm tra sàn nếu được yêu cầu trên môi trường có kết nối sàn thật/testnet
        if verify_exchange and env_str in ("testnet", "live", "demo"):
            return _verify_exchange_is_clean_on_init(env_str)
        return True

    marker_file = os.path.join(target_dir, ".init_marker")
    has_marker = os.path.exists(marker_file)

    # 1. Kiểm tra sự tồn tại của các file chứa bằng chứng thực thi
    state_files_to_check = [
        "order_intents.json",
        "protection_intents.json",
        "paper_trades.json",
        "trade_history.json",
        "execution_journal.json",
        "recovery_records.json"
    ]
    
    has_prior_evidence = False
    for fname in state_files_to_check:
        fpath = os.path.join(target_dir, fname)
        if os.path.exists(fpath):
            try:
                sz = os.path.getsize(fpath)
                if sz > 0:
                    with open(fpath, "r", encoding="utf-8") as f:
                        content = json.load(f)
                        if content:
                            has_prior_evidence = True
                            break
            except Exception:
                has_prior_evidence = True
                break

    try:
        dir_files = os.listdir(target_dir)
        for f in dir_files:
            if f.endswith(".bak") or f.endswith(".journal") or f.startswith(".tmp_recovery"):
                has_prior_evidence = True
                break
    except Exception:
        pass

    if has_marker:
        return False

    if has_prior_evidence:
        _log_event("WARNING", {
            "event": "UNINITIALIZED_STATE_WITH_EXISTING_EVIDENCE",
            "environment": env_str,
            "target_dir": target_dir,
            "message": "Phát hiện file trạng thái/journal nhưng thiếu .init_marker! Ngăn chặn khởi tạo đè rỗng."
        })
        return False

    # 2. Kiểm tra tài khoản sàn giao dịch thực tế nếu được bật (Startup Authorization Safety)
    if verify_exchange and env_str in ("testnet", "live", "demo"):
        return _verify_exchange_is_clean_on_init(env_str)

    return True


def _verify_exchange_is_clean_on_init(env_str: str) -> bool:
    """Xác minh sàn giao dịch hoàn toàn sạch (không có vị thế mở hoặc lệnh treo) trước khi cho phép init"""
    try:
        import multi_exchange_trader
        exchanges = getattr(config, "ACTIVE_TESTNET_EXCHANGES", ["binance", "bybit"])
        for ex in exchanges:
            pos_res = multi_exchange_trader.fetch_exchange_positions(exchange_name=ex, environment=env_str)
            if not pos_res.success:
                _log_event("WARNING", {
                    "event": "EXCHANGE_FETCH_UNVERIFIED_ON_INIT",
                    "exchange": ex,
                    "error": pos_res.error_message
                })
                return False  # Fail-closed: Không thể xác minh sàn rỗng
            if pos_res.data and any(getattr(p, "quantity", 0) > 0 for p in pos_res.data):
                _log_event("WARNING", {
                    "event": "ACTIVE_EXCHANGE_POSITIONS_ON_UNINITIALIZED_ACCOUNT",
                    "exchange": ex,
                    "message": "Phát hiện vị thế mở trên sàn nhưng thiếu local marker! Bác bỏ first-time initialization."
                })
                return False

            ord_res = multi_exchange_trader.fetch_exchange_open_orders(exchange_name=ex, symbol=None, environment=env_str)
            if not ord_res.success:
                return False
            if ord_res.data and len(ord_res.data) > 0:
                _log_event("WARNING", {
                    "event": "ACTIVE_EXCHANGE_ORDERS_ON_UNINITIALIZED_ACCOUNT",
                    "exchange": ex,
                    "message": "Phát hiện lệnh treo trên sàn nhưng thiếu local marker! Bác bỏ first-time initialization."
                })
                return False
        return True
    except Exception as ex_err:
        _log_event("ERROR", {"event": "INIT_EXCHANGE_VERIFICATION_EXCEPTION", "error": str(ex_err)})
        return False


def mark_environment_initialized(environment: Union[ExchangeEnvironment, str], data_dir: Optional[str] = None):
    """Ghi nhận marker đánh dấu môi trường đã được khởi tạo chính thức"""
    env_str = environment.value if isinstance(environment, ExchangeEnvironment) else str(environment).lower().strip()
    target_dir = os.path.join(data_dir or os.path.join(os.path.dirname(os.path.abspath(__file__)), "state"), env_str)
    os.makedirs(target_dir, exist_ok=True)
    marker_file = os.path.join(target_dir, ".init_marker")
    if not os.path.exists(marker_file):
        try:
            with open(marker_file, 'w', encoding='utf-8') as f:
                json.dump({
                    "initialized_at": datetime.now(timezone.utc).strftime('%Y-%m-%d %H:%M:%S UTC'),
                    "environment": env_str
                }, f)
        except Exception:
            pass



@dataclass
class OrderIntent:
    """Ý định đặt lệnh bền vững trước khi gửi qua network"""
    client_order_id: str
    exchange: str
    environment: str
    market_type: str
    symbol: str
    side: str
    quantity: float
    strategy: str = "UNKNOWN"
    account_id: str = "primary"
    price_hint: Optional[float] = None
    stop_loss: Optional[float] = None
    take_profit: Optional[float] = None
    state: str = PositionLifecycleState.INTENT_CREATED.value
    created_at: str = field(default_factory=lambda: datetime.now(timezone.utc).strftime('%Y-%m-%d %H:%M:%S UTC'))
    updated_at: str = field(default_factory=lambda: datetime.now(timezone.utc).strftime('%Y-%m-%d %H:%M:%S UTC'))
    exchange_order_id: Optional[str] = None
    filled_quantity: float = 0.0
    average_price: float = 0.0
    error: Optional[str] = None
    details: Dict[str, Any] = field(default_factory=dict)

    def to_dict(self) -> Dict[str, Any]:
        return {
            "client_order_id": self.client_order_id,
            "exchange": self.exchange,
            "environment": self.environment,
            "market_type": self.market_type,
            "symbol": self.symbol,
            "side": self.side,
            "quantity": self.quantity,
            "strategy": self.strategy,
            "account_id": self.account_id,
            "price_hint": self.price_hint,
            "stop_loss": self.stop_loss,
            "take_profit": self.take_profit,
            "state": self.state,
            "created_at": self.created_at,
            "updated_at": self.updated_at,
            "exchange_order_id": self.exchange_order_id,
            "filled_quantity": self.filled_quantity,
            "average_price": self.average_price,
            "error": self.error,
            "details": self.details,
        }

    @classmethod
    def from_dict(cls, d: Dict[str, Any]) -> 'OrderIntent':
        if not isinstance(d, dict):
            raise ExecutionStateCorruptedError("OrderIntent record is not a valid dict")
        try:
            cid = d.get("client_order_id")
            if not isinstance(cid, str) or not cid.strip():
                raise ExecutionStateCorruptedError("Malformed OrderIntent: missing or empty 'client_order_id'")
            pos_side_raw = d.get("side", "BUY")
            if str(pos_side_raw).upper().strip() not in VALID_POSITION_SIDES:
                raise ExecutionStateCorruptedError(f"Malformed OrderIntent: invalid side {pos_side_raw!r}")
            state_val = str(d.get("state", PositionLifecycleState.INTENT_CREATED.value)).upper().strip()
            if state_val not in VALID_ORDER_INTENT_STATES:
                raise ExecutionStateCorruptedError(f"Malformed OrderIntent: invalid state {d.get('state')!r}")
            return cls(
                client_order_id=cid,
                exchange=d.get("exchange", "binance"),
                environment=d.get("environment", "testnet"),
                market_type=d.get("market_type", "futures"),
                symbol=d.get("symbol", ""),
                side=pos_side_raw,
                quantity=_parse_finite_float(d.get("quantity", 0.0), "quantity", allow_none=False),
                strategy=d.get("strategy", "UNKNOWN"),
                account_id=d.get("account_id", "primary"),
                price_hint=_parse_finite_float(d.get("price_hint"), "price_hint", allow_none=True),
                stop_loss=_parse_finite_float(d.get("stop_loss"), "stop_loss", allow_none=True),
                take_profit=_parse_finite_float(d.get("take_profit"), "take_profit", allow_none=True),
                state=state_val,
                created_at=d.get("created_at", ""),
                updated_at=d.get("updated_at", ""),
                exchange_order_id=d.get("exchange_order_id"),
                filled_quantity=_parse_finite_float(d.get("filled_quantity", 0.0), "filled_quantity", allow_none=False),
                average_price=_parse_finite_float(d.get("average_price", 0.0), "average_price", allow_none=False),
                error=d.get("error"),
                details=d.get("details", {})
            )
        except ExecutionStateCorruptedError:
            raise
        except (KeyError, ValueError, TypeError) as e:
            raise ExecutionStateCorruptedError(f"Malformed OrderIntent schema: {e}") from e


class ExecutionStateCorruptedError(CorruptedStateError):
    """Ngoại lệ nghiêm trọng khi execution journal (order_intents.json) bị hỏng hoặc sai cú pháp"""
    pass


class TradeStateCorruptedError(CorruptedStateError):
    """Ngoại lệ nghiêm trọng khi file trạng thái giao dịch local (paper_trades.json) bị hỏng"""
class class_or_instance_method:
    """Decorator allowing a method to be called either on an instance or on the class (falling back to singleton)."""
    def __init__(self, func):
        self.func = func
    def __get__(self, instance, owner):
        if instance is None:
            target = getattr(owner, "_default_instance", None) or durable_execution_manager
            return lambda *args, **kwargs: self.func(target, *args, **kwargs)
        return lambda *args, **kwargs: self.func(instance, *args, **kwargs)


class StaleFencingTokenError(RuntimeError):
    """Raised when a stale process/owner attempts to mutate durable protection state with an outdated fencing token."""
    pass


class StaleReplacementVersionError(StaleFencingTokenError):
    """Raised when compare-and-set version/state check fails on a replacement record."""
    pass


class InvalidProtectionTransitionError(RuntimeError):
    """Raised when an invalid or unexpected ProtectionIntent status transition is attempted (F-R5-1)."""
    pass


class FencingMetadataCorruptedError(CorruptedStateError):
    """Raised when protection_lock_meta.json is corrupt, truncated, missing required fields, or reset."""
    pass


def _quarantine_corrupt_file(path: str, reason: str, details: Optional[Dict[str, Any]] = None):
    """Preserve forensic copy of corrupted lock/fencing metadata and trip kill switch."""
    backup_copy = f"{path}.corrupted.{int(time.time())}.{os.getpid()}"
    try:
        if os.path.exists(path):
            import shutil
            shutil.copy2(path, backup_copy)
    except Exception:
        backup_copy = None
    kill_switch.trigger_kill(
        trigger=KillSwitchTrigger.CORRUPTED_LOCAL_STATE,
        severity=Severity.CRITICAL,
        reason=f"Fencing metadata corrupted at {path}: {reason}",
        details={"file": path, "corrupted_copy": backup_copy, "reason": reason, **(details or {})},
    )


def _journal_has_fenced_records(lock_dir: str) -> int:
    """Inspect durable protection & replacement journals for highest persisted positive fencing_token."""
    max_tok = 0
    for fname in ("protection_intents.json", "replacement_intents.json",
                  "protection_intents.json.bak", "replacement_intents.json.bak"):
        fpath = os.path.join(lock_dir, fname)
        if not os.path.exists(fpath):
            continue
        try:
            with open(fpath, "r", encoding="utf-8") as jf:
                data = json.load(jf)
            if isinstance(data, dict):
                for rec in data.values():
                    if isinstance(rec, dict):
                        ft = rec.get("fencing_token", 0)
                        if isinstance(ft, int) and not isinstance(ft, bool) and ft > max_tok:
                            max_tok = ft
        except Exception:
            # If journal itself is unreadable while lock_meta is missing, fail high so we fail closed!
            max_tok = max(max_tok, 1)
    return max_tok


def _strict_read_fencing_meta_token(meta_path: str, lock_dir: Optional[str] = None) -> int:
    """
    Phase 9.4 Sec 9: Fail-closed parser for protection_lock_meta.json.
    Never returns 0 if meta_path exists and is invalid/truncated/missing field/non-int/negative,
    or if meta_path was deleted while journals contain prior fencing tokens > 0.
    """
    if not os.path.exists(meta_path):
        l_dir = lock_dir or os.path.dirname(os.path.abspath(meta_path))
        prior_max = _journal_has_fenced_records(l_dir)
        if prior_max > 0:
            err = f"Missing {meta_path} while journals already hold fencing_token up to {prior_max}"
            _quarantine_corrupt_file(meta_path, err, {"prior_journal_max_token": prior_max})
            raise FencingMetadataCorruptedError(err)
        return 0

    try:
        size = os.path.getsize(meta_path)
    except OSError as e:
        _quarantine_corrupt_file(meta_path, f"Cannot stat fencing metadata: {e}")
        raise FencingMetadataCorruptedError(f"Cannot stat {meta_path}: {e}") from e

    if size == 0:
        _quarantine_corrupt_file(meta_path, "Empty (0-byte) fencing metadata file")
        raise FencingMetadataCorruptedError(f"Empty fencing metadata file: {meta_path}")

    try:
        with open(meta_path, "r", encoding="utf-8") as mf:
            raw_text = mf.read()
        if not raw_text.strip():
            raise ValueError("Whitespace-only fencing metadata")
        meta = json.loads(raw_text)
    except Exception as e:
        _quarantine_corrupt_file(meta_path, f"Invalid JSON or unreadable: {e}")
        raise FencingMetadataCorruptedError(f"Malformed fencing metadata JSON at {meta_path}: {e}") from e

    if not isinstance(meta, dict):
        _quarantine_corrupt_file(meta_path, f"Expected JSON object, got {type(meta).__name__}")
        raise FencingMetadataCorruptedError(f"Fencing metadata at {meta_path} is not a JSON object")

    if "fencing_token" not in meta:
        _quarantine_corrupt_file(meta_path, "Missing mandatory 'fencing_token' field")
        raise FencingMetadataCorruptedError(f"Fencing metadata at {meta_path} missing 'fencing_token'")

    tok = meta["fencing_token"]
    if type(tok) is not int or tok < 1:
        _quarantine_corrupt_file(meta_path, f"Invalid fencing_token value: {tok!r}")
        raise FencingMetadataCorruptedError(f"Invalid fencing_token {tok!r} in {meta_path}; must be positive int")

    l_dir = lock_dir or os.path.dirname(os.path.abspath(meta_path))
    prior_max = _journal_has_fenced_records(l_dir)
    if prior_max > tok:
        err = f"Fencing metadata token {tok} is lower than journal max token {prior_max} (rollback/stale meta detected)"
        _quarantine_corrupt_file(meta_path, err, {"meta_token": tok, "prior_journal_max_token": prior_max})
        raise FencingMetadataCorruptedError(err)

    return tok


class CrossProcessAdvisoryLock:
    """
    Phase 9.4 Task 4 & Sec 9: Khóa đồng bộ liên tiến trình dùng OS-level kernel advisory lock + Fail-Closed Monotonic Fencing Token.
    - TUYỆT ĐỐI KHÔNG xóa file khóa theo tuổi file.
    - BẤT KỲ hỏng hóc / mất trường / giá trị âm trong protection_lock_meta.json đều FAIL-CLOSED với FencingMetadataCorruptedError.
    """
    def __init__(self, lock_dir: str, timeout_sec: float = 5.0, owner_id: Optional[str] = None):
        self.lock_dir = lock_dir
        self.timeout_sec = timeout_sec
        self.owner_id = owner_id or f"pid_{os.getpid()}_tid_{threading.get_ident()}_{uuid.uuid4().hex[:8]}"
        self.lock_path = os.path.join(self.lock_dir, "protection_intents.lock")
        self.meta_path = os.path.join(self.lock_dir, "protection_lock_meta.json")
        self._fd: Optional[int] = None
        self.fencing_token: int = 0
        self.previous_token: int = 0

    def acquire(self) -> int:
        os.makedirs(self.lock_dir, exist_ok=True)
        flags = os.O_RDWR | os.O_CREAT
        fd = os.open(self.lock_path, flags)
        try:
            if os.path.getsize(self.lock_path) == 0:
                os.write(fd, b"L")
        except OSError:
            pass

        deadline = time.monotonic() + self.timeout_sec
        locked = False
        while True:
            try:
                os.lseek(fd, 0, os.SEEK_SET)
                if os.name == "nt":
                    import msvcrt
                    msvcrt.locking(fd, msvcrt.LK_NBLCK, 1)
                else:
                    import fcntl
                    fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
                locked = True
                break
            except (OSError, IOError):
                if time.monotonic() >= deadline:
                    try:
                        os.close(fd)
                    except OSError:
                        pass
                    raise TimeoutError(
                        f"Could not acquire OS advisory protection lock {self.lock_path} within {self.timeout_sec}s"
                    )
                time.sleep(0.01)

        if not locked:
            try:
                os.close(fd)
            except OSError:
                pass
            raise TimeoutError(f"Failed acquiring OS advisory lock {self.lock_path}")

        self._fd = fd
        try:
            self.fencing_token = self._advance_fencing_token()
        except Exception:
            self.release()
            raise
        return self.fencing_token

    def _advance_fencing_token(self) -> int:
        prev_token = _strict_read_fencing_meta_token(self.meta_path, lock_dir=self.lock_dir)
        self.previous_token = prev_token
        next_token = prev_token + 1
        meta_payload = {
            "fencing_token": next_token,
            "owner_id": self.owner_id,
            "owner_pid": os.getpid(),
            "acquired_at": datetime.now(timezone.utc).strftime('%Y-%m-%d %H:%M:%S UTC'),
        }
        AtomicStateManager.atomic_save_json(self.meta_path, meta_payload, backup=False)
        return next_token

    def release(self):
        fd = self._fd
        self._fd = None
        if fd is not None:
            try:
                os.lseek(fd, 0, os.SEEK_SET)
                if os.name == "nt":
                    import msvcrt
                    msvcrt.locking(fd, msvcrt.LK_UNLCK, 1)
                else:
                    import fcntl
                    fcntl.flock(fd, fcntl.LOCK_UN)
            except (OSError, IOError):
                pass
            finally:
                try:
                    os.close(fd)
                except OSError:
                    pass

    def __enter__(self) -> 'CrossProcessAdvisoryLock':
        self.acquire()
        return self

    def __exit__(self, exc_type, exc_val, exc_tb):
        self.release()
        return False


@dataclass
class ProtectionReplacementRecord:
    """
    Phase 9.3 Task 3 (5.2): Bản ghi vòng đời thay thế Stop Loss bền vững (Spot cancel-first & Futures submit-new-first).
    Bắt buộc lưu xuống đĩa TRƯỚC mọi thao tác cancel/create/modify trên sàn.
    """
    replacement_id: str
    parent_execution_intent_id: str
    old_protection_intent_id: Optional[str]
    new_protection_intent_id: str
    version: int
    exchange: str
    account_id: str
    environment: str
    symbol: str
    market_type: str
    position_side: str
    position_index: Optional[int]
    position_mode: str
    old_exchange_order_id: Optional[str]
    old_client_order_id: Optional[str]
    new_exchange_order_id: Optional[str]
    new_client_order_id: str
    old_trigger_price: Optional[Decimal]
    new_trigger_price: Decimal
    expected_quantity: Decimal
    strategy: str  # "submit_new_first" or "cancel_first"
    cancellation_state: str = "PENDING"
    submission_state: str = "PENDING"
    verification_state: str = "PENDING"
    recovery_state: str = "IN_PROGRESS"
    state_version: int = 1
    fencing_token: int = 0
    owner_id: Optional[str] = None
    precision_context: Optional[Dict[str, Any]] = None
    created_at: str = field(default_factory=lambda: datetime.now(timezone.utc).strftime('%Y-%m-%d %H:%M:%S UTC'))
    updated_at: str = field(default_factory=lambda: datetime.now(timezone.utc).strftime('%Y-%m-%d %H:%M:%S UTC'))
    error: Optional[str] = None
    details: Dict[str, Any] = field(default_factory=dict)

    def __post_init__(self):
        if self.old_trigger_price is not None and not isinstance(self.old_trigger_price, Decimal):
            self.old_trigger_price = Decimal(str(self.old_trigger_price))
        if not isinstance(self.new_trigger_price, Decimal):
            self.new_trigger_price = Decimal(str(self.new_trigger_price))
        if not isinstance(self.expected_quantity, Decimal):
            self.expected_quantity = Decimal(str(self.expected_quantity))

    def to_dict(self) -> Dict[str, Any]:
        return {
            "replacement_id": self.replacement_id,
            "parent_execution_intent_id": self.parent_execution_intent_id,
            "old_protection_intent_id": self.old_protection_intent_id,
            "new_protection_intent_id": self.new_protection_intent_id,
            "version": self.version,
            "exchange": self.exchange,
            "account_id": self.account_id,
            "environment": self.environment,
            "symbol": self.symbol,
            "market_type": self.market_type,
            "position_side": self.position_side,
            "position_index": self.position_index,
            "position_mode": self.position_mode,
            "old_exchange_order_id": self.old_exchange_order_id,
            "old_client_order_id": self.old_client_order_id,
            "new_exchange_order_id": self.new_exchange_order_id,
            "new_client_order_id": self.new_client_order_id,
            "old_trigger_price": str(self.old_trigger_price) if self.old_trigger_price is not None else None,
            "new_trigger_price": str(self.new_trigger_price),
            "expected_quantity": str(self.expected_quantity),
            "strategy": self.strategy,
            "cancellation_state": self.cancellation_state,
            "submission_state": self.submission_state,
            "verification_state": self.verification_state,
            "recovery_state": self.recovery_state,
            "state_version": self.state_version,
            "fencing_token": self.fencing_token,
            "owner_id": self.owner_id,
            "precision_context": self.precision_context,
            "created_at": self.created_at,
            "updated_at": self.updated_at,
            "error": self.error,
            "details": self.details,
        }

    @classmethod
    def from_dict(cls, d: Dict[str, Any]) -> 'ProtectionReplacementRecord':
        if not isinstance(d, dict):
            raise ExecutionStateCorruptedError("ProtectionReplacementRecord record is not a valid dict")
        try:
            for req_key in ("replacement_id", "new_protection_intent_id"):
                val = d.get(req_key)
                if not isinstance(val, str) or not val.strip():
                    raise ExecutionStateCorruptedError(
                        f"Malformed ProtectionReplacementRecord: missing or empty '{req_key}'"
                    )
            for req_dec in ("new_trigger_price", "expected_quantity"):
                if req_dec not in d or d[req_dec] is None or str(d[req_dec]).strip() == "":
                    raise ExecutionStateCorruptedError(
                        f"Malformed ProtectionReplacementRecord: missing '{req_dec}'"
                    )
            pos_side_val = str(d.get("position_side", "LONG")).upper().strip()
            if pos_side_val not in VALID_POSITION_SIDES:
                raise ExecutionStateCorruptedError(
                    f"Malformed ProtectionReplacementRecord: invalid position_side {d.get('position_side')!r}"
                )
            rec_state_val = str(d.get("recovery_state", "IN_PROGRESS")).upper().strip()
            if rec_state_val not in VALID_REPLACEMENT_RECOVERY_STATES:
                raise ExecutionStateCorruptedError(
                    f"Malformed ProtectionReplacementRecord: invalid recovery_state {d.get('recovery_state')!r}"
                )
            return cls(
                replacement_id=d["replacement_id"],
                parent_execution_intent_id=d.get("parent_execution_intent_id", ""),
                old_protection_intent_id=d.get("old_protection_intent_id"),
                new_protection_intent_id=d["new_protection_intent_id"],
                version=int(d.get("version", 2)),
                exchange=d.get("exchange", "binance"),
                account_id=d.get("account_id", "primary"),
                environment=d.get("environment", "testnet"),
                symbol=d.get("symbol", ""),
                market_type=d.get("market_type", "futures"),
                position_side=pos_side_val,
                position_index=d.get("position_index"),
                position_mode=d.get("position_mode", "one_way"),
                old_exchange_order_id=d.get("old_exchange_order_id"),
                old_client_order_id=d.get("old_client_order_id"),
                new_exchange_order_id=d.get("new_exchange_order_id"),
                new_client_order_id=d.get("new_client_order_id", ""),
                old_trigger_price=_parse_finite_decimal(d.get("old_trigger_price"), "old_trigger_price", allow_none=True),
                new_trigger_price=_parse_finite_decimal(d.get("new_trigger_price"), "new_trigger_price", allow_none=False),
                expected_quantity=_parse_finite_decimal(d.get("expected_quantity"), "expected_quantity", allow_none=False),
                strategy=d.get("strategy", "submit_new_first"),
                cancellation_state=d.get("cancellation_state", "PENDING"),
                submission_state=d.get("submission_state", "PENDING"),
                verification_state=d.get("verification_state", "PENDING"),
                recovery_state=rec_state_val,
                state_version=int(d.get("state_version", 1)),
                fencing_token=int(d.get("fencing_token", 0)),
                owner_id=d.get("owner_id"),
                precision_context=d.get("precision_context"),
                created_at=d.get("created_at", ""),
                updated_at=d.get("updated_at", ""),
                error=d.get("error"),
                details=d.get("details", {}),
            )
        except ExecutionStateCorruptedError:
            raise
        except (KeyError, ValueError, TypeError, InvalidOperation) as e:
            raise ExecutionStateCorruptedError(f"Malformed ProtectionReplacementRecord schema: {e}") from e


@dataclass
class ProtectionIntent:
    """
    Ý định lệnh bảo vệ bền vững (Native SL / TP / Trailing SL) được lưu xuống đĩa
    TRƯỚC khi gửi yêu cầu qua network (Phase 9.3 Schema v3.0).
    Phân tách rạch ròi Protection Generation (generation_id, version) và Submission Attempt (attempt_count, attempts).
    Bảo toàn toàn vẹn Decimal (serialize chuỗi, không qua float lossy).
    """
    protection_intent_id: str
    parent_execution_intent_id: str

    exchange: str
    environment: str
    account_id: str
    market_type: str
    symbol: str

    position_side: str
    position_index: Optional[int]
    protection_type: str  # "STOP_LOSS", "TAKE_PROFIT", "TRAILING_STOP"

    client_order_id: str
    exchange_order_id: Optional[str]

    expected_quantity: Decimal
    trigger_price: Optional[Decimal]
    limit_price: Optional[Decimal]

    status: ProtectionSubmissionStatus = ProtectionSubmissionStatus.INTENT_CREATED
    schema_version: str = "3.0"
    version: int = 1
    generation_id: Optional[str] = None
    attempt_count: int = 0
    attempts: List[Dict[str, Any]] = field(default_factory=list)
    retry_authorized: bool = False
    retry_authorization_reason: Optional[str] = None
    fencing_token: int = 0
    algo_order_id: Optional[str] = None
    is_algo_order: bool = False
    tick_size: Optional[Decimal] = None
    step_size: Optional[Decimal] = None
    precision_context: Optional[Dict[str, Any]] = None
    close_position: bool = False
    position_mode: str = "one_way"  # "one_way" or "hedge"
    replacement_id: Optional[str] = None
    previous_protection_intent_id: Optional[str] = None
    previous_exchange_order_id: Optional[str] = None
    previous_client_order_id: Optional[str] = None
    previous_trigger_price: Optional[Decimal] = None
    replacement_status: Optional[str] = None
    cancel_status: Optional[str] = None
    verification_status: Optional[str] = None
    partial_coverage_allowed: bool = False
    remaining_unprotected_quantity: Optional[Decimal] = None
    created_at: str = field(default_factory=lambda: datetime.now(timezone.utc).strftime('%Y-%m-%d %H:%M:%S UTC'))
    updated_at: str = field(default_factory=lambda: datetime.now(timezone.utc).strftime('%Y-%m-%d %H:%M:%S UTC'))
    error: Optional[str] = None
    evidence: Dict[str, Any] = field(default_factory=dict)

    def __post_init__(self):
        if not self.protection_intent_id or not str(self.protection_intent_id).strip():
            raise ValueError("protection_intent_id is required and cannot be empty")
        if not self.client_order_id or not str(self.client_order_id).strip():
            raise ValueError("client_order_id is required and cannot be empty")
        if not isinstance(self.expected_quantity, Decimal):
            self.expected_quantity = Decimal(str(self.expected_quantity))
        if self.trigger_price is not None and not isinstance(self.trigger_price, Decimal):
            self.trigger_price = Decimal(str(self.trigger_price))
        if self.limit_price is not None and not isinstance(self.limit_price, Decimal):
            self.limit_price = Decimal(str(self.limit_price))
        if self.previous_trigger_price is not None and not isinstance(self.previous_trigger_price, Decimal):
            self.previous_trigger_price = Decimal(str(self.previous_trigger_price))
        if self.remaining_unprotected_quantity is not None and not isinstance(self.remaining_unprotected_quantity, Decimal):
            self.remaining_unprotected_quantity = Decimal(str(self.remaining_unprotected_quantity))
        if self.tick_size is not None and not isinstance(self.tick_size, Decimal):
            self.tick_size = Decimal(str(self.tick_size))
        if self.step_size is not None and not isinstance(self.step_size, Decimal):
            self.step_size = Decimal(str(self.step_size))
        if not isinstance(self.status, ProtectionSubmissionStatus):
            self.status = ProtectionSubmissionStatus(str(self.status).lower().strip())
        self.exchange = str(self.exchange).lower().strip()
        self.environment = str(self.environment).lower().strip()
        self.account_id = str(self.account_id or "primary").lower().strip()
        self.market_type = str(self.market_type or "futures").lower().strip()
        self.position_side = str(self.position_side).upper().strip()
        self.protection_type = str(self.protection_type).upper().strip()
        self.position_mode = str(self.position_mode or "one_way").lower().strip()
        if not self.generation_id:
            grp = "SL" if self.protection_type in ("STOP_LOSS", "SL", "TRAILING_STOP", "TRAILING_SL") else "TP"
            base_parent = self.parent_execution_intent_id or self.protection_intent_id
            self.generation_id = f"{base_parent}:{grp}:v{self.version}"

    def to_dict(self) -> Dict[str, Any]:
        return {
            "schema_version": self.schema_version,
            "protection_intent_id": self.protection_intent_id,
            "parent_execution_intent_id": self.parent_execution_intent_id,
            "generation_id": self.generation_id,
            "attempt_count": self.attempt_count,
            "attempts": self.attempts,
            "retry_authorized": self.retry_authorized,
            "retry_authorization_reason": self.retry_authorization_reason,
            "fencing_token": self.fencing_token,
            "exchange": self.exchange,
            "environment": self.environment,
            "account_id": self.account_id,
            "market_type": self.market_type,
            "symbol": self.symbol,
            "position_side": self.position_side,
            "position_index": self.position_index,
            "position_mode": self.position_mode,
            "protection_type": self.protection_type,
            "client_order_id": self.client_order_id,
            "exchange_order_id": self.exchange_order_id,
            "algo_order_id": self.algo_order_id,
            "is_algo_order": self.is_algo_order,
            "tick_size": str(self.tick_size) if self.tick_size is not None else None,
            "step_size": str(self.step_size) if self.step_size is not None else None,
            "precision_context": self.precision_context,
            "close_position": self.close_position,
            "expected_quantity": str(self.expected_quantity),
            "trigger_price": str(self.trigger_price) if self.trigger_price is not None else None,
            "limit_price": str(self.limit_price) if self.limit_price is not None else None,
            "status": self.status.value if isinstance(self.status, ProtectionSubmissionStatus) else str(self.status),
            "version": self.version,
            "replacement_id": self.replacement_id,
            "previous_protection_intent_id": self.previous_protection_intent_id,
            "previous_exchange_order_id": self.previous_exchange_order_id,
            "previous_client_order_id": self.previous_client_order_id,
            "previous_trigger_price": str(self.previous_trigger_price) if self.previous_trigger_price is not None else None,
            "replacement_status": self.replacement_status,
            "cancel_status": self.cancel_status,
            "verification_status": self.verification_status,
            "partial_coverage_allowed": self.partial_coverage_allowed,
            "remaining_unprotected_quantity": str(self.remaining_unprotected_quantity) if self.remaining_unprotected_quantity is not None else None,
            "created_at": self.created_at,
            "updated_at": self.updated_at,
            "error": self.error,
            "evidence": self.evidence,
        }

    @classmethod
    def from_dict(cls, d: Dict[str, Any]) -> 'ProtectionIntent':
        if not isinstance(d, dict):
            raise ExecutionStateCorruptedError("ProtectionIntent record is not a valid dict")
        try:
            for req_key in ("protection_intent_id", "client_order_id"):
                val = d.get(req_key)
                if not isinstance(val, str) or not val.strip():
                    raise ExecutionStateCorruptedError(
                        f"Malformed ProtectionIntent: missing or empty '{req_key}'"
                    )
            if "expected_quantity" not in d or d["expected_quantity"] is None or str(d["expected_quantity"]).strip() == "":
                raise ExecutionStateCorruptedError("Malformed ProtectionIntent: missing 'expected_quantity'")
            pi_pos_side = str(d.get("position_side", "LONG")).upper().strip()
            if pi_pos_side not in VALID_POSITION_SIDES:
                raise ExecutionStateCorruptedError(
                    f"Malformed ProtectionIntent: invalid position_side {d.get('position_side')!r}"
                )
            pi_ptype = str(d.get("protection_type", "STOP_LOSS")).upper().strip()
            if pi_ptype not in VALID_PROTECTION_TYPES:
                raise ExecutionStateCorruptedError(
                    f"Malformed ProtectionIntent: invalid protection_type {d.get('protection_type')!r}"
                )
            return cls(
                protection_intent_id=d["protection_intent_id"],
                parent_execution_intent_id=d.get("parent_execution_intent_id", ""),
                exchange=d.get("exchange", "binance"),
                environment=d.get("environment", "testnet"),
                account_id=d.get("account_id", "primary"),
                market_type=d.get("market_type", "futures"),
                symbol=d.get("symbol", ""),
                position_side=pi_pos_side,
                position_index=d.get("position_index"),
                protection_type=pi_ptype,
                client_order_id=d["client_order_id"],
                exchange_order_id=d.get("exchange_order_id"),
                expected_quantity=_parse_finite_decimal(d.get("expected_quantity"), "expected_quantity", allow_none=False),
                trigger_price=_parse_finite_decimal(d.get("trigger_price"), "trigger_price", allow_none=True),
                limit_price=_parse_finite_decimal(d.get("limit_price"), "limit_price", allow_none=True),
                status=ProtectionSubmissionStatus(str(d.get("status", ProtectionSubmissionStatus.INTENT_CREATED.value)).lower()),
                schema_version=d.get("schema_version", "3.0"),
                version=int(d.get("version", 1)),
                generation_id=d.get("generation_id"),
                attempt_count=int(d.get("attempt_count", 0)),
                attempts=list(d.get("attempts", [])),
                retry_authorized=bool(d.get("retry_authorized", False)),
                retry_authorization_reason=d.get("retry_authorization_reason"),
                fencing_token=int(d.get("fencing_token", 0)),
                algo_order_id=d.get("algo_order_id"),
                is_algo_order=bool(d.get("is_algo_order", False)),
                tick_size=_parse_finite_decimal(d.get("tick_size"), "tick_size", allow_none=True),
                step_size=_parse_finite_decimal(d.get("step_size"), "step_size", allow_none=True),
                precision_context=d.get("precision_context"),
                close_position=bool(d.get("close_position", False)),
                position_mode=d.get("position_mode", "one_way"),
                replacement_id=d.get("replacement_id"),
                previous_protection_intent_id=d.get("previous_protection_intent_id"),
                previous_exchange_order_id=d.get("previous_exchange_order_id"),
                previous_client_order_id=d.get("previous_client_order_id"),
                previous_trigger_price=_parse_finite_decimal(d.get("previous_trigger_price"), "previous_trigger_price", allow_none=True),
                replacement_status=d.get("replacement_status"),
                cancel_status=d.get("cancel_status"),
                verification_status=d.get("verification_status"),
                partial_coverage_allowed=bool(d.get("partial_coverage_allowed", False)),
                remaining_unprotected_quantity=_parse_finite_decimal(d.get("remaining_unprotected_quantity"), "remaining_unprotected_quantity", allow_none=True),
                created_at=d.get("created_at", ""),
                updated_at=d.get("updated_at", ""),
                error=d.get("error"),
                evidence=d.get("evidence", {})
            )
        except ExecutionStateCorruptedError:
            raise
        except (KeyError, ValueError, TypeError, InvalidOperation) as e:
            raise ExecutionStateCorruptedError(f"Malformed ProtectionIntent schema: {e}") from e


def _log_protection_transition(
    intent: ProtectionIntent,
    previous_state: Optional[str],
    new_state: str,
    reason: str,
    recovery_action: Optional[str] = None,
    verification_result: Optional[str] = None,
    level: str = "INFO"
):
    """Structured protection lifecycle transition log (zero secrets)."""
    _log_event(level, {
        "event": "PROTECTION_STATE_TRANSITION",
        "timestamp": datetime.now(timezone.utc).strftime('%Y-%m-%d %H:%M:%S UTC'),
        "execution_intent_id": intent.parent_execution_intent_id,
        "protection_intent_id": intent.protection_intent_id,
        "generation_id": intent.generation_id,
        "replacement_generation": intent.version,
        "attempt_count": intent.attempt_count,
        "fencing_token": intent.fencing_token,
        "exchange": intent.exchange,
        "environment": intent.environment,
        "account_id": intent.account_id,
        "symbol": intent.symbol,
        "position_side": intent.position_side,
        "position_index": intent.position_index,
        "position_mode": intent.position_mode,
        "protection_type": intent.protection_type,
        "client_order_id": intent.client_order_id,
        "exchange_order_id": intent.exchange_order_id,
        "algo_order_id": intent.algo_order_id,
        "previous_state": previous_state,
        "new_state": new_state,
        "reason": reason,
        "recovery_action": recovery_action,
        "verification_result": verification_result,
    })


class DurableProtectionManager:
    """
    Quản lý bền vững vòng đời các ý định lệnh bảo vệ Native SL/TP (protection_intents.json)
    và vòng đời thay thế Trailing/Spot SL (replacement_intents.json).
    Phase 9.3:
      - Khóa đồng bộ liên tiến trình qua OS advisory file lock + Monotonic Fencing Token (KHÔNG xóa lock theo tuổi).
      - Tách biệt Protection Generation và Submission Attempt.
      - Áp dụng bảng chính sách tập trung PROTECTION_STATE_POLICY cho tất cả 12 trạng thái.
    """
    _thread_lock = threading.RLock()

    def __init__(self, storage_dir: Optional[str] = None):
        self.base_dir = storage_dir or os.path.join(os.path.dirname(os.path.abspath(__file__)), "state")

    def _get_env_dir(self, environment: str = "testnet") -> str:
        env_dir = os.path.join(self.base_dir, str(environment or "testnet").lower().strip())
        os.makedirs(env_dir, exist_ok=True)
        return env_dir

    def _get_protection_file(self, environment: str = "testnet") -> str:
        return os.path.join(self._get_env_dir(environment), "protection_intents.json")

    def _get_replacement_file(self, environment: str = "testnet") -> str:
        return os.path.join(self._get_env_dir(environment), "replacement_intents.json")

    def _open_advisory_lock(self, environment: str = "testnet", timeout_sec: float = 5.0) -> CrossProcessAdvisoryLock:
        return CrossProcessAdvisoryLock(self._get_env_dir(environment), timeout_sec=timeout_sec)

    def get_current_fencing_token(self, environment: str = "testnet") -> int:
        env_dir = self._get_env_dir(environment)
        meta_path = os.path.join(env_dir, "protection_lock_meta.json")
        return _strict_read_fencing_meta_token(meta_path, lock_dir=env_dir)

    def _validate_fencing_token(
        self,
        environment: str,
        expected_token: Optional[int],
        against_prior_token: Optional[int] = None
    ):
        if expected_token is None:
            return
        ref_token = (
            int(against_prior_token)
            if against_prior_token is not None
            else self.get_current_fencing_token(environment)
        )
        if int(expected_token) < ref_token:
            raise StaleFencingTokenError(
                f"STALE_FENCING_TOKEN: caller token {expected_token} < durable token {ref_token}"
            )

    def recover_corrupted_fencing_metadata(
        self,
        environment: str = "testnet",
        operator_id: str = "operator",
        reason: str = "Manual audited fencing metadata repair after corruption",
        minimum_safe_token: Optional[int] = None
    ) -> int:
        """
        Phase 9.4 Sec 9: Quy trình phục hồi tường minh có kiểm toán khi protection_lock_meta.json bị hỏng.
        Quét toàn bộ journal và bản backup để tìm token cao nhất từng cấp, cộng thêm bước nhảy an toàn (+1000)
        để đảm bảo MỌI token cũ không bao giờ trở lại hợp lệ.
        """
        if not operator_id or not str(operator_id).strip():
            raise ValueError("operator_id is required for auditable fencing metadata recovery")
        env_dir = self._get_env_dir(environment)
        meta_path = os.path.join(env_dir, "protection_lock_meta.json")
        lock = CrossProcessAdvisoryLock(env_dir, timeout_sec=5.0, owner_id=f"recovery:{operator_id}")
        # Acquire OS kernel byte-range lock WITHOUT calling _advance_fencing_token() yet
        os.makedirs(env_dir, exist_ok=True)
        fd = os.open(lock.lock_path, os.O_RDWR | os.O_CREAT)
        try:
            if os.path.getsize(lock.lock_path) == 0:
                os.write(fd, b"L")
        except OSError:
            pass
        deadline = time.monotonic() + 5.0
        while True:
            try:
                os.lseek(fd, 0, os.SEEK_SET)
                if os.name == "nt":
                    import msvcrt
                    msvcrt.locking(fd, msvcrt.LK_NBLCK, 1)
                else:
                    import fcntl
                    fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
                break
            except (OSError, IOError):
                if time.monotonic() >= deadline:
                    os.close(fd)
                    raise TimeoutError("Timed out acquiring OS lock during fencing metadata recovery")
                time.sleep(0.01)

        try:
            max_seen = _journal_has_fenced_records(env_dir)
            if os.path.exists(meta_path):
                try:
                    with open(meta_path, "r", encoding="utf-8") as mf:
                        raw_meta = json.load(mf)
                    if isinstance(raw_meta, dict) and isinstance(raw_meta.get("fencing_token"), int):
                        max_seen = max(max_seen, raw_meta["fencing_token"])
                except Exception:
                    pass
                _quarantine_corrupt_file(meta_path, f"Audited recovery by {operator_id}: {reason}")
            if minimum_safe_token is not None:
                max_seen = max(max_seen, int(minimum_safe_token))
            new_token = max_seen + 1000
            payload = {
                "fencing_token": new_token,
                "owner_id": f"recovery:{operator_id}",
                "owner_pid": os.getpid(),
                "recovered_from_corruption": True,
                "prior_max_seen_token": max_seen,
                "recovery_reason": reason,
                "acquired_at": datetime.now(timezone.utc).strftime('%Y-%m-%d %H:%M:%S UTC'),
            }
            AtomicStateManager.atomic_save_json(meta_path, payload, backup=False)
            _log_event("CRITICAL", {
                "event": "FENCING_METADATA_AUDITED_RECOVERY",
                "environment": environment,
                "operator_id": operator_id,
                "prior_max_seen_token": max_seen,
                "new_fencing_token": new_token,
                "reason": reason,
            })
            return new_token
        finally:
            try:
                os.lseek(fd, 0, os.SEEK_SET)
                if os.name == "nt":
                    import msvcrt
                    msvcrt.locking(fd, msvcrt.LK_UNLCK, 1)
                else:
                    import fcntl
                    fcntl.flock(fd, fcntl.LOCK_UN)
            except OSError:
                pass
            try:
                os.close(fd)
            except OSError:
                pass

    def load_intents(self, environment: str = "testnet") -> Dict[str, Dict[str, Any]]:
        file_path = self._get_protection_file(environment)
        if not os.path.exists(file_path):
            return {}
        try:
            data = AtomicStateManager.safe_load_json(file_path, allow_missing=False)
            if not isinstance(data, dict):
                raise ExecutionStateCorruptedError(
                    f"CRITICAL: Protection journal {file_path} không phải là dict (type: {type(data)})!"
                )
            for rec_k, rec_v in data.items():
                try:
                    ProtectionIntent.from_dict(rec_v)
                except ExecutionStateCorruptedError as rec_err:
                    raise ExecutionStateCorruptedError(
                        f"CRITICAL: Protection journal record '{rec_k}' bị hỏng tại {file_path}: {rec_err}"
                    ) from rec_err
            return data
        except CorruptedStateError as cse:
            kill_switch.trigger_kill(
                trigger=KillSwitchTrigger.CORRUPTED_LOCAL_STATE,
                severity=Severity.CRITICAL,
                reason=f"Protection state journal bị hỏng tại {file_path}: {cse}",
                details={"file": file_path, "error": str(cse)}
            )
            raise ExecutionStateCorruptedError(f"CRITICAL: Protection state journal bị hỏng tại {file_path}: {cse}") from cse
        except Exception as e:
            if isinstance(e, ExecutionStateCorruptedError):
                raise
            kill_switch.trigger_kill(
                trigger=KillSwitchTrigger.CORRUPTED_LOCAL_STATE,
                severity=Severity.CRITICAL,
                reason=f"Không thể đọc protection state journal: {e}",
                details={"file": file_path, "error": str(e)}
            )
            raise ExecutionStateCorruptedError(f"CRITICAL: Lỗi đọc protection journal {file_path}: {e}") from e

    def authorize_retry(
        self,
        protection_intent_id: str,
        reason: str = "Explicit operator/recovery retry after confirmed rejection",
        environment: str = "testnet"
    ) -> Optional[ProtectionIntent]:
        """
        Phase 9.3 Task 1.4: Cấp quyền retry bền vững trên CÙNG protection generation sau khi CONFIRMED_REJECTED (hoặc FAILED).
        Tuyệt đối từ chối cấp quyền retry cho trạng thái bất định (SUBMISSION_UNKNOWN, ACCEPTED_UNVERIFIED, SUBMITTING, ...).
        """
        with self._thread_lock:
            with self._open_advisory_lock(environment) as adv_lock:
                file_path = self._get_protection_file(environment)
                intents = self.load_intents(environment)
                if protection_intent_id not in intents:
                    return None
                d = intents[protection_intent_id]
                existing = ProtectionIntent.from_dict(d)
                rule = PROTECTION_STATE_POLICY[existing.status]
                if not rule.allow_authorized_retry:
                    raise PermissionError(
                        f"RETRY_FORBIDDEN_FOR_STATE: Cannot authorize retry for {protection_intent_id} in state {existing.status.value}"
                    )
                d["retry_authorized"] = True
                d["retry_authorization_reason"] = reason
                d["fencing_token"] = adv_lock.fencing_token
                d["updated_at"] = datetime.now(timezone.utc).strftime('%Y-%m-%d %H:%M:%S UTC')
                intents[protection_intent_id] = d
                AtomicStateManager.atomic_save_json(file_path, intents)
                return ProtectionIntent.from_dict(d)

    def evaluate_submission_policy(
        self,
        client_order_id: str,
        parent_execution_intent_id: str,
        protection_type: str,
        environment: str = "testnet",
        version: int = 1,
        allow_retry_from_confirmed_rejected: bool = False,
        previous_protection_intent_id: Optional[str] = None,
        protection_intent_id: Optional[str] = None,
        activate_existing_intent_created: bool = False
    ) -> Tuple[bool, str, Optional[ProtectionIntent]]:
        """
        Phase 9.3 Task 1 (3.2–3.4): Chính sách tập trung duy nhất sử dụng PROTECTION_STATE_POLICY.
        Khắc phục toàn bộ Finding A:
          1. INTENT_CREATED chặn MỌI generation mới / client_order_id khác dưới cùng (parent, protection_group).
             Chỉ cho phép chính intent INTENT_CREATED đó chuyển sang SUBMITTING khi activate_existing_intent_created=True.
          2. CONFIRMED_REJECTED chặn MỌI client_order_id mới hoặc generation mới! Chỉ cho phép retry trên CÙNG
             client_order_id & generation khi có retry_authorized bền vững (hoặc allow_retry_from_confirmed_rejected=True trên đúng intent đó).
          3. Thế hệ mới (version > existing.version) CHỈ được phép khi thế hệ trước ở trạng thái cho phép allow_new_generation
             (VERIFIED với previous_protection_intent_id khớp tường minh và version == existing.version + 1, hoặc CANCELLED/SUPERSEDED).
        """
        intents = self.load_intents(environment)
        ptype_norm = str(protection_type or "STOP_LOSS").upper().strip()
        is_sl_group = ptype_norm in ("STOP_LOSS", "SL", "TRAILING_STOP", "TRAILING_SL")

        # 1. Kiểm tra theo client_order_id trùng khớp tuyệt đối
        for d in intents.values():
            if d.get("client_order_id") == client_order_id:
                existing = ProtectionIntent.from_dict(d)
                rule = PROTECTION_STATE_POLICY[existing.status]
                if (
                    existing.status == ProtectionSubmissionStatus.INTENT_CREATED
                    and activate_existing_intent_created
                    and (not protection_intent_id or existing.protection_intent_id == protection_intent_id)
                    and existing.version == version
                ):
                    return True, "ACTIVATE_PRECREATED_INTENT", existing
                if rule.allow_authorized_retry:
                    if existing.retry_authorized or allow_retry_from_confirmed_rejected:
                        if existing.version != version:
                            return False, "RETRY_MUST_PRESERVE_GENERATION", existing
                        return True, "SAFE_RETRY_FROM_CONFIRMED_REJECTED", existing
                    return False, "RETRY_REQUIRES_EXPLICIT_SAFE_TRANSITION", existing
                return False, f"DUPLICATE_PROTECTION_BLOCKED:{existing.status.value.upper()}", existing

        # 2. Kiểm tra toàn bộ lịch sử intent thuộc cùng (parent_execution_intent_id, logical protection group)
        if parent_execution_intent_id:
            group_intents: List[ProtectionIntent] = []
            for d in intents.values():
                if d.get("parent_execution_intent_id") != parent_execution_intent_id:
                    continue
                d_ptype = str(d.get("protection_type", "")).upper().strip()
                d_is_sl = d_ptype in ("STOP_LOSS", "SL", "TRAILING_STOP", "TRAILING_SL")
                if (is_sl_group and d_is_sl) or ((not is_sl_group) and (not d_is_sl)):
                    group_intents.append(ProtectionIntent.from_dict(d))

            group_intents.sort(key=lambda x: (x.version, x.created_at))
            for existing in group_intents:
                rule = PROTECTION_STATE_POLICY[existing.status]

                # Nếu thế hệ cũ đã kết thúc hợp lệ bởi SUPERSEDED hoặc CANCELLED -> cho phép chỉ khi version > existing.version
                if existing.status in (ProtectionSubmissionStatus.SUPERSEDED, ProtectionSubmissionStatus.CANCELLED):
                    if version <= existing.version:
                        return False, f"STALE_GENERATION_BLOCKED:{existing.status.value.upper()}", existing
                    continue

                # Nếu thế hệ hiện tại đang VERIFIED: chỉ cho phép tạo thế hệ mới kế tiếp khi liên kết tường minh previous_protection_intent_id
                if existing.status == ProtectionSubmissionStatus.VERIFIED:
                    if (
                        previous_protection_intent_id
                        and existing.protection_intent_id == previous_protection_intent_id
                        and version == existing.version + 1
                    ):
                        continue
                    return False, f"DUPLICATE_PROTECTION_BLOCKED:{existing.status.value.upper()}", existing

                # MỌI trạng thái còn lại (INTENT_CREATED, SUBMITTING, SUBMISSION_UNKNOWN, ACCEPTED_UNVERIFIED,
                # RECOVERY_REQUIRED, CANCEL_PENDING, CANCEL_UNKNOWN, CONFIRMED_REJECTED, FAILED) đều có
                # rule.allow_new_generation == False -> TUYỆT ĐỐI CHẶN dùng client_order_id mới hay tăng version để lách!
                if not rule.allow_new_generation:
                    if existing.status in (ProtectionSubmissionStatus.CONFIRMED_REJECTED, ProtectionSubmissionStatus.FAILED):
                        return False, f"BYPASS_REJECTED_WITH_NEW_ID_BLOCKED:{existing.status.value.upper()}", existing
                    return False, f"DUPLICATE_PROTECTION_BLOCKED:{existing.status.value.upper()}", existing

        return True, "ALLOWED", None

    def acquire_submission_slot(
        self,
        intent: ProtectionIntent,
        allow_retry_from_confirmed_rejected: bool = False,
        activate_existing_intent_created: bool = False
    ) -> Tuple[bool, str, ProtectionIntent]:
        """
        Phase 9.3 Task 1.5 & Task 4: Compare-and-set nguyên tử dưới OS-level advisory lock + Monotonic Fencing Token.
        Ghi nhận tách biệt lịch sử SubmissionAttempt (attempt_number, started_at, client_order_id, fencing_token)
        trên cùng Protection Generation.
        """
        with self._thread_lock:
            with self._open_advisory_lock(intent.environment) as adv_lock:
                allowed, reason_code, existing = self.evaluate_submission_policy(
                    client_order_id=intent.client_order_id,
                    parent_execution_intent_id=intent.parent_execution_intent_id,
                    protection_type=intent.protection_type,
                    environment=intent.environment,
                    version=intent.version,
                    allow_retry_from_confirmed_rejected=allow_retry_from_confirmed_rejected,
                    previous_protection_intent_id=intent.previous_protection_intent_id,
                    protection_intent_id=intent.protection_intent_id,
                    activate_existing_intent_created=activate_existing_intent_created
                )
                if not allowed and existing is not None:
                    _log_protection_transition(
                        existing,
                        previous_state=existing.status.value,
                        new_state=existing.status.value,
                        reason=reason_code,
                        recovery_action="RECONCILE_EXISTING_PROTECTION",
                        level="WARNING"
                    )
                    return False, reason_code, existing

                now_str = datetime.now(timezone.utc).strftime('%Y-%m-%d %H:%M:%S UTC')
                if existing is not None:
                    # Giữ nguyên định danh generation & protection_intent_id gốc, tăng attempt_count
                    prev_st = existing.status.value
                    target = existing
                    target.attempt_count = int(existing.attempt_count or 0) + 1
                    target.retry_authorized = False  # Tiêu thụ vé retry một lần duy nhất
                    if allow_retry_from_confirmed_rejected and not target.retry_authorization_reason:
                        target.retry_authorization_reason = "Explicit allow_retry_from_confirmed_rejected transition"
                else:
                    prev_st = None
                    target = intent
                    target.attempt_count = max(1, int(intent.attempt_count or 0) + 1 if intent.attempt_count == 0 else intent.attempt_count)

                target.fencing_token = adv_lock.fencing_token
                target.status = ProtectionSubmissionStatus.SUBMITTING
                target.updated_at = now_str
                target.attempts.append({
                    "attempt_number": target.attempt_count,
                    "client_order_id": target.client_order_id,
                    "generation_id": target.generation_id,
                    "fencing_token": adv_lock.fencing_token,
                    "started_at": now_str,
                    "policy_reason": reason_code,
                    "outcome": "SUBMITTING",
                })

                file_path = self._get_protection_file(target.environment)
                intents = self.load_intents(target.environment)
                intents[target.protection_intent_id] = target.to_dict()
                AtomicStateManager.atomic_save_json(file_path, intents)
                _log_protection_transition(
                    target,
                    previous_state=prev_st,
                    new_state=ProtectionSubmissionStatus.SUBMITTING.value,
                    reason=reason_code,
                    recovery_action=None,
                    level="INFO"
                )
                return True, "SLOT_ACQUIRED", target

    def record_intent(self, intent: ProtectionIntent, expected_fencing_token: Optional[int] = None) -> ProtectionIntent:
        if not isinstance(intent, ProtectionIntent):
            raise TypeError("intent must be a ProtectionIntent instance")
        with self._thread_lock:
            with self._open_advisory_lock(intent.environment) as adv_lock:
                file_path = self._get_protection_file(intent.environment)
                intents = self.load_intents(intent.environment)
                prev_rec = intents.get(intent.protection_intent_id, {})
                prev_token = int(prev_rec.get("fencing_token", 0)) if isinstance(prev_rec, dict) else 0
                if expected_fencing_token is not None and int(expected_fencing_token) < prev_token:
                    raise StaleFencingTokenError(
                        f"STALE_FENCING_TOKEN: token {expected_fencing_token} < record token {prev_token}"
                    )
                prev_st = prev_rec.get("status") if isinstance(prev_rec, dict) else None
                intent.fencing_token = max(adv_lock.fencing_token, int(intent.fencing_token or 0))
                intent.updated_at = datetime.now(timezone.utc).strftime('%Y-%m-%d %H:%M:%S UTC')
                intents[intent.protection_intent_id] = intent.to_dict()
                AtomicStateManager.atomic_save_json(file_path, intents)
                _log_protection_transition(
                    intent,
                    previous_state=prev_st,
                    new_state=intent.status.value,
                    reason="PROTECTION_INTENT_PERSISTED",
                    level="INFO"
                )
                return intent

    def update_intent_status(
        self,
        protection_intent_id: str,
        status: Union[ProtectionSubmissionStatus, str],
        environment: str = "testnet",
        exchange_order_id: Optional[str] = None,
        algo_order_id: Optional[str] = None,
        is_algo_order: Optional[bool] = None,
        error: Optional[str] = None,
        evidence: Optional[Dict[str, Any]] = None,
        replacement_status: Optional[str] = None,
        cancel_status: Optional[str] = None,
        verification_status: Optional[str] = None,
        remaining_unprotected_quantity: Optional[Decimal] = None,
        expected_fencing_token: Optional[int] = None,
        expected_status: Optional[Union[ProtectionSubmissionStatus, str, Iterable[Union[ProtectionSubmissionStatus, str]]]] = None
    ) -> Optional[ProtectionIntent]:
        with self._thread_lock:
            with self._open_advisory_lock(environment) as adv_lock:
                file_path = self._get_protection_file(environment)
                intents = self.load_intents(environment)
                if protection_intent_id not in intents:
                    return None

                d = intents[protection_intent_id]
                rec_token = int(d.get("fencing_token", 0))
                if expected_fencing_token is not None and int(expected_fencing_token) < rec_token:
                    raise StaleFencingTokenError(
                        f"STALE_FENCING_TOKEN: caller token {expected_fencing_token} < record token {rec_token}"
                    )

                now_str = datetime.now(timezone.utc).strftime('%Y-%m-%d %H:%M:%S UTC')
                prev_st = d.get("status")
                st_val = status.value if isinstance(status, ProtectionSubmissionStatus) else str(status).lower().strip()
                try:
                    prev_enum = (
                        prev_st if isinstance(prev_st, ProtectionSubmissionStatus)
                        else ProtectionSubmissionStatus(str(prev_st or "").lower().strip())
                    )
                    next_enum = (
                        status if isinstance(status, ProtectionSubmissionStatus)
                        else ProtectionSubmissionStatus(st_val)
                    )
                except ValueError as ve:
                    raise InvalidProtectionTransitionError(
                        f"INVALID_PROTECTION_STATUS: {prev_st!r} -> {st_val!r} ({ve})"
                    ) from ve

                if expected_status is not None:
                    raw_exp = (
                        [expected_status]
                        if isinstance(expected_status, (ProtectionSubmissionStatus, str))
                        else list(expected_status)
                    )
                    exp_set = set()
                    for es in raw_exp:
                        try:
                            exp_set.add(
                                es if isinstance(es, ProtectionSubmissionStatus)
                                else ProtectionSubmissionStatus(str(es).lower().strip())
                            )
                        except ValueError as ve:
                            raise InvalidProtectionTransitionError(
                                f"INVALID_EXPECTED_STATUS: {es!r} ({ve})"
                            ) from ve
                    if prev_enum not in exp_set:
                        raise InvalidProtectionTransitionError(
                            f"EXPECTED_STATUS_MISMATCH for {protection_intent_id}: current={prev_enum.value}, expected={[e.value for e in exp_set]}, target={next_enum.value}"
                        )

                allowed_targets = ALLOWED_PROTECTION_TRANSITIONS.get(prev_enum, frozenset())
                if next_enum not in allowed_targets:
                    raise InvalidProtectionTransitionError(
                        f"INVALID_PROTECTION_TRANSITION for {protection_intent_id}: {prev_enum.value} -> {next_enum.value} is forbidden"
                    )

                d["status"] = st_val
                d["fencing_token"] = adv_lock.fencing_token
                d["updated_at"] = now_str
                if exchange_order_id is not None:
                    d["exchange_order_id"] = str(exchange_order_id)
                if algo_order_id is not None:
                    d["algo_order_id"] = str(algo_order_id)
                if is_algo_order is not None:
                    d["is_algo_order"] = bool(is_algo_order)
                if error is not None:
                    d["error"] = error
                if replacement_status is not None:
                    d["replacement_status"] = replacement_status
                if cancel_status is not None:
                    d["cancel_status"] = cancel_status
                if verification_status is not None:
                    d["verification_status"] = verification_status
                if remaining_unprotected_quantity is not None:
                    d["remaining_unprotected_quantity"] = str(remaining_unprotected_quantity)
                if evidence:
                    d.setdefault("evidence", {}).update(evidence)

                # Cập nhật kết quả attempt gần nhất nếu đang tồn tại
                attempts = d.get("attempts")
                if isinstance(attempts, list) and attempts:
                    last_att = attempts[-1]
                    if isinstance(last_att, dict) and last_att.get("outcome") == "SUBMITTING":
                        last_att["completed_at"] = now_str
                        last_att["outcome"] = st_val
                        if exchange_order_id is not None:
                            last_att["exchange_order_id"] = str(exchange_order_id)
                        if algo_order_id is not None:
                            last_att["algo_order_id"] = str(algo_order_id)
                        if error is not None:
                            last_att["error"] = error

                intents[protection_intent_id] = d
                AtomicStateManager.atomic_save_json(file_path, intents)
                updated = ProtectionIntent.from_dict(d)
                _log_protection_transition(
                    updated,
                    previous_state=prev_st,
                    new_state=st_val,
                    reason=error or "STATUS_UPDATE",
                    verification_result=verification_status,
                    level="WARNING" if st_val in ("submission_unknown", "cancel_unknown", "recovery_required", "failed") else "INFO"
                )
                return updated

    # --------------------------------------------------------------------------
    # Durable Replacement Intent Journal (Phase 9.3 Task 3)
    # --------------------------------------------------------------------------
    def load_replacement_intents(self, environment: str = "testnet") -> Dict[str, Dict[str, Any]]:
        file_path = self._get_replacement_file(environment)
        if not os.path.exists(file_path):
            return {}
        try:
            data = AtomicStateManager.safe_load_json(file_path, allow_missing=False)
            if not isinstance(data, dict):
                raise ExecutionStateCorruptedError(f"Replacement journal {file_path} is not a dict")
            for rec_k, rec_v in data.items():
                try:
                    ProtectionReplacementRecord.from_dict(rec_v)
                except ExecutionStateCorruptedError as rec_err:
                    raise ExecutionStateCorruptedError(
                        f"CRITICAL: Replacement journal record '{rec_k}' bị hỏng tại {file_path}: {rec_err}"
                    ) from rec_err
            return data
        except CorruptedStateError as cse:
            kill_switch.trigger_kill(
                trigger=KillSwitchTrigger.CORRUPTED_LOCAL_STATE,
                severity=Severity.CRITICAL,
                reason=f"Replacement journal bị hỏng tại {file_path}: {cse}",
                details={"file": file_path, "error": str(cse)},
            )
            raise ExecutionStateCorruptedError(f"CRITICAL: Replacement journal bị hỏng tại {file_path}: {cse}") from cse
        except Exception as e:
            if isinstance(e, ExecutionStateCorruptedError):
                raise
            kill_switch.trigger_kill(
                trigger=KillSwitchTrigger.CORRUPTED_LOCAL_STATE,
                severity=Severity.CRITICAL,
                reason=f"Không thể đọc replacement journal: {e}",
                details={"file": file_path, "error": str(e)},
            )
            raise ExecutionStateCorruptedError(f"CRITICAL: Lỗi đọc replacement journal {file_path}: {e}") from e

    def record_replacement_intent(
        self,
        rec: ProtectionReplacementRecord,
        expected_fencing_token: Optional[int] = None,
        expected_state_version: Optional[int] = None
    ) -> ProtectionReplacementRecord:
        with self._thread_lock:
            with self._open_advisory_lock(rec.environment) as adv_lock:
                file_path = self._get_replacement_file(rec.environment)
                records = self.load_replacement_intents(rec.environment)
                existing_d = records.get(rec.replacement_id)
                if isinstance(existing_d, dict):
                    existing_rec_state = str(existing_d.get("recovery_state", "") or "").upper().strip()
                    if existing_rec_state in ("COMPLETED", "ABORTED_SAFE"):
                        raise StaleReplacementVersionError(
                            f"CANNOT_OVERWRITE_TERMINAL_REPLACEMENT: {rec.replacement_id} is already {existing_rec_state}"
                        )
                    rec_token = int(existing_d.get("fencing_token", 0))
                    rec_ver = int(existing_d.get("state_version", 1))
                    if expected_fencing_token is None or expected_state_version is None:
                        raise StaleReplacementVersionError(
                            f"REPLACEMENT_RECORD_ALREADY_EXISTS_CAS_REQUIRED: {rec.replacement_id} (actual version={rec_ver}, token={rec_token})"
                        )
                    if int(expected_fencing_token) < rec_token:
                        raise StaleFencingTokenError(
                            f"STALE_FENCING_TOKEN: caller token {expected_fencing_token} < replacement record token {rec_token}"
                        )
                    if int(expected_state_version) != rec_ver:
                        raise StaleReplacementVersionError(
                            f"STALE_REPLACEMENT_VERSION: expected state_version={expected_state_version}, actual={rec_ver}"
                        )
                    rec.state_version = rec_ver + 1
                else:
                    rec.state_version = max(1, int(getattr(rec, "state_version", 1) or 1))
                rec.fencing_token = adv_lock.fencing_token
                rec.owner_id = adv_lock.owner_id
                rec.updated_at = datetime.now(timezone.utc).strftime('%Y-%m-%d %H:%M:%S UTC')
                records[rec.replacement_id] = rec.to_dict()
                AtomicStateManager.atomic_save_json(file_path, records)
                return rec

    REPLACEMENT_ALLOWED_TRANSITIONS: Dict[str, FrozenSet[str]] = {
        "IN_PROGRESS": frozenset({
            "IN_PROGRESS", "COMPLETED", "ABORTED_SAFE", "RECOVERY_REQUIRED",
            "OLD_CANCEL_UNKNOWN", "CANCEL_UNKNOWN", "BLOCKED_OLD_ORDER_UNVERIFIABLE",
            "BLOCKED_OLD_STILL_OPEN", "NEW_SUBMISSION_UNRESOLVED",
        }),
        "PENDING": frozenset({
            "PENDING", "IN_PROGRESS", "COMPLETED", "ABORTED_SAFE", "RECOVERY_REQUIRED",
            "OLD_CANCEL_UNKNOWN", "CANCEL_UNKNOWN", "BLOCKED_OLD_ORDER_UNVERIFIABLE",
            "BLOCKED_OLD_STILL_OPEN", "NEW_SUBMISSION_UNRESOLVED",
        }),
        "OLD_CANCEL_UNKNOWN": frozenset({
            "OLD_CANCEL_UNKNOWN", "COMPLETED", "ABORTED_SAFE", "RECOVERY_REQUIRED",
            "CANCEL_UNKNOWN", "BLOCKED_OLD_ORDER_UNVERIFIABLE", "BLOCKED_OLD_STILL_OPEN",
        }),
        "CANCEL_UNKNOWN": frozenset({
            "CANCEL_UNKNOWN", "COMPLETED", "ABORTED_SAFE", "RECOVERY_REQUIRED",
            "OLD_CANCEL_UNKNOWN", "BLOCKED_OLD_ORDER_UNVERIFIABLE", "BLOCKED_OLD_STILL_OPEN",
        }),
        "RECOVERY_REQUIRED": frozenset({
            "RECOVERY_REQUIRED", "IN_PROGRESS", "COMPLETED", "ABORTED_SAFE",
            "OLD_CANCEL_UNKNOWN", "CANCEL_UNKNOWN", "BLOCKED_OLD_ORDER_UNVERIFIABLE",
            "BLOCKED_OLD_STILL_OPEN", "NEW_SUBMISSION_UNRESOLVED",
        }),
        "BLOCKED_OLD_ORDER_UNVERIFIABLE": frozenset({
            "BLOCKED_OLD_ORDER_UNVERIFIABLE", "COMPLETED", "ABORTED_SAFE", "RECOVERY_REQUIRED",
            "CANCEL_UNKNOWN", "OLD_CANCEL_UNKNOWN", "BLOCKED_OLD_STILL_OPEN",
        }),
        "BLOCKED_OLD_STILL_OPEN": frozenset({
            "BLOCKED_OLD_STILL_OPEN", "COMPLETED", "ABORTED_SAFE", "RECOVERY_REQUIRED",
            "CANCEL_UNKNOWN", "OLD_CANCEL_UNKNOWN", "BLOCKED_OLD_ORDER_UNVERIFIABLE",
        }),
        "NEW_SUBMISSION_UNRESOLVED": frozenset({
            "NEW_SUBMISSION_UNRESOLVED", "COMPLETED", "ABORTED_SAFE", "RECOVERY_REQUIRED",
            "OLD_CANCEL_UNKNOWN", "CANCEL_UNKNOWN", "BLOCKED_OLD_ORDER_UNVERIFIABLE",
            "BLOCKED_OLD_STILL_OPEN",
        }),
        "COMPLETED": frozenset(),
        "ABORTED_SAFE": frozenset(),
    }

    def update_replacement_intent(
        self,
        replacement_id: str,
        environment: str = "testnet",
        cancellation_state: Optional[str] = None,
        submission_state: Optional[str] = None,
        verification_state: Optional[str] = None,
        recovery_state: Optional[str] = None,
        new_exchange_order_id: Optional[str] = None,
        error: Optional[str] = None,
        details: Optional[Dict[str, Any]] = None,
        expected_fencing_token: Optional[int] = None,
        expected_state_version: Optional[int] = None,
        expected_recovery_state: Optional[str] = None,
        expected_generation: Optional[int] = None
    ) -> Optional[ProtectionReplacementRecord]:
        # Phase 9.5 Sec 10: CAS / Fencing arguments are MANDATORY for EVERY replacement mutation!
        if expected_fencing_token is None:
            raise StaleFencingTokenError(
                "MISSING_FENCING_TOKEN: expected_fencing_token is mandatory for every replacement state mutation"
            )
        if expected_state_version is None:
            raise StaleReplacementVersionError(
                "MISSING_STATE_VERSION: expected_state_version is mandatory for every replacement state mutation"
            )

        with self._thread_lock:
            with self._open_advisory_lock(environment) as adv_lock:
                file_path = self._get_replacement_file(environment)
                records = self.load_replacement_intents(environment)
                if replacement_id not in records:
                    return None
                d = records[replacement_id]
                rec_token = int(d.get("fencing_token", 0))
                rec_ver = int(d.get("state_version", 1))
                rec_gen = int(d.get("version", 2))
                cur_state = str(d.get("recovery_state") or "IN_PROGRESS")

                if int(expected_fencing_token) < rec_token:
                    raise StaleFencingTokenError(
                        f"STALE_FENCING_TOKEN: caller token {expected_fencing_token} < replacement token {rec_token}"
                    )
                if int(expected_state_version) != rec_ver:
                    raise StaleReplacementVersionError(
                        f"STALE_REPLACEMENT_VERSION: expected state_version={expected_state_version}, actual={rec_ver}"
                    )
                if expected_recovery_state is not None and cur_state != expected_recovery_state:
                    raise StaleReplacementVersionError(
                        f"STALE_REPLACEMENT_STATE: expected recovery_state={expected_recovery_state}, actual={cur_state}"
                    )
                if expected_generation is not None and int(expected_generation) != rec_gen:
                    raise StaleReplacementVersionError(
                        f"STALE_REPLACEMENT_GENERATION: expected generation={expected_generation}, actual={rec_gen}"
                    )

                if cur_state in ("COMPLETED", "ABORTED_SAFE"):
                    raise StaleReplacementVersionError(
                        f"TERMINAL_REPLACEMENT_STATE_LOCKED: cannot mutate terminal state {cur_state} -> {recovery_state}"
                    )
                if recovery_state is not None and recovery_state != cur_state:
                    allowed = self.REPLACEMENT_ALLOWED_TRANSITIONS.get(cur_state, frozenset())
                    if recovery_state not in allowed:
                        raise StaleReplacementVersionError(
                            f"INVALID_REPLACEMENT_STATE_TRANSITION: {cur_state} -> {recovery_state}"
                        )
                existing_new_oid = d.get("new_exchange_order_id")
                if (
                    new_exchange_order_id is not None
                    and existing_new_oid not in (None, "", str(new_exchange_order_id))
                ):
                    raise StaleReplacementVersionError(
                        f"EXCHANGE_ORDER_ID_CONFLICT_IN_REPLACEMENT: existing={existing_new_oid}, attempted={new_exchange_order_id}"
                    )

                d["state_version"] = rec_ver + 1
                d["fencing_token"] = adv_lock.fencing_token
                d["owner_id"] = adv_lock.owner_id
                d["updated_at"] = datetime.now(timezone.utc).strftime('%Y-%m-%d %H:%M:%S UTC')
                if cancellation_state is not None:
                    d["cancellation_state"] = cancellation_state
                if submission_state is not None:
                    d["submission_state"] = submission_state
                if verification_state is not None:
                    d["verification_state"] = verification_state
                if recovery_state is not None:
                    d["recovery_state"] = recovery_state
                if new_exchange_order_id is not None:
                    d["new_exchange_order_id"] = str(new_exchange_order_id)
                if error is not None:
                    d["error"] = error
                if details:
                    d.setdefault("details", {}).update(details)
                records[replacement_id] = d
                AtomicStateManager.atomic_save_json(file_path, records)
                return ProtectionReplacementRecord.from_dict(d)

    def get_replacement_intent(self, replacement_id: str, environment: str = "testnet") -> Optional[ProtectionReplacementRecord]:
        records = self.load_replacement_intents(environment)
        d = records.get(replacement_id)
        return ProtectionReplacementRecord.from_dict(d) if d else None

    def get_unresolved_replacement_intents(self, environment: str = "testnet") -> List[ProtectionReplacementRecord]:
        records = self.load_replacement_intents(environment)
        res = []
        for d in records.values():
            if d.get("recovery_state") not in ("COMPLETED", "ABORTED_SAFE"):
                res.append(ProtectionReplacementRecord.from_dict(d))
        return res

    def get_intent(self, protection_intent_id: str, environment: str = "testnet") -> Optional[ProtectionIntent]:
        intents = self.load_intents(environment)
        d = intents.get(protection_intent_id)
        return ProtectionIntent.from_dict(d) if d else None

    def get_intent_by_client_order_id(self, client_order_id: str, environment: str = "testnet") -> Optional[ProtectionIntent]:
        if not client_order_id:
            return None
        intents = self.load_intents(environment)
        for d in intents.values():
            if d.get("client_order_id") == client_order_id:
                return ProtectionIntent.from_dict(d)
        return None

    def get_intents_for_parent(
        self,
        parent_execution_intent_id: str,
        environment: str = "testnet",
        protection_type: Optional[str] = None
    ) -> List[ProtectionIntent]:
        if not parent_execution_intent_id:
            return []
        intents = self.load_intents(environment)
        ptype_norm = protection_type.upper().strip() if protection_type else None
        result = []
        for d in intents.values():
            if d.get("parent_execution_intent_id") == parent_execution_intent_id:
                if ptype_norm is None or str(d.get("protection_type", "")).upper().strip() == ptype_norm:
                    result.append(ProtectionIntent.from_dict(d))
        result.sort(key=lambda x: (x.version, x.created_at))
        return result

    def get_unresolved_intents(self, environment: str = "testnet") -> List[ProtectionIntent]:
        intents = self.load_intents(environment)
        unresolved_values = {s.value for s in NON_TERMINAL_PROTECTION_STATES}
        res = []
        for d in intents.values():
            if str(d.get("status", "")).lower().strip() in unresolved_values:
                res.append(ProtectionIntent.from_dict(d))
        return res


class DurableExecutionManager:
    """
    Quản lý vòng đời thực thi bền vững chống sập nguồn (Crash Recovery State Machine).
    Lưu trữ OrderIntent và Trade Record trước/sau các bước then chốt.
    """
    def __init__(self, storage_dir: Optional[str] = None):
        self.base_dir = storage_dir or os.path.join(os.path.dirname(os.path.abspath(__file__)), "state")
        self.protection_manager = DurableProtectionManager(storage_dir=self.base_dir)

    def _get_intents_file(self, environment: str = "testnet") -> str:
        env_dir = os.path.join(self.base_dir, environment.lower().strip())
        os.makedirs(env_dir, exist_ok=True)
        return os.path.join(env_dir, "order_intents.json")

    @classmethod
    def record_order_intent(cls, **kwargs) -> OrderIntent:
        import uuid
        if "client_order_id" not in kwargs:
            kwargs["client_order_id"] = f"intent_{uuid.uuid4().hex[:12]}"
        if "intended_quantity" in kwargs and "quantity" not in kwargs:
            kwargs["quantity"] = kwargs.pop("intended_quantity")
        if "intended_price" in kwargs and "price_hint" not in kwargs:
            kwargs["price_hint"] = kwargs.pop("intended_price")
        if "intended_sl" in kwargs and "stop_loss" not in kwargs:
            kwargs["stop_loss"] = kwargs.pop("intended_sl")
        if "intended_tp" in kwargs and "take_profit" not in kwargs:
            kwargs["take_profit"] = kwargs.pop("intended_tp")
        intent = OrderIntent(**kwargs)
        return durable_execution_manager.record_intent(intent)

    @classmethod
    def load_order_intents(cls, environment: str = "testnet") -> Dict[str, Dict[str, Any]]:
        return durable_execution_manager.load_intents(environment)

    def record_intent(self, intent: Optional[OrderIntent] = None, **kwargs) -> OrderIntent:
        if intent is None:
            if "client_order_id" not in kwargs:
                kwargs["client_order_id"] = f"intent_{uuid.uuid4().hex[:12]}"
            if "intended_quantity" in kwargs and "quantity" not in kwargs:
                kwargs["quantity"] = kwargs.pop("intended_quantity")
            if "amount" in kwargs and "quantity" not in kwargs:
                kwargs["quantity"] = kwargs.pop("amount")
            if "intended_price" in kwargs and "price_hint" not in kwargs:
                kwargs["price_hint"] = kwargs.pop("intended_price")
            if "intended_sl" in kwargs and "stop_loss" not in kwargs:
                kwargs["stop_loss"] = kwargs.pop("intended_sl")
            if "intended_tp" in kwargs and "take_profit" not in kwargs:
                kwargs["take_profit"] = kwargs.pop("intended_tp")
            kwargs.setdefault("market_type", "futures")
            intent = OrderIntent(**kwargs)
        file_path = self._get_intents_file(intent.environment)
        intents = self.load_intents(intent.environment)
        intents[intent.client_order_id] = intent.to_dict()
        AtomicStateManager.atomic_save_json(file_path, intents)
        _log_event("INFO", {
            "event": "ORDER_INTENT_PERSISTED",
            "client_order_id": intent.client_order_id,
            "state": intent.state,
            "exchange": intent.exchange,
            "symbol": intent.symbol,
            "side": intent.side,
            "quantity": intent.quantity
        })
        return intent

    @class_or_instance_method
    def update_intent_state(
        self,
        client_order_id: str,
        state: Union[PositionLifecycleState, str],
        environment: str = "testnet",
        exchange_order_id: Optional[str] = None,
        filled_quantity: Optional[float] = None,
        average_price: Optional[float] = None,
        error: Optional[str] = None,
        details: Optional[Dict[str, Any]] = None
    ) -> Optional[OrderIntent]:
        file_path = self._get_intents_file(environment)
        intents = self.load_intents(environment)
        if client_order_id not in intents:
            return None

        d = intents[client_order_id]
        d["state"] = state.value if isinstance(state, PositionLifecycleState) else str(state)
        d["updated_at"] = datetime.now(timezone.utc).strftime('%Y-%m-%d %H:%M:%S UTC')
        if exchange_order_id is not None:
            d["exchange_order_id"] = exchange_order_id
        if filled_quantity is not None:
            d["filled_quantity"] = filled_quantity
        if average_price is not None:
            d["average_price"] = average_price
        if error is not None:
            d["error"] = error
        if details:
            d.setdefault("details", {}).update(details)

        intents[client_order_id] = d
        AtomicStateManager.atomic_save_json(file_path, intents)
        return OrderIntent.from_dict(d)

    def load_intents(self, environment: str = "testnet") -> Dict[str, Dict[str, Any]]:
        file_path = self._get_intents_file(environment)
        if not os.path.exists(file_path):
            return {}
        try:
            data = AtomicStateManager.safe_load_json(file_path, allow_missing=False)
            if not isinstance(data, dict):
                raise ExecutionStateCorruptedError(
                    f"CRITICAL: Dữ liệu intents trong {file_path} không phải là dict (type: {type(data)})!"
                )
            for rec_k, rec_v in data.items():
                try:
                    OrderIntent.from_dict(rec_v)
                except ExecutionStateCorruptedError as rec_err:
                    raise ExecutionStateCorruptedError(
                        f"CRITICAL: OrderIntent record '{rec_k}' bị hỏng tại {file_path}: {rec_err}"
                    ) from rec_err
            return data
        except CorruptedStateError as cse:
            kill_switch.trigger_kill(
                trigger=KillSwitchTrigger.CORRUPTED_LOCAL_STATE,
                severity=Severity.CRITICAL,
                reason=f"Execution state journal bị hỏng tại {file_path}: {cse}",
                details={"file": file_path, "error": str(cse)}
            )
            raise ExecutionStateCorruptedError(f"CRITICAL: Execution state journal bị hỏng tại {file_path}: {cse}") from cse
        except Exception as e:
            if isinstance(e, ExecutionStateCorruptedError):
                raise
            kill_switch.trigger_kill(
                trigger=KillSwitchTrigger.CORRUPTED_LOCAL_STATE,
                severity=Severity.CRITICAL,
                reason=f"Không thể đọc execution state journal: {e}",
                details={"file": file_path, "error": str(e)}
            )
            raise ExecutionStateCorruptedError(f"CRITICAL: Lỗi đọc file state {file_path}: {e}") from e

    def get_pending_or_unprotected_intents(self, environment: str = "testnet") -> List[OrderIntent]:
        intents = self.load_intents(environment)
        pending_states = {
            PositionLifecycleState.ORDER_SUBMITTED.value,
            PositionLifecycleState.EXECUTION_UNKNOWN.value,
            PositionLifecycleState.PARTIALLY_FILLED.value,
            PositionLifecycleState.FILLED_UNPROTECTED.value,
            PositionLifecycleState.PROTECTION_PENDING.value,
            PositionLifecycleState.RECOVERY_REQUIRED.value,
        }
        res = []
        for d in intents.values():
            if d.get("state") in pending_states:
                res.append(OrderIntent.from_dict(d))
        return res

    def get_intent(self, client_order_id: str, environment: str = "testnet") -> Optional[OrderIntent]:
        intents = self.load_intents(environment)
        d = intents.get(client_order_id)
        return OrderIntent.from_dict(d) if d else None

    def get_unresolved_intents(self, environment: str = "testnet") -> List[OrderIntent]:
        return self.get_pending_or_unprotected_intents(environment)


# Singleton DurableExecutionManager & DurableProtectionManager instances
durable_execution_manager = DurableExecutionManager()
DurableExecutionManager._default_instance = durable_execution_manager
durable_protection_manager = durable_execution_manager.protection_manager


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

    def __init__(self, state_file: Optional[str] = None, auto_persist: bool = True):
        if getattr(self, "_initialized", False):
            return
        self.state: GlobalTradingState = GlobalTradingState.RUNNING
        self.triggers: List[Dict[str, Any]] = []
        self.halted_at: Optional[str] = None
        self.resumed_at: Optional[str] = None
        self.last_reconciliation_time: Optional[str] = None
        self.telegram_alert_callback = None
        self._state_file: Optional[str] = state_file
        self._auto_persist: bool = bool(auto_persist)
        self._initialized = True
        self.load_persisted_state()

    def _get_state_file(self) -> str:
        if self._state_file:
            return self._state_file
        env = "live" if getattr(config, "ENABLE_LIVE_TRADING", False) else ("testnet" if getattr(config, "USE_TESTNET", False) else "paper")
        return get_environment_storage_path(env, "kill_switch_state.json")

    def _persist_state(self) -> None:
        if not self._auto_persist:
            return
        try:
            payload = {
                "state": self.state.value,
                "triggers": list(self.triggers),
                "halted_at": self.halted_at,
                "resumed_at": self.resumed_at,
                "last_reconciliation_time": self.last_reconciliation_time,
                "updated_at": datetime.now(timezone.utc).strftime('%Y-%m-%d %H:%M:%S UTC'),
            }
            AtomicStateManager.atomic_save_json(self._get_state_file(), payload)
        except Exception as e:
            _log_event("ERROR", {"event": "KILL_SWITCH_PERSIST_FAILED", "error": str(e)})

    def load_persisted_state(self, state_file: Optional[str] = None) -> GlobalTradingState:
        """Nạp lại trạng thái Kill Switch bền vững sau khi restart (ADJ-4)."""
        path = state_file or self._get_state_file()
        if not os.path.exists(path):
            return self.state
        try:
            data = AtomicStateManager.safe_load_json(path, allow_missing=False)
            if not isinstance(data, dict):
                raise ExecutionStateCorruptedError("Kill switch state is not a dict")
            raw_state = str(data.get("state") or GlobalTradingState.RECOVERY_REQUIRED.value).upper().strip()
            try:
                self.state = GlobalTradingState(raw_state)
            except Exception:
                self.state = GlobalTradingState.RECOVERY_REQUIRED
            trigs = data.get("triggers")
            self.triggers = list(trigs) if isinstance(trigs, list) else []
            self.halted_at = data.get("halted_at")
            self.resumed_at = data.get("resumed_at")
            self.last_reconciliation_time = data.get("last_reconciliation_time")
        except Exception as e:
            # Fail-closed on corrupted persisted kill-switch state
            self.state = GlobalTradingState.RECOVERY_REQUIRED
            self.triggers.append({
                "trigger": KillSwitchTrigger.CORRUPTED_LOCAL_STATE.value,
                "trigger_code": KillSwitchTrigger.CORRUPTED_LOCAL_STATE.value,
                "severity": Severity.CRITICAL.value,
                "reason": f"Corrupted persisted kill switch state: {e}",
                "details": {"file": path},
                "timestamp": datetime.now(timezone.utc).strftime('%Y-%m-%d %H:%M:%S UTC'),
            })
        return self.state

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
            "trigger": trigger_code_str,
            "trigger_code": trigger_code_str,
            "severity": severity_val,
            "reason": reason,
            "details": details or {},
            "timestamp": now_str
        }
        self.triggers.append(trigger_record)
        self.state = target_state
        self.halted_at = now_str
        self._persist_state()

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

    def trigger_kill(
        self,
        trigger: Union[KillSwitchTrigger, str] = KillSwitchTrigger.MANUAL_HALT,
        severity: Severity = Severity.CRITICAL,
        reason: str = "Kill switch triggered",
        source: str = "MANUAL",
        details: Optional[Dict[str, Any]] = None
    ) -> GlobalTradingState:
        det = dict(details or {})
        det["source"] = source
        return self.trigger(trigger_code=trigger, severity=severity, reason=reason, details=det)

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
        if self.state != GlobalTradingState.RUNNING:
            if engine is None:
                return False, f"Kill switch đang ở trạng thái {self.state.value}; bắt buộc có ExchangeReconciliationEngine xác minh an toàn trước khi khôi phục."
            rec_ok, rec_reason = engine.verify_all_healthy_for_resume()
            if not rec_ok:
                return False, f"Reconciliation validation failed: {rec_reason}"
            return True, "All safety conditions verified."

        if not self.triggers:
            if engine:
                rec_ok, rec_reason = engine.verify_all_healthy_for_resume()
                if not rec_ok:
                    return False, f"Reconciliation validation failed: {rec_reason}"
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
        self._persist_state()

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


def fetch_live_exchange_state(
    active_exchanges: Optional[List[str]] = None,
    max_snapshot_age_seconds: Optional[float] = 60.0,
) -> ExchangeLiveState:
    """
    Truy vấn trực tiếp trạng thái thực tế từ sàn giao dịch theo chuẩn Fail-Closed.
    Phase 9.5 Sec 9: Kiểm tra cả .success VÀ .is_complete VÀ độ tươi fetched_at cho cả positions & orders;
    bắt buộc ExchangeLiveState.is_verified = False nếu bất kỳ snapshot nào thiếu coverage hoặc chưa đầy đủ.
    """
    now = datetime.now(timezone.utc)
    try:
        import multi_exchange_trader
    except ImportError as ie:
        err_res = ExchangeFetchResult(
            success=False,
            data=None,
            error_code="IMPORT_ERROR",
            error_message=f"Cannot import multi_exchange_trader: {ie}",
            exchange="GLOBAL",
            fetched_at=now
        )
        return ExchangeLiveState(
            pos_map={},
            ord_map={},
            fetch_results={"GLOBAL": {"positions": err_res, "orders": err_res}},
            is_verified=False,
            unverified_reasons=[f"ImportError: {ie}"]
        )

    exchanges = active_exchanges or getattr(config, "ACTIVE_TESTNET_EXCHANGES", getattr(config, "PAPER_EXCHANGES", ["binance", "bybit"]))
    pos_map: Dict[str, List[ExchangePosition]] = {}
    ord_map: Dict[str, List[ExchangeOrder]] = {}
    fetch_results: Dict[str, Dict[str, ExchangeFetchResult]] = {}
    unverified_reasons: List[str] = []
    is_verified = True

    def _check_fresh(res: ExchangeFetchResult, label: str) -> Optional[str]:
        if max_snapshot_age_seconds is None:
            return None
        ft = getattr(res, "fetched_at", None)
        if ft is None:
            return f"{label} missing snapshot timestamp"
        if not isinstance(ft, datetime):
            return f"{label} invalid snapshot timestamp"
        ft_u = ft if ft.tzinfo else ft.replace(tzinfo=timezone.utc)
        age = (now - ft_u).total_seconds()
        if age > max_snapshot_age_seconds or age < -10.0:
            return f"{label} stale snapshot (age={age:.1f}s > {max_snapshot_age_seconds}s)"
        return None

    for ex in exchanges:
        fetch_results[ex] = {}

        # 1. Fetch positions
        try:
            raw_pos_res = multi_exchange_trader.fetch_exchange_positions(ex)
            if isinstance(raw_pos_res, ExchangeFetchResult):
                pos_res = raw_pos_res
            elif isinstance(raw_pos_res, list):
                pos_res = ExchangeFetchResult(
                    success=True,
                    status=FetchStatus.UNVERIFIED,
                    data=raw_pos_res,
                    exchange=ex,
                    fetched_at=now,
                    snapshot_coverage={"is_complete": False, "error_details": "BARE_LIST_WITHOUT_SNAPSHOT_COVERAGE"},
                )
            else:
                pos_res = ExchangeFetchResult(
                    success=False,
                    error_code="INVALID_RETURN_TYPE",
                    error_message=f"Unexpected return type from fetch_positions: {type(raw_pos_res)}",
                    exchange=ex,
                    fetched_at=now,
                    snapshot_coverage={"is_complete": False},
                )
        except Exception as e:
            pos_res = ExchangeFetchResult(
                success=False,
                data=None,
                error_code="FETCH_EXCEPTION",
                error_message=str(e),
                exchange=ex,
                fetched_at=now,
                snapshot_coverage={"is_complete": False},
            )

        fetch_results[ex]["positions"] = pos_res
        pos_stale_err = _check_fresh(pos_res, f"{ex.upper()} positions") if (pos_res.success and pos_res.is_complete) else None
        if not pos_res.success:
            is_verified = False
            unverified_reasons.append(f"{ex.upper()} positions fetch error: {pos_res.error_message}")
            pos_map[ex] = []
        elif not pos_res.is_complete:
            is_verified = False
            cov = getattr(pos_res, "snapshot_coverage", None)
            unverified_reasons.append(f"{ex.upper()} positions snapshot incomplete: {cov or pos_res.error_code or 'missing snapshot_coverage'}")
            pos_map[ex] = []
        elif pos_stale_err:
            is_verified = False
            unverified_reasons.append(pos_stale_err)
            pos_map[ex] = []
        else:
            pos_map[ex] = pos_res.data or []

        # 2. Fetch open orders
        try:
            raw_ord_res = multi_exchange_trader.fetch_exchange_open_orders(ex)
            if isinstance(raw_ord_res, ExchangeFetchResult):
                ord_res = raw_ord_res
            elif isinstance(raw_ord_res, list):
                ord_res = ExchangeFetchResult(
                    success=True,
                    status=FetchStatus.UNVERIFIED,
                    data=raw_ord_res,
                    exchange=ex,
                    fetched_at=now,
                    snapshot_coverage={"is_complete": False, "error_details": "BARE_LIST_WITHOUT_SNAPSHOT_COVERAGE"},
                )
            else:
                ord_res = ExchangeFetchResult(
                    success=False,
                    error_code="INVALID_RETURN_TYPE",
                    error_message=f"Unexpected return type from fetch_open_orders: {type(raw_ord_res)}",
                    exchange=ex,
                    fetched_at=now,
                    snapshot_coverage={"is_complete": False},
                )
        except Exception as e:
            ord_res = ExchangeFetchResult(
                success=False,
                data=None,
                error_code="FETCH_EXCEPTION",
                error_message=str(e),
                exchange=ex,
                fetched_at=now,
                snapshot_coverage={"is_complete": False},
            )

        fetch_results[ex]["orders"] = ord_res
        ord_stale_err = _check_fresh(ord_res, f"{ex.upper()} open orders") if (ord_res.success and ord_res.is_complete) else None
        if not ord_res.success:
            is_verified = False
            unverified_reasons.append(f"{ex.upper()} open orders fetch error: {ord_res.error_message}")
            ord_map[ex] = []
        elif not ord_res.is_complete:
            is_verified = False
            cov = getattr(ord_res, "snapshot_coverage", None)
            unverified_reasons.append(f"{ex.upper()} open orders snapshot incomplete: {cov or ord_res.error_code or 'missing snapshot_coverage'}")
            ord_map[ex] = []
        elif ord_stale_err:
            is_verified = False
            unverified_reasons.append(ord_stale_err)
            ord_map[ex] = []
        else:
            ord_map[ex] = ord_res.data or []

        if (not pos_res.success) or (not pos_res.is_complete) or pos_stale_err or (not ord_res.success) or (not ord_res.is_complete) or ord_stale_err:
            _log_event("WARNING", {
                "event": "EXCHANGE_FETCH_UNVERIFIED",
                "exchange": ex,
                "pos_status": "COMPLETE" if (pos_res.success and pos_res.is_complete and not pos_stale_err) else (pos_res.error_code or "INCOMPLETE_OR_STALE"),
                "ord_status": "COMPLETE" if (ord_res.success and ord_res.is_complete and not ord_stale_err) else (ord_res.error_code or "INCOMPLETE_OR_STALE"),
                "error_details": "; ".join(unverified_reasons[-2:])
            })

    return ExchangeLiveState(
        pos_map=pos_map,
        ord_map=ord_map,
        fetch_results=fetch_results,
        is_verified=is_verified,
        unverified_reasons=unverified_reasons
    )


def _is_paper_trade_record(t: Dict[str, Any]) -> bool:
    return (
        t.get("is_paper") is True
        or str(t.get("mode", "") or "").upper().strip() == "PAPER"
        or str(t.get("environment", "") or "").lower().strip() == "paper"
    )


def _find_matching_open_local_trade(
    local_trades: Any,
    exchange_name: str,
    symbol: str,
    side: str,
) -> Optional[Dict[str, Any]]:
    """Find the unique OPEN non-paper local trade matching exchange/symbol/side; fail-closed (None) on 0 or >1 matches (F-R5-9 / F-R6-4)."""
    if not local_trades:
        return None
    if isinstance(local_trades, dict):
        items: List[Any] = []
        for v in local_trades.values():
            if isinstance(v, list):
                items.extend(v)
            else:
                items.append(v)
    elif isinstance(local_trades, list):
        items = local_trades
    else:
        return None

    def _norm_sym(s: Any) -> str:
        raw = str(s or "").upper().strip()
        base = raw.split(":")[0] if ":" in raw else raw
        return base.replace("/", "").replace("_", "")

    def _norm_side(sd: Any) -> str:
        raw = str(sd or "").upper().strip()
        if raw in ("LONG", "BUY"):
            return "LONG"
        if raw in ("SHORT", "SELL"):
            return "SHORT"
        return raw

    ex_t = str(exchange_name or "binance").lower().strip()
    sym_t = _norm_sym(symbol)
    side_t = _norm_side(side)

    matches = [
        t for t in items
        if isinstance(t, dict)
        and not _is_paper_trade_record(t)
        and t.get("status") == "OPEN"
        and str(t.get("exchange", "binance") or "binance").lower().strip() == ex_t
        and _norm_sym(t.get("symbol")) == sym_t
        and _norm_side(t.get("side") or ("SHORT" if t.get("strategy_type") == "FUTURES_SHORT" else "LONG")) == side_t
    ]
    return matches[0] if len(matches) == 1 else None


def _is_verified_post_tp1_runner(local_trade: Optional[Dict[str, Any]]) -> bool:
    """True only when a verified-PROTECTED OPEN non-paper local trade legitimately hit TP1 (F-R5-9 / F-R6-4)."""
    if not isinstance(local_trade, dict):
        return False
    if _is_paper_trade_record(local_trade):
        return False
    if local_trade.get("status") != "OPEN":
        return False
    if local_trade.get("tp1_hit") is not True:
        return False
    if local_trade.get("strategy_type") == "SIDEWAY_RANGE":
        return False
    if local_trade.get("is_protected") is not True:
        return False
    if local_trade.get("protection_status") not in ("PROTECTED", PositionLifecycleState.PROTECTED.value):
        return False
    lc_state = local_trade.get("lifecycle_state")
    if lc_state is not None and lc_state not in ("PROTECTED", PositionLifecycleState.PROTECTED.value, "OPEN"):
        return False
    return True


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

        local_has_pos = bool(local_pos and (
            local_pos.get("status") in [
                PositionLifecycleState.OPEN.value,
                PositionLifecycleState.PARTIAL_TP.value,
                PositionLifecycleState.BREAKEVEN.value,
                PositionLifecycleState.TRAILING.value,
                PositionLifecycleState.PROTECTED.value,
                "OPEN",
                "PROTECTED"
            ] or local_pos.get("lifecycle_state") in [
                PositionLifecycleState.OPEN.value,
                PositionLifecycleState.PARTIAL_TP.value,
                PositionLifecycleState.BREAKEVEN.value,
                PositionLifecycleState.TRAILING.value,
                PositionLifecycleState.PROTECTED.value,
                "OPEN",
                "PROTECTED"
            ]
        ))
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
            # Tính khối lượng quy đổi của local nếu local lưu theo USDT (chỉ scale TP2 khi verified post-TP1 runner)
            local_entry = float(local_pos.get("entry_price", exchange_pos.entry_price or 1.0))
            is_post_tp1_qty = _is_verified_post_tp1_runner(local_pos)
            if "position_size_usdt" in local_pos and local_entry > 0:
                base_qty = float(local_pos.get("position_size_usdt", 0.0)) / local_entry
            else:
                base_qty = float(local_pos.get("quantity", exchange_pos.quantity))
            if is_post_tp1_qty:
                default_tp1 = float(local_pos.get("tp1_share", 0.35))
                raw_tp2_share = local_pos.get("tp2_share")
                tp2_share = float(raw_tp2_share) if raw_tp2_share is not None else (1.0 - default_tp1)
                expected_qty = base_qty * tp2_share if 0.0 < tp2_share <= 1.0 else base_qty
            else:
                expected_qty = base_qty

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
            # Nhận diện cả position-level protection lẫn order-level protection
            pos_level_sl = False
            pos_level_tp = False
            if exchange_pos and exchange_pos.raw_data:
                raw = exchange_pos.raw_data
                info = raw.get("info", {}) if isinstance(raw, dict) else {}
                sl_val = raw.get("stopLoss") or info.get("stopLoss") or info.get("stop_loss")
                tp_val = raw.get("takeProfit") or info.get("takeProfit") or info.get("take_profit")
                if sl_val and float(sl_val) > 0:
                    pos_level_sl = True
                if tp_val and float(tp_val) > 0:
                    pos_level_tp = True

            # Kiểm tra open orders dùng chung cổng tập trung (Phase 9.4/9.5):
            # validate_protective_order_position_association + classify_protective_order_semantics
            # + validate_bybit_trigger_direction + is_verified_close_all_order
            ex_pos_idx = getattr(exchange_pos, "position_idx", None)
            pos_raw = getattr(exchange_pos, "raw_data", None) or {}
            pos_info = pos_raw.get("info", {}) if isinstance(pos_raw, dict) and isinstance(pos_raw.get("info"), dict) else {}
            pos_ps = str(pos_raw.get("positionSide") or pos_info.get("positionSide") or "").upper().strip() if isinstance(pos_raw, dict) else ""
            inferred_mode = getattr(exchange_pos, "position_mode", None)
            if not inferred_mode:
                if exchange_name.lower() == "binance" and pos_ps in ("LONG", "SHORT"):
                    inferred_mode = "hedge"
                elif exchange_name.lower() == "binance" and pos_ps == "BOTH":
                    inferred_mode = "one_way"
                elif exchange_name.lower() == "bybit" and ex_pos_idx in (1, 2):
                    inferred_mode = "hedge"
                elif exchange_name.lower() == "bybit" and ex_pos_idx == 0:
                    inferred_mode = "one_way"

            sl_orders = []
            tp_orders = []
            rejected_assoc_reasons: List[str] = []
            for o in open_orders:
                assoc_ok, assoc_reason, _ = validate_protective_order_position_association(
                    o,
                    exchange_name=exchange_name,
                    symbol=symbol,
                    expected_position_side=exchange_pos.side,
                    market_type=getattr(exchange_pos, "market_type", "futures") or "futures",
                    position_mode=inferred_mode,
                    expected_position_index=ex_pos_idx if exchange_name.lower() == "bybit" else None,
                    strict_position_metadata=True,
                    require_env_and_account=False,
                    require_active_status=True
                )
                if not assoc_ok:
                    if assoc_reason:
                        rejected_assoc_reasons.append(assoc_reason)
                    continue
                sem_type, _ = classify_protective_order_semantics(o)
                if sem_type not in ("STOP_LOSS", "TRAILING_STOP", "TAKE_PROFIT"):
                    continue
                if exchange_name.lower() == "bybit":
                    td_ok, td_reason, _ = validate_bybit_trigger_direction(o, exchange_pos.side, sem_type, require_direction=True)
                    if not td_ok:
                        if td_reason:
                            rejected_assoc_reasons.append(td_reason)
                        continue
                # P1-B: Kiểm tra trigger_price hợp lệ (> 0) cho SL và conditional TP
                o_trig_raw = getattr(o, "trigger_price", None)
                if o_trig_raw is None:
                    o_trig_raw = getattr(o, "stop_price", None)
                is_cond_tp = (sem_type == "TAKE_PROFIT" and "limit" not in str(getattr(o, "type", "") or "").lower())
                if sem_type in ("STOP_LOSS", "TRAILING_STOP") or is_cond_tp:
                    try:
                        trig_d = Decimal(str(o_trig_raw)) if o_trig_raw is not None else None
                    except Exception:
                        trig_d = None
                    if trig_d is None or not trig_d.is_finite() or trig_d <= Decimal("0"):
                        rejected_assoc_reasons.append(f"MISSING_OR_INVALID_TRIGGER_PRICE:{getattr(o, 'id', '?')}")
                        continue
                if sem_type in ("STOP_LOSS", "TRAILING_STOP"):
                    is_ca, _ = is_verified_close_all_order(o)
                    if is_ca or Decimal(str(getattr(o, "raw_remaining_decimal", None) or getattr(o, "amount", 0) or 0)) > Decimal("0"):
                        sl_orders.append(o)
                elif sem_type == "TAKE_PROFIT":
                    tp_orders.append(o)

            sl_found = pos_level_sl or bool(sl_orders)
            tp_found = pos_level_tp or bool(tp_orders)

            # CHECK F: Missing SL
            require_native_sl = getattr(config, "REQUIRE_NATIVE_EXCHANGE_SL", True)
            if require_native_sl and not sl_found:
                checks["sl"] = "FAIL"
                if status != ReconciliationStatus.CRITICAL:
                    status = ReconciliationStatus.FAIL
                    severity = Severity.HIGH
                    if action != ReconciliationAction.HALT_NEW_ORDERS:
                        action = ReconciliationAction.ATTACH_PROTECTION
                reason_suffix = f" ({','.join(sorted(set(rejected_assoc_reasons)))})" if rejected_assoc_reasons else ""
                msg = f"MISSING SL: Vị thế {symbol} đang OPEN nhưng KHÔNG CÓ lệnh Stop Loss bảo vệ trên sàn!{reason_suffix}"
                messages.append(msg)
                details["missing_sl"] = True
                if rejected_assoc_reasons:
                    details["rejected_assoc_reasons"] = sorted(set(rejected_assoc_reasons))

            # CHECK G: Missing TP (post-TP1 runner legitimately only holds remaining SL runner)
            require_native_tp = getattr(config, "REQUIRE_NATIVE_EXCHANGE_TP", True)
            is_post_tp1_runner = _is_verified_post_tp1_runner(local_pos)
            if require_native_tp and not is_post_tp1_runner and not tp_found:
                checks["tp"] = "FAIL"
                if status != ReconciliationStatus.CRITICAL:
                    status = ReconciliationStatus.FAIL
                    severity = Severity.HIGH
                    if action != ReconciliationAction.HALT_NEW_ORDERS:
                        action = ReconciliationAction.ATTACH_PROTECTION
                msg = f"MISSING TP: Vị thế {symbol} đang OPEN nhưng KHÔNG CÓ lệnh Take Profit bảo vệ trên sàn!"
                messages.append(msg)
                details["missing_tp"] = True

            # CHECK I: Unexpected Leverage
            if getattr(config, "CHECK_EXCHANGE_LEVERAGE", True):
                if exchange_pos.leverage != self.expected_leverage:
                    checks["leverage"] = "FAIL"
                    if status != ReconciliationStatus.CRITICAL:
                        status = ReconciliationStatus.FAIL
                        severity = Severity.HIGH
                        action = ReconciliationAction.HALT_NEW_ORDERS
                    msg = f"UNEXPECTED LEVERAGE: Sàn đang đặt {exchange_pos.leverage}x (Kỳ vọng {self.expected_leverage}x)!"
                    messages.append(msg)
                    details["leverage_mismatch"] = {"expected": self.expected_leverage, "actual": exchange_pos.leverage}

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
                else (KillSwitchTrigger.MISSING_TP if checks["tp"] == "FAIL"
                else (KillSwitchTrigger.UNEXPECTED_LEVERAGE if checks["leverage"] == "FAIL"
                else KillSwitchTrigger.POSITION_MISMATCH)))))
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
        exchange_positions_map: Union[Dict[str, List[ExchangePosition]], ExchangeLiveState],
        open_orders_map: Optional[Dict[str, List[ExchangeOrder]]] = None,
        symbols: Optional[List[str]] = None
    ) -> Dict[str, ReconciliationResult]:
        """
        Đối soát toàn bộ danh mục trên tất cả các sàn được cấu hình.
        Áp dụng chuẩn Fail-Closed: Bất kỳ sàn nào không xác minh được đều bị đánh dấu CRITICAL / UNVERIFIED.
        """
        symbols_to_check = symbols or getattr(config, "SYMBOLS", ['BTC/USDT', 'ETH/USDT', 'SOL/USDT', 'BNB/USDT', 'XRP/USDT'])
        results = {}

        is_live_state = isinstance(exchange_positions_map, ExchangeLiveState)
        real_pos_map = exchange_positions_map.pos_map if is_live_state else exchange_positions_map
        real_ord_map = exchange_positions_map.ord_map if is_live_state else (open_orders_map or {})
        fetch_results = exchange_positions_map.fetch_results if is_live_state else getattr(exchange_positions_map, "fetch_results", {})

        configured_exchanges = getattr(config, "ACTIVE_TESTNET_EXCHANGES", getattr(config, "PAPER_EXCHANGES", ["binance", "bybit"]))

        # 1. Chốt chặn Fail-Closed: Kiểm tra các sàn bị fetch error hoặc snapshot không đầy đủ
        for ex in configured_exchanges:
            f_res = fetch_results.get(ex, {})
            pos_fetch = f_res.get("positions")
            ord_fetch = f_res.get("orders")

            has_error = False
            err_reasons = []
            if pos_fetch is not None and (not pos_fetch.success or not pos_fetch.is_complete):
                has_error = True
                err_reasons.append(
                    f"Positions snapshot unverified/incomplete ({pos_fetch.error_code or getattr(pos_fetch, 'snapshot_coverage', None)}: {pos_fetch.error_message})"
                )
            if ord_fetch is not None and (not ord_fetch.success or not ord_fetch.is_complete):
                has_error = True
                err_reasons.append(
                    f"Orders snapshot unverified/incomplete ({ord_fetch.error_code or getattr(ord_fetch, 'snapshot_coverage', None)}: {ord_fetch.error_message})"
                )
            if is_live_state and not exchange_positions_map.is_verified and not has_error:
                has_error = True
                err_reasons.append("; ".join(exchange_positions_map.unverified_reasons) or "EXCHANGE_LIVE_STATE_UNVERIFIED")

            if has_error:
                err_msg = "; ".join(err_reasons)
                results[f"{ex.upper()}_GLOBAL"] = ReconciliationResult(
                    status=ReconciliationStatus.CRITICAL,
                    exchange=ex,
                    symbol="ALL",
                    checks={
                        "fetch": "ERROR",
                        "position": "UNVERIFIED",
                        "quantity": "UNVERIFIED",
                        "side": "UNVERIFIED",
                        "entry_price": "UNVERIFIED",
                        "sl": "UNVERIFIED",
                        "tp": "UNVERIFIED",
                        "orphan_orders": "UNVERIFIED",
                        "leverage": "UNVERIFIED",
                        "exchange": "UNVERIFIED"
                    },
                    severity=Severity.CRITICAL,
                    action=ReconciliationAction.HALT_NEW_ORDERS,
                    message=f"EXCHANGE STATE UNKNOWN ({ex.upper()}): {err_msg}. GLOBAL RECONCILIATION = UNVERIFIED. NEW ORDERS BLOCKED.",
                    details={"error_code": "FETCH_ERROR", "error_message": err_msg}
                )
                if self.auto_kill_switch:
                    kill_switch.trigger(
                        trigger_code=KillSwitchTrigger.EXCHANGE_DISCONNECTED,
                        severity=Severity.CRITICAL,
                        reason=f"Exchange state unknown on {ex.upper()}: {err_msg}. Fail-closed engaged.",
                        details={"exchange": ex, "error": err_msg}
                    )

        # 2. Đối soát từng symbol + side trên các sàn (hỗ trợ Hedge mode + symbol chưa cấu hình + chuẩn hóa :USDT)
        def _norm_sym_key(s: Any) -> str:
            return str(s or "").split(":", 1)[0].replace("/", "").replace("_", "").upper().strip()

        valid_open_states = [
            PositionLifecycleState.OPEN.value,
            PositionLifecycleState.PARTIAL_TP.value,
            PositionLifecycleState.BREAKEVEN.value,
            PositionLifecycleState.TRAILING.value,
            PositionLifecycleState.PROTECTED.value,
            "OPEN",
            "PROTECTED"
        ]

        for ex_name, ex_positions in real_pos_map.items():
            ex_orders = real_ord_map.get(ex_name, [])

            # Lập chỉ mục theo (normalized_symbol, side) để tránh va chạm trong Hedge Mode
            ex_pos_by_key: Dict[Tuple[str, str], List[ExchangePosition]] = {}
            norm_to_display_sym: Dict[str, str] = {}
            for s in symbols_to_check:
                norm_to_display_sym.setdefault(_norm_sym_key(s), s)
            for p in ex_positions:
                ns = _norm_sym_key(getattr(p, "symbol", ""))
                norm_to_display_sym.setdefault(ns, str(getattr(p, "symbol", "")).split(":", 1)[0] or getattr(p, "symbol", ""))
                p_side_u = str(getattr(p, "side", "") or "").upper().strip()
                p_side_norm = "LONG" if p_side_u in ("LONG", "BUY") else ("SHORT" if p_side_u in ("SHORT", "SELL") else p_side_u)
                ex_pos_by_key.setdefault((ns, p_side_norm), []).append(p)

            for o in ex_orders:
                ns = _norm_sym_key(getattr(o, "symbol", ""))
                if ns:
                    norm_to_display_sym.setdefault(ns, str(getattr(o, "symbol", "")).split(":", 1)[0] or getattr(o, "symbol", ""))

            local_open_by_key: Dict[Tuple[str, str], Dict[str, Any]] = {}
            for lp in (local_positions or []):
                if lp.get("exchange", "binance").lower() != ex_name.lower():
                    continue
                if lp.get("mode") == "PAPER" or lp.get("is_paper") is True or lp.get("environment") == "paper":
                    continue
                pos_st = lp.get("status")
                pos_lc = lp.get("lifecycle_state")
                if pos_st in valid_open_states or pos_lc in valid_open_states:
                    ns = _norm_sym_key(lp.get("symbol", ""))
                    norm_to_display_sym.setdefault(ns, str(lp.get("symbol", "")).split(":", 1)[0] or lp.get("symbol", ""))
                    lp_side_u = str(lp.get("side", "LONG") or "LONG").upper().strip()
                    lp_side_norm = "LONG" if lp_side_u in ("LONG", "BUY") else ("SHORT" if lp_side_u in ("SHORT", "SELL") else lp_side_u)
                    local_open_by_key[(ns, lp_side_norm)] = lp

            all_norm_syms: List[str] = []
            seen_ns = set()
            for ns in [_norm_sym_key(s) for s in symbols_to_check] + list(norm_to_display_sym.keys()):
                if ns and ns not in seen_ns:
                    seen_ns.add(ns)
                    all_norm_syms.append(ns)

            for ns in all_norm_syms:
                disp_sym = norm_to_display_sym.get(ns, ns)
                sym_orders = [o for o in ex_orders if _norm_sym_key(getattr(o, "symbol", "")) == ns]
                active_sides = sorted({
                    sd for (s_k, sd) in set(ex_pos_by_key.keys()) | set(local_open_by_key.keys())
                    if s_k == ns
                })
                if not active_sides:
                    res = self.reconcile_symbol(
                        symbol=disp_sym,
                        exchange_name=ex_name,
                        local_pos=None,
                        exchange_pos=None,
                        open_orders=sym_orders
                    )
                    results[f"{ex_name.upper()}_{disp_sym}"] = res
                elif len(active_sides) == 1:
                    sd = active_sides[0]
                    ex_matches = ex_pos_by_key.get((ns, sd), [])
                    ex_pos_match = ex_matches[0] if ex_matches else None
                    local_match = local_open_by_key.get((ns, sd))
                    res = self.reconcile_symbol(
                        symbol=disp_sym,
                        exchange_name=ex_name,
                        local_pos=local_match,
                        exchange_pos=ex_pos_match,
                        open_orders=sym_orders
                    )
                    results[f"{ex_name.upper()}_{disp_sym}"] = res
                else:
                    for sd in active_sides:
                        ex_matches = ex_pos_by_key.get((ns, sd), [])
                        ex_pos_match = ex_matches[0] if ex_matches else None
                        local_match = local_open_by_key.get((ns, sd))
                        res = self.reconcile_symbol(
                            symbol=disp_sym,
                            exchange_name=ex_name,
                            local_pos=local_match,
                            exchange_pos=ex_pos_match,
                            open_orders=sym_orders
                        )
                        results[f"{ex_name.upper()}_{disp_sym}_{sd}"] = res

        return results

    def verify_all_healthy_for_resume(
        self,
        local_positions: Optional[List[Dict[str, Any]]] = None,
        exchange_positions_map: Optional[Union[Dict[str, List[ExchangePosition]], ExchangeLiveState]] = None,
        open_orders_map: Optional[Dict[str, List[ExchangeOrder]]] = None,
        require_complete_snapshots: bool = True,
    ) -> Tuple[bool, str]:
        """
        Xác nhận an toàn tuyệt đối từ LIVE EXCHANGE trước khi cho phép /resume bot.
        Fail-Closed (Phase 9.5):
           1. Check exchange connectivity (toàn bộ sàn phải connect được)
           2. Fresh fetch live positions & open orders (cả .success VÀ .is_complete)
           3. Fresh reconciliation (không có lỗi CRITICAL/FAIL)
           4. Verify native SL & TP với strict_position_metadata=True & authoritative position_mode
           5. Verify expected leverage & all ProtectionIntent/ReplacementRecord resolved
        """
        try:
            # 1. Kiểm tra Local positions
            if local_positions is None:
                try:
                    import paper_trader
                    if hasattr(paper_trader, "get_current_trades_file"):
                        trades_path = paper_trader.get_current_trades_file()
                    else:
                        trades_path = getattr(paper_trader, "TRADES_FILE", os.path.join(os.path.dirname(os.path.abspath(__file__)), "paper_trades.json"))
                except Exception:
                    trades_path = os.path.join(os.path.dirname(os.path.abspath(__file__)), "paper_trades.json")
                local_positions = AtomicStateManager.safe_load_json(trades_path, allow_missing=True)

            # 2. Kiểm tra kết nối sàn giao dịch (TẤT CẢ các sàn phải thành công)
            try:
                import multi_exchange_trader
                balances = multi_exchange_trader.check_all_testnet_balances()
                any_balance_failed = any(not b.get("success", False) for b in balances.values()) if balances else True
                if any_balance_failed:
                    failed_exs = [ex for ex, b in balances.items() if not b.get("success", False)] if balances else ["NO_DATA"]
                    return False, f"Sàn giao dịch mất kết nối / lỗi số dư ({failed_exs}). Không thể xác minh an toàn."
            except Exception as e:
                return False, f"Không thể kiểm tra kết nối sàn: {e}"

            # 3. Lấy dữ liệu live exchange nếu chưa được truyền & kiểm tra tính đầy đủ snapshot
            live_state_obj: Optional[ExchangeLiveState] = None
            if exchange_positions_map is None or open_orders_map is None:
                live_state = fetch_live_exchange_state()
                if not isinstance(live_state, ExchangeLiveState):
                    return False, "SNAPSHOT_COMPLETENESS_UNVERIFIED: fetch_live_exchange_state did not return ExchangeLiveState"
                if not live_state.is_verified:
                    return False, f"Không thể xác minh trạng thái sàn ({'; '.join(live_state.unverified_reasons)})."
                live_state_obj = live_state
                if exchange_positions_map is None:
                    exchange_positions_map = live_state
                if open_orders_map is None:
                    open_orders_map = live_state.ord_map
            elif isinstance(exchange_positions_map, ExchangeLiveState):
                live_state_obj = exchange_positions_map
                if not live_state_obj.is_verified:
                    return False, f"Không thể xác minh trạng thái sàn ({'; '.join(live_state_obj.unverified_reasons)})."

            if require_complete_snapshots:
                if live_state_obj is None:
                    return False, "SNAPSHOT_COMPLETENESS_UNVERIFIED: Bare position/order maps supplied without ExchangeLiveState coverage proof."
                f_map = getattr(live_state_obj, "fetch_results", {}) or {}
                if not f_map:
                    return False, "SNAPSHOT_COMPLETENESS_UNVERIFIED: ExchangeLiveState missing fetch_results snapshot coverage."
                for ex_k, ex_res in f_map.items():
                    p_res = ex_res.get("positions") if isinstance(ex_res, dict) else None
                    o_res = ex_res.get("orders") if isinstance(ex_res, dict) else None
                    if not isinstance(p_res, ExchangeFetchResult) or not p_res.is_complete:
                        return False, f"SNAPSHOT_COMPLETENESS_UNVERIFIED: {ex_k} positions snapshot missing or incomplete"
                    if not isinstance(o_res, ExchangeFetchResult) or not o_res.is_complete:
                        return False, f"SNAPSHOT_COMPLETENESS_UNVERIFIED: {ex_k} open orders snapshot missing or incomplete"

            # 4. Thực hiện Fresh Reconciliation
            rec_results = self.reconcile_portfolio(
                local_positions=local_positions,
                exchange_positions_map=exchange_positions_map,
                open_orders_map=open_orders_map
            )

            # 5. Phân tích kết quả & kiểm tra tính đầy đủ của snapshot
            for key, res in rec_results.items():
                if res.status in [ReconciliationStatus.CRITICAL, ReconciliationStatus.FAIL]:
                    return False, f"Đối soát phát hiện lỗi nghiêm trọng trên {key}: {res.message}"
                if res.checks.get("fetch") == "ERROR":
                    return False, f"Trạng thái sàn {key} chưa được xác minh (Fetch ERROR)."
                if res.checks.get("sl") == "FAIL":
                    return False, f"Vị thế trên {key} thiếu lệnh native Stop Loss bảo vệ trên sàn."
                if res.checks.get("tp") == "FAIL":
                    return False, f"Vị thế trên {key} thiếu lệnh native Take Profit bảo vệ trên sàn."
                if res.checks.get("leverage") == "FAIL":
                    return False, f"Đòn bẩy trên {key} không khớp với cấu hình hệ thống."

            # 6. Xác minh Protection chi tiết (kèm vị thế/association/parse/mode integrity) cho mọi vị thế đang mở trên sàn
            require_sl = getattr(config, "REQUIRE_NATIVE_EXCHANGE_SL", True)
            require_tp = getattr(config, "REQUIRE_NATIVE_EXCHANGE_TP", True)
            if require_sl or require_tp:
                try:
                    import multi_exchange_trader
                    real_pos = exchange_positions_map.pos_map if isinstance(exchange_positions_map, ExchangeLiveState) else exchange_positions_map
                    real_ord = open_orders_map.ord_map if isinstance(open_orders_map, ExchangeLiveState) else open_orders_map
                    for ex_n, p_list in real_pos.items():
                        ex_orders = real_ord.get(ex_n, []) if isinstance(real_ord, dict) else []
                        ex_fetch_entry = (getattr(live_state_obj, "fetch_results", {}) or {}).get(ex_n) if live_state_obj is not None else None
                        resume_pos_res = ex_fetch_entry.get("positions") if isinstance(ex_fetch_entry, dict) else None
                        resume_ord_res = ex_fetch_entry.get("orders") if isinstance(ex_fetch_entry, dict) else None
                        resume_open_orders_arg = resume_ord_res if isinstance(resume_ord_res, ExchangeFetchResult) else ex_orders
                        for p in p_list:
                            if p.quantity > 0:
                                if getattr(p, "fetched_at", None) is None and isinstance(getattr(resume_pos_res, "fetched_at", None), datetime):
                                    p.fetched_at = resume_pos_res.fetched_at
                                p_idx = getattr(p, "position_idx", None)
                                p_raw = getattr(p, "raw_data", None) or {}
                                p_info = p_raw.get("info", {}) if isinstance(p_raw, dict) and isinstance(p_raw.get("info"), dict) else {}
                                p_ps = str(p_raw.get("positionSide") or p_info.get("positionSide") or "").upper().strip() if isinstance(p_raw, dict) else ""
                                p_mode = getattr(p, "position_mode", None)
                                if not p_mode:
                                    if ex_n.lower() == "binance" and p_ps in ("LONG", "SHORT"):
                                        p_mode = "hedge"
                                    elif ex_n.lower() == "binance" and p_ps == "BOTH":
                                        p_mode = "one_way"
                                    elif ex_n.lower() == "bybit" and p_idx in (1, 2):
                                        p_mode = "hedge"
                                    elif ex_n.lower() == "bybit" and p_idx == 0:
                                        p_mode = "one_way"
                                if (not p_mode or p_mode == "unknown") and hasattr(multi_exchange_trader, "resolve_authoritative_position_mode"):
                                    pm_ctx = multi_exchange_trader.resolve_authoritative_position_mode(
                                        exchange_name=ex_n,
                                        market_type=getattr(p, "market_type", "futures") or "futures",
                                        environment=getattr(p, "environment", None),
                                        account_id=getattr(p, "account_id", None) or "primary",
                                    )
                                    if pm_ctx.is_authoritative:
                                        p_mode = pm_ctx.mode
                                matched_local_pos = _find_matching_open_local_trade(local_positions, ex_n, p.symbol, p.side)
                                is_post_tp1_pos = _is_verified_post_tp1_runner(matched_local_pos)
                                ok_prot, prot_d = multi_exchange_trader.verify_position_protection(
                                    exchange_name=ex_n,
                                    symbol=p.symbol,
                                    expected_side=p.side,
                                    expected_quantity=p.quantity,
                                    require_sl=require_sl,
                                    require_tp=(require_tp and not is_post_tp1_pos),
                                    open_orders=resume_open_orders_arg,
                                    matched_pos=p,
                                    environment=getattr(p, "environment", None),
                                    account_id=getattr(p, "account_id", None) or "primary",
                                    position_mode=p_mode,
                                    position_index=p_idx,
                                    allow_trailing_sl=is_post_tp1_pos,
                                    strict_position_metadata=True,
                                )
                                if not ok_prot:
                                    return False, f"Vị thế {p.symbol} trên {ex_n} thiếu xác nhận bảo vệ native SL/TP: {prot_d}"
                except Exception as prot_err:
                    return False, f"Lỗi kiểm tra bảo vệ vị thế: {prot_err}"

            # 6.5. Kiểm tra TẤT CẢ ProtectionIntent & ReplacementRecord & Fencing Metadata chưa kết thúc
            try:
                env_str = resolve_exchange_environment()
                durable_protection_manager.get_current_fencing_token(environment=env_str)
                unresolved_prot = [
                    pi for pi in durable_protection_manager.get_unresolved_intents(environment=env_str)
                    if pi.status in NON_TERMINAL_PROTECTION_STATES
                ]
                if unresolved_prot:
                    ids = [f"{p.protection_intent_id}({p.status.value})" for p in unresolved_prot]
                    return False, f"Tồn tại {len(unresolved_prot)} lệnh bảo vệ ở trạng thái chưa giải quyết: {ids}"
                unresolved_reps = durable_protection_manager.get_unresolved_replacement_intents(environment=env_str)
                if unresolved_reps:
                    rids = [f"{r.replacement_id}({r.recovery_state})" for r in unresolved_reps]
                    return False, f"Tồn tại {len(unresolved_reps)} lệnh thay thế SL chưa giải quyết: {rids}"
            except (ExecutionStateCorruptedError, FencingMetadataCorruptedError) as cor_err:
                return False, f"Protection/Fencing journal bị hỏng: {cor_err}"

            if self.auto_kill_switch:
                kill_switch.resume_trading("All live exchange safety conditions verified clean.")

            return True, "All live exchange safety conditions verified clean."
        except Exception as e:
            return False, f"Lỗi ngoại lệ trong quá trình xác minh sàn: {e}"


# Singleton engine instance
reconciliation_engine = ExchangeReconciliationEngine()

def verify_all_healthy_for_resume(
    local_positions: Optional[List[Dict[str, Any]]] = None,
    exchange_positions_map: Optional[Union[Dict[str, List[ExchangePosition]], ExchangeLiveState]] = None,
    open_orders_map: Optional[Dict[str, List[ExchangeOrder]]] = None,
    require_complete_snapshots: bool = True,
) -> Tuple[bool, str]:
    """Module-level helper gọi reconciliation_engine.verify_all_healthy_for_resume"""
    return reconciliation_engine.verify_all_healthy_for_resume(
        local_positions=local_positions,
        exchange_positions_map=exchange_positions_map,
        open_orders_map=open_orders_map,
        require_complete_snapshots=require_complete_snapshots,
    )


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
    def parse_execution_evidence(
        order_data: Any,
        requested_amount: float,
        client_order_id: str,
        evidence_source: str = "order_response",
        price_hint: Optional[float] = None,
        market_context: Optional[Union[MarketPrecisionContext, Dict[str, Any]]] = None
    ) -> Tuple[ExecutionStatus, ExecutionEvidence, Dict[str, Any]]:
        """
        Phân tích kết quả khớp lệnh nghiêm ngặt (Fail-Closed, Precision-Safe).
        Tuyệt đối không dùng giá trị mặc định lạc quan hoặc dung sai phần trăm tùy tiện khi thiếu trường dữ liệu.
        """
        now = datetime.now(timezone.utc)
        try:
            requested_qty = Decimal(str(requested_amount)) if requested_amount is not None else Decimal("0")
        except (InvalidOperation, ValueError, TypeError):
            requested_qty = Decimal("0")

        if not isinstance(order_data, dict):
            evidence = ExecutionEvidence(
                exchange_order_id=None,
                client_order_id=client_order_id,
                raw_status=None,
                requested_quantity=requested_qty,
                confirmed_filled_quantity=None,
                remaining_quantity=None,
                average_fill_price=None,
                evidence_source=evidence_source,
                verified_at=now
            )
            return ExecutionStatus.EXECUTION_UNKNOWN, evidence, {
                "error": "Phản hồi từ sàn không phải là dictionary hợp lệ",
                "reason_code": "INVALID_RESPONSE_PAYLOAD"
            }

        order_id = str(order_data.get("id")) if order_data.get("id") is not None else None
        status_val = order_data.get("status")
        raw_status = str(status_val).lower().strip() if status_val is not None and str(status_val).strip() else None

        # Trích xuất filled và remaining với kiểm tra kiểu số hợp lệ
        filled_raw = order_data.get("filled")
        confirmed_filled: Optional[Decimal] = None
        has_invalid_filled = False
        if filled_raw is not None:
            try:
                val = Decimal(str(filled_raw))
                if val < 0 or str(val).lower() == "nan":
                    has_invalid_filled = True
                else:
                    confirmed_filled = val
            except (InvalidOperation, ValueError, TypeError):
                has_invalid_filled = True

        remaining_raw = order_data.get("remaining")
        remaining_qty: Optional[Decimal] = None
        has_invalid_remaining = False
        if remaining_raw is not None:
            try:
                val = Decimal(str(remaining_raw))
                if val < 0 or str(val).lower() == "nan":
                    has_invalid_remaining = True
                else:
                    remaining_qty = val
            except (InvalidOperation, ValueError, TypeError):
                has_invalid_remaining = True

        avg_raw = order_data.get("average") if order_data.get("average") is not None else order_data.get("price")
        avg_price: Optional[Decimal] = None
        if avg_raw is not None:
            try:
                val = Decimal(str(avg_raw))
                if val > 0:
                    avg_price = val
            except (InvalidOperation, ValueError, TypeError):
                pass
        if avg_price is None and price_hint is not None and price_hint > 0:
            try:
                avg_price = Decimal(str(price_hint))
            except (InvalidOperation, ValueError, TypeError):
                pass

        evidence = ExecutionEvidence(
            exchange_order_id=order_id,
            client_order_id=client_order_id,
            raw_status=raw_status,
            requested_quantity=requested_qty,
            confirmed_filled_quantity=confirmed_filled,
            remaining_quantity=remaining_qty,
            average_fill_price=avg_price,
            evidence_source=evidence_source,
            verified_at=now
        )

        # Phân giải MarketPrecisionContext
        if isinstance(market_context, MarketPrecisionContext):
            prec_ctx = market_context
        elif isinstance(market_context, dict):
            prec_ctx = MarketPrecisionContext.from_market(market_context)
        else:
            prec_ctx = MarketPrecisionContext()

        # Contract size conversion nếu có cấu hình contract multiplier
        if prec_ctx.contract_size is not None and prec_ctx.contract_size > Decimal("0") and prec_ctx.contract_size != Decimal("1"):
            if isinstance(order_data, dict):
                is_contract = order_data.get("is_contract_units") or order_data.get("units") == "contracts" or "contracts" in order_data
                if is_contract:
                    if confirmed_filled is not None:
                        confirmed_filled = confirmed_filled * prec_ctx.contract_size
                        evidence.confirmed_filled_quantity = confirmed_filled
                    if remaining_qty is not None:
                        remaining_qty = remaining_qty * prec_ctx.contract_size
                        evidence.remaining_quantity = remaining_qty

        # Xác định dung sai dựa trên step size / lot size (Không dùng phần trăm 1.05 hay 0.02)
        tolerance = prec_ctx.step_size or (Decimal("10") ** (-prec_ctx.amount_precision) if prec_ctx.amount_precision is not None else None)

        # 1. Phát hiện dữ liệu lỗi / không hợp lệ
        if has_invalid_filled or has_invalid_remaining:
            return ExecutionStatus.EXECUTION_UNKNOWN, evidence, {
                "error": "Trường khối lượng filled/remaining không hợp lệ (số âm, NaN hoặc không chuyển đổi được)",
                "reason_code": "INVALID_NUMERICAL_FIELDS"
            }

        # 2. Phát hiện mâu thuẫn dữ liệu dựa trên độ chính xác sàn (Precision-Grounded Checks)
        if confirmed_filled is not None:
            # Overfill Check: confirmed_filled cannot exceed requested_qty + tolerance
            if requested_qty > Decimal("0"):
                max_allowed_fill = requested_qty + (tolerance if tolerance is not None else Decimal("0"))
                if confirmed_filled > max_allowed_fill:
                    return ExecutionStatus.EXECUTION_UNKNOWN, evidence, {
                        "error": f"Mâu thuẫn dữ liệu: Khối lượng khớp ({confirmed_filled}) vượt quá khối lượng yêu cầu ({requested_qty}) ngoài giới hạn lot size ({tolerance or 0})",
                        "reason_code": "CONFLICTING_EXECUTION_DATA",
                        "failure_reason": "INVALID_OVERFILL"
                    }

            # Mathematical Inconsistency Check: filled + remaining == requested
            if remaining_qty is not None and requested_qty > Decimal("0"):
                sum_qty = confirmed_filled + remaining_qty
                diff = abs(sum_qty - requested_qty)

                if diff > Decimal("0"):
                    if tolerance is None:
                        # Tuyệt đối không tự ý bịa tolerance khi thiếu siêu dữ liệu độ chính xác sàn!
                        return ExecutionStatus.EXECUTION_UNKNOWN, evidence, {
                            "error": f"Sai lệch khối lượng ({diff}) nhưng thiếu siêu dữ liệu độ chính xác sàn (amount precision / step size)",
                            "reason_code": "CONFLICTING_EXECUTION_DATA",
                            "failure_reason": "MISSING_PRECISION_METADATA"
                        }
                    elif diff > tolerance:
                        return ExecutionStatus.EXECUTION_UNKNOWN, evidence, {
                            "error": f"Mâu thuẫn dữ liệu: filled ({confirmed_filled}) + remaining ({remaining_qty}) = {sum_qty} lệch so với requested ({requested_qty}) vượt quá step size ({tolerance})",
                            "reason_code": "CONFLICTING_EXECUTION_DATA",
                            "failure_reason": "LOT_STEP_SIZE_EXCEEDED"
                        }

        # 3. Thiếu các trường cốt lõi (Missing critical execution fields)
        if raw_status is None:
            return ExecutionStatus.EXECUTION_UNKNOWN, evidence, {
                "error": "Thiếu trường 'status' trong phản hồi sàn. Không thể xác định trạng thái kết thúc.",
                "reason_code": "MISSING_STATUS_FIELD"
            }

        if confirmed_filled is None:
            return ExecutionStatus.EXECUTION_UNKNOWN, evidence, {
                "error": "Thiếu trường 'filled' trong phản hồi sàn. Tuyệt đối không giả định full fill.",
                "reason_code": "MISSING_FILLED_QUANTITY"
            }

        # 4. Phân loại theo Bằng chứng Thực thi
        min_full_fill = requested_qty - (tolerance if tolerance is not None else Decimal("0"))
        if raw_status in ("closed", "filled"):
            if requested_qty > Decimal("0") and confirmed_filled >= min_full_fill and confirmed_filled > Decimal("0"):
                return ExecutionStatus.FILLED, evidence, {"reason_code": "VERIFIED_FULL_FILL"}
            elif confirmed_filled > Decimal("0"):
                if tolerance is None and confirmed_filled != requested_qty:
                    return ExecutionStatus.EXECUTION_UNKNOWN, evidence, {
                        "error": f"Lệnh đóng/khớp với khối lượng {confirmed_filled} != {requested_qty} nhưng thiếu siêu dữ liệu precision",
                        "reason_code": "CONFLICTING_EXECUTION_DATA",
                        "failure_reason": "MISSING_PRECISION_METADATA"
                    }
                return ExecutionStatus.PARTIALLY_FILLED, evidence, {"reason_code": "VERIFIED_PARTIAL_FILL"}
            else:
                return ExecutionStatus.EXECUTION_UNKNOWN, evidence, {
                    "error": f"Trạng thái order là '{raw_status}' nhưng filled bằng 0.",
                    "reason_code": "CONFLICTING_EXECUTION_DATA"
                }

        elif raw_status in ("canceled", "cancelled"):
            if confirmed_filled > 0:
                return ExecutionStatus.PARTIALLY_FILLED, evidence, {
                    "reason_code": "PARTIAL_FILL_CANCELED_REMAINDER",
                    "canceled_remainder": True
                }
            else:
                return ExecutionStatus.CONFIRMED_CANCELED, evidence, {"reason_code": "CONFIRMED_CANCELED_ZERO_FILL"}

        elif raw_status in ("rejected", "expired"):
            if confirmed_filled > 0:
                return ExecutionStatus.PARTIALLY_FILLED, evidence, {
                    "reason_code": "PARTIAL_FILL_REJECTED_REMAINDER",
                    "rejected_remainder": True
                }
            else:
                return ExecutionStatus.CONFIRMED_REJECTED, evidence, {"reason_code": "CONFIRMED_REJECTED_ZERO_FILL"}

        elif raw_status in ("open", "new", "partially_filled", "partial"):
            if confirmed_filled > 0:
                return ExecutionStatus.PARTIALLY_FILLED, evidence, {"reason_code": "ORDER_ACTIVE_PARTIAL_FILL"}
            else:
                return ExecutionStatus.SUBMITTED, evidence, {"reason_code": "ORDER_ACTIVE_UNFILLED"}

        else:
            return ExecutionStatus.EXECUTION_UNKNOWN, evidence, {
                "error": f"Trạng thái không xác định từ sàn: '{raw_status}'",
                "reason_code": "UNRECOGNIZED_STATUS"
            }

    @staticmethod
    def execute_market_order_safely(
        exchange_client,
        exchange_name: str,
        symbol: str,
        side: str,
        amount: float,
        price_hint: Optional[float] = None,
        client_order_id: Optional[str] = None,
        environment: Optional[str] = None,
        market_type: str = "futures",
        account_id: str = "primary",
        intent_id: Optional[str] = None
    ) -> Dict[str, Any]:
        """
        Thực thi lệnh thị trường có bảo vệ timeout, tra cứu idempotency và phân loại trạng thái chuẩn xác (Fail-Closed).
        """
        # 1. Kiểm tra Global Kill Switch
        if not kill_switch.is_trading_allowed():
            return {
                "intent_id": intent_id or client_order_id,
                "client_order_id": client_order_id,
                "exchange_order_id": None,
                "exchange": exchange_name,
                "environment": environment,
                "market_type": market_type,
                "account_id": account_id,
                "symbol": symbol,
                "execution_status": ExecutionStatus.CONFIRMED_REJECTED.value,
                "filled_quantity": 0.0,
                "success": False,
                "error": f"Lệnh bị chặn bởi Global Kill Switch (Trạng thái: {kill_switch.state.value})",
                "kill_switch_blocked": True,
                "reason_code": "KILL_SWITCH_BLOCKED"
            }

        canonical_id = (str(client_order_id).strip() if client_order_id and str(client_order_id).strip()
                        else IdempotentOrderManager.generate_client_order_id(exchange=exchange_name, symbol=symbol, side=side))

        side_norm = side.upper()
        _log_event("INFO", {
            "event": "SENDING_IDEMPOTENT_ORDER",
            "exchange": exchange_name,
            "symbol": symbol,
            "side": side_norm,
            "amount": amount,
            "client_order_id": canonical_id
        })

        # 2. Gửi lệnh lên sàn kèm exchange-specific clientOrderId parameters
        params = {
            "clientOrderId": canonical_id,
            "newClientOrderId": canonical_id,
            "orderLinkId": canonical_id
        }

        try:
            if side_norm in ("BUY", "LONG"):
                order = exchange_client.create_market_buy_order(symbol, amount, params)
            else:
                order = exchange_client.create_market_sell_order(symbol, amount, params)

            # Phân tích kết quả khớp lệnh nghiêm ngặt (Fail-Closed)
            exec_status, evidence, details = IdempotentOrderManager.parse_execution_evidence(
                order, amount, canonical_id, evidence_source="immediate_order_response", price_hint=price_hint
            )

            # Nếu kết quả ban đầu không đầy đủ (ví dụ thiếu filled hoặc status), thử tra cứu thêm từ sàn
            if exec_status == ExecutionStatus.EXECUTION_UNKNOWN:
                _log_event("WARNING", {
                    "event": "IMMEDIATE_ORDER_RESPONSE_INCOMPLETE",
                    "client_order_id": canonical_id,
                    "details": details
                })
                time.sleep(0.5)
                recovered_order = IdempotentOrderManager._query_order_by_client_id(
                    exchange_client, symbol, canonical_id, exchange_name=exchange_name
                )
                if recovered_order:
                    exec_status, evidence, details = IdempotentOrderManager.parse_execution_evidence(
                        recovered_order, amount, canonical_id, evidence_source="query_order_lookup", price_hint=price_hint
                    )
                    order = recovered_order

            if exec_status == ExecutionStatus.EXECUTION_UNKNOWN:
                # Không thể phân giải an toàn -> Fail-Closed
                kill_switch.trigger(
                    trigger_code=KillSwitchTrigger.DUPLICATE_ORDER,
                    severity=Severity.CRITICAL,
                    reason=f"Phản hồi lệnh {canonical_id} không đầy đủ hoặc mâu thuẫn: {details.get('error')}",
                    details={"client_order_id": canonical_id, "symbol": symbol, "exchange": exchange_name, "evidence": evidence.to_dict()}
                )
                return {
                    "intent_id": intent_id or canonical_id,
                    "client_order_id": canonical_id,
                    "exchange_order_id": evidence.exchange_order_id,
                    "exchange": exchange_name,
                    "environment": environment,
                    "market_type": market_type,
                    "account_id": account_id,
                    "symbol": symbol,
                    "execution_status": ExecutionStatus.EXECUTION_UNKNOWN.value,
                    "filled_quantity": float(evidence.confirmed_filled_quantity or 0.0),
                    "success": False,
                    "order_id": evidence.exchange_order_id,
                    "error": f"CRITICAL: Bằng chứng thực thi không xác định ({details.get('reason_code')}): {details.get('error')}",
                    "unknown_state": True,
                    "safe_to_retry": False,
                    "evidence": evidence.to_dict(),
                    "reason_code": details.get("reason_code", "EXECUTION_UNKNOWN")
                }

            is_success = exec_status in (ExecutionStatus.FILLED, ExecutionStatus.PARTIALLY_FILLED)
            is_partial = (exec_status == ExecutionStatus.PARTIALLY_FILLED)
            filled_qty = float(evidence.confirmed_filled_quantity or 0.0)
            avg_price = float(evidence.average_fill_price or (price_hint or 0.0))

            return {
                "intent_id": intent_id or canonical_id,
                "client_order_id": canonical_id,
                "exchange_order_id": evidence.exchange_order_id,
                "exchange": exchange_name,
                "environment": environment,
                "market_type": market_type,
                "account_id": account_id,
                "symbol": symbol,
                "execution_status": exec_status.value,
                "filled_quantity": filled_qty,
                "success": is_success,
                "order_id": evidence.exchange_order_id,
                "status": PositionLifecycleState.PARTIALLY_FILLED.value if is_partial else (PositionLifecycleState.OPEN.value if is_success else PositionLifecycleState.CLOSED.value),
                "requested_amount": amount,
                "filled_amount": filled_qty,
                "average_price": avg_price,
                "is_partial_fill": is_partial,
                "raw_order": order,
                "evidence": evidence.to_dict(),
                "reason_code": details.get("reason_code")
            }

        except Exception as net_err:
            err_msg = str(net_err)
            _log_event("WARNING", {
                "event": "ORDER_SUBMIT_EXCEPTION_RECOVERING",
                "exchange": exchange_name,
                "symbol": symbol,
                "client_order_id": canonical_id,
                "error": err_msg
            })

            # 3. TIMEOUT RECOVERY: Không retry mù -> Tra cứu theo clientOrderId
            time.sleep(1.0)
            recovered_order = None
            try:
                recovered_order = IdempotentOrderManager._query_order_by_client_id(
                    exchange_client, symbol, canonical_id, exchange_name=exchange_name
                )
            except Exception as q_err:
                _log_event("ERROR", {
                    "event": "ORDER_QUERY_EXCEPTION",
                    "client_order_id": canonical_id,
                    "error": str(q_err)
                })

            if recovered_order:
                exec_status, evidence, details = IdempotentOrderManager.parse_execution_evidence(
                    recovered_order, amount, canonical_id, evidence_source="timeout_recovery_lookup", price_hint=price_hint
                )

                if exec_status != ExecutionStatus.EXECUTION_UNKNOWN:
                    is_success = exec_status in (ExecutionStatus.FILLED, ExecutionStatus.PARTIALLY_FILLED)
                    is_partial = (exec_status == ExecutionStatus.PARTIALLY_FILLED)
                    filled_qty = float(evidence.confirmed_filled_quantity or 0.0)
                    avg_price = float(evidence.average_fill_price or (price_hint or 0.0))

                    _log_event("INFO", {
                        "event": "TIMEOUT_ORDER_RECOVERED_SUCCESS",
                        "client_order_id": canonical_id,
                        "order_id": evidence.exchange_order_id,
                        "filled": filled_qty,
                        "status": exec_status.value
                    })

                    return {
                        "intent_id": intent_id or canonical_id,
                        "client_order_id": canonical_id,
                        "exchange_order_id": evidence.exchange_order_id,
                        "exchange": exchange_name,
                        "environment": environment,
                        "market_type": market_type,
                        "account_id": account_id,
                        "symbol": symbol,
                        "execution_status": exec_status.value,
                        "filled_quantity": filled_qty,
                        "success": is_success,
                        "order_id": evidence.exchange_order_id,
                        "status": PositionLifecycleState.PARTIALLY_FILLED.value if is_partial else (PositionLifecycleState.OPEN.value if is_success else PositionLifecycleState.CLOSED.value),
                        "requested_amount": amount,
                        "filled_amount": filled_qty,
                        "average_price": avg_price,
                        "is_partial_fill": is_partial,
                        "recovered_from_timeout": True,
                        "raw_order": recovered_order,
                        "evidence": evidence.to_dict(),
                        "reason_code": details.get("reason_code")
                    }

            # Sàn chưa tìm thấy order hoặc query lỗi -> Fail-Closed: Bắt buộc chuyển sang EXECUTION_UNKNOWN
            kill_switch.trigger(
                trigger_code=KillSwitchTrigger.DUPLICATE_ORDER,
                severity=Severity.CRITICAL,
                reason=f"Không thể xác minh trạng thái order sau timeout/lỗi ({canonical_id}): {err_msg}",
                details={"client_order_id": canonical_id, "symbol": symbol, "exchange": exchange_name}
            )
            return {
                "intent_id": intent_id or canonical_id,
                "client_order_id": canonical_id,
                "exchange_order_id": None,
                "exchange": exchange_name,
                "environment": environment,
                "market_type": market_type,
                "account_id": account_id,
                "symbol": symbol,
                "execution_status": ExecutionStatus.EXECUTION_UNKNOWN.value,
                "filled_quantity": 0.0,
                "success": False,
                "order_id": None,
                "error": f"CRITICAL: Không thể tra cứu trạng thái order sau timeout! Kích hoạt Kill Switch: {err_msg}",
                "unknown_state": True,
                "safe_to_retry": False
            }

    @staticmethod
    def _query_order_by_client_id(
        exchange_client=None,
        symbol: str = "",
        client_order_id: str = "",
        exchange_name: Optional[str] = None,
        environment: Optional[str] = None,
        **kwargs
    ) -> Optional[Dict[str, Any]]:
        """
        Tra cứu lệnh trên sàn theo clientOrderId qua fetch_order, open_orders, closed_orders.
        Thẩm tra nghiêm ngặt (Fail-Closed):
        1. Nếu order có clientOrderId: bắt buộc khớp chính xác canonical_cid. Khác -> Bác bỏ (IDENTITY_MISMATCH).
        2. Nếu order thiếu clientOrderId: chỉ chấp nhận nếu khớp exchange_order_id đã lưu bền vững trước đó (persisted_exchange_order_id).
           Nếu không -> Bác bỏ (ORDER_IDENTITY_UNVERIFIED).
        3. Khớp symbol và side (nếu có yêu cầu).
        """
        persisted_oid = kwargs.get("persisted_exchange_order_id") or kwargs.get("exchange_order_id")
        expected_side = kwargs.get("expected_side") or kwargs.get("side")
        expected_account = kwargs.get("account_id") or kwargs.get("account")
        expected_mtype = kwargs.get("market_type")

        # Hỗ trợ truyền theo thứ tự kwargs hoặc đổi chỗ exchange_name/exchange_client
        if isinstance(exchange_client, str) and not exchange_name:
            exchange_name = exchange_client
            exchange_client = None

        if exchange_client is None and exchange_name:
            from multi_exchange_trader import get_exchange_client
            try:
                exchange_client = get_exchange_client(exchange_name, environment=environment or "testnet")
            except Exception:
                pass

        if not exchange_client:
            return None

        if not client_order_id or not str(client_order_id).strip():
            return None

        canonical_cid = str(client_order_id).strip()
        clean_target_sym = symbol.replace("/", "").replace("_", "").upper() if symbol else ""

        def _validate_order_identity(o: Any) -> Tuple[bool, str]:
            if not isinstance(o, dict):
                return False, "NOT_A_DICT"

            cid = (
                o.get("clientOrderId") or 
                o.get("orderLinkId") or 
                o.get("info", {}).get("clientOrderId") or 
                o.get("info", {}).get("orderLinkId") or
                o.get("info", {}).get("origClientOrderId") or
                o.get("info", {}).get("clOrdId") or
                o.get("info", {}).get("client_order_id")
            )

            # Rule 1: If clientOrderId is present, it MUST match canonical_cid
            if cid is not None and str(cid).strip():
                if str(cid).strip() != canonical_cid:
                    return False, f"CLIENT_ID_MISMATCH (expected {canonical_cid}, got {cid})"
                if persisted_oid:
                    o_oid = str(o.get("id", "") or "").strip()
                    o_aid = str(o.get("algoId", "") or (o.get("info", {}) or {}).get("algoId") or "").strip()
                    if (o_oid and o_oid != str(persisted_oid).strip()) and (not o_aid or o_aid != str(persisted_oid).strip()):
                        return False, f"EXCHANGE_ORDER_ID_MISMATCH (expected {persisted_oid}, got {o_oid or o_aid})"
                    if o_oid and o_aid and str(persisted_oid).strip() not in (o_oid, o_aid):
                        return False, f"EXCHANGE_ORDER_ID_MISMATCH (expected {persisted_oid}, got id={o_oid}/algo={o_aid})"
            else:
                # Rule 2: Client ID is absent on exchange response
                # Only accept if authoritative persisted exchange order ID matches
                o_oid = str(o.get("id", "") or "").strip()
                o_aid = str(o.get("algoId", "") or (o.get("info", {}) or {}).get("algoId") or "").strip()
                if persisted_oid and (o_oid == str(persisted_oid).strip() or (o_aid and o_aid == str(persisted_oid).strip())):
                    pass  # Authoritative match via previously persisted exchange order ID
                else:
                    return False, "ORDER_IDENTITY_UNVERIFIED (missing clientOrderId and no matching persisted order id)"

            # Rule 3: Symbol validation
            o_sym = o.get("symbol")
            if o_sym and clean_target_sym:
                clean_o_sym = str(o_sym).replace("/", "").replace("_", "").upper()
                if clean_o_sym != clean_target_sym:
                    return False, f"SYMBOL_MISMATCH (expected {clean_target_sym}, got {clean_o_sym})"

            # Rule 4: Side validation (if provided)
            if expected_side:
                exp_side_norm = "BUY" if expected_side.upper() in ("BUY", "LONG") else ("SELL" if expected_side.upper() in ("SELL", "SHORT") else expected_side.upper())
                o_side = str(o.get("side", "")).upper().strip()
                if o_side and o_side != exp_side_norm:
                    return False, f"SIDE_MISMATCH (expected {exp_side_norm}, got {o_side})"

            # Rule 5: Account validation (if provided)
            if expected_account:
                o_acc = o.get("account") or o.get("account_id") or o.get("info", {}).get("account") or o.get("info", {}).get("account_id")
                if o_acc and str(o_acc).lower().strip() != str(expected_account).lower().strip():
                    return False, f"ACCOUNT_MISMATCH (expected {expected_account}, got {o_acc})"

            # Rule 6: Market type validation (if provided)
            if expected_mtype:
                o_mtype = o.get("market_type") or o.get("info", {}).get("market_type")
                if o_mtype and str(o_mtype).lower().strip() != str(expected_mtype).lower().strip():
                    return False, f"MARKET_TYPE_MISMATCH (expected {expected_mtype}, got {o_mtype})"

            return True, "OK"

        # Exchange-specific parameter mapping
        ex_lower = str(exchange_name or "").lower().strip()
        params = {
            "clientOrderId": canonical_cid,
            "newClientOrderId": canonical_cid,
            "orderLinkId": canonical_cid,
            "origClientOrderId": canonical_cid
        }
        if "bybit" in ex_lower:
            params["orderLinkId"] = canonical_cid
        elif "binance" in ex_lower:
            params["origClientOrderId"] = canonical_cid

        # 1. Thử qua fetch_order với clientOrderId
        try:
            if hasattr(exchange_client, "fetch_order"):
                ord_res = exchange_client.fetch_order(id=persisted_oid, symbol=symbol, params=params)
                if ord_res and isinstance(ord_res, dict):
                    valid, reason = _validate_order_identity(ord_res)
                    if valid:
                        return ord_res
                    else:
                        _log_event("WARNING", {
                            "event": "REJECTED_MISMATCHED_ORDER_FROM_FETCH_ORDER",
                            "expected_client_id": canonical_cid,
                            "reason": reason,
                            "returned_order_id": ord_res.get("id"),
                            "returned_client_id": ord_res.get("clientOrderId")
                        })
        except Exception:
            pass

        # Helper to collect and check ambiguity from candidate order list
        def _find_single_valid_order(order_list):
            valid_orders = []
            for candidate in (order_list or []):
                valid, _ = _validate_order_identity(candidate)
                if valid:
                    valid_orders.append(candidate)
            if len(valid_orders) > 1:
                _log_event("WARNING", {
                    "event": "AMBIGUOUS_ORDER_MATCH",
                    "client_order_id": canonical_cid,
                    "matches_count": len(valid_orders)
                })
                return "AMBIGUOUS"
            return valid_orders[0] if valid_orders else None

        # 2. Thử qua fetch_open_orders
        try:
            if hasattr(exchange_client, "fetch_open_orders"):
                orders = exchange_client.fetch_open_orders(symbol)
                found = _find_single_valid_order(orders)
                if found == "AMBIGUOUS":
                    return None
                elif found is not None:
                    return found
        except Exception:
            pass

        # 3. Thử qua fetch_closed_orders
        try:
            if hasattr(exchange_client, "fetch_closed_orders"):
                orders = exchange_client.fetch_closed_orders(symbol, limit=20)
                found = _find_single_valid_order(orders)
                if found == "AMBIGUOUS":
                    return None
                elif found is not None:
                    return found
        except Exception:
            pass

        # 4. Thử qua fetch_orders
        try:
            if hasattr(exchange_client, "fetch_orders"):
                orders = exchange_client.fetch_orders(symbol, limit=20)
                found = _find_single_valid_order(orders)
                if found == "AMBIGUOUS":
                    return None
                elif found is not None:
                    return found
        except Exception:
            pass

        return None

    lookup_exchange_order_safely = _query_order_by_client_id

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
    def __init__(
        self,
        reconciliation_engine: Optional[ExchangeReconciliationEngine] = None,
        execution_manager: Optional['DurableExecutionManager'] = None
    ):
        self.reconciliation_engine = reconciliation_engine or ExchangeReconciliationEngine()
        self.execution_manager = execution_manager

    @staticmethod
    def _sync_recovered_trade_to_file(
        trades_file: str,
        intent: OrderIntent,
        filled_qty: float,
        avg_price: float,
        status: str,
        is_protected: bool
    ):
        """Đồng bộ hóa vị thế đã phục hồi vào file trade local (paper_trades.json)"""
        try:
            trades = AtomicStateManager.safe_load_json(trades_file, allow_missing=True) or []
            existing = None
            for t in trades:
                if isinstance(t, dict) and t.get("client_order_id") == intent.client_order_id:
                    existing = t
                    break
            
            now_str = datetime.now(timezone.utc).strftime('%Y-%m-%d %H:%M:%S UTC')
            if existing:
                existing["status"] = status
                existing["quantity"] = filled_qty
                existing["entry_price"] = avg_price
                existing["is_protected"] = is_protected
                existing["lifecycle_state"] = PositionLifecycleState.PROTECTED.value if is_protected else PositionLifecycleState.RECOVERY_REQUIRED.value
                existing["updated_at"] = now_str
            else:
                trade_id = f"{intent.exchange.upper()}_{intent.symbol.replace('/', '_')}_{int(time.time())}"
                trades.append({
                    "id": trade_id,
                    "client_order_id": intent.client_order_id,
                    "exchange_order_id": getattr(intent, "exchange_order_id", None),
                    "exchange": intent.exchange,
                    "environment": intent.environment,
                    "symbol": intent.symbol,
                    "side": intent.side,
                    "quantity": filled_qty,
                    "entry_price": avg_price,
                    "stop_loss": intent.stop_loss,
                    "take_profit": intent.take_profit,
                    "strategy": intent.strategy,
                    "status": status,
                    "lifecycle_state": PositionLifecycleState.PROTECTED.value if is_protected else PositionLifecycleState.RECOVERY_REQUIRED.value,
                    "is_protected": is_protected,
                    "opened_at": now_str
                })
            AtomicStateManager.atomic_save_json(trades_file, trades)
        except Exception as e:
            _log_event("ERROR", {"event": "SYNC_RECOVERED_TRADE_ERROR", "error": str(e)})

    @staticmethod
    def verify_exchange_position_gate(
        exchange_name: str,
        symbol: str,
        expected_side: str,
        environment: str = "testnet",
        market_type: str = "futures",
        account_id: str = "primary",
        expected_position_index: Optional[int] = None,
        max_age_seconds: float = 60.0
    ) -> Tuple[Optional[VerifiedPosition], str]:
        """
        Cổng xác thực vị thế thực tế trên sàn (Verified Exchange Position Gate).
        Tuân thủ 10 tiêu chí Fail-Closed:
        1. Fetch exchange positions trực tiếp từ sàn.
        2. Validate fetch result (pos_res.success, FetchStatus.SUCCESS, data is list).
        3. Identify exact position by symbol.
        4. Validate account and environment.
        5. Validate market type.
        6. Validate canonical symbol.
        7. Validate canonical position side (LONG vs SHORT).
        8. Validate position index / hedge mode (e.g. Bybit/Binance positionIdx).
        9. Validate actual position quantity > 0 (Decimal precision).
        10. Validate snapshot freshness (max_age_seconds).
        """
        import multi_exchange_trader
        ex_name = str(exchange_name).lower().strip()
        exp_side = str(expected_side).upper().strip()
        side_norm = "LONG" if exp_side in ("LONG", "BUY") else ("SHORT" if exp_side in ("SHORT", "SELL") else exp_side)
        target_clean = str(symbol).replace("/", "").replace("_", "").upper()

        try:
            pos_res = multi_exchange_trader.fetch_exchange_positions(
                exchange_name=ex_name,
                environment=environment,
                market_type=market_type,
                account_id=account_id
            )
        except Exception as fetch_exc:
            return None, f"POSITION_FETCH_FAILED: Exception while fetching positions: {fetch_exc}"

        if pos_res and getattr(pos_res, "success", False) and getattr(pos_res, "status", None) == FetchStatus.SUCCESS:
            _prov = str(getattr(pos_res, "provenance", "") or "").lower().strip()
            _is_untrusted_prov = (
                _prov in ("untrusted", "unknown", "cache", "untrusted_cache", "offline")
                or getattr(pos_res, "untrusted", False)
                or getattr(pos_res, "is_unverified", False)
            )
            if getattr(pos_res, "fetched_at", None) is None and _is_untrusted_prov:
                return None, "POSITION_UNVERIFIED: Missing position snapshot timestamp without trusted synchronous provenance"

        if not pos_res or not pos_res.success or not pos_res.is_complete or pos_res.data is None:
            err = (
                (pos_res.error_message or pos_res.error_code or "Incomplete or unverified positions snapshot")
                if pos_res else "No response"
            )
            return None, f"POSITION_FETCH_FAILED: {err}"

        if not isinstance(pos_res.data, (list, tuple)):
            return None, "POSITION_FETCH_FAILED: Returned positions data is not a list"

        # Validate exchange, environment, account & market_type if present in pos_res
        res_ex = getattr(pos_res, "exchange", None)
        if res_ex and str(res_ex).lower().strip() != ex_name:
            return None, f"EXCHANGE_MISMATCH: Expected {ex_name}, got {res_ex}"

        res_env = getattr(pos_res, "environment", None)
        if res_env and str(res_env).lower().strip() != str(environment).lower().strip():
            return None, f"ENVIRONMENT_MISMATCH: Expected {environment}, got {res_env}"

        res_acc = getattr(pos_res, "account_id", None)
        if res_acc and str(res_acc).lower().strip() != str(account_id).lower().strip():
            return None, f"ACCOUNT_MISMATCH: Expected {account_id}, got {res_acc}"

        res_mtype = getattr(pos_res, "market_type", None)
        if res_mtype and str(res_mtype).lower().strip() != str(market_type).lower().strip():
            return None, f"MARKET_TYPE_MISMATCH: Expected {market_type}, got {res_mtype}"

        # Snapshot Freshness Check
        now = datetime.now(timezone.utc)
        fetched_at = getattr(pos_res, "fetched_at", None)
        provenance = str(getattr(pos_res, "provenance", "") or "").lower().strip()
        is_untrusted_prov = provenance in ("untrusted", "unknown", "cache", "untrusted_cache", "offline") or getattr(pos_res, "untrusted", False) or getattr(pos_res, "is_unverified", False)
        if fetched_at is None:
            if is_untrusted_prov or getattr(pos_res, "provenance", None) is not None and provenance not in ("live_api", "synchronous_fetch", "exchange_api"):
                return None, "POSITION_UNVERIFIED: Missing position snapshot timestamp without trusted synchronous provenance"
            fetched_at = now
        else:
            if not isinstance(fetched_at, datetime):
                return None, "POSITION_UNVERIFIED: Invalid timestamp format on position snapshot"
            if fetched_at.tzinfo is None:
                fetched_at = fetched_at.replace(tzinfo=timezone.utc)
            age = (now - fetched_at).total_seconds()
            if age > max_age_seconds:
                return None, f"STALE_POSITION_SNAPSHOT: Snapshot age {age:.1f}s exceeds limit {max_age_seconds}s"
            if age < -10.0:
                return None, f"STALE_POSITION_SNAPSHOT: Snapshot timestamp is in the future ({age:.1f}s)"

        # Match candidate positions by symbol
        sym_candidates = []
        for p in pos_res.data:
            p_sym = getattr(p, "symbol", "")
            p_clean = str(p_sym).replace("/", "").replace("_", "").upper()
            if p_sym == symbol or p_clean == target_clean:
                sym_candidates.append(p)

        if not sym_candidates:
            return None, "POSITION_NOT_FOUND: No position on exchange matching symbol"

        # Match side
        side_candidates = []
        for p in sym_candidates:
            p_side = str(getattr(p, "side", "")).upper().strip()
            p_side_norm = "LONG" if p_side in ("LONG", "BUY") else ("SHORT" if p_side in ("SHORT", "SELL") else p_side)
            if p_side_norm == side_norm:
                side_candidates.append(p)

        if not side_candidates:
            return None, f"POSITION_SIDE_MISMATCH: Symbol matched but side differs (expected {side_norm})"

        # Check Hedge Mode Index / Position Index
        final_candidates = []
        for p in side_candidates:
            pos_idx = getattr(p, "position_idx", None)
            if pos_idx is None and getattr(p, "raw_data", None) and isinstance(p.raw_data, dict):
                if "position_idx" in p.raw_data and p.raw_data.get("position_idx") is not None:
                    pos_idx = p.raw_data.get("position_idx")
                elif "positionIdx" in p.raw_data and p.raw_data.get("positionIdx") is not None:
                    pos_idx = p.raw_data.get("positionIdx")

            if expected_position_index is not None:
                if pos_idx is None:
                    return None, "POSITION_INDEX_MISSING: Position index required for hedge mode but missing from position snapshot"
                try:
                    pidx = int(pos_idx)
                except (ValueError, TypeError):
                    return None, f"POSITION_INDEX_INVALID: Invalid non-integer position index '{pos_idx}'"
                if pidx != int(expected_position_index):
                    return None, f"POSITION_INDEX_MISMATCH: Expected position index {expected_position_index}, got {pidx}"
            elif pos_idx is not None:
                try:
                    pidx = int(pos_idx)
                    if (side_norm == "LONG" and pidx == 2) or (side_norm == "SHORT" and pidx == 1):
                        return None, f"POSITION_INDEX_MISMATCH: Position index {pidx} does not match expected {side_norm} side"
                except (ValueError, TypeError):
                    return None, f"POSITION_INDEX_INVALID: Invalid non-integer position index '{pos_idx}'"

            final_candidates.append(p)

        if not final_candidates:
            return None, "POSITION_INDEX_MISMATCH: Position index does not match expected side/hedge index"

        if len(final_candidates) > 1:
            return None, f"AMBIGUOUS_POSITION_MATCH: Found {len(final_candidates)} conflicting positions matching symbol and side"

        target_pos = final_candidates[0]

        # Check Stale snapshot flags on position object
        if getattr(target_pos, "is_stale", False) or getattr(target_pos, "is_unverified", False):
            return None, "STALE_POSITION_SNAPSHOT: Target position flagged as stale/unverified"

        # Quantity Validation: Direct Decimal parsing without intermediate float
        raw_qty = getattr(target_pos, "quantity", None)
        if raw_qty is None:
            return None, "POSITION_QUANTITY_INVALID: Position quantity is None"
        try:
            if isinstance(raw_qty, (int, str)):
                qty_decimal = abs(Decimal(str(raw_qty).strip()))
            elif isinstance(raw_qty, Decimal):
                qty_decimal = abs(raw_qty)
            elif isinstance(raw_qty, float):
                import math
                if math.isnan(raw_qty) or math.isinf(raw_qty):
                    return None, "POSITION_QUANTITY_INVALID: Position quantity is NaN or Infinite"
                qty_decimal = abs(Decimal(str(raw_qty)))
            else:
                qty_decimal = abs(Decimal(str(raw_qty).strip()))
        except Exception as e:
            return None, f"POSITION_QUANTITY_INVALID: Could not parse position quantity: {e}"

        if qty_decimal.is_nan() or qty_decimal.is_infinite():
            return None, "POSITION_QUANTITY_INVALID: Quantity is NaN or Infinite"
        if qty_decimal <= Decimal("0"):
            return None, "POSITION_QUANTITY_ZERO: Position exists but quantity is zero or negative"

        # Contract multiplier handling if present
        contract_size = getattr(target_pos, "contract_size", None)
        if contract_size is not None:
            try:
                c_size = Decimal(str(contract_size))
                if c_size > Decimal("0") and c_size != Decimal("1"):
                    qty_decimal = qty_decimal * c_size
            except Exception:
                pass

        raw_ep = getattr(target_pos, "entry_price", 0.0) or 0.0
        try:
            if isinstance(raw_ep, (int, str)):
                ep_decimal = Decimal(str(raw_ep).strip())
            elif isinstance(raw_ep, Decimal):
                ep_decimal = raw_ep
            elif isinstance(raw_ep, float):
                import math
                if math.isnan(raw_ep) or math.isinf(raw_ep):
                    ep_decimal = Decimal("0")
                else:
                    ep_decimal = Decimal(str(raw_ep))
            else:
                ep_decimal = Decimal(str(raw_ep).strip())
        except Exception:
            ep_decimal = Decimal("0")

        pos_idx_val = getattr(target_pos, "position_idx", None)
        if pos_idx_val is not None:
            try:
                pos_idx_val = int(pos_idx_val)
            except Exception:
                pos_idx_val = None

        verified = VerifiedPosition(
            exchange=ex_name,
            environment=environment,
            account_id=account_id,
            market_type=market_type,
            symbol=getattr(target_pos, "symbol", symbol),
            side=side_norm,
            quantity=qty_decimal,
            entry_price=ep_decimal,
            position_index=pos_idx_val,
            verified_at=fetched_at or now,
            evidence_source=getattr(pos_res, "evidence_source", "exchange_position_snapshot"),
            raw_position=target_pos
        )
        return verified, "OK"

    @staticmethod
    def _quantize_to_tick(value: Decimal, tick_size: Optional[Decimal]) -> Decimal:
        if tick_size is None or tick_size <= Decimal("0"):
            return value.normalize() if value != Decimal("0") else Decimal("0")
        steps = (value / tick_size).quantize(Decimal("1"), rounding=ROUND_HALF_UP)
        return (steps * tick_size).normalize()

    @staticmethod
    def _quantize_to_step(value: Decimal, step_size: Optional[Decimal]) -> Decimal:
        if step_size is None or step_size <= Decimal("0"):
            return value.normalize() if value != Decimal("0") else Decimal("0")
        steps = (value / step_size).quantize(Decimal("1"), rounding=ROUND_DOWN)
        return (steps * step_size).normalize()

    @staticmethod
    def _reconcile_protection_intent_against_open_orders(
        prot_intent: ProtectionIntent,
        open_orders: Union[List[ExchangeOrder], ExchangeFetchResult],
        actual_pos_qty: Decimal,
        fetched_at: Optional[datetime] = None,
        max_snapshot_age_seconds: float = 60.0,
        market_precision: Optional[MarketPrecisionContext] = None,
        snapshot_complete: Optional[bool] = None,
        precision_max_age_seconds: Optional[float] = 86400.0,
    ) -> OrderReconciliationResult:
        """
        Phase 9.4/9.5: Đối chiếu ProtectionIntent với open_orders theo chuẩn Fail-Closed:
          - ORDER_PRESENT_VERIFIED: Snapshot đầy đủ + Precision hợp lệ & tươi + Danh tính nhất quán + Metadata đầy đủ + Gắn kết vị thế + Semantic SL/TP + Bybit triggerDirection + qty/close-all hợp lệ.
          - ORDER_PRESENT_UNVERIFIABLE: Lệnh hiện diện trên sàn (kể cả khi xung đột OID/CID, sai metadata, thiếu precision, sai trigger, sai qty, sai association hoặc trùng lặp).
          - ORDER_ABSENT_VERIFIED: Chỉ khi có bằng chứng snapshot ĐẦY ĐỦ + precision hợp lệ và hoàn toàn không có lệnh trùng khớp hay xung đột.
          - SNAPSHOT_UNVERIFIED: Snapshot lỗi, thiếu snapshot_complete=True, thiếu/sai/cũ precision context, phân trang dở hoặc quá hạn.
        """
        if isinstance(open_orders, ExchangeFetchResult):
            if not open_orders.is_complete:
                cov = getattr(open_orders, "snapshot_coverage", None) or {}
                return OrderReconciliationResult(
                    presence_state=OrderPresenceState.SNAPSHOT_UNVERIFIED,
                    is_valid_protection=False,
                    matched_order=None,
                    reason=f"SNAPSHOT_UNVERIFIED: Incomplete or failed fetch ({open_orders.error_code or cov.get('error_details') or open_orders.error_message})",
                    reason_codes=["SNAPSHOT_UNVERIFIED"]
                )
            # Scope validation (P1-D): exchange/market_type/environment/account_id/symbol_scope
            cov = open_orders.snapshot_coverage or {}
            snap_ex = str(open_orders.exchange or cov.get("exchange") or "").lower().strip()
            snap_mt = str(open_orders.market_type or cov.get("market_type") or "").lower().strip()
            snap_env = str(open_orders.environment or cov.get("environment") or "").lower().strip()
            snap_acc = str(open_orders.account_id or cov.get("account_id") or "").lower().strip()
            intent_ex = str(prot_intent.exchange or "").lower().strip()
            intent_mt = str(prot_intent.market_type or "").lower().strip()
            intent_env = str(prot_intent.environment or "").lower().strip()
            intent_acc = str(prot_intent.account_id or "").lower().strip()
            if (snap_ex and intent_ex and snap_ex != intent_ex) or (snap_mt and intent_mt and snap_mt != intent_mt) or (snap_env and intent_env and snap_env != intent_env) or (snap_acc and intent_acc and snap_acc != intent_acc):
                return OrderReconciliationResult(
                    presence_state=OrderPresenceState.SNAPSHOT_UNVERIFIED,
                    is_valid_protection=False,
                    matched_order=None,
                    reason=f"SNAPSHOT_SCOPE_MISMATCH: snapshot=({snap_ex}/{snap_mt}/{snap_env}/{snap_acc}) != intent=({intent_ex}/{intent_mt}/{intent_env}/{intent_acc})",
                    reason_codes=["SNAPSHOT_SCOPE_MISMATCH", "SNAPSHOT_UNVERIFIED"]
                )
            sym_scope = str(cov.get("symbol_scope") or "").strip()
            if sym_scope and sym_scope != "ALL_SYMBOLS":
                c_scope = sym_scope.split(":", 1)[0].replace("/", "").replace("_", "").upper()
                c_int = str(prot_intent.symbol or "").split(":", 1)[0].replace("/", "").replace("_", "").upper()
                if c_int and c_scope != c_int:
                    return OrderReconciliationResult(
                        presence_state=OrderPresenceState.SNAPSHOT_UNVERIFIED,
                        is_valid_protection=False,
                        matched_order=None,
                        reason=f"SNAPSHOT_SYMBOL_SCOPE_MISMATCH: scope={sym_scope} != intent={prot_intent.symbol}",
                        reason_codes=["SNAPSHOT_SCOPE_MISMATCH", "SNAPSHOT_UNVERIFIED"]
                    )
            if fetched_at is None:
                fetched_at = getattr(open_orders, "fetched_at", None)
            orders_list = list(open_orders.data or [])
        else:
            if snapshot_complete is not True:
                return OrderReconciliationResult(
                    presence_state=OrderPresenceState.SNAPSHOT_UNVERIFIED,
                    is_valid_protection=False,
                    matched_order=None,
                    reason="SNAPSHOT_UNVERIFIED: Bare open-orders list lacks explicit snapshot completeness proof (snapshot_complete=True required)",
                    reason_codes=["SNAPSHOT_COMPLETENESS_UNPROVEN", "SNAPSHOT_UNVERIFIED"]
                )
            orders_list = list(open_orders or [])

        if fetched_at is None:
            return OrderReconciliationResult(
                presence_state=OrderPresenceState.SNAPSHOT_UNVERIFIED,
                is_valid_protection=False,
                matched_order=None,
                reason="SNAPSHOT_UNVERIFIED: Missing snapshot fetched_at timestamp",
                reason_codes=["MISSING_SNAPSHOT_TIMESTAMP", "SNAPSHOT_UNVERIFIED"]
            )

        now = datetime.now(timezone.utc)
        ft = fetched_at if fetched_at.tzinfo else fetched_at.replace(tzinfo=timezone.utc)
        age = (now - ft).total_seconds()
        if age > max_snapshot_age_seconds or age < -10.0:
            return OrderReconciliationResult(
                presence_state=OrderPresenceState.SNAPSHOT_UNVERIFIED,
                is_valid_protection=False,
                matched_order=None,
                reason=f"STALE_EXCHANGE_RESPONSE: Open orders snapshot age {age:.1f}s exceeds limit {max_snapshot_age_seconds}s",
                reason_codes=["STALE_EXCHANGE_RESPONSE", "SNAPSHOT_UNVERIFIED"]
            )

        # Bước 1: Định danh lệnh + phát hiện XUNG ĐỘT TẤT CẢ CÁC ID ĐÃ LƯU TRƯỚC khi xử lý precision/metadata (P1-E)
        identity_matches: List[ExchangeOrder] = []
        conflict_matches: List[Tuple[ExchangeOrder, str, str]] = []
        persisted_ex_oid = str(getattr(prot_intent, "exchange_order_id", None) or "").strip()
        persisted_algo_oid = str(getattr(prot_intent, "algo_order_id", None) or "").strip()
        persisted_cid = str(getattr(prot_intent, "client_order_id", None) or "").strip()
        persisted_oid = persisted_algo_oid or persisted_ex_oid

        for o in orders_list:
            o_cid_raw = getattr(o, "client_order_id", None)
            o_cid = str(o_cid_raw).strip() if (o_cid_raw is not None and str(o_cid_raw).strip()) else None
            o_id = str(getattr(o, "id", "")).strip() if getattr(o, "id", None) not in (None, "") else ""
            o_algo_id = str(getattr(o, "algo_order_id", "")).strip() if getattr(o, "algo_order_id", None) not in (None, "") else ""

            cid_matches = bool(persisted_cid and o_cid is not None and o_cid == persisted_cid)
            ex_oid_matches = bool(persisted_ex_oid and o_id and o_id == persisted_ex_oid)
            algo_oid_matches = bool(persisted_algo_oid and o_algo_id and o_algo_id == persisted_algo_oid)
            # Also match single persisted ID across legacy `id` / `algo_order_id` fields
            cross_ex_match = bool(persisted_ex_oid and not persisted_algo_oid and o_algo_id and o_algo_id == persisted_ex_oid)
            cross_algo_match = bool(persisted_algo_oid and not persisted_ex_oid and o_id and o_id == persisted_algo_oid)
            any_id_matches = cid_matches or ex_oid_matches or algo_oid_matches or cross_ex_match or cross_algo_match

            if not any_id_matches:
                continue

            # Check ALL populated identifier pairs for contradictions (including cross-field & intra-order conflicts)
            contradictions = []
            if persisted_cid and o_cid is not None and o_cid != persisted_cid:
                contradictions.append(("ORDER_IDENTITY_CONFLICT_CLIENT_ID", f"client_order_id={o_cid!r} != expected {persisted_cid!r}"))
            if persisted_ex_oid and o_id and o_id != persisted_ex_oid:
                contradictions.append(("ORDER_IDENTITY_CONFLICT_EXCHANGE_ID", f"exchange_order_id={o_id!r} != expected {persisted_ex_oid!r}"))
            if persisted_algo_oid and o_algo_id and o_algo_id != persisted_algo_oid:
                contradictions.append(("ORDER_IDENTITY_CONFLICT_ALGO_ID", f"algo_order_id={o_algo_id!r} != expected {persisted_algo_oid!r}"))
            if persisted_ex_oid and not persisted_algo_oid and o_algo_id and o_algo_id != persisted_ex_oid:
                contradictions.append(("ORDER_IDENTITY_CONFLICT_ALGO_ID", f"algo_order_id={o_algo_id!r} != expected exchange_order_id {persisted_ex_oid!r}"))
            if persisted_algo_oid and not persisted_ex_oid and o_id and o_id != persisted_algo_oid:
                contradictions.append(("ORDER_IDENTITY_CONFLICT_EXCHANGE_ID", f"exchange_order_id={o_id!r} != expected algo_order_id {persisted_algo_oid!r}"))
            if o_id and o_algo_id and o_id != o_algo_id and (not persisted_ex_oid or not persisted_algo_oid):
                contradictions.append(("ORDER_IDENTITY_CONFLICT_ALGO_ID", f"snapshot id={o_id!r} conflicts with algo_order_id={o_algo_id!r}"))

            if contradictions:
                c_code, c_detail = contradictions[0]
                conflict_matches.append((
                    o,
                    f"{c_code} (EXCHANGE_ORDER_ID_MISMATCH): matched another identifier but {c_detail}",
                    c_code,
                ))
                continue

            identity_matches.append(o)

        if conflict_matches:
            first_ord, first_msg, first_code = conflict_matches[0]
            all_cands = [c[0] for c in conflict_matches] + identity_matches
            rcodes = [first_code, "ORDER_IDENTITY_CONFLICT"]
            if first_code in ("ORDER_IDENTITY_CONFLICT_EXCHANGE_ID", "ORDER_IDENTITY_CONFLICT_ALGO_ID") or "EXCHANGE_ORDER_ID_MISMATCH" in first_msg:
                rcodes.append("EXCHANGE_ORDER_ID_MISMATCH")
            return OrderReconciliationResult(
                presence_state=OrderPresenceState.ORDER_PRESENT_UNVERIFIABLE,
                is_valid_protection=False,
                matched_order=first_ord,
                reason=first_msg,
                reason_codes=rcodes,
                candidate_orders=all_cands,
            )

        # Bước 1B: Bắt buộc Authoritative Market Precision Context trong Recovery (Phase 9.5 Sec 11)
        def _precision_failure(err_msg: str, err_code: str) -> OrderReconciliationResult:
            if identity_matches:
                return OrderReconciliationResult(
                    presence_state=OrderPresenceState.ORDER_PRESENT_UNVERIFIABLE,
                    is_valid_protection=False,
                    matched_order=identity_matches[0],
                    reason=err_msg,
                    reason_codes=[err_code],
                    candidate_orders=identity_matches,
                )
            return OrderReconciliationResult(
                presence_state=OrderPresenceState.SNAPSHOT_UNVERIFIED,
                is_valid_protection=False,
                matched_order=None,
                reason=err_msg,
                reason_codes=[err_code],
            )

        persisted_pctx: Optional[MarketPrecisionContext] = None
        if getattr(prot_intent, "precision_context", None) is not None:
            if not isinstance(prot_intent.precision_context, dict):
                return _precision_failure("INVALID_PERSISTED_PRECISION_CONTEXT: non-dict", "INVALID_PERSISTED_PRECISION_CONTEXT")
            try:
                persisted_pctx = MarketPrecisionContext.from_dict(prot_intent.precision_context)
            except Exception as pe:
                return _precision_failure(f"INVALID_PERSISTED_PRECISION_CONTEXT: {pe}", "INVALID_PERSISTED_PRECISION_CONTEXT")
            # Persisted context must always belong to the intent's exchange/symbol/market/account
            p_ok, p_reason = persisted_pctx.validate_for(
                prot_intent.exchange,
                prot_intent.symbol,
                prot_intent.market_type,
                account_id=prot_intent.account_id,
                require_tick_and_step=True,
                max_age_seconds=precision_max_age_seconds if market_precision is None else None,
                require_freshness=(market_precision is None),
            )
            if not p_ok:
                return _precision_failure(p_reason, p_reason.split(":", 1)[0])

        live_pctx: Optional[MarketPrecisionContext] = None
        if market_precision is not None:
            if not isinstance(market_precision, MarketPrecisionContext):
                try:
                    live_pctx = MarketPrecisionContext.from_dict(market_precision)
                except Exception as pe:
                    return _precision_failure(f"INVALID_MARKET_PRECISION_CONTEXT: {pe}", "INVALID_MARKET_PRECISION_CONTEXT")
            else:
                live_pctx = market_precision
            lp_ok, lp_reason = live_pctx.validate_for(
                prot_intent.exchange,
                prot_intent.symbol,
                prot_intent.market_type,
                account_id=prot_intent.account_id,
                require_tick_and_step=True,
                max_age_seconds=precision_max_age_seconds,
                require_freshness=True,
            )
            if not lp_ok:
                return _precision_failure(lp_reason, lp_reason.split(":", 1)[0])

        auth_pctx = live_pctx or persisted_pctx
        if auth_pctx is None:
            return _precision_failure(
                f"MISSING_AUTHORITATIVE_PRECISION_CONTEXT: Neither market_precision nor persisted precision_context available for {prot_intent.exchange}/{prot_intent.symbol}",
                "MISSING_AUTHORITATIVE_PRECISION_CONTEXT",
            )

        eff_tick = (live_pctx.tick_size if live_pctx else None) or prot_intent.tick_size or (persisted_pctx.tick_size if persisted_pctx else None)
        eff_step = (live_pctx.step_size if live_pctx else None) or prot_intent.step_size or (persisted_pctx.step_size if persisted_pctx else None)
        if eff_tick is None or not Decimal(str(eff_tick)).is_finite() or Decimal(str(eff_tick)) <= Decimal("0"):
            return _precision_failure("MISSING_OR_INVALID_TICK_SIZE", "MISSING_OR_INVALID_TICK_SIZE")
        if eff_step is None or not Decimal(str(eff_step)).is_finite() or Decimal(str(eff_step)) <= Decimal("0"):
            return _precision_failure("MISSING_OR_INVALID_STEP_SIZE", "MISSING_OR_INVALID_STEP_SIZE")
        eff_tick = Decimal(str(eff_tick))
        eff_step = Decimal(str(eff_step))

        pos_side = str(prot_intent.position_side).upper().strip()
        is_sl = prot_intent.protection_type in ("STOP_LOSS", "SL", "TRAILING_STOP", "TRAILING_SL")
        raw_pmode = getattr(prot_intent, "position_mode", None)
        pos_mode = str(raw_pmode).lower().strip() if (raw_pmode is not None and str(raw_pmode).strip()) else None

        if not identity_matches:
            if any(not getattr(o, "parse_verified", True) for o in orders_list):
                return OrderReconciliationResult(
                    presence_state=OrderPresenceState.SNAPSHOT_UNVERIFIED,
                    is_valid_protection=False,
                    matched_order=None,
                    reason="SNAPSHOT_UNVERIFIED: Unparseable/incomplete order entry in snapshot prevents verified absence proof",
                    reason_codes=["UNVERIFIED_ORDER_IN_SNAPSHOT", "SNAPSHOT_UNVERIFIED"]
                )
            return OrderReconciliationResult(
                presence_state=OrderPresenceState.ORDER_ABSENT_VERIFIED,
                is_valid_protection=False,
                matched_order=None,
                reason=f"PROTECTION_ORDER_NOT_FOUND: No open order matching {prot_intent.client_order_id}",
                reason_codes=["PROTECTION_ORDER_NOT_FOUND"]
            )

        if len(identity_matches) > 1:
            dup_ids = [f"{c.id}(cid={c.client_order_id})" for c in identity_matches]
            _log_event("CRITICAL", {
                "event": "DUPLICATE_PROTECTIVE_ORDERS_DETECTED",
                "protection_intent_id": prot_intent.protection_intent_id,
                "generation_id": prot_intent.generation_id,
                "client_order_id": prot_intent.client_order_id,
                "duplicate_orders": dup_ids,
            })
            kill_switch.trigger(
                trigger_code=KillSwitchTrigger.DUPLICATE_ORDER,
                severity=Severity.CRITICAL,
                reason=f"Ambiguous duplicate protective orders for {prot_intent.client_order_id}: {dup_ids}",
                details={"protection_intent_id": prot_intent.protection_intent_id, "duplicate_orders": dup_ids}
            )
            return OrderReconciliationResult(
                presence_state=OrderPresenceState.ORDER_PRESENT_UNVERIFIABLE,
                is_valid_protection=False,
                matched_order=identity_matches[0],
                reason=f"AMBIGUOUS_PROTECTION_MATCH: Found {len(identity_matches)} duplicate open orders matching {prot_intent.client_order_id}: {dup_ids}",
                reason_codes=["AMBIGUOUS_PROTECTION_MATCH"],
                candidate_orders=identity_matches
            )

        matched = identity_matches[0]

        def _present_unverifiable(reason_msg: str, code: Optional[str] = None) -> OrderReconciliationResult:
            return OrderReconciliationResult(
                presence_state=OrderPresenceState.ORDER_PRESENT_UNVERIFIABLE,
                is_valid_protection=False,
                matched_order=matched,
                reason=reason_msg,
                reason_codes=[code or reason_msg.split(":", 1)[0]],
                candidate_orders=[matched]
            )

        # Kiểm tra độ tươi của bản ghi lệnh đơn lẻ
        o_fetched = getattr(matched, "fetched_at", None)
        if o_fetched is not None:
            now = datetime.now(timezone.utc)
            oft = o_fetched if o_fetched.tzinfo else o_fetched.replace(tzinfo=timezone.utc)
            if (now - oft).total_seconds() > max_snapshot_age_seconds:
                return _present_unverifiable("STALE_EXCHANGE_RESPONSE: Order snapshot exceeded max age", "STALE_EXCHANGE_RESPONSE")

        o_id = str(getattr(matched, "id", "")) if getattr(matched, "id", None) is not None else ""
        o_algo_id = str(getattr(matched, "algo_order_id", "")) if getattr(matched, "algo_order_id", None) is not None else ""
        if persisted_oid and o_id and o_id != persisted_oid and (not o_algo_id or o_algo_id != persisted_oid):
            return _present_unverifiable(
                f"EXCHANGE_ORDER_ID_MISMATCH: expected {persisted_oid}, got {o_id}", "EXCHANGE_ORDER_ID_MISMATCH"
            )
        if prot_intent.client_order_id and getattr(matched, "client_order_id", None) in (None, ""):
            return _present_unverifiable(
                f"MISSING_ORDER_CLIENT_ID: Exchange order {o_id or '?'} lacks client_order_id; cannot verify identity against intent {prot_intent.client_order_id}",
                "MISSING_ORDER_CLIENT_ID",
            )

        # Bước 2: Thẩm tra parse completeness & gắn kết vị thế tập trung (strict_position_metadata=True)
        assoc_ok, assoc_reason, _ = validate_protective_order_position_association(
            matched,
            exchange_name=prot_intent.exchange,
            symbol=prot_intent.symbol,
            expected_position_side=prot_intent.position_side,
            market_type=prot_intent.market_type,
            position_mode=pos_mode,
            expected_position_index=prot_intent.position_index,
            environment=prot_intent.environment,
            account_id=prot_intent.account_id,
            strict_position_metadata=True,
            require_env_and_account=True,
            require_active_status=True
        )
        if not assoc_ok:
            return _present_unverifiable(assoc_reason)

        # Bước 3: Kiểm tra loại lệnh bảo vệ SL vs TP bằng bộ phân loại tập trung
        o_type = str(getattr(matched, "type", "")).lower().strip()
        sem_type, sem_err = classify_protective_order_semantics(matched)
        if sem_type == "UNVERIFIED":
            return _present_unverifiable(f"UNVERIFIED_PROTECTION_SEMANTIC_TYPE: {sem_err}", sem_err or "UNVERIFIED_PROTECTION_SEMANTIC_TYPE")
        if is_sl and sem_type not in ("STOP_LOSS", "TRAILING_STOP"):
            return _present_unverifiable(
                f"INVALID_PROTECTIVE_ORDER_TYPE: expected SL, got semantic={sem_type} (type={o_type})",
                "INVALID_PROTECTIVE_ORDER_TYPE",
            )
        if (not is_sl) and sem_type != "TAKE_PROFIT":
            return _present_unverifiable(
                f"INVALID_PROTECTIVE_ORDER_TYPE: expected TP, got semantic={sem_type} (type={o_type})",
                "INVALID_PROTECTIVE_ORDER_TYPE",
            )

        # Bước 4: Kiểm tra Trigger Direction bắt buộc cho Bybit Futures (1=rises, 2=falls)
        if str(prot_intent.exchange).lower().strip() == "bybit" and str(prot_intent.market_type).lower().strip() == "futures":
            td_ok, td_reason, _ = validate_bybit_trigger_direction(
                matched, pos_side, prot_intent.protection_type, require_direction=True
            )
            if not td_ok:
                return _present_unverifiable(td_reason, td_reason.split(":", 1)[0])

        # Bước 5: Trigger Price bắt buộc (> 0) cho SL / conditional TP & chính xác theo tickSize
        ord_trigger = getattr(matched, "trigger_price", None)
        if ord_trigger is None:
            ord_trigger = getattr(matched, "stop_price", None)
        is_cond_tp_ord = (not is_sl) and ("limit" not in o_type)
        if is_sl or is_cond_tp_ord or (prot_intent.trigger_price is not None and prot_intent.trigger_price > Decimal("0")):
            if ord_trigger is None and not is_sl and "limit" in o_type:
                ord_trigger = getattr(matched, "price", None)
            if ord_trigger is None:
                return _present_unverifiable(
                    f"MISSING_TRIGGER_PRICE: Protective order {matched.id} missing required trigger/stop price",
                    "MISSING_TRIGGER_PRICE"
                )
            try:
                ord_trigger_dec = Decimal(str(ord_trigger))
                if not ord_trigger_dec.is_finite() or ord_trigger_dec <= Decimal("0"):
                    return _present_unverifiable(f"INVALID_TRIGGER_PRICE: {ord_trigger_dec}", "INVALID_TRIGGER_PRICE")
                if prot_intent.trigger_price is not None and prot_intent.trigger_price > Decimal("0"):
                    norm_expected_trig = CrashRecoveryManager._quantize_to_tick(prot_intent.trigger_price, eff_tick)
                    norm_actual_trig = CrashRecoveryManager._quantize_to_tick(ord_trigger_dec, eff_tick)
                    if norm_actual_trig != norm_expected_trig:
                        return _present_unverifiable(
                            f"PROTECTION_TRIGGER_MISMATCH: expected={prot_intent.trigger_price} (norm={norm_expected_trig}), "
                            f"actual={ord_trigger_dec} (norm={norm_actual_trig}), tick_size={eff_tick}",
                            "PROTECTION_TRIGGER_MISMATCH"
                        )
            except Exception:
                return _present_unverifiable("PROTECTION_TRIGGER_INVALID", "PROTECTION_TRIGGER_INVALID")

        # Bước 6: Quantity Coverage chính xác theo stepSize hoặc Verified Close-All (Bybit closeOnTrigger NEVER waives qty!)
        is_close_pos, close_all_reason = is_verified_close_all_order(matched)
        if not is_close_pos and close_all_reason in ("INVALID_BYBIT_CLOSE_ALL_SEMANTICS", "INVALID_BINANCE_CLOSE_POSITION_TYPE", "CONTRADICTORY_CLOSE_POSITION_METADATA", "UNVERIFIED_CLOSE_ALL_METADATA", "UNVERIFIED_CLOSE_ALL_ORDER_PARSE"):
            return _present_unverifiable(close_all_reason, close_all_reason.split(":", 1)[0])

        if is_close_pos and prot_intent.market_type == "futures":
            if not is_sl and prot_intent.partial_coverage_allowed and actual_pos_qty > prot_intent.expected_quantity:
                return _present_unverifiable("TP_CLOSE_POSITION_CONFLICTS_WITH_PARTIAL_TP", "TP_CLOSE_POSITION_CONFLICTS_WITH_PARTIAL_TP")
            return OrderReconciliationResult(
                presence_state=OrderPresenceState.ORDER_PRESENT_VERIFIED,
                is_valid_protection=True,
                matched_order=matched,
                reason="OK",
                candidate_orders=[matched]
            )

        raw_ord_amt = getattr(matched, "raw_amount_decimal", None)
        if raw_ord_amt is None:
            raw_ord_amt = getattr(matched, "amount", None)
        if raw_ord_amt is None:
            return _present_unverifiable("MISSING_ORDER_QUANTITY", "MISSING_ORDER_QUANTITY")
        try:
            ord_qty_dec = raw_ord_amt if isinstance(raw_ord_amt, Decimal) else Decimal(str(raw_ord_amt))
        except Exception:
            return _present_unverifiable("PROTECTION_QUANTITY_INVALID", "PROTECTION_QUANTITY_INVALID")
        if ord_qty_dec <= Decimal("0"):
            return _present_unverifiable(f"INVALID_ORDER_QUANTITY: {ord_qty_dec}", "INVALID_ORDER_QUANTITY")

        norm_ord_qty = CrashRecoveryManager._quantize_to_step(ord_qty_dec, eff_step)
        expected_qty_dec = prot_intent.expected_quantity

        if is_sl:
            req_sl_qty = max(actual_pos_qty, expected_qty_dec) if actual_pos_qty > Decimal("0") else expected_qty_dec
            norm_req_sl = CrashRecoveryManager._quantize_to_step(req_sl_qty, eff_step)
            if norm_req_sl > Decimal("0") and norm_ord_qty < norm_req_sl:
                return _present_unverifiable(
                    f"SL_QUANTITY_UNDERCOVERED: order={norm_ord_qty} < required={norm_req_sl} (step={eff_step})",
                    "SL_QUANTITY_UNDERCOVERED"
                )
            if norm_req_sl > Decimal("0") and norm_ord_qty > norm_req_sl:
                return _present_unverifiable(
                    f"SL_QUANTITY_OVERCOVERED: order={norm_ord_qty} > required={norm_req_sl} (step={eff_step})",
                    "SL_QUANTITY_OVERCOVERED"
                )
        else:
            norm_exp_tp = CrashRecoveryManager._quantize_to_step(expected_qty_dec, eff_step)
            if norm_exp_tp > Decimal("0") and norm_ord_qty != norm_exp_tp:
                return _present_unverifiable(
                    f"TP_QUANTITY_MISMATCH: order={norm_ord_qty} != expected={norm_exp_tp} (step={eff_step})",
                    "TP_QUANTITY_MISMATCH"
                )
            norm_pos_qty = CrashRecoveryManager._quantize_to_step(actual_pos_qty, eff_step)
            if norm_pos_qty > Decimal("0") and norm_ord_qty > norm_pos_qty:
                return _present_unverifiable(
                    f"TP_QUANTITY_EXCEEDS_POSITION: order={norm_ord_qty} > position={norm_pos_qty}",
                    "TP_QUANTITY_EXCEEDS_POSITION"
                )

        return OrderReconciliationResult(
            presence_state=OrderPresenceState.ORDER_PRESENT_VERIFIED,
            is_valid_protection=True,
            matched_order=matched,
            reason="OK",
            candidate_orders=[matched]
        )

    def _resolve_scoped_protection_manager(
        self,
        local_trades_file: Optional[str],
        environment: str,
        exec_mgr: Optional[DurableExecutionManager] = None,
    ) -> DurableProtectionManager:
        """
        F-R3-1: Phân giải DurableProtectionManager theo phạm vi thư mục của local_trades_file.
        Tuyệt đối không rò rỉ sang state/<env> toàn cục khi chạy trong thư mục cách ly (temp dir).
        """
        active_exec_mgr = exec_mgr or getattr(self, "execution_manager", None) or durable_execution_manager
        if not local_trades_file:
            return getattr(active_exec_mgr, "protection_manager", None) or durable_protection_manager

        trade_dir = os.path.dirname(os.path.abspath(local_trades_file))
        env_lower = environment.lower().strip()
        proj_root_nc = os.path.normcase(os.path.dirname(os.path.abspath(__file__)))
        trade_dir_nc = os.path.normcase(trade_dir)
        is_project_local_trade_dir = (
            trade_dir_nc == proj_root_nc
            or trade_dir_nc.startswith(proj_root_nc + os.sep)
        )
        global_env_dir = os.path.join(os.path.dirname(os.path.abspath(__file__)), "state", env_lower)
        prot_filenames = ("protection_intents.json", "replacement_intents.json", "protection_lock_meta.json")
        prot_cand_dirs = [
            (trade_dir, None),
            (os.path.join(trade_dir, env_lower), trade_dir),
            (os.path.join(os.path.dirname(trade_dir), env_lower), os.path.dirname(trade_dir)),
            (os.path.join(trade_dir, "state", env_lower), os.path.join(trade_dir, "state")),
        ]
        if is_project_local_trade_dir:
            prot_cand_dirs.append((global_env_dir, None))

        for pdir, storage_root in prot_cand_dirs:
            if any(os.path.exists(os.path.join(pdir, fname)) for fname in prot_filenames):
                if storage_root is None and pdir == global_env_dir:
                    return durable_protection_manager
                if storage_root is not None:
                    return DurableProtectionManager(storage_dir=storage_root)
                if os.path.basename(pdir).lower() == env_lower:
                    return DurableProtectionManager(storage_dir=os.path.dirname(pdir))
                scoped_pm = DurableProtectionManager(storage_dir=pdir)
                scoped_pm._get_env_dir = lambda env=environment, _pdir=pdir: _pdir
                return scoped_pm

        if is_project_local_trade_dir:
            return getattr(active_exec_mgr, "protection_manager", None) or durable_protection_manager

        explicit_exec_mgr = getattr(self, "execution_manager", None)
        if explicit_exec_mgr is not None:
            exp_base = os.path.normcase(os.path.abspath(getattr(explicit_exec_mgr, "base_dir", "")))
            global_base = os.path.normcase(os.path.abspath(durable_execution_manager.base_dir))
            if exp_base and exp_base != global_base:
                return getattr(explicit_exec_mgr, "protection_manager", None) or DurableProtectionManager(storage_dir=exp_base)

        if os.path.basename(trade_dir).lower() == env_lower:
            return DurableProtectionManager(storage_dir=os.path.dirname(trade_dir))
        scoped_pm = DurableProtectionManager(storage_dir=trade_dir)
        scoped_pm._get_env_dir = lambda env=environment, _pdir=trade_dir: _pdir
        return scoped_pm

    def recover_unresolved_execution_intents(
        self,
        environment: str = "testnet",
        local_trades_file: Optional[str] = None
    ) -> Tuple[bool, List[str]]:
        """
        Khôi phục tự động các OrderIntent và ProtectionIntent chưa kết thúc sau khi bot khởi động lại (Phase 9.1):
        1. Nạp durable execution intents & protection intents.
        2. Xác định các intent ở trạng thái EXECUTION_UNKNOWN, ORDER_SUBMITTED, PARTIALLY_FILLED, FILLED_UNPROTECTED, v.v.
        3. Kết nối sàn tương ứng.
        4. Tra cứu chính xác theo client_order_id (hoặc dùng fill đã xác thực nếu intent đã vào FILLED_UNPROTECTED+).
        5. Thẩm tra danh tính order & vị thế thực tế qua Verified Exchange Position Gate.
        6. Fetch open orders theo chuẩn Fail-Closed.
        7. Đối chiếu từng ProtectionIntent (SL & TP độc lập) bằng client_order_id chính xác:
           - Nếu khớp -> Chuyển VERIFIED, KHÔNG đặt trùng.
           - Nếu SUBMISSION_UNKNOWN / SUBMITTING mà không tìm thấy -> GIỮ NGUYÊN, HALT, KHÔNG đặt mù.
        8. Chỉ đặt bảo vệ còn thiếu khi xác minh thực sự chưa có intent bất định, tái sử dụng client_order_id.
        9. Tái thẩm định bảo vệ từ bằng chứng sàn (Fail-Closed).
        10. Cập nhật trạng thái bền vững sang PROTECTED chỉ khi tất cả bảo vệ bắt buộc đã VERIFIED.
        """
        errors = []
        exec_mgr = getattr(self, "execution_manager", None) or durable_execution_manager
        prot_mgr = getattr(exec_mgr, "protection_manager", None) or durable_protection_manager
        has_order_intents = True
        if local_trades_file:
            trade_dir = os.path.dirname(os.path.abspath(local_trades_file))
            env_lower = environment.lower().strip()
            proj_root_nc = os.path.normcase(os.path.dirname(os.path.abspath(__file__)))
            trade_dir_nc = os.path.normcase(trade_dir)
            is_project_local_trade_dir = (
                trade_dir_nc == proj_root_nc
                or trade_dir_nc.startswith(proj_root_nc + os.sep)
            )
            cand1 = os.path.join(trade_dir, "order_intents.json")
            cand2 = os.path.join(trade_dir, env_lower, "order_intents.json")
            cand3 = os.path.join(os.path.dirname(trade_dir), env_lower, "order_intents.json")
            cand4 = os.path.join(trade_dir, "state", env_lower, "order_intents.json")
            cand5 = os.path.join(os.path.dirname(os.path.abspath(__file__)), "state", env_lower, "order_intents.json")
            if os.path.exists(cand1):
                exec_mgr = DurableExecutionManager(storage_dir=os.path.dirname(trade_dir))
                exec_mgr._get_intents_file = lambda env=environment: cand1
            elif os.path.exists(cand2):
                exec_mgr = DurableExecutionManager(storage_dir=trade_dir)
            elif os.path.exists(cand3):
                exec_mgr = DurableExecutionManager(storage_dir=os.path.dirname(trade_dir))
            elif os.path.exists(cand4):
                exec_mgr = DurableExecutionManager(storage_dir=os.path.join(trade_dir, "state"))
            elif is_project_local_trade_dir and os.path.exists(cand5):
                exec_mgr = durable_execution_manager
            else:
                has_order_intents = False

            prot_mgr = self._resolve_scoped_protection_manager(local_trades_file, environment, exec_mgr)

        try:
            prot_mgr.get_current_fencing_token(environment=environment)
        except Exception as fence_err:
            err = f"Lỗi xác thực fencing metadata: {fence_err}"
            _log_event("CRITICAL", {"event": "STARTUP_FENCING_META_FAILED", "error": err})
            return False, [err]

        if has_order_intents:
            try:
                pending_intents = exec_mgr.get_pending_or_unprotected_intents(environment=environment)
            except Exception as e:
                err = f"Lỗi khi đọc pending intents: {e}"
                _log_event("CRITICAL", {"event": "STARTUP_INTENT_LOAD_FAILED", "error": err})
                return False, [err]
        else:
            pending_intents = []

        try:
            unresolved_prot_intents = prot_mgr.get_unresolved_intents(environment=environment)
        except Exception as e:
            err = f"Lỗi khi đọc protection intents: {e}"
            _log_event("CRITICAL", {"event": "STARTUP_PROTECTION_INTENT_LOAD_FAILED", "error": err})
            return False, [err]

        try:
            early_unresolved_reps = prot_mgr.get_unresolved_replacement_intents(environment=environment)
        except Exception as e:
            err = f"Lỗi khi đọc replacement intents: {e}"
            _log_event("CRITICAL", {"event": "STARTUP_REPLACEMENT_INTENT_LOAD_FAILED", "error": err})
            return False, [err]

        if not pending_intents and not unresolved_prot_intents and not early_unresolved_reps:
            return True, []

        import multi_exchange_trader
        processed_parent_ids = set()

        for intent in pending_intents:
            cid = intent.client_order_id
            processed_parent_ids.add(cid)
            ex_name = intent.exchange
            sym = intent.symbol
            mtype = intent.market_type
            env_str = intent.environment
            acc_id = intent.account_id

            _log_event("INFO", {
                "event": "STARTUP_RECOVERING_INTENT",
                "client_order_id": cid,
                "exchange": ex_name,
                "symbol": sym,
                "state": intent.state
            })

            order = None
            try:
                client = multi_exchange_trader.get_exchange_client(
                    exchange_name=ex_name,
                    environment=env_str,
                    market_type=mtype,
                    account_id=acc_id
                )
                order = IdempotentOrderManager._query_order_by_client_id(
                    client, symbol=sym, client_order_id=cid, exchange_name=ex_name
                )
            except Exception as conn_err:
                errors.append(f"Không thể kết nối sàn để tra cứu intent {cid}: {conn_err}")
                continue

            already_confirmed_fill = (
                intent.state in (
                    PositionLifecycleState.FILLED_UNPROTECTED.value,
                    PositionLifecycleState.PROTECTION_PENDING.value,
                    PositionLifecycleState.RECOVERY_REQUIRED.value,
                )
                and float(intent.filled_quantity or 0.0) > 0
            )

            if order:
                exec_status, evidence, details = IdempotentOrderManager.parse_execution_evidence(
                    order, intent.quantity, cid, evidence_source="startup_recovery", price_hint=intent.price_hint
                )
            elif already_confirmed_fill:
                # Lệnh entry đã được xác nhận fill trước khi crash -> tiếp tục xác minh qua Position Gate thực tế trên sàn
                exec_status = ExecutionStatus.FILLED
                evidence = ExecutionEvidence(
                    exchange_order_id=intent.exchange_order_id,
                    client_order_id=cid,
                    raw_status="filled",
                    requested_quantity=Decimal(str(intent.quantity)),
                    confirmed_filled_quantity=Decimal(str(intent.filled_quantity)),
                    remaining_quantity=Decimal("0"),
                    average_fill_price=Decimal(str(intent.average_price or intent.price_hint or 0.0)),
                    evidence_source="durable_confirmed_fill",
                    verified_at=datetime.now(timezone.utc)
                )
            else:
                errors.append(f"Không tìm thấy order trên sàn cho intent {cid} ({sym})")
                continue

            if exec_status in (ExecutionStatus.FILLED, ExecutionStatus.PARTIALLY_FILLED):
                actual_qty = float(evidence.confirmed_filled_quantity or 0.0)
                avg_p = float(evidence.average_fill_price or (intent.price_hint or 0.0))
                if actual_qty <= 0:
                    errors.append(f"Intent {cid} báo khớp nhưng filled_quantity <= 0")
                    continue

                # 7. MANDATORY GATE: Xác thực vị thế thực tế trên sàn trước khi đặt/phục hồi bất kỳ lệnh bảo vệ nào
                verified_pos, gate_reason = self.verify_exchange_position_gate(
                    exchange_name=ex_name,
                    symbol=sym,
                    expected_side=intent.side,
                    environment=env_str,
                    market_type=mtype,
                    account_id=acc_id
                )

                if verified_pos is None:
                    err_msg = f"Intent {cid} ({sym}) không thể xác minh vị thế trên sàn: {gate_reason}. Chặn recovery SL/TP."
                    errors.append(err_msg)
                    _log_event("ERROR", {
                        "event": "RECOVERY_POSITION_GATE_BLOCKED",
                        "client_order_id": cid,
                        "symbol": sym,
                        "side": intent.side,
                        "gate_reason": gate_reason
                    })
                    if local_trades_file:
                        self._sync_recovered_trade_to_file(local_trades_file, intent, actual_qty, avg_p, "RECOVERY_REQUIRED", False)
                    exec_mgr.update_intent_state(
                        client_order_id=cid,
                        state=PositionLifecycleState.RECOVERY_REQUIRED,
                        environment=env_str,
                        exchange_order_id=evidence.exchange_order_id,
                        filled_quantity=actual_qty,
                        average_price=avg_p,
                        details={"gate_blocked": True, "gate_reason": gate_reason}
                    )
                    continue

                actual_pos_qty_dec = verified_pos.quantity
                actual_pos_qty = float(actual_pos_qty_dec)
                matched_pos = verified_pos.raw_position
                if matched_pos is not None and getattr(matched_pos, "fetched_at", None) is None:
                    _v_ts = getattr(verified_pos, "verified_at", None) or getattr(verified_pos, "snapshot_timestamp", None)
                    if isinstance(_v_ts, datetime):
                        matched_pos.fetched_at = _v_ts
                    elif isinstance(_v_ts, str) and _v_ts.strip():
                        try:
                            _v_dt = datetime.fromisoformat(_v_ts.strip().replace("Z", "+00:00"))
                            if _v_dt.tzinfo is None:
                                _v_dt = _v_dt.replace(tzinfo=timezone.utc)
                            matched_pos.fetched_at = _v_dt
                        except Exception:
                            pass

                # 8. Fetch open orders theo chuẩn Fail-Closed
                ord_res = multi_exchange_trader.fetch_exchange_open_orders(
                    exchange_name=ex_name,
                    symbol=sym,
                    environment=env_str,
                    market_type=mtype,
                    account_id=acc_id
                )
                if not ord_res or not ord_res.is_complete or ord_res.data is None:
                    fetch_err = (ord_res.error_message or ord_res.error_code or "Incomplete open orders snapshot") if ord_res else "No response"
                    _log_event("ERROR", {
                        "event": "RECOVERY_OPEN_ORDERS_FETCH_BLOCKED",
                        "client_order_id": cid,
                        "symbol": sym,
                        "exchange": ex_name,
                        "error": fetch_err
                    })
                    errors.append(f"Intent {cid} ({sym}): Open orders fetch failed ({fetch_err}). Chặn đặt lệnh bảo vệ mù.")
                    if local_trades_file:
                        self._sync_recovered_trade_to_file(local_trades_file, intent, actual_pos_qty, avg_p, "RECOVERY_REQUIRED", False)
                    exec_mgr.update_intent_state(
                        client_order_id=cid,
                        state=PositionLifecycleState.RECOVERY_REQUIRED,
                        environment=env_str,
                        exchange_order_id=evidence.exchange_order_id,
                        filled_quantity=actual_pos_qty,
                        average_price=avg_p,
                        details={"open_orders_fetch_blocked": True, "error": fetch_err}
                    )
                    continue

                open_orders = ord_res.data

                # 8A. Nạp Authoritative Precision Context & Position Mode cho phiên recovery (Phase 9.5 Sec 5 & 11)
                rec_prec_ctx, _ = multi_exchange_trader.resolve_authoritative_market_precision(
                    exchange_name=ex_name,
                    symbol=sym,
                    market_type=mtype,
                    environment=env_str,
                    account_id=acc_id,
                )

                # Xác định position_mode có thẩm quyền từ sàn / vị thế / intent (KHÔNG giả định mù one_way)
                parent_prots = prot_mgr.get_intents_for_parent(cid, environment=env_str)
                persisted_pmode = next(
                    (
                        getattr(p_it, "position_mode", None)
                        for p_it in reversed(parent_prots)
                        if getattr(p_it, "position_mode", None) in ("hedge", "one_way")
                    ),
                    None,
                )
                persisted_pos_ts = getattr(matched_pos, "fetched_at", None) or getattr(verified_pos, "verified_at", None)
                pos_mode_ctx = multi_exchange_trader.resolve_authoritative_position_mode(
                    exchange_name=ex_name,
                    market_type=mtype,
                    environment=env_str,
                    account_id=acc_id,
                    matched_pos=matched_pos,
                    persisted_mode=persisted_pmode,
                    persisted_at=persisted_pos_ts,
                )
                detected_pos_mode = pos_mode_ctx.mode if pos_mode_ctx.is_authoritative else None

                # Đánh giá yêu cầu SL và TP độc lập theo cấu hình và kế hoạch của intent
                req_sl = getattr(config, "REQUIRE_NATIVE_EXCHANGE_SL", True) and bool(intent.stop_loss and intent.stop_loss > 0)
                req_tp = getattr(config, "REQUIRE_NATIVE_EXCHANGE_TP", True) and bool(intent.take_profit and intent.take_profit > 0)

                # 8B. Đối chiếu các ProtectionIntent bền vững đã lưu trước đó (Độc lập SL và TP — xử lý MỌI non-terminal state)
                sl_intents = [p for p in parent_prots if p.protection_type in ("STOP_LOSS", "SL", "TRAILING_STOP", "TRAILING_SL") and p.status not in TERMINAL_PROTECTION_STATES]
                tp_intents = [p for p in parent_prots if p.protection_type in ("TAKE_PROFIT", "TP", "TP1", "TP2") and p.status not in TERMINAL_PROTECTION_STATES]

                sl_verified_by_intent = False
                sl_unknown_blocked = False
                sl_reusable_intent: Optional[ProtectionIntent] = None

                for pi in reversed(sl_intents):
                    rec_res = self._reconcile_protection_intent_against_open_orders(
                        pi, ord_res, actual_pos_qty_dec, market_precision=rec_prec_ctx
                    )
                    matched_ok, matched_ord, match_reason = rec_res.is_valid_protection, rec_res.matched_order, rec_res.reason
                    if pi.status in (ProtectionSubmissionStatus.CANCEL_PENDING, ProtectionSubmissionStatus.CANCEL_UNKNOWN):
                        if rec_res.presence_state == OrderPresenceState.ORDER_ABSENT_VERIFIED:
                            prot_mgr.update_intent_status(
                                protection_intent_id=pi.protection_intent_id,
                                status=ProtectionSubmissionStatus.CANCELLED,
                                environment=env_str,
                                cancel_status="CONFIRMED_CANCELLED",
                                evidence={"cancel_confirmed_at_recovery": True}
                            )
                            continue
                        else:
                            sl_unknown_blocked = True
                            errors.append(f"SL ProtectionIntent {pi.protection_intent_id} still present/unverified during cancel ({pi.status.value}, presence={rec_res.presence_state.value}: {match_reason})")
                            kill_switch.trigger(
                                trigger_code=KillSwitchTrigger.UNKNOWN_PROTECTION_STATE,
                                severity=Severity.CRITICAL,
                                reason=f"Unresolved SL cancel state {pi.protection_intent_id} ({rec_res.presence_state.value}): {match_reason}",
                                details={"exchange": ex_name, "symbol": sym, "client_order_id": pi.client_order_id}
                            )
                            break

                    if matched_ok and matched_ord is not None:
                        prot_mgr.update_intent_status(
                            protection_intent_id=pi.protection_intent_id,
                            status=ProtectionSubmissionStatus.VERIFIED,
                            environment=env_str,
                            exchange_order_id=matched_ord.id,
                            verification_status="VERIFIED",
                            replacement_status="COMPLETED" if pi.previous_protection_intent_id else pi.replacement_status,
                            evidence={"verified_at_recovery": True, "matched_client_order_id": matched_ord.client_order_id}
                        )
                        sl_verified_by_intent = True
                        break
                    elif pi.status in NON_TERMINAL_PROTECTION_STATES:
                        # BẤT KỲ non-terminal state nào (INTENT_CREATED, SUBMITTING, SUBMISSION_UNKNOWN,
                        # ACCEPTED_UNVERIFIED, RECOVERY_REQUIRED) không khớp được trên sàn -> CẤM retry mù!
                        sl_unknown_blocked = True
                        next_st = (
                            ProtectionSubmissionStatus.RECOVERY_REQUIRED
                            if pi.status in (ProtectionSubmissionStatus.ACCEPTED_UNVERIFIED, ProtectionSubmissionStatus.INTENT_CREATED)
                            else pi.status
                        )
                        if next_st != pi.status:
                            prot_mgr.update_intent_status(
                                protection_intent_id=pi.protection_intent_id,
                                status=next_st,
                                environment=env_str,
                                error=match_reason,
                                verification_status="UNVERIFIED"
                            )
                        errors.append(
                            f"SL ProtectionIntent {pi.protection_intent_id} ({pi.client_order_id}, state={pi.status.value}) unresolved ({match_reason}). Blocking blind retry."
                        )
                        kill_switch.trigger(
                            trigger_code=KillSwitchTrigger.UNKNOWN_PROTECTION_STATE,
                            severity=Severity.CRITICAL,
                            reason=f"Unresolved SL intent {pi.protection_intent_id} ({pi.status.value}): {match_reason}",
                            details={"exchange": ex_name, "symbol": sym, "client_order_id": pi.client_order_id}
                        )
                        break

                tp_verified_by_intent = False
                tp_unknown_blocked = False
                tp_reusable_intent: Optional[ProtectionIntent] = None

                for pi in reversed(tp_intents):
                    rec_res_tp = self._reconcile_protection_intent_against_open_orders(
                        pi, ord_res, actual_pos_qty_dec, market_precision=rec_prec_ctx
                    )
                    matched_ok, matched_ord, match_reason = rec_res_tp.is_valid_protection, rec_res_tp.matched_order, rec_res_tp.reason
                    if pi.status in (ProtectionSubmissionStatus.CANCEL_PENDING, ProtectionSubmissionStatus.CANCEL_UNKNOWN):
                        if rec_res_tp.presence_state == OrderPresenceState.ORDER_ABSENT_VERIFIED:
                            prot_mgr.update_intent_status(
                                protection_intent_id=pi.protection_intent_id,
                                status=ProtectionSubmissionStatus.CANCELLED,
                                environment=env_str,
                                cancel_status="CONFIRMED_CANCELLED",
                                evidence={"cancel_confirmed_at_recovery": True}
                            )
                            continue
                        else:
                            tp_unknown_blocked = True
                            errors.append(f"TP ProtectionIntent {pi.protection_intent_id} still present/unverified during cancel ({pi.status.value}, presence={rec_res_tp.presence_state.value}: {match_reason})")
                            kill_switch.trigger(
                                trigger_code=KillSwitchTrigger.UNKNOWN_PROTECTION_STATE,
                                severity=Severity.CRITICAL,
                                reason=f"Unresolved TP cancel state {pi.protection_intent_id} ({rec_res_tp.presence_state.value}): {match_reason}",
                                details={"exchange": ex_name, "symbol": sym, "client_order_id": pi.client_order_id}
                            )
                            break

                    if matched_ok and matched_ord is not None:
                        rem_unprot = max(Decimal("0"), actual_pos_qty_dec - Decimal(str(matched_ord.amount)))
                        prot_mgr.update_intent_status(
                            protection_intent_id=pi.protection_intent_id,
                            status=ProtectionSubmissionStatus.VERIFIED,
                            environment=env_str,
                            exchange_order_id=matched_ord.id,
                            verification_status="VERIFIED",
                            remaining_unprotected_quantity=rem_unprot,
                            evidence={"verified_at_recovery": True, "matched_client_order_id": matched_ord.client_order_id}
                        )
                        tp_verified_by_intent = True
                        break
                    elif pi.status in NON_TERMINAL_PROTECTION_STATES:
                        tp_unknown_blocked = True
                        next_st = (
                            ProtectionSubmissionStatus.RECOVERY_REQUIRED
                            if pi.status in (ProtectionSubmissionStatus.ACCEPTED_UNVERIFIED, ProtectionSubmissionStatus.INTENT_CREATED)
                            else pi.status
                        )
                        if next_st != pi.status:
                            prot_mgr.update_intent_status(
                                protection_intent_id=pi.protection_intent_id,
                                status=next_st,
                                environment=env_str,
                                error=match_reason,
                                verification_status="UNVERIFIED"
                            )
                        errors.append(
                            f"TP ProtectionIntent {pi.protection_intent_id} ({pi.client_order_id}, state={pi.status.value}) unresolved ({match_reason}). Blocking blind retry."
                        )
                        kill_switch.trigger(
                            trigger_code=KillSwitchTrigger.UNKNOWN_PROTECTION_STATE,
                            severity=Severity.CRITICAL,
                            reason=f"Unresolved TP intent {pi.protection_intent_id} ({pi.status.value}): {match_reason}",
                            details={"exchange": ex_name, "symbol": sym, "client_order_id": pi.client_order_id}
                        )
                        break

                prot_res = multi_exchange_trader.verify_position_protection(
                    exchange_name=ex_name,
                    symbol=sym,
                    expected_side=intent.side,
                    expected_quantity=actual_pos_qty,
                    expected_entry_price=avg_p,
                    require_sl=req_sl,
                    require_tp=req_tp,
                    open_orders=ord_res,
                    matched_pos=matched_pos,
                    environment=env_str,
                    market_type=mtype,
                    account_id=acc_id,
                    position_mode=detected_pos_mode,
                    position_index=verified_pos.position_index,
                    step_size=rec_prec_ctx.step_size if rec_prec_ctx else None,
                    strict_position_metadata=True,
                )

                # 9. Chỉ đặt bảo vệ còn thiếu nếu KHÔNG bị chặn bởi SUBMISSION_UNKNOWN, position_mode hợp lệ và chưa có trên sàn
                placed_new_protection = False
                newly_placed_ids: List[str] = []

                if (req_sl or req_tp) and not detected_pos_mode:
                    mode_err = f"Intent {cid} ({sym}): Authoritative position mode unavailable ({pos_mode_ctx.error}). Blocking blind protection placement."
                    errors.append(mode_err)
                    sl_unknown_blocked = sl_unknown_blocked or req_sl
                    tp_unknown_blocked = tp_unknown_blocked or req_tp
                    kill_switch.trigger(
                        trigger_code=KillSwitchTrigger.UNKNOWN_PROTECTION_STATE,
                        severity=Severity.CRITICAL,
                        reason=mode_err,
                        details={"exchange": ex_name, "symbol": sym, "client_order_id": cid}
                    )

                if req_sl and detected_pos_mode and (not sl_verified_by_intent) and (not sl_unknown_blocked) and (not prot_res.stop_loss_verified):
                    if intent.stop_loss and intent.stop_loss > 0:
                        sl_place_res = multi_exchange_trader.place_native_stop_loss(
                            exchange_name=ex_name,
                            symbol=sym,
                            stop_price=intent.stop_loss,
                            quantity=actual_pos_qty,
                            position_side=intent.side,
                            environment=env_str,
                            market_type=mtype,
                            account_id=acc_id,
                            parent_intent_id=cid,
                            protection_intent_id=sl_reusable_intent.protection_intent_id if sl_reusable_intent else None,
                            client_order_id=sl_reusable_intent.client_order_id if sl_reusable_intent else None,
                            position_index=verified_pos.position_index,
                            position_mode=detected_pos_mode,
                            tick_size=rec_prec_ctx.tick_size if rec_prec_ctx else None,
                            step_size=rec_prec_ctx.step_size if rec_prec_ctx else None,
                            precision_context=rec_prec_ctx.to_dict() if rec_prec_ctx else None,
                            protection_manager=prot_mgr
                        )
                        placed_new_protection = True
                        if sl_place_res.get("protection_intent_id"):
                            newly_placed_ids.append(sl_place_res["protection_intent_id"])
                        if sl_place_res.get("unknown_state"):
                            sl_unknown_blocked = True
                            errors.append(f"SL placement outcome unknown during recovery for {cid}: {sl_place_res.get('error')}")

                if req_tp and detected_pos_mode and (not tp_verified_by_intent) and (not tp_unknown_blocked) and (not prot_res.take_profit_verified):
                    if intent.take_profit and intent.take_profit > 0:
                        tp_place_res = multi_exchange_trader.place_native_take_profit(
                            exchange_name=ex_name,
                            symbol=sym,
                            take_profit_price=intent.take_profit,
                            quantity=actual_pos_qty,
                            position_side=intent.side,
                            environment=env_str,
                            market_type=mtype,
                            account_id=acc_id,
                            parent_intent_id=cid,
                            protection_intent_id=tp_reusable_intent.protection_intent_id if tp_reusable_intent else None,
                            client_order_id=tp_reusable_intent.client_order_id if tp_reusable_intent else None,
                            position_index=verified_pos.position_index,
                            position_mode=detected_pos_mode,
                            tick_size=rec_prec_ctx.tick_size if rec_prec_ctx else None,
                            step_size=rec_prec_ctx.step_size if rec_prec_ctx else None,
                            precision_context=rec_prec_ctx.to_dict() if rec_prec_ctx else None,
                            protection_manager=prot_mgr
                        )
                        placed_new_protection = True
                        if tp_place_res.get("protection_intent_id"):
                            newly_placed_ids.append(tp_place_res["protection_intent_id"])
                        if tp_place_res.get("unknown_state"):
                            tp_unknown_blocked = True
                            errors.append(f"TP placement outcome unknown during recovery for {cid}: {tp_place_res.get('error')}")

                # 10. Tái thẩm định bảo vệ từ bằng chứng sàn (Fail-Closed) nếu vừa đặt lệnh bảo vệ mới
                if placed_new_protection:
                    ord_res2 = multi_exchange_trader.fetch_exchange_open_orders(
                        exchange_name=ex_name,
                        symbol=sym,
                        environment=env_str,
                        market_type=mtype,
                        account_id=acc_id
                    )
                    if not ord_res2 or not ord_res2.is_complete or ord_res2.data is None:
                        reverify_err = (ord_res2.error_message or ord_res2.error_code or "Incomplete reverification snapshot") if ord_res2 else "No response"
                        _log_event("ERROR", {
                            "event": "RECOVERY_OPEN_ORDERS_REVERIFICATION_BLOCKED",
                            "client_order_id": cid,
                            "symbol": sym,
                            "exchange": ex_name,
                            "error": reverify_err
                        })
                        errors.append(f"Intent {cid} ({sym}): Re-verification fetch failed ({reverify_err})")
                        if local_trades_file:
                            self._sync_recovered_trade_to_file(local_trades_file, intent, actual_pos_qty, avg_p, "RECOVERY_REQUIRED", False)
                        exec_mgr.update_intent_state(
                            client_order_id=cid,
                            state=PositionLifecycleState.RECOVERY_REQUIRED,
                            environment=env_str,
                            exchange_order_id=evidence.exchange_order_id,
                            filled_quantity=actual_pos_qty,
                            average_price=avg_p,
                            details={"reverification_fetch_blocked": True, "error": reverify_err}
                        )
                        continue

                    open_orders2 = ord_res2.data
                    # Xác minh từng ProtectionIntent mới đặt -> chuyển ACCEPTED_UNVERIFIED sang VERIFIED
                    for new_pid in newly_placed_ids:
                        new_pi = prot_mgr.get_intent(new_pid, environment=env_str)
                        if new_pi and new_pi.status in (
                            ProtectionSubmissionStatus.ACCEPTED_UNVERIFIED,
                            ProtectionSubmissionStatus.SUBMITTING,
                        ):
                            m_res2 = self._reconcile_protection_intent_against_open_orders(
                                new_pi, ord_res2, actual_pos_qty_dec, market_precision=rec_prec_ctx
                            )
                            m_ok, m_ord = m_res2.is_valid_protection, m_res2.matched_order
                            if m_ok and m_ord is not None:
                                prot_mgr.update_intent_status(
                                    protection_intent_id=new_pi.protection_intent_id,
                                    status=ProtectionSubmissionStatus.VERIFIED,
                                    environment=env_str,
                                    exchange_order_id=m_ord.id,
                                    evidence={"verified_post_placement": True}
                                )

                    prot_res = multi_exchange_trader.verify_position_protection(
                        exchange_name=ex_name,
                        symbol=sym,
                        expected_side=intent.side,
                        expected_quantity=actual_pos_qty,
                        expected_entry_price=avg_p,
                        require_sl=req_sl,
                        require_tp=req_tp,
                        open_orders=ord_res2,
                        matched_pos=matched_pos,
                        environment=env_str,
                        market_type=mtype,
                        account_id=acc_id,
                        position_mode=detected_pos_mode,
                        position_index=verified_pos.position_index,
                        step_size=rec_prec_ctx.step_size if rec_prec_ctx else None,
                        strict_position_metadata=True,
                    )

                # 11. Cập nhật trạng thái bền vững (Độc lập SL & TP: Bất kỳ protection bất định nào -> KHÔNG ĐƯỢC PROTECTED)
                overall_protected = bool(prot_res.is_protected) and (not sl_unknown_blocked) and (not tp_unknown_blocked)
                if overall_protected:
                    new_intent_state = PositionLifecycleState.PROTECTED
                    if local_trades_file:
                        self._sync_recovered_trade_to_file(local_trades_file, intent, actual_pos_qty, avg_p, "PROTECTED", True)
                else:
                    new_intent_state = PositionLifecycleState.RECOVERY_REQUIRED
                    if local_trades_file:
                        self._sync_recovered_trade_to_file(local_trades_file, intent, actual_pos_qty, avg_p, "RECOVERY_REQUIRED", False)
                    if not sl_unknown_blocked and not tp_unknown_blocked:
                        errors.append(f"Intent {cid} ({sym}) không đạt bảo vệ: {prot_res.reason_codes}")

                exec_mgr.update_intent_state(
                    client_order_id=cid,
                    state=new_intent_state,
                    environment=env_str,
                    exchange_order_id=evidence.exchange_order_id,
                    filled_quantity=actual_pos_qty,
                    average_price=avg_p,
                    details={
                        "recovered_at_startup": True,
                        "protection_verified": overall_protected,
                        "sl_unknown_blocked": sl_unknown_blocked,
                        "tp_unknown_blocked": tp_unknown_blocked
                    }
                )

            elif exec_status in (ExecutionStatus.CONFIRMED_CANCELED, ExecutionStatus.CONFIRMED_REJECTED):
                exec_mgr.update_intent_state(
                    client_order_id=cid,
                    state=PositionLifecycleState.CLOSED,
                    environment=env_str,
                    exchange_order_id=evidence.exchange_order_id,
                    filled_quantity=0.0,
                    details={"terminal_reason": exec_status.value}
                )
            else:
                errors.append(f"Intent {cid} có trạng thái không thể giải quyết từ sàn: {exec_status.value}")

        # 12. Xử lý các ProtectionReplacementRecord chưa hoàn tất (Phase 9.3 Task 3: Spot cancel-first & Futures crash points)
        try:
            unresolved_replacements = prot_mgr.get_unresolved_replacement_intents(environment=environment)
        except Exception as rep_load_err:
            errors.append(f"Failed loading replacement intents: {rep_load_err}")
            unresolved_replacements = []

        def _cas_update_rep(rep_rec: ProtectionReplacementRecord, **kwargs) -> Optional[ProtectionReplacementRecord]:
            return prot_mgr.update_replacement_intent(
                replacement_id=rep_rec.replacement_id,
                environment=rep_rec.environment,
                expected_fencing_token=rep_rec.fencing_token,
                expected_state_version=rep_rec.state_version,
                expected_recovery_state=rep_rec.recovery_state,
                expected_generation=rep_rec.version,
                **kwargs,
            )

        def _check_rep_ownership_before_exchange_action(rep_rec: ProtectionReplacementRecord) -> Tuple[bool, Optional[ProtectionReplacementRecord], str]:
            latest = prot_mgr.get_replacement_intent(rep_rec.replacement_id, environment=rep_rec.environment)
            if latest is None:
                return False, None, f"Replacement {rep_rec.replacement_id} missing from durable storage"
            if latest.recovery_state in ("COMPLETED", "ABORTED_SAFE"):
                return False, latest, f"TERMINAL_REPLACEMENT_STATE_LOCKED: {latest.replacement_id} already {latest.recovery_state}"
            if int(rep_rec.fencing_token) < int(latest.fencing_token):
                return False, latest, f"STALE_FENCING_TOKEN: worker={rep_rec.fencing_token} < disk={latest.fencing_token}"
            if int(rep_rec.state_version) != int(latest.state_version):
                return False, latest, f"STALE_REPLACEMENT_VERSION: worker={rep_rec.state_version} != disk={latest.state_version}"
            return True, latest, "OK"

        handled_new_pids = set()
        for rep in unresolved_replacements:
            try:
                new_pi = prot_mgr.get_intent(rep.new_protection_intent_id, environment=rep.environment)
                old_pi = prot_mgr.get_intent(rep.old_protection_intent_id, environment=rep.environment) if rep.old_protection_intent_id else None

                # Reload authoritative market precision for replacement reconciliation (Phase 9.5 Sec 11)
                rep_prec_ctx, _ = multi_exchange_trader.resolve_authoritative_market_precision(
                    exchange_name=rep.exchange,
                    symbol=rep.symbol,
                    market_type=rep.market_type,
                    environment=rep.environment,
                    account_id=rep.account_id,
                )
                if rep_prec_ctx is None and isinstance(getattr(rep, "precision_context", None), dict):
                    try:
                        cand_prec = MarketPrecisionContext.from_dict(rep.precision_context)
                        ok_cp, _ = cand_prec.validate_for(rep.exchange, rep.symbol, rep.market_type, account_id=rep.account_id, require_tick_and_step=True, require_freshness=True)
                        if ok_cp:
                            rep_prec_ctx = cand_prec
                    except Exception:
                        pass

                ord_res = multi_exchange_trader.fetch_exchange_open_orders(
                    exchange_name=rep.exchange,
                    symbol=rep.symbol,
                    environment=rep.environment,
                    market_type=rep.market_type,
                    account_id=rep.account_id
                )
                if not ord_res or not ord_res.is_complete or ord_res.data is None:
                    err_msg = (
                        f"Replacement recovery open-orders snapshot incomplete/failed for {rep.replacement_id}: "
                        f"{getattr(ord_res, 'error_code', None) or getattr(ord_res, 'error_message', 'No response')}"
                    )
                    errors.append(err_msg)
                    kill_switch.trigger(
                        trigger_code=KillSwitchTrigger.UNKNOWN_PROTECTION_STATE,
                        severity=Severity.CRITICAL,
                        reason=err_msg,
                        details={"replacement_id": rep.replacement_id, "symbol": rep.symbol}
                    )
                    continue

                # Kiểm tra khối lượng thực tế vị thế nếu có (để xử lý partial fill trong lúc thay thế)
                eff_qty = rep.expected_quantity
                if rep.market_type == "futures":
                    pos_res = multi_exchange_trader.fetch_exchange_positions(
                        exchange_name=rep.exchange,
                        environment=rep.environment,
                        market_type=rep.market_type,
                        account_id=rep.account_id
                    )
                    if pos_res and pos_res.success and pos_res.is_complete and isinstance(pos_res.data, list):
                        clean_sym = rep.symbol.replace("/", "").replace("_", "").upper()
                        for p in pos_res.data:
                            p_sym = str(getattr(p, "symbol", "")).replace("/", "").replace("_", "").upper()
                            if p_sym == clean_sym and str(getattr(p, "side", "")).upper() == rep.position_side.upper():
                                eff_qty = Decimal(str(getattr(p, "quantity", eff_qty)))
                                break

                old_rec: Optional[OrderReconciliationResult] = None
                if old_pi is not None:
                    old_rec = self._reconcile_protection_intent_against_open_orders(
                        old_pi, ord_res, old_pi.expected_quantity, market_precision=rep_prec_ctx
                    )

                if new_pi is not None:
                    new_rec = self._reconcile_protection_intent_against_open_orders(
                        new_pi, ord_res, eff_qty, market_precision=rep_prec_ctx
                    )
                else:
                    new_rec = OrderReconciliationResult(
                        presence_state=OrderPresenceState.ORDER_ABSENT_VERIFIED,
                        is_valid_protection=False,
                        matched_order=None,
                        reason="NEW_INTENT_MISSING"
                    )

                old_presence = old_rec.presence_state if old_rec is not None else OrderPresenceState.ORDER_ABSENT_VERIFIED
                old_open = (old_presence == OrderPresenceState.ORDER_PRESENT_VERIFIED)
                old_ord = old_rec.matched_order if old_rec is not None else None
                old_reason = old_rec.reason if old_rec is not None else ""
                new_open = (new_rec.presence_state == OrderPresenceState.ORDER_PRESENT_VERIFIED)
                new_ord = new_rec.matched_order
                new_reason = new_rec.reason

                handled_new_pids.add(rep.new_protection_intent_id)
                if rep.old_protection_intent_id:
                    handled_new_pids.add(rep.old_protection_intent_id)

                # Chốt chặn Phase 9.4/9.5 Sec 6 & 8:
                # Nếu old_pi đang ORDER_PRESENT_UNVERIFIABLE hoặc SNAPSHOT_UNVERIFIED ->
                # TUYỆT ĐỐI KHÔNG coi là vắng mặt và CẤM tiếp tục thay thế!
                if old_presence in (OrderPresenceState.ORDER_PRESENT_UNVERIFIABLE, OrderPresenceState.SNAPSHOT_UNVERIFIED):
                    if old_pi is not None and old_pi.status not in TERMINAL_PROTECTION_STATES:
                        prot_mgr.update_intent_status(
                            protection_intent_id=old_pi.protection_intent_id,
                            status=ProtectionSubmissionStatus.RECOVERY_REQUIRED,
                            environment=rep.environment,
                            verification_status="UNVERIFIED",
                            error=old_reason
                        )
                    _cas_update_rep(
                        rep,
                        verification_state="UNVERIFIED",
                        recovery_state="BLOCKED_OLD_ORDER_UNVERIFIABLE",
                        error=old_reason,
                    )
                    err_msg = f"Replacement {rep.replacement_id} blocked: old SL {rep.old_protection_intent_id} state is {old_presence.value} ({old_reason})"
                    errors.append(err_msg)
                    kill_switch.trigger(
                        trigger_code=KillSwitchTrigger.UNKNOWN_PROTECTION_STATE,
                        severity=Severity.CRITICAL,
                        reason=err_msg,
                        details={"replacement_id": rep.replacement_id, "old_presence": old_presence.value}
                    )
                    continue

                # Case A: New SL đã hiện diện và VERIFIED trên sàn
                if new_open and new_ord is not None and new_pi is not None:
                    if old_open and old_ord is not None and old_pi is not None:
                        # Xác thực CAS/Fencing TRƯỚC mọi exchange cancel call! (Phase 9.5 Sec 10)
                        own_ok, _, own_err = _check_rep_ownership_before_exchange_action(rep)
                        if not own_ok:
                            errors.append(f"Stale replacement worker blocked before cancel ({rep.replacement_id}): {own_err}")
                            continue
                        try:
                            prot_mgr.update_intent_status(
                                protection_intent_id=old_pi.protection_intent_id,
                                status=ProtectionSubmissionStatus.CANCEL_PENDING,
                                environment=rep.environment,
                                cancel_status="CANCEL_PENDING"
                            )
                            multi_exchange_trader.cancel_protective_order(
                                exchange_name=rep.exchange,
                                symbol=rep.symbol,
                                order_id=old_ord.id,
                                client_order_id=old_pi.client_order_id,
                                market_type=rep.market_type,
                                environment=rep.environment,
                                account_id=rep.account_id,
                                is_algo_order=bool(old_pi.is_algo_order or getattr(old_ord, "is_algo_order", False))
                            )
                            verify_gone = multi_exchange_trader.fetch_exchange_open_orders(
                                exchange_name=rep.exchange,
                                symbol=rep.symbol,
                                environment=rep.environment,
                                market_type=rep.market_type,
                                account_id=rep.account_id
                            )
                            if not verify_gone or not verify_gone.is_complete or verify_gone.data is None:
                                raise RuntimeError("Post-cancel verification snapshot incomplete or failed")
                            post_rec = self._reconcile_protection_intent_against_open_orders(
                                old_pi, verify_gone, old_pi.expected_quantity, market_precision=rep_prec_ctx
                            )
                            if post_rec.presence_state != OrderPresenceState.ORDER_ABSENT_VERIFIED:
                                raise RuntimeError(f"OLD_ORDER_STILL_OPEN_AFTER_CANCEL_ACK: {old_ord.id} ({post_rec.presence_state.value}: {post_rec.reason})")
                            prot_mgr.update_intent_status(
                                protection_intent_id=old_pi.protection_intent_id,
                                status=ProtectionSubmissionStatus.SUPERSEDED,
                                environment=rep.environment,
                                cancel_status="CONFIRMED_CANCELLED"
                            )
                        except (StaleFencingTokenError, StaleReplacementVersionError, FencingMetadataCorruptedError) as lock_ce:
                            errors.append(f"Replacement {rep.replacement_id} stale worker rejected: {lock_ce}")
                            continue
                        except Exception as ce:
                            if old_pi:
                                prot_mgr.update_intent_status(
                                    protection_intent_id=old_pi.protection_intent_id,
                                    status=ProtectionSubmissionStatus.CANCEL_UNKNOWN,
                                    environment=rep.environment,
                                    cancel_status="CANCEL_UNKNOWN",
                                    error=str(ce)
                                )
                            _cas_update_rep(
                                rep,
                                cancellation_state="CANCEL_UNKNOWN",
                                verification_state="VERIFIED",
                                recovery_state="OLD_CANCEL_UNKNOWN",
                                error=str(ce),
                            )
                            errors.append(f"Replacement {rep.replacement_id}: old SL cancel unresolved: {ce}")
                            kill_switch.trigger(
                                trigger_code=KillSwitchTrigger.UNKNOWN_PROTECTION_STATE,
                                severity=Severity.CRITICAL,
                                reason=f"Replacement old SL cancel unresolved: {ce}",
                                details={"replacement_id": rep.replacement_id}
                            )
                            continue
                    elif old_pi is not None and old_pi.status not in TERMINAL_PROTECTION_STATES:
                        # old_presence == ORDER_ABSENT_VERIFIED đã được khẳng định ở trên!
                        resolved_old_st = (
                            ProtectionSubmissionStatus.CANCELLED
                            if old_pi.status in (ProtectionSubmissionStatus.CANCEL_PENDING, ProtectionSubmissionStatus.CANCEL_UNKNOWN)
                            else ProtectionSubmissionStatus.SUPERSEDED
                        )
                        prot_mgr.update_intent_status(
                            protection_intent_id=old_pi.protection_intent_id,
                            status=resolved_old_st,
                            environment=rep.environment,
                            cancel_status="CONFIRMED_CANCELLED",
                            evidence={"superseded_by_id": new_pi.protection_intent_id, "superseded_by_version": rep.version}
                        )

                    prot_mgr.update_intent_status(
                        protection_intent_id=new_pi.protection_intent_id,
                        status=ProtectionSubmissionStatus.VERIFIED,
                        environment=rep.environment,
                        exchange_order_id=new_ord.id,
                        algo_order_id=getattr(new_ord, "algo_order_id", None),
                        is_algo_order=getattr(new_ord, "is_algo_order", False),
                        verification_status="VERIFIED",
                        replacement_status="COMPLETED"
                    )
                    _cas_update_rep(
                        rep,
                        cancellation_state="CONFIRMED_CANCELLED",
                        submission_state="VERIFIED",
                        verification_state="VERIFIED",
                        recovery_state="COMPLETED",
                        new_exchange_order_id=new_ord.id,
                    )
                    continue

                # Case B: New SL chưa từng được gửi (INTENT_CREATED, attempt_count == 0) — ví dụ Spot cancel_first bị crash giữa chừng
                if new_pi is not None and new_pi.status == ProtectionSubmissionStatus.INTENT_CREATED and new_pi.attempt_count == 0:
                    if old_open and old_ord is not None and old_pi is not None:
                        if rep.cancellation_state in ("ACK_RECEIVED", "CANCEL_UNKNOWN"):
                            prot_mgr.update_intent_status(
                                protection_intent_id=old_pi.protection_intent_id,
                                status=ProtectionSubmissionStatus.CANCEL_UNKNOWN,
                                environment=rep.environment,
                                cancel_status="OLD_STILL_OPEN_AFTER_ACK",
                                error="Old order still open after prior cancel acknowledgement"
                            )
                            _cas_update_rep(
                                rep,
                                cancellation_state="OLD_STILL_OPEN_AFTER_ACK",
                                recovery_state="BLOCKED_OLD_STILL_OPEN",
                            )
                            err_msg = f"Replacement {rep.replacement_id}: old SL {old_ord.id} still open after cancel ack; refusing new submission."
                            errors.append(err_msg)
                            kill_switch.trigger(
                                trigger_code=KillSwitchTrigger.UNKNOWN_PROTECTION_STATE,
                                severity=Severity.CRITICAL,
                                reason=err_msg,
                                details={"replacement_id": rep.replacement_id}
                            )
                            continue
                        # Crash ngay sau khi lưu replacement intent (trước khi cancel được thực hiện):
                        cont_res = multi_exchange_trader.continue_persisted_replacement(
                            replacement_record=rep,
                            adjusted_quantity=float(eff_qty),
                            protection_manager=prot_mgr,
                            expected_fencing_token=rep.fencing_token,
                            expected_state_version=rep.state_version,
                        )
                        if not cont_res.get("success"):
                            errors.append(f"Replacement {rep.replacement_id} continuation blocked: {cont_res.get('error')}")
                        continue
                    elif old_presence == OrderPresenceState.ORDER_ABSENT_VERIFIED:
                        # CHỈ khi old_presence == ORDER_ABSENT_VERIFIED mới được xác nhận lệnh cũ đã hủy!
                        if old_pi is not None and old_pi.status not in TERMINAL_PROTECTION_STATES:
                            prot_mgr.update_intent_status(
                                protection_intent_id=old_pi.protection_intent_id,
                                status=ProtectionSubmissionStatus.CANCELLED,
                                environment=rep.environment,
                                cancel_status="CONFIRMED_CANCELLED"
                            )
                        updated_rep = _cas_update_rep(
                            rep,
                            cancellation_state="CONFIRMED_CANCELLED",
                        )
                        target_rep = updated_rep or rep
                        cont_res = multi_exchange_trader.continue_persisted_replacement(
                            replacement_record=target_rep,
                            adjusted_quantity=float(eff_qty),
                            old_already_cancelled=True,
                            protection_manager=prot_mgr,
                            expected_fencing_token=target_rep.fencing_token,
                            expected_state_version=target_rep.state_version,
                        )
                        if not cont_res.get("success"):
                            errors.append(f"Replacement {rep.replacement_id} post-cancel submission blocked: {cont_res.get('error')}")
                        continue

                # Case C: New SL đã từng gửi (SUBMITTING / SUBMISSION_UNKNOWN / ACCEPTED_UNVERIFIED / RECOVERY_REQUIRED) nhưng KHÔNG xác minh được trên sàn
                if new_pi is not None:
                    next_st = (
                        ProtectionSubmissionStatus.RECOVERY_REQUIRED
                        if new_pi.status in (ProtectionSubmissionStatus.ACCEPTED_UNVERIFIED, ProtectionSubmissionStatus.INTENT_CREATED)
                        else new_pi.status
                    )
                    prot_mgr.update_intent_status(
                        protection_intent_id=new_pi.protection_intent_id,
                        status=next_st,
                        environment=rep.environment,
                        verification_status="UNVERIFIED",
                        error=new_reason
                    )
                _cas_update_rep(
                    rep,
                    verification_state="UNVERIFIED",
                    recovery_state="RECOVERY_REQUIRED",
                    error=new_reason,
                )
                err_msg = f"Replacement {rep.replacement_id} unresolved (old_presence={old_presence.value}, new_presence={new_rec.presence_state.value}, reason={new_reason}). Blocking trading."
                errors.append(err_msg)
                kill_switch.trigger(
                    trigger_code=KillSwitchTrigger.UNKNOWN_PROTECTION_STATE if old_open else KillSwitchTrigger.MISSING_SL,
                    severity=Severity.CRITICAL,
                    reason=err_msg,
                    details={"replacement_id": rep.replacement_id, "old_presence": old_presence.value, "new_presence": new_rec.presence_state.value}
                )
            except (StaleFencingTokenError, StaleReplacementVersionError, FencingMetadataCorruptedError) as lock_rep_err:
                errors.append(f"Replacement {rep.replacement_id} CAS/fencing rejected: {lock_rep_err}")
                kill_switch.trigger(
                    trigger_code=KillSwitchTrigger.CORRUPTED_LOCAL_STATE if isinstance(lock_rep_err, FencingMetadataCorruptedError) else KillSwitchTrigger.UNKNOWN_PROTECTION_STATE,
                    severity=Severity.CRITICAL,
                    reason=f"Replacement {rep.replacement_id} stale/corrupted worker rejected: {lock_rep_err}",
                    details={"replacement_id": rep.replacement_id}
                )
                continue

        # 13. Xử lý TẤT CẢ các ProtectionIntent chưa giải quyết độc lập còn lại
        remaining_unresolved_prots = prot_mgr.get_unresolved_intents(environment=environment)
        for pi in remaining_unresolved_prots:
            if pi.protection_intent_id in handled_new_pids:
                continue
            if pi.parent_execution_intent_id and pi.parent_execution_intent_id in processed_parent_ids:
                continue

            pi_prec_ctx, _ = multi_exchange_trader.resolve_authoritative_market_precision(
                exchange_name=pi.exchange,
                symbol=pi.symbol,
                market_type=pi.market_type,
                environment=pi.environment,
                account_id=pi.account_id,
            )

            ord_res = multi_exchange_trader.fetch_exchange_open_orders(
                exchange_name=pi.exchange,
                symbol=pi.symbol,
                environment=pi.environment,
                market_type=pi.market_type,
                account_id=pi.account_id
            )
            if not ord_res or not ord_res.is_complete or ord_res.data is None:
                err_msg = f"Standalone protection recovery snapshot incomplete/failed for {pi.protection_intent_id}: {getattr(ord_res, 'error_message', 'No response')}"
                errors.append(err_msg)
                kill_switch.trigger(
                    trigger_code=KillSwitchTrigger.UNKNOWN_PROTECTION_STATE,
                    severity=Severity.CRITICAL,
                    reason=err_msg,
                    details={"exchange": pi.exchange, "symbol": pi.symbol, "protection_intent_id": pi.protection_intent_id}
                )
                continue

            rec_res_standalone = self._reconcile_protection_intent_against_open_orders(
                pi, ord_res, pi.expected_quantity, market_precision=pi_prec_ctx
            )
            m_ok, m_ord, m_reason = rec_res_standalone.is_valid_protection, rec_res_standalone.matched_order, rec_res_standalone.reason

            # Xử lý CANCEL_PENDING / CANCEL_UNKNOWN — CHỈ đánh dấu CANCELLED khi ORDER_ABSENT_VERIFIED!
            if pi.status in (ProtectionSubmissionStatus.CANCEL_PENDING, ProtectionSubmissionStatus.CANCEL_UNKNOWN):
                if rec_res_standalone.presence_state == OrderPresenceState.ORDER_ABSENT_VERIFIED:
                    prot_mgr.update_intent_status(
                        protection_intent_id=pi.protection_intent_id,
                        status=ProtectionSubmissionStatus.CANCELLED,
                        environment=pi.environment,
                        cancel_status="CONFIRMED_CANCELLED",
                        evidence={"cancel_confirmed_at_standalone_recovery": True}
                    )
                else:
                    err_msg = f"Standalone protection cancel unresolved for {pi.protection_intent_id} ({pi.status.value}, presence={rec_res_standalone.presence_state.value}): {m_reason}"
                    errors.append(err_msg)
                    kill_switch.trigger(
                        trigger_code=KillSwitchTrigger.UNKNOWN_PROTECTION_STATE,
                        severity=Severity.CRITICAL,
                        reason=err_msg,
                        details={"exchange": pi.exchange, "symbol": pi.symbol, "client_order_id": pi.client_order_id}
                    )
                continue

            if m_ok and m_ord is not None:
                # Nếu đây là Trailing Replacement mới đã được VERIFIED trên sàn, kiểm tra xem lệnh SL cũ còn treo không
                if pi.previous_protection_intent_id:
                    prev_pi = prot_mgr.get_intent(pi.previous_protection_intent_id, environment=pi.environment)
                    if prev_pi and prev_pi.status not in TERMINAL_PROTECTION_STATES:
                        prev_rec = self._reconcile_protection_intent_against_open_orders(
                            prev_pi, ord_res, prev_pi.expected_quantity, market_precision=pi_prec_ctx
                        )
                        prev_still_open = prev_rec.presence_state in (
                            OrderPresenceState.ORDER_PRESENT_VERIFIED,
                            OrderPresenceState.ORDER_PRESENT_UNVERIFIABLE,
                        )
                        prev_ord = prev_rec.matched_order
                        st_rep: Optional[ProtectionReplacementRecord] = (
                            prot_mgr.get_replacement_intent(pi.replacement_id, environment=pi.environment)
                            if pi.replacement_id else None
                        )
                        if pi.replacement_id and st_rep is None:
                            err_msg = f"Standalone recovery aborted: replacement record {pi.replacement_id} missing for CAS"
                            errors.append(err_msg)
                            kill_switch.trigger(
                                trigger_code=KillSwitchTrigger.UNKNOWN_PROTECTION_STATE,
                                severity=Severity.CRITICAL,
                                reason=err_msg,
                                details={"replacement_id": pi.replacement_id, "protection_intent_id": pi.protection_intent_id}
                            )
                            continue
                        if st_rep is not None:
                            own_ok, latest_rep, own_err = _check_rep_ownership_before_exchange_action(st_rep)
                            if not own_ok:
                                errors.append(f"Standalone recovery blocked for {pi.replacement_id}: {own_err}")
                                continue
                        if prev_still_open and prev_ord is not None:
                            try:
                                prot_mgr.update_intent_status(
                                    protection_intent_id=prev_pi.protection_intent_id,
                                    status=ProtectionSubmissionStatus.CANCEL_PENDING,
                                    environment=prev_pi.environment,
                                    cancel_status="CANCEL_PENDING"
                                )
                                multi_exchange_trader.cancel_protective_order(
                                    exchange_name=prev_pi.exchange,
                                    symbol=prev_pi.symbol,
                                    order_id=prev_ord.id,
                                    client_order_id=prev_pi.client_order_id,
                                    market_type=prev_pi.market_type,
                                    environment=prev_pi.environment,
                                    account_id=prev_pi.account_id,
                                    is_algo_order=bool(prev_pi.is_algo_order or getattr(prev_ord, "is_algo_order", False))
                                )
                                post_cancel_res = multi_exchange_trader.fetch_exchange_open_orders(
                                    exchange_name=prev_pi.exchange,
                                    symbol=prev_pi.symbol,
                                    environment=prev_pi.environment,
                                    market_type=prev_pi.market_type,
                                    account_id=prev_pi.account_id
                                )
                                if not post_cancel_res or not post_cancel_res.is_complete or post_cancel_res.data is None:
                                    raise RuntimeError("Post-cancel open-orders verification snapshot incomplete or failed")
                                post_prev_rec = self._reconcile_protection_intent_against_open_orders(
                                    prev_pi, post_cancel_res, prev_pi.expected_quantity, market_precision=pi_prec_ctx
                                )
                                if post_prev_rec.presence_state != OrderPresenceState.ORDER_ABSENT_VERIFIED:
                                    raise RuntimeError(f"OLD_ORDER_STILL_OPEN_AFTER_CANCEL_ACK: {prev_ord.id} ({post_prev_rec.presence_state.value})")

                                prot_mgr.update_intent_status(
                                    protection_intent_id=prev_pi.protection_intent_id,
                                    status=ProtectionSubmissionStatus.SUPERSEDED,
                                    environment=prev_pi.environment,
                                    cancel_status="CONFIRMED_CANCELLED",
                                    evidence={"superseded_during_recovery_by": pi.protection_intent_id}
                                )
                                if st_rep is not None:
                                    _cas_update_rep(
                                        st_rep,
                                        cancellation_state="CONFIRMED_CANCELLED",
                                        verification_state="VERIFIED",
                                        recovery_state="COMPLETED",
                                    )
                            except (StaleFencingTokenError, StaleReplacementVersionError, FencingMetadataCorruptedError) as lock_se:
                                errors.append(f"Standalone recovery CAS rejected for {pi.replacement_id}: {lock_se}")
                                continue
                            except Exception as c_err:
                                prot_mgr.update_intent_status(
                                    protection_intent_id=prev_pi.protection_intent_id,
                                    status=ProtectionSubmissionStatus.CANCEL_UNKNOWN,
                                    environment=prev_pi.environment,
                                    cancel_status="CANCEL_UNKNOWN",
                                    error=str(c_err)
                                )
                                if st_rep is not None:
                                    try:
                                        _cas_update_rep(
                                            st_rep,
                                            cancellation_state="CANCEL_UNKNOWN",
                                            recovery_state="CANCEL_UNKNOWN",
                                            error=str(c_err),
                                        )
                                    except (StaleFencingTokenError, StaleReplacementVersionError, FencingMetadataCorruptedError) as lock_ce:
                                        errors.append(f"Standalone cleanup CAS rejected for {pi.replacement_id}: {lock_ce}")
                                        continue
                                errors.append(f"Failed cancelling superseded SL {prev_pi.protection_intent_id}: {c_err}")
                                kill_switch.trigger(
                                    trigger_code=KillSwitchTrigger.UNKNOWN_PROTECTION_STATE,
                                    severity=Severity.CRITICAL,
                                    reason=f"Superseded SL cancel failed during recovery: {c_err}",
                                    details={"exchange": prev_pi.exchange, "symbol": prev_pi.symbol}
                                )
                                continue
                        else:
                            prot_mgr.update_intent_status(
                                protection_intent_id=prev_pi.protection_intent_id,
                                status=ProtectionSubmissionStatus.SUPERSEDED,
                                environment=prev_pi.environment,
                                cancel_status="CONFIRMED_CANCELLED",
                                evidence={"superseded_confirmed_absent_at_recovery": True}
                            )
                            if st_rep is not None:
                                try:
                                    _cas_update_rep(
                                        st_rep,
                                        cancellation_state="CONFIRMED_CANCELLED",
                                        verification_state="VERIFIED",
                                        recovery_state="COMPLETED",
                                    )
                                except (StaleFencingTokenError, StaleReplacementVersionError, FencingMetadataCorruptedError) as lock_se:
                                    errors.append(f"Standalone completion CAS rejected for {pi.replacement_id}: {lock_se}")
                                    continue

                prot_mgr.update_intent_status(
                    protection_intent_id=pi.protection_intent_id,
                    status=ProtectionSubmissionStatus.VERIFIED,
                    environment=pi.environment,
                    exchange_order_id=m_ord.id,
                    verification_status="VERIFIED",
                    replacement_status="COMPLETED" if pi.previous_protection_intent_id else pi.replacement_status,
                    evidence={"verified_standalone_recovery": True}
                )
            elif pi.status in NON_TERMINAL_PROTECTION_STATES:
                next_st = (
                    ProtectionSubmissionStatus.RECOVERY_REQUIRED
                    if pi.status in (ProtectionSubmissionStatus.ACCEPTED_UNVERIFIED, ProtectionSubmissionStatus.INTENT_CREATED)
                    else pi.status
                )
                if next_st != pi.status:
                    prot_mgr.update_intent_status(
                        protection_intent_id=pi.protection_intent_id,
                        status=next_st,
                        environment=pi.environment,
                        error=m_reason,
                        verification_status="UNVERIFIED"
                    )
                errors.append(f"Standalone protection intent {pi.protection_intent_id} ({pi.status.value}) unresolved ({m_reason}). Blocking blind retry.")
                kill_switch.trigger(
                    trigger_code=KillSwitchTrigger.UNKNOWN_PROTECTION_STATE,
                    severity=Severity.CRITICAL,
                    reason=f"Standalone protection intent {pi.protection_intent_id} ({pi.status.value}) unresolved: {m_reason}",
                    details={"exchange": pi.exchange, "symbol": pi.symbol, "client_order_id": pi.client_order_id}
                )

        return (len(errors) == 0), errors

    def perform_startup_recovery(
        self,
        local_trades_file: str,
        active_exchanges: Optional[List[str]] = None,
        environment: Optional[str] = None
    ) -> Tuple[bool, Dict[str, Any]]:
        """
        Quy trình kiểm định bắt buộc trước khi bot được phép hoạt động.
        """
        report: Dict[str, Any] = {
            "local_state_valid": False,
            "intents_recovered": False,
            "exchanges_connected": False,
            "reconciliation_passed": False,
            "trading_enabled": False,
            "errors": []
        }
        _log_event("INFO", {"event": "STARTUP_RECOVERY_BEGIN", "file": local_trades_file})

        # BƯỚC 0: Tự động phục hồi các OrderIntent còn dang dở từ Durable Execution Manager
        env_str = resolve_exchange_environment(environment)
        ok_intents, intent_errors = self.recover_unresolved_execution_intents(
            environment=env_str, local_trades_file=local_trades_file
        )
        if not ok_intents:
            report["errors"].extend(intent_errors)
            kill_switch.trigger(
                trigger_code=KillSwitchTrigger.DUPLICATE_ORDER,
                severity=Severity.CRITICAL,
                reason=f"Startup recovery thất bại khi giải quyết các OrderIntent chưa hoàn tất: {intent_errors}",
                details={"intent_errors": intent_errors}
            )
            return False, report

        report["intents_recovered"] = True

        # BƯỚC 1: Nạp Local State một cách an toàn (Phát hiện file hỏng/rỗng)
        try:
            local_trades = AtomicStateManager.safe_load_json(local_trades_file, allow_missing=True)
            if not isinstance(local_trades, list):
                raise CorruptedStateError(
                    f"CRITICAL: Local trades state {local_trades_file} must be a JSON list, got {type(local_trades).__name__}"
                )
            report["local_state_valid"] = True
            report["local_trades_count"] = len(local_trades)

            # Kiểm tra xem có vị thế nào đang cần recovery hoặc chưa được bảo vệ (F-R5-3 / F-R6-4)
            unprot_states = {
                PositionLifecycleState.RECOVERY_REQUIRED.value,
                PositionLifecycleState.FILLED_UNPROTECTED.value,
                PositionLifecycleState.PROTECTION_PENDING.value,
                PositionLifecycleState.EXECUTION_UNKNOWN.value,
                "RECOVERY_REQUIRED", "FILLED_UNPROTECTED", "PROTECTION_PENDING", "EXECUTION_UNKNOWN", "UNVERIFIED",
            }
            unprotected_trades = [
                t for t in local_trades
                if isinstance(t, dict) and not _is_paper_trade_record(t) and (
                    t.get("status") in unprot_states
                    or t.get("lifecycle_state") in unprot_states
                    or (
                        t.get("status") == "OPEN" and (
                            t.get("protection_status") in unprot_states
                            or t.get("is_protected") is False
                        )
                    )
                )
            ]
            if unprotected_trades:
                err_str = f"Startup failed: Phát hiện {len(unprotected_trades)} vị thế local đang ở trạng thái RECOVERY_REQUIRED/FILLED_UNPROTECTED chưa hoàn tất bảo vệ: {[t.get('symbol') for t in unprotected_trades]}"
                report["errors"].append(err_str)
                kill_switch.trigger(
                    trigger_code=KillSwitchTrigger.MISSING_SL,
                    severity=Severity.CRITICAL,
                    reason=err_str,
                    details={"unprotected_trades": unprotected_trades}
                )
                return False, report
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

        # BƯỚC 2: Kiểm tra kết nối sàn giao dịch và nạp Live State từ Sàn thực tế (Fail-Closed)
        exchanges_to_check = active_exchanges or getattr(config, "ACTIVE_TESTNET_EXCHANGES", getattr(config, "PAPER_EXCHANGES", ["binance", "bybit"]))

        # Xác thực kết nối sàn giao dịch: TẤT CẢ các sàn kích hoạt phải kết nối được
        try:
            import multi_exchange_trader
            balances = multi_exchange_trader.check_all_testnet_balances()
            any_failed = any(not b.get("success", False) for b in balances.values()) if balances else True
            if any_failed:
                failed_exs = [ex for ex, b in balances.items() if not b.get("success", False)] if balances else ["NO_DATA"]
                report["exchanges_connected"] = False
                err_msg = f"Startup failed: Sàn giao dịch mất kết nối / không thể lấy số dư: {failed_exs}"
                report["errors"].append(err_msg)
                kill_switch.trigger(
                    trigger_code=KillSwitchTrigger.EXCHANGE_DISCONNECTED,
                    severity=Severity.CRITICAL,
                    reason=err_msg,
                    details={"failed_exchanges": failed_exs}
                )
                return False, report
        except Exception as e:
            report["exchanges_connected"] = False
            err_msg = f"Startup failed: Không thể kết nối tới sàn giao dịch: {e}"
            report["errors"].append(err_msg)
            kill_switch.trigger(
                trigger_code=KillSwitchTrigger.EXCHANGE_DISCONNECTED,
                severity=Severity.CRITICAL,
                reason=err_msg
            )
            return False, report

        report["exchanges_connected"] = True

        # BƯỚC 3: Nạp Live State và kiểm định tính toàn vẹn của kết quả Fetch
        live_state = fetch_live_exchange_state(exchanges_to_check)
        if isinstance(live_state, ExchangeLiveState) and not live_state.is_verified:
            report["exchanges_verified"] = False
            report["trading_enabled"] = False
            err_msg = f"Startup failed: Không thể xác minh trạng thái exchange: {live_state.unverified_reasons}"
            report["errors"].append(err_msg)
            kill_switch.trigger(
                trigger_code=KillSwitchTrigger.EXCHANGE_DISCONNECTED,
                severity=Severity.CRITICAL,
                reason=err_msg,
                details={"unverified_reasons": live_state.unverified_reasons}
            )
            return False, report

        report["exchanges_verified"] = True
        exchange_positions_map = live_state.pos_map if isinstance(live_state, ExchangeLiveState) else live_state[0]
        open_orders_map = live_state.ord_map if isinstance(live_state, ExchangeLiveState) else live_state[1]

        # BƯỚC 4: Chạy toàn diện 10 kiểm tra đối soát (Reconciliation)
        rec_results = self.reconciliation_engine.reconcile_portfolio(
            local_positions=local_trades,
            exchange_positions_map=live_state if isinstance(live_state, ExchangeLiveState) else exchange_positions_map,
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

        # BƯỚC 5: Xác minh Native Protection cho mọi vị thế mở thực tế trên sàn
        require_sl = getattr(config, "REQUIRE_NATIVE_EXCHANGE_SL", True)
        require_tp = getattr(config, "REQUIRE_NATIVE_EXCHANGE_TP", True)
        unprotected_positions = []

        if require_sl or require_tp:
            try:
                import multi_exchange_trader
                step5_f_map = getattr(live_state, "fetch_results", {}) or {} if isinstance(live_state, ExchangeLiveState) else {}
                for ex_name, pos_list in exchange_positions_map.items():
                    ex_orders = open_orders_map.get(ex_name, []) if isinstance(open_orders_map, dict) else []
                    ex_fetch_entry5 = step5_f_map.get(ex_name) if isinstance(step5_f_map, dict) else None
                    step5_pos_res = ex_fetch_entry5.get("positions") if isinstance(ex_fetch_entry5, dict) else None
                    step5_ord_res = ex_fetch_entry5.get("orders") if isinstance(ex_fetch_entry5, dict) else None
                    step5_open_orders_arg = step5_ord_res if isinstance(step5_ord_res, ExchangeFetchResult) else ex_orders
                    for pos in pos_list:
                        if pos.quantity > 0:
                            if getattr(pos, "fetched_at", None) is None and isinstance(getattr(step5_pos_res, "fetched_at", None), datetime):
                                pos.fetched_at = step5_pos_res.fetched_at
                            p_idx = getattr(pos, "position_idx", None)
                            p_raw = getattr(pos, "raw_data", None) or {}
                            p_info = p_raw.get("info", {}) if isinstance(p_raw, dict) and isinstance(p_raw.get("info"), dict) else {}
                            p_ps = str(p_raw.get("positionSide") or p_info.get("positionSide") or "").upper().strip() if isinstance(p_raw, dict) else ""
                            p_mode = getattr(pos, "position_mode", None)
                            if not p_mode:
                                if ex_name.lower() == "binance" and p_ps in ("LONG", "SHORT"):
                                    p_mode = "hedge"
                                elif ex_name.lower() == "binance" and p_ps == "BOTH":
                                    p_mode = "one_way"
                                elif ex_name.lower() == "bybit" and p_idx in (1, 2):
                                    p_mode = "hedge"
                                elif ex_name.lower() == "bybit" and p_idx == 0:
                                    p_mode = "one_way"
                            if (not p_mode or p_mode == "unknown") and hasattr(multi_exchange_trader, "resolve_authoritative_position_mode"):
                                pm_ctx = multi_exchange_trader.resolve_authoritative_position_mode(
                                    exchange_name=ex_name,
                                    market_type=getattr(pos, "market_type", "futures") or "futures",
                                    environment=getattr(pos, "environment", None) or env_str,
                                    account_id=getattr(pos, "account_id", None) or "primary",
                                )
                                if pm_ctx.is_authoritative:
                                    p_mode = pm_ctx.mode
                            matched_local_pos5 = _find_matching_open_local_trade(local_trades, ex_name, pos.symbol, pos.side)
                            is_post_tp1_pos5 = _is_verified_post_tp1_runner(matched_local_pos5)
                            ok_prot, prot_details = multi_exchange_trader.verify_position_protection(
                                exchange_name=ex_name,
                                symbol=pos.symbol,
                                expected_side=pos.side,
                                expected_quantity=pos.quantity,
                                require_sl=require_sl,
                                require_tp=(require_tp and not is_post_tp1_pos5),
                                open_orders=step5_open_orders_arg,
                                matched_pos=pos,
                                environment=getattr(pos, "environment", None) or env_str,
                                account_id=getattr(pos, "account_id", None) or "primary",
                                position_mode=p_mode,
                                position_index=p_idx,
                                allow_trailing_sl=is_post_tp1_pos5,
                                strict_position_metadata=True,
                            )
                            if not ok_prot:
                                unprotected_positions.append(f"{ex_name.upper()} {pos.symbol} {pos.side} ({pos.quantity}): {prot_details}")
            except Exception as prot_err:
                unprotected_positions.append(f"Lỗi kiểm tra bảo vệ: {prot_err}")

        if unprotected_positions:
            report["protection_verified"] = False
            report["trading_enabled"] = False
            err_msg = f"Startup failed: Phát hiện vị thế mở trên sàn chưa có bảo vệ native SL/TP: {unprotected_positions}"
            report["errors"].append(err_msg)
            kill_switch.trigger(
                trigger_code=KillSwitchTrigger.MISSING_SL,
                severity=Severity.CRITICAL,
                reason=err_msg,
                details={"unprotected_positions": unprotected_positions}
            )
            return False, report

        # BƯỚC 6: Cổng kiểm tra cuối cùng — CẤM chuyển RUNNING nếu còn bất kỳ ProtectionIntent / ReplacementRecord non-terminal nào
        exec_mgr_for_gate = getattr(self, "execution_manager", None) or durable_execution_manager
        prot_mgr_for_gate = self._resolve_scoped_protection_manager(local_trades_file, env_str, exec_mgr_for_gate)
        try:
            still_unresolved_prots = prot_mgr_for_gate.get_unresolved_intents(environment=env_str)
            still_unresolved_reps = prot_mgr_for_gate.get_unresolved_replacement_intents(environment=env_str)
        except ExecutionStateCorruptedError as cor_err:
            report["protection_verified"] = False
            report["trading_enabled"] = False
            report["errors"].append(str(cor_err))
            return False, report

        if still_unresolved_prots or still_unresolved_reps:
            ids = [f"{p.protection_intent_id}({p.status.value})" for p in still_unresolved_prots] + [
                f"{r.replacement_id}({r.recovery_state})" for r in still_unresolved_reps
            ]
            err_msg = f"Startup failed: Còn {len(ids)} ProtectionIntent/ReplacementRecord chưa giải quyết: {ids}"
            report["protection_verified"] = False
            report["trading_enabled"] = False
            report["errors"].append(err_msg)
            kill_switch.trigger(
                trigger_code=KillSwitchTrigger.UNKNOWN_PROTECTION_STATE,
                severity=Severity.CRITICAL,
                reason=err_msg,
                details={"unresolved_protection_intents": ids}
            )
            return False, report

        report["protection_verified"] = True
        report["reconciliation_passed"] = True
        report["trading_enabled"] = True
        # Phase 9.2 Task 2: KHÔNG gán trực tiếp kill_switch.state = RUNNING; đi qua cổng resume_trading tập trung
        kill_switch.resume_trading("All startup safety barriers passed (execution, protection, reconciliation verified).")

        _log_event("INFO", {
            "event": "STARTUP_RECOVERY_SUCCESS",
            "message": "All safety barriers passed. Trading enabled."
        })
        return True, report


StartupRecoveryManager = CrashRecoveryManager

# TRADES_FILE export for backward compatibility
try:
    import paper_trader
    TRADES_FILE = getattr(paper_trader, "TRADES_FILE", os.path.join(os.path.dirname(os.path.abspath(__file__)), "paper_trades.json"))
except Exception:
    TRADES_FILE = os.path.join(os.path.dirname(os.path.abspath(__file__)), "paper_trades.json")

# Khởi tạo mặc định
reconciliation_engine = ExchangeReconciliationEngine()
crash_recovery_manager = CrashRecoveryManager(reconciliation_engine)

def verify_exchange_position_gate(
    exchange_name: str,
    symbol: str,
    expected_side: str,
    environment: str = "testnet",
    market_type: str = "futures",
    account_id: str = "primary",
    expected_position_index: Optional[int] = None,
    max_age_seconds: float = 60.0
) -> Tuple[Optional[VerifiedPosition], str]:
    """Module-level helper gọi CrashRecoveryManager.verify_exchange_position_gate"""
    return CrashRecoveryManager.verify_exchange_position_gate(
        exchange_name=exchange_name,
        symbol=symbol,
        expected_side=expected_side,
        environment=environment,
        market_type=market_type,
        account_id=account_id,
        expected_position_index=expected_position_index,
        max_age_seconds=max_age_seconds
    )
