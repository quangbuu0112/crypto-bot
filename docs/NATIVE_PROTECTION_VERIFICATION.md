# Native SL/TP Protection Verification & Fail-Closed Semantics

## 1. Overview & Problem Statement
In automated leveraged trading, an unprotected open position is a critical risk factor. Previously:
1. `verify_position_protection()` could continue verifying protection even when fetching positions from the exchange failed.
2. An empty exchange position response could be hallucinated due to falling back on balance endpoints.
3. Ordinary limit orders could be mistakenly classified as take-profit orders without checking direction, purpose, active status, or whether they were on the correct closing side.
4. Partial TP execution or trailing stops could leave remaining position quantities undercovered.

## 2. Typed Protection Verification Contract
`verify_position_protection()` now returns a typed `ProtectionVerificationResult` object that unpacks into a `(is_protected: bool, details: dict)` tuple for full backward compatibility:

```python
@dataclass
class ProtectionVerificationResult:
    status: str                         # "PASS", "FAIL", "UNVERIFIED"
    position_verified: bool             # Position exists and verified on exchange
    stop_loss_verified: bool            # Valid native SL order or position-level SL active
    take_profit_verified: bool          # Valid native TP order or position-level TP active
    quantity_coverage_verified: bool    # SL/TP covers >= 98% of position quantity
    reason_codes: list[str]             # Explicit error codes
    details: dict                       # Diagnostic metadata
```

## 3. Fail-Closed Verification Pipeline

```text
[Position Verification]
  ├── Fetch exchange position
  │     ├── Error / Timeout / Network Fault -> Return UNVERIFIED ("POSITION_FETCH_FAILED")
  │     └── Unsupported API -> Return UNVERIFIED ("UNSUPPORTED_POSITION_API")
  ├── Check Symbol & Side
  │     └── Side mismatch (e.g. expected LONG, exchange is SHORT) -> Return FAIL ("POSITION_SIDE_MISMATCH")
  └── Check Position Quantity
        └── Quantity <= 0 -> Return FAIL ("POSITION_NOT_FOUND")

[Protective Orders Verification]
  ├── Fetch open orders
  │     └── Fetch error / Timeout -> Return UNVERIFIED ("CONNECTION_REFUSED" / "FETCH_ERROR")
  ├── Position-Level Protection (Bybit / Binance Futures)
  │     ├── Inspect raw position info for native stopLoss / takeProfit fields
  │     └── Mark pos_level_sl / pos_level_tp if positive float
  ├── Order-Level Protection
  │     ├── Order must be ACTIVE (status in "open", "new", "partially_filled")
  │     │     └── CANCELED / EXPIRED / FILLED orders are REJECTED
  │     ├── Order must be on closing side or have is_reduce_only = True
  │     │     └── Wrong-side order is REJECTED
  │     ├── SL Validation:
  │     │     ├── Order type contains "stop" or has stop_price
  │     │     └── Stop trigger direction: for LONG, stop_price < entry; for SHORT, stop_price > entry
  │     ├── TP Validation:
  │     │     ├── Order type contains "take_profit" OR limit order with correct exit intent
  │     │     └── For LONG: target limit price > entry; for SHORT: target limit price < entry
  │     └── Quantity Coverage:
  │           └── Sum of valid protective orders must cover >= 98% of actual position quantity
```

## 4. Partial TP & Trailing Stop Invariance
When a position executes a partial take-profit (TP1):
1. The remaining position quantity shrinks (e.g. from 1.0 BTC to 0.5 BTC).
2. The trailing stop / breakeven order must be adjusted to the new remaining quantity.
3. `verify_position_protection()` must be re-invoked with the updated remaining quantity.
4. Protection is never assumed merely because an API modification returned `success=True`. Fresh exchange state must be fetched and verified.

## 5. Summary of Fail-Closed Principles
- **Position Fetch Failure = Unverified Protection:** Never proceed with trading or assume a position is protected if the position endpoint failed.
- **Unverified = Block New Entries & Kill Switch:** An unverified position triggers the recovery manager and maintains trading halts.
- **Order Intent Matters:** Limit orders that do not reflect genuine profit targets on the closing side are never counted as take-profit protection.
