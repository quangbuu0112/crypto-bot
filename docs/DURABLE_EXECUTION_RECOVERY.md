# Durable Execution Lifecycle & Crash Recovery Architecture

## 1. Overview & Problem Statement
In previous trading bot architectures, a critical safety gap existed in order execution:
```text
Order sent to exchange
       ↓
Order filled on exchange
       ↓
Native SL/TP placement fails or network drops
       ↓
Kill switch activates
       ↓
Function returns None
       ↓
Filled position NOT saved to local disk
```
In this scenario, a real live leveraged position is open on the exchange, but local persistence has no record of it. If the bot restarts or reboots, the position is "orphaned" and invisible to local risk controls.

## 2. The Golden Invariant of Durable Execution
> **A confirmed fill must never be forgotten.**
> **Local durable record must precede protection attempts.**

The execution flow has been refactored into a durable state machine:
```text
[INTENT_CREATED]
       │  Persist intent (symbol, side, qty, client_order_id, timestamp) to disk
       ▼
[ORDER_SUBMITTED]
       │  Network order submission via IdempotentOrderManager
       ▼
[ORDER FILLED ON EXCHANGE]
       │
       ▼
[FILLED_UNPROTECTED / DURABLE TRADE RECORD WRITTEN]
       │  Save full trade record with exchange order_id, actual fill price, and quantity
       │  BEFORE attempting SL / TP placement
       ▼
[PROTECTION_PENDING / ATTEMPT SL & TP]
       │  Submit native protective orders
       ▼
[PROTECTION VERIFICATION]
       ├── Verification PASSES ──► [PROTECTED] (Update durable state to OPEN/PROTECTED)
       └── Verification FAILS  ──► [RECOVERY_REQUIRED] (Keep durable record, trigger Kill Switch, block new entries)
```

## 3. Persistent Order Intents
Before calling exchange APIs to place a market order, `DurableExecutionManager` records an `OrderIntent`:
```python
@dataclass
class OrderIntent:
    client_order_id: str
    exchange: str
    environment: str
    market_type: str
    account_id: str
    symbol: str
    strategy: str
    side: str
    intended_quantity: float
    intended_price: Optional[float]
    intended_sl: Optional[float]
    intended_tp: Optional[float]
    created_at: str
    lifecycle_state: str   # INTENT_CREATED, ORDER_SUBMITTED, FILLED_UNPROTECTED, etc.
```
This intent is stored in environment-namespaced storage (`state/{env}/order_intents.json`).

## 4. Crash Recovery Across Execution Boundaries

| Boundary Point | Crash / Fault Event | Recovery Behavior on Bot Restart |
| :--- | :--- | :--- |
| **1. Pre-Submit** | Process killed before network send | Intent exists with state `INTENT_CREATED`. Recovery checks exchange; no order exists; intent is safely expired. |
| **2. Post-Submit, Pre-Ack** | Network timeout during order send | Intent is `ORDER_SUBMITTED`. Recovery queries exchange using `client_order_id`. If filled, records fill; if absent, discards. **No blind retry.** |
| **3. Post-Fill, Pre-Protection** | Process crashes immediately upon fill | Trade is already recorded to disk as `FILLED_UNPROTECTED`. Startup recovery detects unprotected state, engages Kill Switch, and initiates protection recovery. |
| **4. Protection Placement Failure** | Exchange rejects SL/TP or API fails | Trade remains recorded with `lifecycle_state: RECOVERY_REQUIRED`. Kill Switch activates. Position is NOT deleted. |
| **5. Partial TP / Trailing Stop** | Crash during trailing update | Local state tracks actual remaining quantity. Re-verification fetches exchange orders and re-attaches protective coverage. |

## 5. Startup Recovery & Fail-Closed Guarantee
During `CrashRecoveryManager.perform_startup_recovery()`:
1. Reconciles local positions against exchange positions.
2. Inspects all local positions for `RECOVERY_REQUIRED` or `FILLED_UNPROTECTED`.
3. If ANY position is unprotected, startup recovery sets `ready_to_trade = False` and keeps the Kill Switch engaged (`KILLED_LOCAL`).
4. Trading cannot resume until protective orders are confirmed on the exchange or manually resolved.
