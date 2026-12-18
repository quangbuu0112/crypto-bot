# Exchange Client Routing Architecture & Safety Specifications

## 1. Overview & Problem Statement
In previous iterations of the execution subsystem (`multi_exchange_trader.py`), CCXT exchange clients were instantiated with a hardcoded `'options': {'defaultType': 'spot'}` configuration and cached strictly using the exchange name as key (`_cached_clients[name] = client`).
This introduced critical execution failure modes:
1. **Spot / Futures Cross-Talk:** A futures execution signal (such as SHORT) resolving an exchange client could inadvertently receive a Spot-configured client.
2. **Short on Spot Violation:** A short execution request on Spot would either fail cryptically or execute invalid buy/sell spot transactions.
3. **Sandbox / Live Ambiguity:** Testnet and live requests could collide or share cached clients.
4. **Dangerous Fallback Risk:** Sandbox failures risking implicit fallback to live endpoints.

## 2. Typed Client Configuration & Identity
To guarantee deterministic client isolation, client keys are strongly typed via `ExchangeClientKey`:

```python
from dataclasses import dataclass
from enum import Enum

class ExchangeEnvironment(Enum):
    PAPER = "paper"
    TESTNET = "testnet"
    DEMO = "demo"
    LIVE = "live"

class MarketType(Enum):
    SPOT = "spot"
    FUTURES = "futures"

@dataclass(frozen=True)
class ExchangeClientKey:
    exchange: str
    environment: ExchangeEnvironment
    market_type: MarketType
    account_id: str
```

### Identity Resolution Format
Client instances are cached by their composite key:
`{exchange}:{environment}:{market_type}:{account_id}`

Examples:
- `binance:testnet:spot:primary`
- `binance:testnet:futures:primary`
- `bybit:demo:spot:primary`
- `bybit:demo:futures:primary`
- `binance:live:futures:primary`

Spot and Futures clients maintain separate CCXT instances with distinct headers, base URLs, rate limiters, and `defaultType` options (`spot` vs `future` / `swap`).

## 3. Strict Execution Routing Rules

### Rule 1: No SHORT on Spot
Any attempt to submit a `SHORT` or `SELL` opening order on a Spot market type is immediately blocked at the gateway before any network request:
```python
if side_norm in ("SELL", "SHORT") and mtype == "spot":
    return {
        "success": False,
        "error": "REJECTED: Không thể mở vị thế SHORT trên thị trường SPOT. Yêu cầu Futures.",
        "reason_code": "UNSUPPORTED_MARKET_TYPE"
    }
```

### Rule 2: Strict Sandbox / Live Separation
- **No Fallback to Live:** Under no circumstances does a failed sandbox/testnet API call or initialization fall back to live mainnet.
- **Explicit Live Opt-In:** Live client initialization and live execution require `config.ENABLE_LIVE_TRADING = True`. If disabled, any live request is rejected with `LIVE_TRADING_DISABLED` or raises `PermissionError`.
- **Unsupported Sandbox Endpoints:** If an exchange sandbox does not support an endpoint (e.g. unsupported market or sandbox mode initialization failure), the adapter returns `UNSUPPORTED_MARKET_ENVIRONMENT` rather than falling back.

### Rule 3: Client Cache Backward Compatibility
`ClientCacheDict` supports dictionary lookup by both string keys (`"binance"`) and typed `ExchangeClientKey` objects, ensuring legacy callers and test mocks continue to function safely while multi-tenant and multi-market isolation is enforced.

## 4. Execution Call Contract
Callers must explicitly supply `market_type` and `environment`:
```python
res = execute_single_exchange_order(
    exchange_name="binance",
    symbol="BTC/USDT",
    side="SELL",
    amount=0.01,
    market_type="futures",
    environment="testnet",
    account_id="primary"
)
```
If an order execution is requested with `environment="paper"`, the network submission is intercepted and blocked with `PAPER_MODE_EXECUTION_BLOCKED`, ensuring simulated orders never hit real exchange APIs.
