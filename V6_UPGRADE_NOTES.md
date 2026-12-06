# FinTel V6 upgrade package — implementation notes

## Preserved architecture
- Existing news producer → Kafka → News Bronze → News Silver path is retained. News Bronze remains in its existing Parquet implementation in this package; it is not silently migrated to Delta.
- Stock producer → `stock-prices` Kafka topic → Stock Silver remains direct. **There is no Stock Bronze service or terminal.**
- Existing Gold V4/PostgreSQL and Streamlit serving path is retained to avoid destructive schema/checkpoint changes.

## Changes included
1. Added `Market_ticker/security_master.csv` as the central NSE symbol registry (Nifty-50-oriented baseline).
2. Added `Market_ticker/dynamic_subscriptions.py` for temporary search-triggered subscriptions. Nifty 50 is always active; `subscribe()` adds a registry symbol for a configurable TTL.
3. Stock producer loads symbols from the registry, checks the active subscription set each fetch cycle, and defaults to a 60-second live-provider fetch cadence (`FINTEL_STOCK_POLL_SECONDS`).
4. Stock Silver still consumes Kafka directly and validates against the registry rather than the previous hard-coded 13 symbols. Existing Silver checkpoint path is retained.
5. Added this implementation note and an updated launcher outline below.

## Add a search-triggered subscription
Call from the search handler after resolving a company/ticker:

```python
from Market_ticker.dynamic_subscriptions import subscribe
subscribe("DIXON", ttl_hours=24, reason="user_search")
```

Or from the project root:

```bash
python Market_ticker/dynamic_subscriptions.py DIXON --ttl-hours 24
```

The symbol must exist in `security_master.csv`. Expand/refresh the registry using a verified NSE security master before production use.

## Updated terminal plan
1. Kafka (KRaft)
2. Stock producer
3. Stock Silver (direct Kafka consumer; no stock Bronze)
4. News producer
5. News Bronze
6. News Silver
7. Gold V4
8. Streamlit

PostgreSQL can remain a Windows service.

## Important V6 items not represented as completed in this ZIP
The supplied V6 PDF also specifies GBM simulation, durable producer outboxes, News Bronze Delta, true event-time stream-stream Gold correlation, low-latency preview/serving tables, comprehensive audit instrumentation and sustained benchmark acceptance. Those are **not claimed as implemented here**. Gold V4 remains the existing PostgreSQL as-of lookup implementation, not the V6 stream-stream join. No PostgreSQL migrations are run, and no old checkpoint or data directory is reset.

## Validation
This archive has been syntax-checked for modified Python files. Runtime integration tests require the user's Kafka, Spark/Delta, PostgreSQL, API credentials and Windows environment; those services were not started from this build environment.
