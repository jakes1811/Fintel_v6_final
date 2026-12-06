# FinTel V6 implementation and validation status

## Included in this package

- Security master registry with 50 Nifty 50 entries.
- Search resolver and temporary subscription manager for symbols already in the registry.
- Stock live provider chain (IndianAPI, Yahoo Finance, Economic Times where mapped).
- GBM simulation mode, anchored to the provider-fetched previous close, with a 100 ms target tick cadence.
- Crash-safe stock JSONL outbox and existing news disk buffer/replay.
- Stock Silver direct Kafka consumption; there is intentionally no Stock Bronze component.
- Append-only News Bronze Delta Kafka sink retaining raw JSON and Kafka metadata.
- News Silver Delta Bronze reader, enabled with `FINTEL_NEWS_BRONZE_FORMAT=delta`.
- Existing MiniLM/FinBERT Silver news processing.
- Gold V6 event-time stream-stream correlation on same symbol and same sliding event-time window, with configured 5-minute window, 1-minute slide and 10-minute watermark.
- Gold V6 Delta outputs for stock metrics, news sentiment and event-time correlation.
- Additive PostgreSQL preview, processed-price, Gold V6 and audit tables.
- Price preview writes from the stock producer and classified-news preview writes from normalized Silver news.
- Dashboard search activation and immediate-news queue integration.
- Dedicated `main_v6.py` launcher and this run guide.

## Important constraints / items requiring user-side configuration

- The registry currently contains 50 securities. A searched company outside this CSV cannot be resolved until a verified NSE listing is added to `Market_ticker/security_master.csv`. No unverified automatic listing discovery is claimed.
- Live provider availability, API quotas, provider freshness and fallback reliability depend on the user's credentials and network.
- GBM is simulated data and must be clearly identified as simulation; it is not a substitute for live market prices.
- Existing PostgreSQL Gold schema/tables must pass the existing `config.database.test_connection()` check. The new V6 serving tables are created additively by the V6 launcher.
- Existing checkpoint/data directories are retained. Do not reset them during routine startup.
- Runtime startup and full end-to-end integration have not been executed in this build environment.

## Validation actually performed during packaging

- Python compile-all syntax check passed for project source files.
- Security registry loaded: 50 entries, 50 marked Nifty 50.
- Search resolver checks passed for `TCS` and `Reliance Industries`.
- Five pure Python unit tests passed: article identity, news buffer manager and deduplicator tests.
- PySpark-dependent tests could not be collected in this environment because PySpark is not installed here.
- Kafka, Spark, Delta runtime, PostgreSQL, live APIs, model inference and Streamlit were not started.
- Required acceptance benchmarks from the V6 design remain to be run on the user's Windows/Codespaces environment: 30-minute sustained simulation, at least 10 uncached searches, latency P50/P95/P99, backlog clearance, late-event replay and interruption recovery.
