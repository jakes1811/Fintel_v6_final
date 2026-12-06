# FinTel V6 upgrade package — implementation notes

## Preserved architecture

- News Producer → Kafka → News Bronze Delta → News Silver remains the news ingestion path.
- Stock Producer → `stock-prices` Kafka topic → Stock Silver remains direct. There is no Stock Bronze service or terminal.
- Existing Gold V4/PostgreSQL and dashboard code remain available. `main_v6.py` launches the V6 event-time correlation and preview-serving path.
- Existing producer state, Delta data, Silver output, commit markers and streaming checkpoints are retained.

## News pipeline changes

1. `news_bronze/config/companies.py` now loads from the shared verified NSE security master instead of a fixed 13-company map.
2. All entries flagged `is_nifty50=true` are always active. Temporary dynamic subscriptions are also included in the News Producer's polling set.
3. New active symbols with no saved news checkpoint receive an initial news lookup.
4. The dashboard immediate-news queue is processed using an atomic claim file to avoid overwriting concurrent new requests.
5. Periodic latest-news snapshot publishing has been removed. New articles continue to be delivered through `raw-news-events`.
6. News Silver ticker aliases are merged dynamically from the security master and curated aliases.
7. News Bronze Delta enables CDF. News Silver processes appended rows from CDF versions after the initial backfill and keeps the existing commit/checkpoint recovery mechanism.
8. Silver output Parquet files are written with Spark's native writer, avoiding a full driver-side Pandas conversion.
9. Once news Silver commits a batch, non-Nifty symbols found in its article-to-ticker mappings are added to the existing stock subscription registry for a TTL.

## Registry and dynamic search scope

The current `Market_ticker/security_master.csv` contains 50 securities, all flagged as Nifty 50. The implementation supports additional registered NSE symbols, but it does not discover every NSE listing automatically. Add a verified symbol, company name and Yahoo symbol to the registry before using it through search or news classification.

## Snapshot and state behaviour

The periodic `latest-news-snapshot` Kafka publisher is removed. Existing local latest-news JSON state files are left in place but are no longer updated by the producer. Article identity, deduplication, durable buffering and per-company checkpoints remain.

## Runtime validation boundary

The source and tests have been updated. Full runtime validation still requires the user's Windows environment, Kafka, Spark 4.1.1, Delta Spark 4.3.1, Hadoop/Java setup, model cache, PostgreSQL credentials and configured provider credentials. The sustained pipeline, search latency, backlog clearance, late-event replay and restart/outage acceptance tests are still required.
