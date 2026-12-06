# FinTel V6 pre-run fixes

## Implemented in this package

1. Stock Silver loads its allowed NSE symbols from `Market_ticker/security_master.csv` instead of a hard-coded 13-symbol list.
2. The stock registry distinguishes always-active Nifty 50 symbols (`is_nifty50=true`) from other registered symbols. Other symbols are activated through `dynamic_subscriptions.py` and expire according to their subscription TTL.
3. The stock producer normalizes timestamp presence at the provider boundary and publishes only currently active symbols that have a cached quote. It no longer waits for every symbol in the entire registry to be fetched before publishing.
4. Stock, news/Silver and Gold dependency files now use PySpark 4.3.0 and Delta Spark 4.3.1; the stock Silver Kafka connector version is aligned to Spark 4.3.0. Gold requirements include psycopg 3.

## Important behaviour

- The security master currently contains 50 Nifty 50 symbols. A non-Nifty company must first be added to the CSV with its verified NSE symbol, company name and Yahoo symbol before it can be subscribed. This package does not perform external symbol discovery from a search box.
- The existing stock Silver checkpoint is retained. If the schema or query logic changes materially, validate checkpoint compatibility before production use; do not delete the checkpoint casually.
- No Stock Bronze has been added. Stock Silver continues to read directly from Kafka. News Bronze remains as in the original project.
- Gold V4 still uses its existing as-of news lookup; the proposed V6 event-time stream-stream join and preview path are not implemented by these fixes.

## Validation

Run `python -m compileall Market_ticker config gold main_v4.py` from the project root. Then install the appropriate requirements in isolated environments and test Kafka, Spark, Delta and PostgreSQL connectivity before starting the complete pipeline.
