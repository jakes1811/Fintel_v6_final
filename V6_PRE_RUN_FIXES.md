# FinTel V6 pre-run fixes

## Implemented in this branch

1. News company configuration is loaded from `Market_ticker/security_master.csv` rather than a separate hard-coded 13-symbol configuration.
2. Nifty 50 entries are always active for news polling. Other registered securities are searched while their temporary dashboard/news-mention subscription is active.
3. Newly active symbols without a saved news checkpoint receive a first lookup.
4. The Silver ticker alias loader merges curated aliases with the registered NSE security master.
5. The periodic latest-news snapshot producer and its Kafka publisher method have been removed. New articles continue to publish to `raw-news-events`.
6. Dashboard immediate searches are atomically written as individual request files, so a producer cannot overwrite a concurrent new search. The producer also drains legacy JSONL requests left by older app versions.
7. News Bronze Delta enables Change Data Feed. Silver reads only inserted rows from the new CDF versions after its initial table backfill; a one-time snapshot-difference fallback remains for pre-CDF table versions.
8. Silver Parquet writing uses Spark's distributed writer instead of converting complete batches to Pandas on the driver.
9. After a Silver batch is committed, non-Nifty symbols found in its ticker mappings are activated in the shared stock subscription registry for the configured TTL.
10. The stock producer and Stock Silver code are left unchanged.

## Registry limitation

The current security master contains 50 entries and all are currently marked `is_nifty50=true`. This provides the present 50-company always-on universe. It does not automatically discover every NSE-listed company. Add any additional security only after verifying its NSE ticker, company name and Yahoo Finance symbol.

## Runtime notes

- Keep the existing Kafka data, Delta paths and streaming checkpoints. Do not format Kafka storage or delete checkpoints.
- The first Silver run with no Delta-version checkpoint reads the existing Bronze Delta snapshot once. Later runs use Delta Change Data Feed.
- If a pre-existing Bronze Delta version range predates CDF enablement, Silver has a one-time snapshot-difference fallback to advance safely to a CDF-enabled version.
- Periodic snapshot publication is disabled; the existing local latest-news JSON file is not deleted.
- All Spark dependencies in this branch use PySpark 4.1.1 and Delta Spark 4.3.1.

## Validation

The source and regression tests are updated, but Kafka, Spark/Delta, FinBERT, PostgreSQL, live provider calls and Streamlit have not been run end-to-end in this environment. Run the tests and acceptance checks on the Windows machine before relying on the changes in a live pipeline.
