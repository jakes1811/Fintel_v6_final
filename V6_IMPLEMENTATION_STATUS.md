# FinTel V6 implementation and validation status

## Included in this branch

- Registry-driven News Producer configuration sourced from `Market_ticker/security_master.csv`; the producer no longer owns a separate hard-coded 13-company list.
- Nifty 50 entries flagged in the security master are always active for news polling. Other registered symbols can be activated temporarily through the dashboard subscription state.
- Newly activated symbols without producer checkpoints receive an initial lookup rather than being skipped.
- Original curated aliases are retained and Silver ticker extraction now merges the same verified registry with the curated alias file.
- Dashboard company search continues to enqueue immediate news requests and activate the stock subscription.
- Immediate-news requests are written as separate atomic files; the producer claims each request independently and still drains legacy JSONL requests without losing concurrent dashboard searches.
- Periodic latest-news snapshot publication has been removed. The article event topic remains the path for newly ingested news.
- News Bronze remains append-only Delta. Its sink now enables Delta Change Data Feed (CDF) for efficient incremental Silver reads.
- News Silver continuously discovers Bronze Delta versions, uses CDF inserts after the initial backfill, and retains the existing commit-marker / checkpoint recovery design.
- Silver Parquet outputs are written directly by Spark rather than collecting complete batches into Pandas on the driver.
- Successfully committed Silver ticker mappings activate existing non-Nifty symbols in the shared stock subscription registry, with a configurable TTL.
- Existing stock producer and Stock Silver implementations, checkpoints, Kafka topic and Delta paths are not rewritten by this news-pipeline change.
- Gold V6 event-time same-symbol / same-window correlation and additive PostgreSQL serving paths remain in place.
- Added a safe `.env.v6.example` template and registry / CDF unit tests.

## Registry scope

The current `security_master.csv` contains 50 registered securities, all currently flagged as Nifty 50. The implementation is registry-driven, not an automatic discovery mechanism for every NSE listing. A company outside this file must be added with a verified NSE symbol, company name and Yahoo symbol before dashboard search, news classification or price activation can use it.

## Data and checkpoint safety

- Existing Bronze Delta data and Bronze streaming checkpoint are retained.
- Existing Silver processed-file, processed-article, committed-batch and Delta-version checkpoints are retained.
- Existing Silver Parquet output directories and audit / dead-letter outputs are retained.
- Existing latest-news JSON state files are not deleted, but the producer no longer updates or publishes periodic snapshots.
- No Stock Bronze component is introduced; Stock Silver continues consuming the stock topic directly.

## Validation boundary

Source changes and regression tests are committed on this branch. The complete Kafka + Spark + Delta + FinBERT + PostgreSQL + Streamlit runtime has not been launched from this environment. The added tests and the full Windows end-to-end pipeline still need to be run in the project's configured virtual environments. No 30-minute sustained run, search-latency benchmark, backlog-clearance benchmark, or outage-recovery acceptance test is claimed as passed.
