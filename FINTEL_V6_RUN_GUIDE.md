# FinTel V6 integrated run guide

## V6 implementation included in this package

- Registry-driven news coverage: all registry entries flagged Nifty 50 are always polled; other registered symbols are active through temporary dashboard or news-mention subscriptions.
- Dynamic News Producer and Silver ticker aliases sourced from `Market_ticker/security_master.csv`; new registered symbols without checkpoints receive an initial lookup.
- Live stock providers with fallbacks and a durable JSONL outbox.
- GBM simulation mode (`FINTEL_PRICE_MODE=simulation`) at a 100 ms target per active symbol, initialized from provider snapshots / previous close.
- Stock Silver consumes Kafka `stock-prices` directly and writes Silver Delta. There is no Stock Bronze.
- News Producer retains durable article buffering and handles dashboard immediate-search requests through atomic per-request files (with legacy JSONL queue compatibility).
- Periodic `latest-news-snapshot` publishing is disabled; new article events continue through `raw-news-events`.
- Append-only News Bronze Delta sink (`news_bronze/spark_jobs/bronze_news_delta_sink.py`) enables Delta Change Data Feed.
- News Silver continuously reads inserted rows from Delta CDF after its initial backfill (`FINTEL_NEWS_BRONZE_FORMAT=delta`) and preserves existing commit/checkpoint recovery.
- Silver Parquet outputs are written directly by Spark; committed non-Nifty news tickers activate stock subscriptions for a configurable TTL.
- Gold V6 launcher (`main_v6.py`) uses same-symbol, same-event-time-window stream-stream correlation, 5-minute windows, 1-minute slide and 10-minute watermark.
- Gold V6 Delta output and additive PostgreSQL serving tables.
- Dashboard company search activates a subscription and queues immediate news; price and classified-news previews are served separately from finalized Gold.

## Important operating notes

1. Extract this project into a new folder; do not overwrite the original project.
2. Copy `.env.v6.example` to `.env` and fill your local PostgreSQL / provider credentials. The example contains placeholders only.
3. The current security master has 50 entries, all marked Nifty 50. Companies outside the CSV must be added with a verified NSE symbol, company name and Yahoo symbol before search/news activation can use them.
4. Keep Kafka data directories, existing Delta outputs and checkpoints. Do not format Kafka storage or delete checkpoints.
5. Run the News Bronze Delta sink instead of the legacy Parquet News Bronze consumer for the V6 path. It enables CDF on the Bronze Delta table; no manual table reset is needed.
6. Start News Silver with `FINTEL_NEWS_BRONZE_FORMAT=delta`. On its first run without a Delta-version checkpoint, it processes the existing Bronze snapshot once; subsequent versions use CDF inserts.
7. Start Gold with `python main_v6.py`, not `main_v4.py`.
8. Dashboard search resolves symbols already present in `Market_ticker/security_master.csv`. A ticker discovered in successfully committed news also activates its non-Nifty registered stock subscription.
9. `FINTEL_NEWS_MENTION_SUBSCRIPTION_TTL_HOURS` controls how long a non-Nifty symbol is activated from a news mention (default: 24 hours).
10. `FINTEL_PRICE_MODE=live` uses upstream provider refresh intervals. `simulation` first needs a successful baseline fetch for each active symbol; the GBM publisher then emits simulated ticks. Simulation is not live market data.
11. Preview tables are created additively by Gold V6. The existing Gold schema must already pass the project's PostgreSQL connection/schema check.

## Suggested Windows terminal order

Terminal 1 — Kafka (use your existing KRaft config; do not format storage):
```powershell
cd C:\kafka_2.13-4.4.0
.\bin\windows\kafka-server-start.bat .\config\server-new.properties
```

Terminal 2 — Stock Silver (consume Kafka directly):
```powershell
cd <PROJECT_ROOT>
.\.venv-stock\Scripts\Activate.ps1
$env:HADOOP_HOME='C:\hadoop'
$env:PATH="$env:HADOOP_HOME\bin;$env:PATH"
python Market_ticker\silver\stock_silver.py
```

Terminal 3 — Stock Producer:
```powershell
cd <PROJECT_ROOT>
.\.venv-stock\Scripts\Activate.ps1
python Market_ticker\stock_producer.py
```

Terminal 4 — News Bronze Delta:
```powershell
cd <PROJECT_ROOT>
.\.venv-news\Scripts\Activate.ps1
python news_bronze\spark_jobs\bronze_news_delta_sink.py
```

Terminal 5 — News Producer:
```powershell
cd <PROJECT_ROOT>\news_bronze
..\.venv-news\Scripts\Activate.ps1
$env:PYTHONPATH=(Get-Location).Path + ';' + (Split-Path (Get-Location).Path)
python producers\news\news_producer.py
```

Terminal 6 — News Silver:
```powershell
cd <PROJECT_ROOT>
.\.venv-news\Scripts\Activate.ps1
$env:FINTEL_NEWS_BRONZE_FORMAT='delta'
python silver_news\src\run_silver_pipeline.py
```

Terminal 7 — Gold V6:
```powershell
cd <PROJECT_ROOT>
.\.venv-gold\Scripts\Activate.ps1
python main_v6.py
```

Terminal 8 — Streamlit:
```powershell
cd <PROJECT_ROOT>
.\.venv-dashboard\Scripts\Activate.ps1
streamlit run dashboard\app.py --server.port 8501
```

PostgreSQL should be running as a Windows service or in its own terminal.

## Dependency guidance

The repository contains separate requirements for stock, news/Silver and dashboard. Create separate virtual environments. Use the root requirements for the Gold V6 environment because `main_v6.py` imports the existing Gold modules and Delta APIs. Do not combine incompatible Spark installations in one environment.

Example:
```powershell
python -m venv .venv-gold
.\.venv-gold\Scripts\Activate.ps1
python -m pip install --upgrade pip
pip install -r requirements.txt
```

Stock environment:
```powershell
python -m venv .venv-stock
.\.venv-stock\Scripts\Activate.ps1
pip install -r Market_ticker\requirements.txt
```

News/Silver environment:
```powershell
python -m venv .venv-news
.\.venv-news\Scripts\Activate.ps1
pip install -r requirements.txt
pip install -r silver_news\requirements.txt
```

Dashboard environment:
```powershell
python -m venv .venv-dashboard
.\.venv-dashboard\Scripts\Activate.ps1
pip install -r dashboard\req.txt
```

## Regression tests and validation boundary

Install pytest in the News/Silver environment if it is not already present, then run from the project root:

```powershell
python -m pytest news_bronze\tests\test_company_registry.py news_bronze\tests\test_company_filter.py silver_news\tests\test_company_alias_registry.py silver_news\tests\test_delta_ingestion.py
```

The repository source and regression tests have been updated, but the full runtime integration has not yet been executed here. Kafka, Hadoop winutils, Java, Spark/Delta, FinBERT model cache, PostgreSQL credentials and provider access must be available on the Windows machine. The 30-minute sustained simulation, 10+ uncached search benchmark, backlog clearance, late-event replay and outage recovery remain operational acceptance tests.
