# FinTel V6 integrated run guide

## V6 implementation included in this package

- Nifty 50 always-on security registry and temporary search subscriptions.
- Live stock providers with fallbacks and a durable JSONL outbox.
- GBM simulation mode (`FINTEL_PRICE_MODE=simulation`) at a 100 ms target per active symbol, initialized from provider snapshots / previous close.
- Stock Silver consumes Kafka `stock-prices` directly and writes Silver Delta. There is no Stock Bronze.
- News producer retains its disk buffer/outbox and processes the immediate-search queue.
- Append-only News Bronze Delta sink (`news_bronze/spark_jobs/bronze_news_delta_sink.py`).
- News Silver can read News Bronze Delta (`FINTEL_NEWS_BRONZE_FORMAT=delta`).
- Gold V6 launcher (`main_v6.py`) uses same-symbol, same-event-time-window stream-stream correlation, 5-minute windows, 1-minute slide and 10-minute watermark.
- Gold V6 Delta output and additive PostgreSQL serving tables.
- Dashboard company search activates a subscription and queues immediate news; price and classified-news previews are served separately from finalized Gold.

## Important operating notes

1. Extract this project into a new folder; do not overwrite the original project.
2. Copy `.env.v6.example` to `.env` and fill API / PostgreSQL credentials.
3. Keep Kafka data directories, existing Delta outputs and checkpoints. Do not format Kafka storage or delete checkpoints.
4. Run the News Bronze Delta sink instead of the legacy Parquet News Bronze consumer for the V6 path.
5. Start News Silver with `FINTEL_NEWS_BRONZE_FORMAT=delta`.
6. Start Gold with `python main_v6.py`, not `main_v4.py`.
7. The dashboard's search resolves symbols already present in `Market_ticker/security_master.csv`. For companies outside the registry, add a verified NSE listing to the CSV before searching.
8. `FINTEL_PRICE_MODE=live` uses upstream provider refresh intervals. `simulation` first needs a successful baseline fetch for each active symbol; the GBM publisher then emits simulated ticks. Simulation is not live market data.
9. Preview tables are created additively by Gold V6. The existing Gold schema must already pass the project's PostgreSQL connection/schema check.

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

## Validation boundary

The package has static syntax / configuration checks only. Runtime integration requires your Windows machine, Kafka broker, Hadoop winutils, Java, PostgreSQL credentials, API keys, and model cache. The 30-minute sustained simulation, 10+ uncached search benchmark, late-event replay, outage recovery, and live-provider acceptance targets remain operational tests to run on your machine.
