"""Local FinTel V6 preflight; checks files/config without starting services."""
from __future__ import annotations
import csv, importlib.util, os, sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
REQUIRED = [
    "pyspark", "delta", "kafka", "requests", "dotenv", "psycopg",
]

def main():
    print("FinTel V6 preflight")
    print("Python:", sys.version.split()[0])
    missing = [name for name in REQUIRED if importlib.util.find_spec(name) is None]
    if missing:
        print("Missing packages:", ", ".join(missing))
    else:
        print("Required Python packages: present")
    registry = ROOT / "Market_ticker" / "security_master.csv"
    with registry.open(encoding="utf-8-sig", newline="") as f:
        rows = list(csv.DictReader(f))
    nifty = [r for r in rows if str(r.get("is_nifty50", "")).lower() in {"true","1","yes","y"}]
    print(f"Security registry: {len(rows)} entries; {len(nifty)} Nifty 50 flags")
    for rel in [
        "Market_ticker/stock_producer.py",
        "Market_ticker/silver/stock_silver.py",
        "news_bronze/spark_jobs/bronze_news_delta_sink.py",
        "silver_news/src/run_silver_pipeline.py",
        "main_v6.py",
        "dashboard/app.py",
    ]:
        print(("OK      " if (ROOT / rel).exists() else "MISSING "), rel)
    env_path = ROOT / ".env"
    print(".env:", "present" if env_path.exists() else "not found (copy .env.v6.example to .env)")
    print("Kafka / PostgreSQL reachability is not tested by this preflight.")
    return 1 if missing else 0

if __name__ == "__main__":
    raise SystemExit(main())
