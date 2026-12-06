"""FinTel V6 Gold launcher: event-time news/price correlation + Delta/PostgreSQL serving."""
from __future__ import annotations
import logging, os, sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent
os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)
os.environ.setdefault("SPARK_LOCAL_IP", "127.0.0.1")
os.environ.setdefault("SPARK_LOCAL_HOSTNAME", "localhost")
if os.name == "nt" and Path(r"C:\hadoop").exists():
    os.environ.setdefault("HADOOP_HOME", r"C:\hadoop")
    os.environ.setdefault("hadoop.home.dir", r"C:\hadoop")

from delta import configure_spark_with_delta_pip
from pyspark.sql import SparkSession
from config import settings
from config.database import test_connection
from gold.gold_job_v6 import start_gold_v6
from gold.news_normalizer import NewsSilverNormalizer
from v6.serving import ensure_preview_tables

def main():
    log_dir = ROOT / "logs"
    log_dir.mkdir(parents=True, exist_ok=True)
    logging.basicConfig(level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s %(message)s",
        handlers=[logging.StreamHandler(sys.stdout),
                  logging.FileHandler(log_dir / "gold_v6.log", encoding="utf-8")])
    print("\\n========== FINTEL GOLD V6 STARTING ==========\\n")
    if not settings.PG_ENABLED:
        raise RuntimeError("Set FINTEL_PG_ENABLED=1 in the project-root .env")
    if not test_connection():
        raise RuntimeError("Existing Gold PostgreSQL schema validation failed")
    ensure_preview_tables()
    builder = (SparkSession.builder.appName("FinTel-Gold-V6")
        .master(settings.SPARK_MASTER)
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.driver.memory", settings.SPARK_DRIVER_MEMORY)
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.driver.host", "127.0.0.1")
        .config("spark.driver.bindAddress", "127.0.0.1")
        .config("spark.network.timeout", "120s")
        .config("spark.executor.heartbeatInterval", "30s"))
    spark = configure_spark_with_delta_pip(builder).getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    normalizer = NewsSilverNormalizer()
    queries = []
    try:
        normalizer.scan_once()
        normalizer.start()
        queries = start_gold_v6(spark)
        print("[GOLD V6] Event-time same-symbol/same-window join is active.")
        print("[GOLD V6] Stock Silver is read directly from its Delta output.")
        print("[GOLD V6] News Silver is read from the normalized Silver inbox.")
        print("[GOLD V6] Press Ctrl+C to stop.")
        spark.streams.awaitAnyTermination()
    except KeyboardInterrupt:
        print("\\n[GOLD V6] Shutdown requested.")
    finally:
        for query in queries:
            try:
                if query.isActive: query.stop()
            except Exception as exc:
                print("[GOLD V6] Query stop warning:", exc)
        normalizer.stop()
        spark.stop()
        print("[GOLD V6] Stopped.")

if __name__ == "__main__":
    main()
