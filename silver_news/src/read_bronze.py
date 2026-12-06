import os
import sys
from pathlib import Path
from datetime import timezone

import pyarrow.parquet as pq
import json
import os

# --------------------------------------------------
# 1. PYTHON ENVIRONMENT
# --------------------------------------------------

os.environ["PYSPARK_PYTHON"] = sys.executable
os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable

from pyspark.sql.functions import col, from_json
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    IntegerType,
    LongType,
    TimestampType
)

from checkpoint_manager import load_processed_files


# --------------------------------------------------
# 2. PROJECT PATHS
# --------------------------------------------------

PROJECT_ROOT = Path(__file__).resolve().parents[2]

BRONZE_PATH = (PROJECT_ROOT / "news_bronze" / "shared_data" / "bronze" / "new_news_update")
BRONZE_DELTA_PATH = PROJECT_ROOT / "news_bronze" / "data" / "bronze" / "news_delta"
USE_DELTA_BRONZE = os.getenv("FINTEL_NEWS_BRONZE_FORMAT", "delta").lower() == "delta"
DELTA_VERSION_STATE = PROJECT_ROOT / "silver_news" / "data" / "processed" / "news_bronze_delta_version.json"


# --------------------------------------------------
# 3. SCHEMAS
# --------------------------------------------------

bronze_schema = StructType([
    StructField("kafka_key", StringType(), True),
    StructField("raw_json", StringType(), True),
    StructField("topic", StringType(), True),
    StructField("partition", IntegerType(), True),
    StructField("offset", LongType(), True),
    StructField("kafka_ts", TimestampType(), True),
    StructField("bronze_file", StringType(), True)
])

article_schema = StructType([
    StructField("article_id", StringType(), True),
    StructField("published_at", StringType(), True),
    StructField("source", StringType(), True),
    StructField("headline", StringType(), True),
    StructField("full_text", StringType(), True),
    StructField("description", StringType(), True),
    StructField("url", StringType(), True),
    StructField("ingested_at", StringType(), True)
])


# --------------------------------------------------
# 4. DISCOVER NEW BRONZE FILES
# --------------------------------------------------

def discover_new_files(spark=None):
    if USE_DELTA_BRONZE:
        if not BRONZE_DELTA_PATH.exists():
            raise FileNotFoundError(f"News Bronze Delta table not found: {BRONZE_DELTA_PATH}")
        from delta.tables import DeltaTable
        history = DeltaTable.forPath(spark, str(BRONZE_DELTA_PATH)).history(1).select("version").first()
        version = int(history["version"]) if history else -1
        state = {}
        if DELTA_VERSION_STATE.exists():
            try: state=json.loads(DELTA_VERSION_STATE.read_text(encoding="utf-8"))
            except Exception: state={}
        if version <= int(state.get("last_committed_version", -1)):
            print(f"[SILVER NEWS] No new Bronze Delta version (latest={version}).")
            return []
        return [Path(f"delta_version_{version}")]
    if not BRONZE_PATH.exists():
        raise FileNotFoundError(f"Bronze folder not found: {BRONZE_PATH}")
    all_files=sorted(BRONZE_PATH.glob("*.parquet")); processed_files=load_processed_files()
    return [file for file in all_files if file.name not in processed_files]


# --------------------------------------------------
# 5. READ AND PARSE NEW BRONZE FILES
# --------------------------------------------------

def read_new_bronze(spark):
    new_files = discover_new_files(spark if USE_DELTA_BRONZE else None)
    if not new_files:
        print("\nNo new Bronze records found.")
        return None, []
    if USE_DELTA_BRONZE:
        from pyspark.sql.functions import col, from_json, coalesce, lit
        raw = read_delta_commit(spark, new_files[0])
        if raw is None:
            return None, new_files
        article_schema_local = article_schema
        parsed = raw.withColumn("article", from_json(col("raw_json"), article_schema_local))
        news_df = parsed.select(
            lit(new_files[0].name).alias("bronze_file"), col("kafka_key"), col("topic"),
            col("partition"), col("offset"), col("kafka_ts"), col("raw_json"),
            col("article").isNull().alias("json_parse_failed"),
            col("article.article_id").alias("article_id"), col("article.published_at").alias("published_at"),
            col("article.source").alias("source"), col("article.headline").alias("headline"),
            coalesce(col("article.full_text"), col("article.description")).alias("full_text"),
            col("article.url").alias("url"), col("article.ingested_at").alias("ingested_at")
        )
        count = news_df.count()
        print(f"[SILVER NEWS] Reading new Bronze Delta commit records: {count} rows")
        return news_df, new_files

    records=[]
    for parquet_file in new_files:
        arrow_table=pq.read_table(parquet_file)
        file_records=arrow_table.to_pylist()
        for record in file_records:
            record["bronze_file"]=parquet_file.name
            timestamp=record.get("kafka_ts")
            if timestamp is not None and timestamp.tzinfo is not None:
                record["kafka_ts"]=timestamp.astimezone(timezone.utc).replace(tzinfo=None)
        records.extend(file_records)
    if not records: return None,new_files
    bronze_df=spark.createDataFrame(records,schema=bronze_schema)
    parsed_df=bronze_df.withColumn("article",from_json(col("raw_json"),article_schema))
    news_df=parsed_df.select(col("bronze_file"),col("kafka_key"),col("topic"),col("partition"),col("offset"),col("kafka_ts"),col("raw_json"),
      col("article").isNull().alias("json_parse_failed"),col("article.article_id").alias("article_id"),col("article.published_at").alias("published_at"),
      col("article.source").alias("source"),col("article.headline").alias("headline"),col("article.full_text").alias("full_text"),col("article.url").alias("url"),col("article.ingested_at").alias("ingested_at"))
    return news_df,new_files


def load_delta_last_committed_version():
    if not DELTA_VERSION_STATE.exists():
        return -1
    try:
        state = json.loads(DELTA_VERSION_STATE.read_text(encoding="utf-8"))
        return int(state.get("last_committed_version", -1))
    except Exception:
        return -1


def read_delta_commit(spark, marker):
    """Read only appended rows since the last committed Bronze Delta version.

    Delta Change Data Feed avoids scanning the whole current and previous table
    snapshots on every Silver polling cycle. A one-time snapshot-diff fallback is
    retained for tables whose historical versions predate CDF enablement.
    """
    try:
        latest_version = int(str(marker).rsplit("_", 1)[-1])
    except (TypeError, ValueError):
        raise ValueError(f"Invalid Delta version marker: {marker}")

    previous_version = load_delta_last_committed_version()
    if previous_version >= latest_version:
        return None

    current = (
        spark.read.format("delta")
        .option("versionAsOf", latest_version)
        .load(str(BRONZE_DELTA_PATH))
    )
    if previous_version < 0:
        # First run: process the existing table once, then use CDF thereafter.
        return current

    try:
        changes = (
            spark.read.format("delta")
            .option("readChangeFeed", "true")
            .option("startingVersion", previous_version + 1)
            .option("endingVersion", latest_version)
            .load(str(BRONZE_DELTA_PATH))
        )
        return (
            changes
            .filter(col("_change_type") == "insert")
            .drop("_change_type", "_commit_version", "_commit_timestamp")
        )
    except Exception as exc:
        message = str(exc).lower()
        cdf_not_available = any(
            token in message
            for token in (
                "change data feed",
                "changedatafeed",
                "change_data_feed",
                "cdf is not enabled",
                "cdf_not_enabled",
            )
        )
        if not cdf_not_available:
            raise

        print(
            "[SILVER NEWS][DELTA] CDF is unavailable for an older version range; "
            "using a one-time snapshot difference to advance the checkpoint."
        )
        prior = (
            spark.read.format("delta")
            .option("versionAsOf", previous_version)
            .load(str(BRONZE_DELTA_PATH))
        )
        return current.exceptAll(prior)
