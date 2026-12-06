"""FinTel V6 append-only News Bronze Delta sink.
Captures every Kafka record (including malformed/rejected payloads) plus broker metadata.
Run this instead of the legacy Parquet news consumer after migration is verified.
"""
from __future__ import annotations
import os, sys
from pathlib import Path
ROOT=Path(__file__).resolve().parents[2]
sys.path.insert(0,str(ROOT))
os.environ.setdefault('PYSPARK_PYTHON',sys.executable)
os.environ.setdefault('PYSPARK_DRIVER_PYTHON',sys.executable)
from pyspark.sql import SparkSession, functions as F
from delta import configure_spark_with_delta_pip
from config import settings

OUT=ROOT/'news_bronze'/'data'/'bronze'/'news_delta'
CKPT=ROOT/'news_bronze'/'data'/'checkpoints'/'news_bronze_delta_v6'

def ensure_change_data_feed(spark, schema):
    """Create/upgrade the Bronze Delta table with CDF enabled for incremental Silver reads."""
    from delta.tables import DeltaTable

    OUT.parent.mkdir(parents=True, exist_ok=True)
    if not OUT.exists():
        (spark.createDataFrame([], schema).write.format("delta")
            .option("delta.enableChangeDataFeed", "true")
            .mode("errorifexists").save(str(OUT)))
        print("[NEWS BRONZE V6] Created Delta table with Change Data Feed enabled.")
        return

    if not DeltaTable.isDeltaTable(spark, str(OUT)):
        raise RuntimeError(
            f"Bronze path exists but is not a Delta table; refusing to overwrite it: {OUT}"
        )

    detail = DeltaTable.forPath(spark, str(OUT)).detail().select("properties").first()
    properties = (detail["properties"] or {}) if detail else {}
    if str(properties.get("delta.enableChangeDataFeed", "false")).lower() != "true":
        table_path = str(OUT).replace("\\", "/")
        spark.sql(
            f"ALTER TABLE delta.`{table_path}` "
            "SET TBLPROPERTIES ('delta.enableChangeDataFeed' = 'true')"
        )
        print("[NEWS BRONZE V6] Enabled Change Data Feed on existing Delta table.")
    else:
        print("[NEWS BRONZE V6] Change Data Feed already enabled.")


def main():
    builder=(SparkSession.builder.appName('FinTel-V6-News-Bronze-Delta').master(settings.SPARK_MASTER_NEWS)
      .config('spark.sql.extensions','io.delta.sql.DeltaSparkSessionExtension')
      .config('spark.sql.catalog.spark_catalog','org.apache.spark.sql.delta.catalog.DeltaCatalog')
      .config('spark.sql.session.timeZone','UTC').config('spark.sql.shuffle.partitions','4'))
    spark=configure_spark_with_delta_pip(builder,
      extra_packages=['org.apache.spark:spark-sql-kafka-0-10_2.13:4.1.1']).getOrCreate(); spark.sparkContext.setLogLevel('WARN')
    stream=(spark.readStream.format('kafka').option('kafka.bootstrap.servers',settings.KAFKA_BOOTSTRAP_SERVERS)
      .option('subscribe',settings.NEWS_TOPIC).option('startingOffsets','earliest')
      .option('failOnDataLoss','false').option('maxOffsetsPerTrigger',5000).load())
    raw=stream.select(F.col('key').cast('string').alias('kafka_key'),F.col('value').cast('string').alias('raw_json'),
      'topic','partition','offset',F.col('timestamp').alias('kafka_ts'),
      F.current_timestamp().alias('bronze_ingested_at'))
    ensure_change_data_feed(spark, raw.schema)
    query=(raw.writeStream.format('delta').outputMode('append').option('path',str(OUT))
      .option('checkpointLocation',str(CKPT)).trigger(processingTime='2 seconds').start())
    print('[NEWS BRONZE V6] append-only Delta path:',OUT)
    print('[NEWS BRONZE V6] checkpoint:',CKPT)
    query.awaitTermination()
if __name__=='__main__': main()
