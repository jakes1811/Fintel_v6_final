"""FinTel V6 Gold: genuine event-time, same-symbol, same-5-minute-window stream join.
No indefinite carry-forward/as-of news lookup is used in this job.
"""
from __future__ import annotations
import time
from datetime import datetime, timezone
from pathlib import Path
from pyspark.sql import functions as F
from pyspark.sql.types import *
from delta import configure_spark_with_delta_pip
from config import settings
from gold.gold_job_v4 import (NEWS_SCHEMA, _build_stock_events, _build_news_events,
    _build_stock_windows, _stock_metrics_output, _process_stock_batch, _process_news_batch)
from v6.serving import upsert_gold_v6_rows, write_v6_audit

ROOT=Path(__file__).resolve().parents[1]
GOLD_DELTA=ROOT/'data'/'gold'/'v6_event_time_correlation'
STOCK_METRICS_DELTA=ROOT/'data'/'gold'/'v6_stock_metrics'
NEWS_SENTIMENT_DELTA=ROOT/'data'/'gold'/'v6_news_sentiment'
CHECKPOINT=ROOT/'data'/'checkpoints'/'gold_v6'/'event_time_join'

def _write_joined_batch(df,batch_id):
    started=datetime.now(timezone.utc); t=time.perf_counter(); cached=df.persist()
    try:
        rows=[r.asDict(recursive=True) for r in cached.collect()]
        if rows:
            # Idempotent Delta transaction keyed by this streaming query + batch id.
            cached.write.format('delta').mode('append').option('txnAppId','fintel-v6-event-time-join').option('txnVersion',int(batch_id)).save(str(GOLD_DELTA))
            upsert_gold_v6_rows(rows)
        write_v6_audit('gold_v6_event_time_join',batch_id,'SUCCESS',len(rows),len(rows),0,int((time.perf_counter()-t)*1000),started)
        print(f'[GOLD V6] batch={batch_id} matched_windows={len(rows)}')
    except Exception as exc:
        write_v6_audit('gold_v6_event_time_join',batch_id,'FAILED',0,0,0,int((time.perf_counter()-t)*1000),started,exc)
        raise
    finally: cached.unpersist()

def _write_delta_then_process(df, batch_id, delta_path, txn_app_id, processor, job_name):
    """Idempotently persist each finalized Gold micro-batch to Delta and PostgreSQL."""
    delta_path.mkdir(parents=True, exist_ok=True)
    (df.write.format("delta").mode("append")
       .option("txnAppId", txn_app_id)
       .option("txnVersion", int(batch_id))
       .save(str(delta_path)))
    processor(df, batch_id, job_name)


def start_gold_v6(spark):
    ticks=(spark.readStream.format('delta').option('maxFilesPerTrigger',settings.GOLD_V4_MAX_FILES_PER_TRIGGER).load(str(settings.SILVER_TICKS_PATH)))
    news=(spark.readStream.schema(NEWS_SCHEMA).format('parquet').option('maxFilesPerTrigger',settings.GOLD_V4_MAX_FILES_PER_TRIGGER).load(str(settings.GOLD_V4_NEWS_INPUT_PATH)))
    stock_events=_build_stock_events(ticks)
    news_events=_build_news_events(news)
    window_duration=os.getenv('FINTEL_WINDOW_DURATION','5 minutes')
    slide_duration=os.getenv('FINTEL_SLIDE_DURATION','1 minute')
    watermark=os.getenv('FINTEL_WATERMARK','10 minutes')
    stock_windows=_build_stock_windows(stock_events)
    stock_metrics=_stock_metrics_output(stock_windows)
    sw=(stock_events.withWatermark('event_time',watermark).groupBy('symbol',F.window('event_time',window_duration,slide_duration).alias('w'))
       .agg(F.min_by('price','event_time').alias('price_first'),F.max_by('price','event_time').alias('price_last'),
        F.max('price').alias('price_high'),F.min('price').alias('price_low'),F.count('*').cast('long').alias('tick_count')))
    nw=(news_events.withWatermark('event_time',watermark).groupBy('symbol',F.window('event_time',window_duration,slide_duration).alias('w'))
       .agg(F.countDistinct('article_id').cast('long').alias('article_count'),F.avg('sentiment_score').alias('avg_sentiment'),
        F.max_by('headline','event_time').alias('latest_headline'),F.max('event_time').alias('latest_news_time')))
    # Both sides are watermarked and constrained to the exact same symbol and
    # overlapping event-time window; no stale news is carried into later windows.
    joined=(sw.alias('s').join(nw.alias('n'),
       (F.col('s.symbol')==F.col('n.symbol')) &
       (F.col('s.w.start')==F.col('n.w.start')) &
       (F.col('s.w.end')==F.col('n.w.end')),'inner')
       .select(F.col('s.symbol').alias('symbol'),F.col('s.w.start').alias('window_start'),F.col('s.w.end').alias('window_end'),
        'price_first','price_last','price_high','price_low','tick_count','article_count','avg_sentiment','latest_headline','latest_news_time',
        F.when(F.col('price_first') != 0, ((F.col('price_last')-F.col('price_first'))/F.col('price_first'))*100.0).alias('price_change_pct'),
        F.when(F.col('avg_sentiment') > 0.15, F.lit('positive')).when(F.col('avg_sentiment') < -0.15, F.lit('negative')).otherwise(F.lit('neutral')).alias('latest_sentiment_label'),
        F.when((F.col('avg_sentiment') < -0.4) & (F.col('price_first') != 0) & (((F.col('price_last')-F.col('price_first'))/F.col('price_first'))*100.0 < -0.5), F.lit(True)).otherwise(F.lit(False)).alias('alert_flag'),
        F.current_timestamp().alias('computed_at')))
    CHECKPOINT.mkdir(parents=True,exist_ok=True); GOLD_DELTA.parent.mkdir(parents=True,exist_ok=True)
    metrics_query=(stock_metrics.writeStream.queryName('fintel-gold-v6-stock-metrics').outputMode('append')
       .foreachBatch(lambda df,bid: _write_delta_then_process(df,bid,STOCK_METRICS_DELTA,'fintel-v6-stock-metrics',_process_stock_batch,'gold-v6-stock-metrics'))
       .option('checkpointLocation',str(CHECKPOINT.parent/'stock_metrics')).trigger(processingTime=os.getenv('FINTEL_GOLD_TRIGGER','10 seconds')).start())
    news_output=news_events.withColumn('processed_at',F.current_timestamp()).select(
       'article_id','symbol','headline','source','url','published_at','event_time','sentiment','sentiment_score',
       'positive_score','negative_score','neutral_score','processed_at')
    news_query=(news_output.writeStream.queryName('fintel-gold-v6-news-sentiment').outputMode('append')
       .foreachBatch(lambda df,bid: _write_delta_then_process(df,bid,NEWS_SENTIMENT_DELTA,'fintel-v6-news-sentiment',_process_news_batch,'gold-v6-news-sentiment'))
       .option('checkpointLocation',str(CHECKPOINT.parent/'news_sentiment')).trigger(processingTime=os.getenv('FINTEL_GOLD_TRIGGER','10 seconds')).start())
    q=(joined.writeStream.queryName('fintel-gold-v6-event-time-correlation').outputMode('append')
       .foreachBatch(_write_joined_batch).option('checkpointLocation',str(CHECKPOINT))
       .trigger(processingTime=os.getenv('FINTEL_GOLD_TRIGGER','10 seconds')).start())
    print('[GOLD V6] genuine event-time join active')
    print('[GOLD V6] Window:',window_duration,'Slide:',slide_duration,'Watermark:',watermark)
    print('[GOLD V6] Gold Delta:',GOLD_DELTA)
    return [metrics_query, news_query, q]

import os
