"""PostgreSQL serving helpers for V6 previews and finalized analytics."""
from __future__ import annotations
import os
from datetime import datetime, timezone

SCHEMA=os.getenv('FINTEL_PG_SCHEMA','fintel_gold')
_TABLES_READY = False
_TABLE_LOCK = __import__('threading').Lock()

def _connect():
    import psycopg
    return psycopg.connect(host=os.getenv('FINTEL_PG_HOST','localhost'), port=int(os.getenv('FINTEL_PG_PORT','5432')),
        dbname=os.getenv('FINTEL_PG_DB','fintel'), user=os.getenv('FINTEL_PG_USER','postgres'),
        password=os.getenv('FINTEL_PG_PASSWORD',''), connect_timeout=5)

def ensure_preview_tables():
    global _TABLES_READY
    if _TABLES_READY:
        return
    with _TABLE_LOCK:
        if _TABLES_READY:
            return
        with _connect() as c, c.cursor() as q:
            q.execute(f'''CREATE SCHEMA IF NOT EXISTS "{SCHEMA}"''')
            q.execute(f'''CREATE TABLE IF NOT EXISTS "{SCHEMA}".price_previews (
                symbol text PRIMARY KEY, company_name text, current_price double precision NOT NULL,
                change_percent double precision, source text, mode text DEFAULT 'live',
                event_time timestamptz, fetched_at timestamptz NOT NULL, status text DEFAULT 'PREVIEW')''')
            q.execute(f'''CREATE TABLE IF NOT EXISTS "{SCHEMA}".classified_news_previews (
                article_id text NOT NULL, symbol text NOT NULL, headline text, publisher text, url text,
                sentiment text, sentiment_score double precision, quality_score double precision,
                event_time timestamptz, classified_at timestamptz, status text DEFAULT 'PREVIEW',
                PRIMARY KEY(article_id,symbol))''')
            q.execute(f'''CREATE TABLE IF NOT EXISTS "{SCHEMA}".processed_price_serving (
                symbol text PRIMARY KEY, current_price double precision, event_time timestamptz,
                processed_at timestamptz, source text)''')
            q.execute(f'''CREATE TABLE IF NOT EXISTS "{SCHEMA}".gold_event_time_correlation_v6 (
                symbol text NOT NULL, window_start timestamptz NOT NULL, window_end timestamptz NOT NULL,
                price_first double precision, price_last double precision, price_high double precision,
                price_low double precision, tick_count bigint, article_count bigint,
                avg_sentiment double precision, latest_headline text, latest_news_time timestamptz,
                price_change_pct double precision, latest_sentiment_label text, alert_flag boolean,
                computed_at timestamptz, PRIMARY KEY(symbol,window_start))''')
            q.execute(f'''CREATE TABLE IF NOT EXISTS "{SCHEMA}".fintel_v6_audit (
                audit_id bigserial PRIMARY KEY, job_name text, batch_id text, status text,
                input_count bigint, output_count bigint, late_count bigint, duration_ms bigint,
                started_at timestamptz, completed_at timestamptz, error_message text)''')
        _TABLES_READY = True
def upsert_price_preview(event, company_name=None, mode='live'):
    ensure_preview_tables()
    now=datetime.now(timezone.utc)
    with _connect() as c, c.cursor() as q:
        q.execute(f'''INSERT INTO "{SCHEMA}".price_previews
            (symbol,company_name,current_price,change_percent,source,mode,event_time,fetched_at,status)
            VALUES (%s,%s,%s,%s,%s,%s,%s,%s,'PREVIEW')
            ON CONFLICT(symbol) DO UPDATE SET company_name=EXCLUDED.company_name,
            current_price=EXCLUDED.current_price,change_percent=EXCLUDED.change_percent,
            source=EXCLUDED.source,mode=EXCLUDED.mode,event_time=EXCLUDED.event_time,
            fetched_at=EXCLUDED.fetched_at,status='PREVIEW'
            WHERE EXCLUDED.fetched_at >= "{SCHEMA}".price_previews.fetched_at''',
            (event['symbol'],company_name,event['current_price'],event.get('change_percent'),event.get('source'),mode,
             event.get('timestamp') or event.get('event_time'),event.get('fetched_at') or now))
        q.execute(f'''INSERT INTO "{SCHEMA}".processed_price_serving(symbol,current_price,event_time,processed_at,source)
            VALUES (%s,%s,%s,%s,%s) ON CONFLICT(symbol) DO UPDATE SET current_price=EXCLUDED.current_price,
            event_time=EXCLUDED.event_time,processed_at=EXCLUDED.processed_at,source=EXCLUDED.source''',
            (event['symbol'],event['current_price'],event.get('timestamp') or event.get('event_time'),now,event.get('source')))

def upsert_classified_news_preview(row):
    ensure_preview_tables()
    with _connect() as c, c.cursor() as q:
        q.execute(f'''INSERT INTO "{SCHEMA}".classified_news_previews
            (article_id,symbol,headline,publisher,url,sentiment,sentiment_score,quality_score,event_time,classified_at,status)
            VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,'PREVIEW') ON CONFLICT(article_id,symbol) DO UPDATE SET
            sentiment=EXCLUDED.sentiment,sentiment_score=EXCLUDED.sentiment_score,
            classified_at=EXCLUDED.classified_at,status='PREVIEW' ''',
            (row.get('article_id'),row.get('symbol'),row.get('headline'),row.get('publisher'),row.get('url'),
             row.get('sentiment'),row.get('sentiment_score'),row.get('quality_score'),row.get('event_time'),row.get('classified_at') or datetime.now(timezone.utc)))

def upsert_gold_v6_rows(rows):
    ensure_preview_tables()
    if not rows: return 0
    with _connect() as c, c.cursor() as q:
        q.executemany(f'''INSERT INTO "{SCHEMA}".gold_event_time_correlation_v6
            (symbol,window_start,window_end,price_first,price_last,price_high,price_low,tick_count,
             article_count,avg_sentiment,latest_headline,latest_news_time,price_change_pct,latest_sentiment_label,alert_flag,computed_at)
            VALUES (%(symbol)s,%(window_start)s,%(window_end)s,%(price_first)s,%(price_last)s,
             %(price_high)s,%(price_low)s,%(tick_count)s,%(article_count)s,%(avg_sentiment)s,
             %(latest_headline)s,%(latest_news_time)s,%(price_change_pct)s,%(latest_sentiment_label)s,%(alert_flag)s,%(computed_at)s)
            ON CONFLICT(symbol,window_start) DO UPDATE SET
             window_end=EXCLUDED.window_end,price_first=EXCLUDED.price_first,price_last=EXCLUDED.price_last,
             price_high=EXCLUDED.price_high,price_low=EXCLUDED.price_low,tick_count=EXCLUDED.tick_count,
             article_count=EXCLUDED.article_count,avg_sentiment=EXCLUDED.avg_sentiment,
             latest_headline=EXCLUDED.latest_headline,latest_news_time=EXCLUDED.latest_news_time,
             price_change_pct=EXCLUDED.price_change_pct,latest_sentiment_label=EXCLUDED.latest_sentiment_label,
             alert_flag=EXCLUDED.alert_flag,computed_at=EXCLUDED.computed_at''', rows)
    return len(rows)

def write_v6_audit(job_name,batch_id,status,input_count,output_count,late_count,duration_ms,started_at,error=None):
    try:
        ensure_preview_tables()
        with _connect() as c,c.cursor() as q:
            q.execute(f'''INSERT INTO "{SCHEMA}".fintel_v6_audit
                (job_name,batch_id,status,input_count,output_count,late_count,duration_ms,started_at,completed_at,error_message)
                VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)''',
                (job_name,str(batch_id),status,input_count,output_count,late_count,duration_ms,started_at,
                 datetime.now(timezone.utc),str(error)[:4000] if error else None))
    except Exception as exc:
        print(f'[V6 AUDIT WARNING] {exc}')


def upsert_classified_news_previews(rows):
    ensure_preview_tables()
    if not rows:
        return 0
    query = f"""INSERT INTO "{SCHEMA}".classified_news_previews
      (article_id,symbol,headline,publisher,url,sentiment,sentiment_score,quality_score,event_time,classified_at,status)
      VALUES (%(article_id)s,%(symbol)s,%(headline)s,%(publisher)s,%(url)s,%(sentiment)s,%(sentiment_score)s,
      %(quality_score)s,%(event_time)s,%(classified_at)s,'PREVIEW')
      ON CONFLICT(article_id,symbol) DO UPDATE SET sentiment=EXCLUDED.sentiment,
      sentiment_score=EXCLUDED.sentiment_score,classified_at=EXCLUDED.classified_at,status='PREVIEW'"""
    with _connect() as c, c.cursor() as q:
        q.executemany(query, rows)
    return len(rows)
