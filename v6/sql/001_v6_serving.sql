-- Additive V6 serving migration. Does not drop or alter existing Gold tables.
CREATE SCHEMA IF NOT EXISTS fintel_gold;
CREATE TABLE IF NOT EXISTS fintel_gold.price_previews (
  symbol text PRIMARY KEY, company_name text, current_price double precision NOT NULL,
  change_percent double precision, source text, mode text DEFAULT 'live',
  event_time timestamptz, fetched_at timestamptz NOT NULL, status text DEFAULT 'PREVIEW'
);
CREATE TABLE IF NOT EXISTS fintel_gold.classified_news_previews (
  article_id text NOT NULL, symbol text NOT NULL, headline text, publisher text, url text,
  sentiment text, sentiment_score double precision, quality_score double precision,
  event_time timestamptz, classified_at timestamptz, status text DEFAULT 'PREVIEW',
  PRIMARY KEY(article_id,symbol)
);
CREATE TABLE IF NOT EXISTS fintel_gold.processed_price_serving (
  symbol text PRIMARY KEY, current_price double precision, event_time timestamptz,
  processed_at timestamptz, source text
);
CREATE TABLE IF NOT EXISTS fintel_gold.gold_event_time_correlation_v6 (
  symbol text NOT NULL, window_start timestamptz NOT NULL, window_end timestamptz NOT NULL,
  price_first double precision, price_last double precision, price_high double precision,
  price_low double precision, tick_count bigint, article_count bigint,
  avg_sentiment double precision, latest_headline text, latest_news_time timestamptz,
  price_change_pct double precision, latest_sentiment_label text, alert_flag boolean,
  computed_at timestamptz, PRIMARY KEY(symbol,window_start)
);
CREATE TABLE IF NOT EXISTS fintel_gold.fintel_v6_audit (
  audit_id bigserial PRIMARY KEY, job_name text, batch_id text, status text,
  input_count bigint, output_count bigint, late_count bigint, duration_ms bigint,
  started_at timestamptz, completed_at timestamptz, error_message text
);

ALTER TABLE fintel_gold.gold_event_time_correlation_v6 ADD COLUMN IF NOT EXISTS price_change_pct double precision;
ALTER TABLE fintel_gold.gold_event_time_correlation_v6 ADD COLUMN IF NOT EXISTS latest_sentiment_label text;
ALTER TABLE fintel_gold.gold_event_time_correlation_v6 ADD COLUMN IF NOT EXISTS alert_flag boolean;
