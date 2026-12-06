"""FinTel Gold V4 Streamlit dashboard.

Independent implementation of the existing FinTel PostgreSQL dashboard.
Run from either the project root or dashboard directory:
    streamlit run dashboard/stream.py
"""

from __future__ import annotations

import html
import os
from datetime import datetime
from pathlib import Path
from zoneinfo import ZoneInfo

import pandas as pd
import plotly.graph_objects as go
import streamlit as st
from dotenv import load_dotenv
from plotly.subplots import make_subplots

try:
    import psycopg
except ImportError:
    psycopg = None


IST = ZoneInfo("Asia/Kolkata")
UTC = ZoneInfo("UTC")
NAVY = "#163659"
BLUE = "#235C96"
GREEN = "#16805D"
RED = "#C44444"
AMBER = "#A47725"
GRAY = "#64748B"
COLORS = {"positive": GREEN, "negative": RED, "neutral": AMBER}

st.set_page_config(
    page_title="FinTel | Gold V4 Market Intelligence",
    page_icon="📈",
    layout="wide",
    initial_sidebar_state="collapsed",
)

ROOT = Path(__file__).resolve().parent.parent
ENV_PATH = ROOT / ".env"
load_dotenv(ENV_PATH)


def env(key: str, default: str = "") -> str:
    return os.getenv(key) or default


PG_HOST = env("FINTEL_PG_HOST", "localhost")
PG_PORT = int(env("FINTEL_PG_PORT", "5432") or 5432)
PG_DB = env("FINTEL_PG_DB", "Fintel_new")
PG_USER = env("FINTEL_PG_USER", "postgres")
PG_PASSWORD = env("FINTEL_PG_PASSWORD", "")
PG_SCHEMA = env("FINTEL_PG_SCHEMA", "fintel_gold")

if not PG_SCHEMA.replace("_", "").isalnum():
    raise ValueError("FINTEL_PG_SCHEMA contains unsupported characters.")


def quote_identifier(value: str) -> str:
    if not value.replace("_", "").replace("-", "").isalnum():
        raise ValueError("Unsupported SQL identifier.")
    return '"' + value.replace('"', '""') + '"'


def table(name: str) -> str:
    return f"{quote_identifier(PG_SCHEMA)}.{quote_identifier(name)}"


def get_connection():
    if psycopg is None:
        raise RuntimeError("psycopg is not installed. Install psycopg[binary]>=3.2,<4")
    if not PG_PASSWORD:
        raise RuntimeError("FINTEL_PG_PASSWORD is missing from the project-root .env")
    return psycopg.connect(
        host=PG_HOST,
        port=PG_PORT,
        dbname=PG_DB,
        user=PG_USER,
        password=PG_PASSWORD,
        connect_timeout=8,
        options="-c timezone=UTC",
    )


def query(sql: str, params: tuple = ()) -> pd.DataFrame:
    with get_connection() as conn:
        with conn.cursor() as cur:
            cur.execute(sql, params)
            if cur.description is None:
                return pd.DataFrame()
            return pd.DataFrame(cur.fetchall(), columns=[d.name for d in cur.description])


def to_ist(value):
    if pd.isna(value):
        return pd.NaT
    timestamp = pd.Timestamp(value)
    if timestamp.tzinfo is None:
        timestamp = timestamp.tz_localize(UTC)
    return timestamp.tz_convert(IST)


def fmt_time(value):
    if pd.isna(value):
        return "—"
    timestamp = pd.Timestamp(value)
    if timestamp.tzinfo is None:
        timestamp = timestamp.tz_localize(UTC).tz_convert(IST)
    else:
        timestamp = timestamp.tz_convert(IST)
    return timestamp.strftime("%d %b %Y, %H:%M:%S") + " IST"


def fmt_number(value, prefix="", digits=2, suffix=""):
    if pd.isna(value):
        return "—"
    try:
        return f"{prefix}{float(value):,.{digits}f}{suffix}"
    except (TypeError, ValueError):
        return "—"


def signed(value):
    if pd.isna(value):
        return "—"
    try:
        return f"{float(value):+.2f}%"
    except (TypeError, ValueError):
        return "—"


def kpis(items):
    cols = st.columns(len(items))
    for col, (label, value, note) in zip(cols, items):
        col.markdown(
            f'''<div style="background:white;border:1px solid #DCE5EF;border-radius:10px;padding:12px 14px;min-height:96px;
            box-shadow:0 3px 12px rgba(23,36,58,.035)">
            <div style="font-size:10px;font-weight:800;color:#7C8CA3;letter-spacing:.5px">{html.escape(label)}</div>
            <div style="font-family:'Segoe UI',sans-serif;font-size:25px;font-weight:800;color:#17263B;margin-top:6px">{html.escape(str(value))}</div>
            <div style="font-size:10px;color:#94A3B8;margin-top:3px">{html.escape(note)}</div></div>''',
            unsafe_allow_html=True,
        )


st.markdown("""
<style>
html, body, [class*="css"] { font-family: "Segoe UI", Arial, sans-serif; }
.stApp { background:#F4F7FB; }
[data-testid="stHeader"] { background:transparent; }
.block-container { max-width:1600px; padding-top:1rem; padding-bottom:1rem; }
[data-testid="stMetric"] { background:white; border:1px solid #DCE5EF; border-radius:10px; }
[data-testid="stDataFrame"] { border:1px solid #E1E7F0; border-radius:8px; }
div[data-testid="stVerticalBlockBorderWrapper"] { background:white; border-radius:10px; }
.ft-header {height:74px;background:linear-gradient(118deg,#102A43,#1A6682);border-radius:12px;padding:14px 20px;color:white;margin-bottom:10px;}
.ft-brand {font-size:27px;font-weight:800;letter-spacing:-.5px}.ft-sub {font-size:11px;color:#BED5E5;font-weight:700;letter-spacing:.5px;margin-top:5px}
.news-item {padding:9px 0;border-bottom:1px solid #EDF2F7}.news-item:last-child{border-bottom:none}.news-head{font-size:13px;font-weight:700;line-height:1.45}.news-meta{font-size:10.5px;color:#7C8CA3;margin-top:4px}
.panel-title{font-size:16px;font-weight:800;color:#17263B}.panel-sub{font-size:11px;color:#7C8CA3;margin-bottom:8px}
</style>
""", unsafe_allow_html=True)


# -----------------------------------------------------------------------------
# Targeted PostgreSQL reads
# -----------------------------------------------------------------------------
def available_companies():
    return query(f"""
        SELECT symbol FROM {table('gold_stock_metrics')}
        WHERE symbol IS NOT NULL
        UNION
        SELECT symbol FROM {table('gold_news_sentiment')}
        WHERE symbol IS NOT NULL
        UNION
        SELECT symbol FROM {table('gold_sentiment_price')}
        WHERE symbol IS NOT NULL
        ORDER BY symbol
    """).symbol.dropna().astype(str).str.upper().unique().tolist()


def latest_prices():
    return query(f"""
        SELECT DISTINCT ON (symbol)
               symbol, window_start, window_end, price_last, price_change_pct,
               day_change_pct, tick_count, computed_at
        FROM {table('gold_stock_metrics')}
        WHERE window_end <= NOW()
        ORDER BY symbol, window_end DESC, computed_at DESC
    """)


def latest_news(limit=500):
    return query(f"""
        SELECT article_id, symbol, headline, source, url, published_at,
               event_time, processed_at, sentiment, sentiment_score,
               positive_score, negative_score, neutral_score
        FROM {table('gold_news_sentiment')}
        ORDER BY COALESCE(processed_at, event_time, published_at) DESC NULLS LAST
        LIMIT %s
    """, (limit,))


def company_news(symbol: str, limit=30):
    return query(f"""
        SELECT article_id, symbol, headline, source, url, published_at,
               event_time, processed_at, sentiment, sentiment_score
        FROM {table('gold_news_sentiment')}
        WHERE symbol = %s
        ORDER BY COALESCE(processed_at, event_time, published_at) DESC NULLS LAST
        LIMIT %s
    """, (symbol, limit))


def stock_history(symbol: str, start, end):
    return query(f"""
        SELECT symbol, window_start, window_end, price_last, price_change_pct,
               tick_count, computed_at
        FROM {table('gold_stock_metrics')}
        WHERE symbol = %s AND window_end BETWEEN %s AND %s
        ORDER BY window_end
    """, (symbol, start, end))


def integrated_history(symbol: str, start, end):
    return query(f"""
        SELECT symbol, window_start, window_end, article_count, avg_sentiment,
               min_sentiment, latest_headline, latest_sentiment_label, latest_news_time,
               price_last, price_change_pct, tick_count, alert_flag, alert_reason, computed_at
        FROM {table('gold_sentiment_price')}
        WHERE symbol = %s AND window_end BETWEEN %s AND %s
        ORDER BY window_end DESC
    """, (symbol, start, end))


def news_events(symbol: str, start, end):
    return query(f"""
        SELECT headline, source, url, published_at, event_time, processed_at,
               sentiment, sentiment_score
        FROM {table('gold_news_sentiment')}
        WHERE symbol = %s
          AND COALESCE(event_time, published_at) BETWEEN %s AND %s
        ORDER BY COALESCE(event_time, published_at)
    """, (symbol, start, end))


def reactions(symbol: str):
    return query(f"""
        WITH news AS (
            SELECT headline, source, url, published_at, event_time, processed_at,
                   sentiment, sentiment_score,
                   COALESCE(event_time, published_at) AS effective_event_time
            FROM {table('gold_news_sentiment')}
            WHERE symbol = %s
              AND COALESCE(event_time, published_at) IS NOT NULL
            ORDER BY COALESCE(event_time, published_at) DESC NULLS LAST
            LIMIT 40
        )
        SELECT n.*,
               b.price_last AS event_price,
               100.0 * (p5.price_last / NULLIF(b.price_last, 0) - 1) AS return_5m,
               100.0 * (p15.price_last / NULLIF(b.price_last, 0) - 1) AS return_15m
        FROM news n
        LEFT JOIN LATERAL (
            SELECT price_last
            FROM {table('gold_stock_metrics')}
            WHERE symbol = %s
              AND window_end BETWEEN n.effective_event_time - INTERVAL '2 minutes'
                                  AND n.effective_event_time
              AND window_end <= NOW()
            ORDER BY window_end DESC LIMIT 1
        ) b ON TRUE
        LEFT JOIN LATERAL (
            SELECT price_last
            FROM {table('gold_stock_metrics')}
            WHERE symbol = %s
              AND window_end BETWEEN n.effective_event_time + INTERVAL '5 minutes'
                                  AND n.effective_event_time + INTERVAL '7 minutes'
              AND window_end <= NOW()
            ORDER BY window_end LIMIT 1
        ) p5 ON TRUE
        LEFT JOIN LATERAL (
            SELECT price_last
            FROM {table('gold_stock_metrics')}
            WHERE symbol = %s
              AND window_end BETWEEN n.effective_event_time + INTERVAL '15 minutes'
                                  AND n.effective_event_time + INTERVAL '17 minutes'
              AND window_end <= NOW()
            ORDER BY window_end LIMIT 1
        ) p15 ON TRUE
        ORDER BY n.effective_event_time DESC
    """, (symbol, symbol, symbol, symbol))


def gold_alerts(limit=100):
    return query(f"""
        SELECT alert_id, symbol, window_start, alert_type, alert_message,
               sentiment_score, price_change_pct, created_at
        FROM {table('gold_alerts')}
        ORDER BY created_at DESC NULLS LAST
        LIMIT %s
    """, (limit,))


def audit_history(limit=200):
    return query(f"""
        SELECT audit_id, run_id, batch_id, job_name, status,
               input_tick_count, input_news_count, output_row_count,
               rows_with_news, late_records, started_at, completed_at,
               duration_ms, error_message
        FROM {table('gold_audit')}
        ORDER BY COALESCE(completed_at, started_at) DESC NULLS LAST
        LIMIT %s
    """, (limit,))


# -----------------------------------------------------------------------------
# Formatting and chart helpers
# -----------------------------------------------------------------------------
def normalize_frame(df):
    out = df.copy()
    utc_columns = ["published_at", "event_time", "processed_at", "window_start", "window_end", "latest_news_time", "created_at", "started_at", "completed_at"]
    for col in utc_columns:
        if col in out:
            out[col] = out[col].map(to_ist)
    return out


def series_with_gaps(df, column):
    xs, ys = [], []
    last = None
    df = df.sort_values("window_end")
    for _, row in df.iterrows():
        timestamp = pd.Timestamp(row["window_end"])
        if last is not None:
            gap = timestamp - last
            if gap > pd.Timedelta(minutes=7):
                xs.append(None)
                ys.append(None)
        xs.append(timestamp.tz_localize(None).to_pydatetime())
        ys.append(None if pd.isna(row[column]) else float(row[column]))
        last = timestamp
    return xs, ys


def news_feed(df, height=360):
    if df.empty:
        st.info("No classified news available for this selection.")
        return
    cards = []
    for _, row in df.iterrows():
        label = str(row["sentiment"]).lower() if pd.notna(row.get("sentiment")) else "neutral"
        color = COLORS.get(label, GRAY)
        headline = html.escape(str(row["headline"] or "—"))
        url = str(row["url"]).strip() if pd.notna(row.get("url")) else ""
        if url.lower().startswith(("http://", "https://")):
            headline = f'<a href="{html.escape(url, quote=True)}" target="_blank" rel="noopener noreferrer" style="color:#26364B;text-decoration:none">{headline}</a>'
        available = row["processed_at"] if "processed_at" in row and pd.notna(row["processed_at"]) else row.get("event_time")
        cards.append(f'''<div class="news-item"><div class="news-head">{headline}</div>
        <div class="news-meta">{html.escape(str(row["symbol"] if pd.notna(row.get("symbol")) else "—"))} · {html.escape(str(row["source"] or "—"))} · <span style="color:{color};font-weight:800">● {html.escape(label.title())}</span></div>
        <div class="news-meta">Published: {fmt_time(row["published_at"])} &nbsp; | &nbsp; Gold availability: {fmt_time(available)}</div></div>''')
    st.markdown(f'<div style="max-height:{height}px;overflow-y:auto;padding-right:8px">{"".join(cards)}</div>', unsafe_allow_html=True)


def price_chart(stock, events, symbol, period):
    fig = make_subplots(rows=2, cols=1, shared_xaxes=True, row_heights=[0.72, 0.28], vertical_spacing=0.08)
    stock = stock.sort_values("window_end")
    x, y = series_with_gaps(stock, "price_last")
    fig.add_trace(go.Scatter(x=x, y=y, name="Window close", mode="lines+markers", line=dict(color=BLUE, width=2), marker=dict(size=3), connectgaps=False, hovertemplate="Price: ₹%{y:,.2f}<extra></extra>"), row=1, col=1)

    integrated = stock
    if not integrated.empty and "avg_sentiment" in integrated:
        sx, sy = series_with_gaps(integrated, "avg_sentiment")
        fig.add_trace(go.Scatter(x=sx, y=sy, name="As-of sentiment", mode="lines", line=dict(color=GRAY, width=2, shape="hv"), connectgaps=False), row=2, col=1)

    for label, color in COLORS.items():
        subset = events[events["sentiment"].fillna("").str.lower() == label].copy() if not events.empty else events
        subset = subset.dropna(subset=["sentiment_score"]) if not subset.empty else subset
        if subset.empty:
            continue
        subset["marker_time"] = subset["event_time"] if subset["event_time"].notna().any() else subset["published_at"]
        subset = subset.dropna(subset=["marker_time"])
        times = [pd.Timestamp(v).tz_localize(None).to_pydatetime() for v in subset["marker_time"]]
        custom = [[html.escape(str(r.headline)), fmt_time(r.published_at), fmt_time(r.processed_at)] for r in subset.itertuples()]
        fig.add_trace(go.Scatter(x=times, y=subset["sentiment_score"], mode="markers", name=f"{label.title()} news", marker=dict(color=color, size=9, line=dict(color="white", width=1)), customdata=custom, hovertemplate="%{customdata[0]}<br>Published: %{customdata[1]}<br>Gold available: %{customdata[2]}<br>Score: %{y:.3f}<extra></extra>"), row=2, col=1)

    fig.update_layout(template="plotly_white", height=430, margin=dict(l=10, r=12, t=38, b=12), hovermode="x unified", legend=dict(orientation="h", y=1.12), uirevision=f"{symbol}-{period}")
    fig.update_yaxes(title_text="Price (₹)", tickformat=",.2f", gridcolor="#E8EDF2", row=1, col=1)
    fig.update_yaxes(title_text="Sentiment", range=[-1.08, 1.08], tickvals=[-1, 0, 1], gridcolor="#E8EDF2", row=2, col=1)
    fig.update_xaxes(gridcolor="#EEF2F6", tickformat="%d %b %H:%M", title_text="Window / news availability time (IST)", row=2, col=1)
    st.plotly_chart(fig, use_container_width=True, theme=None, config={"displaylogo": False, "scrollZoom": False, "responsive": True})


# -----------------------------------------------------------------------------
# Header and navigation
# -----------------------------------------------------------------------------
st.markdown('<div class="ft-header"><div class="ft-brand">FinTel</div><div class="ft-sub">GOLD V4 · MARKET INTELLIGENCE · POSTGRESQL</div></div>', unsafe_allow_html=True)

nav, controls = st.columns([5, 1.25])
with nav:
    page = st.radio("Navigation", ["Dashboard", "Analytics", "Audit"], horizontal=True, label_visibility="collapsed", key="stream_navigation")
with controls:
    live = st.toggle("Auto-refresh", value=True, key="stream_auto_refresh")
    if not live:
        st.button("Refresh now", use_container_width=True, key="stream_manual_refresh")


@st.fragment(run_every="10s" if live else None)
def render_stream():
    try:
        companies = available_companies()
    except Exception as exc:
        st.error(f"Unable to connect to PostgreSQL: {exc}")
        return

    now_ist = datetime.now(IST)
    refresh_color = GREEN if live else GRAY
    st.markdown(f'<div style="display:flex;justify-content:space-between;font-size:11px;color:#64748B;margin:4px 0 10px"><span style="color:{refresh_color};font-weight:800">● {"AUTO-REFRESH ON" if live else "AUTO-REFRESH PAUSED"}</span><span>Last refreshed: {now_ist.strftime("%d %b %Y, %H:%M:%S")} IST</span></div>', unsafe_allow_html=True)

    if page == "Dashboard":
        selected = st.selectbox("Company", [""] + companies, format_func=lambda s: s or "All companies", key="stream_dashboard_company")
        try:
            prices = latest_prices()
            news = latest_news(500)
            alerts = gold_alerts(100)
        except Exception as exc:
            st.error(f"Unable to load dashboard data: {exc}")
            return

        filtered_news = news if not selected else news[news["symbol"].astype(str).str.upper() == selected]
        filtered_prices = prices if not selected else prices[prices["symbol"].astype(str).str.upper() == selected]
        sentiment = filtered_news["sentiment"] if "sentiment" in filtered_news else pd.Series(dtype="object")
        sentiment = sentiment.fillna("").str.lower()
        kpis([
            ("TRACKED SECURITIES", len(companies), "Dynamic symbols from Gold V4"),
            ("POSITIVE NEWS", int((sentiment == "positive").sum()), "Latest stored article rows"),
            ("NEGATIVE NEWS", int((sentiment == "negative").sum()), "Latest stored article rows"),
            ("GOLD ALERTS", len(alerts), "Latest 100 alerts loaded"),
        ])

        left, right = st.columns([7, 3], gap="medium")
        with left:
            with st.container(border=True):
                st.markdown('<div class="panel-title">Market overview</div><div class="panel-sub">Latest completed window per tracked security</div>', unsafe_allow_html=True)
                market = latest_prices() if selected == "" else latest_prices()
                market = market[market["symbol"].astype(str).str.upper() == selected] if selected else market
                market = normalize_frame(market)
                for col in ("price_last", "price_change_pct", "day_change_pct"):
                    if col in market:
                        market[col] = pd.to_numeric(market[col], errors="coerce").round(2)
                st.dataframe(market[[c for c in ["symbol", "price_last", "day_change_pct", "price_change_pct", "tick_count", "window_end", "computed_at"] if c in market]].rename(columns={"symbol":"Ticker","price_last":"Price (₹)","day_change_pct":"Day change %","price_change_pct":"Window change %","tick_count":"Ticks","window_end":"Window end (IST)","computed_at":"Computed at (IST)"}), hide_index=True, use_container_width=True, height=430)
        with right:
            with st.container(border=True):
                st.markdown('<div class="panel-title">Latest financial news</div><div class="panel-sub">Clickable article headlines · newest Gold availability first</div>', unsafe_allow_html=True)
                news_feed(filtered_news.head(8), height=430)

        mid_left, mid_right = st.columns(2, gap="medium")
        with mid_left:
            with st.container(border=True):
                st.markdown('<div class="panel-title">Sentiment distribution</div>', unsafe_allow_html=True)
                counts = sentiment.value_counts()
                values = [int(counts.get(k, 0)) for k in ("positive", "negative", "neutral")]
                if sum(values):
                    fig = go.Figure(go.Pie(labels=["Positive", "Negative", "Neutral"], values=values, hole=.62, marker_colors=[GREEN, RED, AMBER]))
                    fig.update_layout(height=260, margin=dict(l=5, r=5, t=5, b=5), showlegend=True)
                    st.plotly_chart(fig, use_container_width=True, config={"displaylogo": False})
                else:
                    st.info("No sentiment classifications available.")
        with mid_right:
            with st.container(border=True):
                st.markdown('<div class="panel-title">Trending news</div><div class="panel-sub">Ranked by absolute FinBERT score</div>', unsafe_allow_html=True)
                ranked = filtered_news.copy()
                if not ranked.empty and "sentiment_score" in ranked:
                    ranked["sentiment_score"] = pd.to_numeric(ranked["sentiment_score"], errors="coerce")
                    ranked = ranked.assign(_strength=ranked["sentiment_score"].abs()).nlargest(5, "_strength")
                news_feed(ranked, height=260)

        with st.container(border=True):
            st.markdown('<div class="panel-title">Gold alerts</div><div class="panel-sub">Most recent 100 Gold alert records</div>', unsafe_allow_html=True)
            if not alerts.empty:
                alert_view = normalize_frame(alerts)
                st.dataframe(alert_view.rename(columns={"alert_id":"Alert ID","symbol":"Ticker","window_start":"Window start (IST)","alert_type":"Type","alert_message":"Message","sentiment_score":"Sentiment","price_change_pct":"Price change %","created_at":"Created at (IST)"}), hide_index=True, use_container_width=True, height=250)
            else:
                st.info("No Gold alerts available.")

    elif page == "Analytics":
        if not companies:
            st.warning("No tracked companies found in Gold V4 tables.")
            return
        c1, c2 = st.columns([2, 3])
        with c1:
            symbol = st.selectbox("Select company", companies, index=companies.index("COALINDIA") if "COALINDIA" in companies else 0, key="stream_analytics_company")
        with c2:
            period_options = {"15M": pd.Timedelta(minutes=15), "30M": pd.Timedelta(minutes=30), "1H": pd.Timedelta(hours=1), "1D": pd.Timedelta(days=1), "1W": pd.Timedelta(days=7)}
            selected_period = st.radio("Time range", list(period_options.keys()), index=3, horizontal=True, key="stream_analytics_period")

        latest = latest_prices()
        latest = latest[latest["symbol"].astype(str).str.upper() == symbol]
        latest_row = latest.iloc[0] if not latest.empty else None
        news = company_news(symbol, 30)
        news = normalize_frame(news)
        news_row = news.iloc[0] if not news.empty else None

        kpis([
            ("LATEST WINDOW PRICE", fmt_number(latest_row["price_last"] if latest_row is not None else pd.NA, "₹"), "Latest completed window"),
            ("WINDOW CHANGE", signed(latest_row["price_change_pct"] if latest_row is not None else pd.NA), "Gold 5-minute window"),
            ("LATEST SENTIMENT", str(news_row["sentiment"]).title() if news_row is not None and pd.notna(news_row["sentiment"]) else "—", "Most recent article"),
            ("FINBERT SCORE", fmt_number(news_row["sentiment_score"] if news_row is not None else pd.NA, digits=3), "Most recent article"),
        ])

        if latest_row is not None:
            end = pd.to_datetime(latest_row["window_end"], utc=True)
            start = end - period_options[selected_period]
            stock = stock_history(symbol, start.to_pydatetime(), end.to_pydatetime())
            integrated = integrated_history(symbol, start.to_pydatetime(), end.to_pydatetime())
            events = news_events(symbol, start.to_pydatetime(), end.to_pydatetime())
            stock = normalize_frame(stock)
            integrated = normalize_frame(integrated)
            events = normalize_frame(events)

            if not integrated.empty:
                stock = stock.merge(integrated[["window_start", "window_end", "avg_sentiment"]], on=["window_start", "window_end"], how="left")

            age_seconds = (pd.Timestamp.now(tz=UTC) - pd.Timestamp(end)).total_seconds()
            if age_seconds <= 180:
                freshness = '<span style="color:#16805D;font-weight:800">● Recent window</span>'
            else:
                freshness = '<span style="color:#A47725;font-weight:800">● Older window · market may be closed or feed delayed</span>'
            st.markdown(f'<div style="font-size:11px;color:#64748B;padding:5px 0 9px">{freshness} &nbsp;|&nbsp; Window end: {fmt_time(latest_row["window_end"])} &nbsp;|&nbsp; Computed: {fmt_time(latest_row["computed_at"])}</div>', unsafe_allow_html=True)

            left, right = st.columns([7, 3], gap="medium")
            with left:
                with st.container(border=True):
                    st.markdown(f'<div class="panel-title">{html.escape(symbol)} · Stock price & news events</div><div class="panel-sub">Missing windows appear as gaps · 5-minute Gold windows</div>', unsafe_allow_html=True)
                    if stock.empty:
                        st.info("No elapsed stock windows in this time range.")
                    else:
                        price_chart(stock, events, symbol, selected_period)
            with right:
                with st.container(border=True):
                    st.markdown('<div class="panel-title">Latest news timeline</div><div class="panel-sub">Publication · Gold availability · clickable URLs</div>', unsafe_allow_html=True)
                    news_feed(news.head(5), height=430)

            st.markdown('<div class="panel-title">News & observed price reaction</div><div class="panel-sub">Observed window-based 5m / 15m returns · not causal estimates</div>', unsafe_allow_html=True)
            react = reactions(symbol)
            if not react.empty:
                react = normalize_frame(react)
                for col in ("event_price", "return_5m", "return_15m", "sentiment_score"):
                    react[col] = pd.to_numeric(react[col], errors="coerce").round(3 if col == "sentiment_score" else 2)
                st.dataframe(react[[c for c in ["headline", "sentiment", "sentiment_score", "published_at", "processed_at", "event_price", "return_5m", "return_15m"] if c in react]].rename(columns={"headline":"News headline","sentiment":"Sentiment","sentiment_score":"Score","published_at":"Published (IST)","processed_at":"Gold available (IST)","event_price":"Reference price (₹)","return_5m":"5m return (%)","return_15m":"15m return (%)"}), hide_index=True, use_container_width=True, height=300)
            else:
                st.info("No news reaction records available.")

            st.caption("Reference price is the last close within two minutes before the effective news event time. Target returns use the first eligible close 5–7 or 15–17 minutes later.")

            st.markdown('<div class="panel-title">Historical integrated Gold V4 records</div>', unsafe_allow_html=True)
            if not integrated.empty:
                integrated_view = integrated.sort_values("window_end", ascending=False).copy()
                st.dataframe(integrated_view[[c for c in ["latest_headline", "latest_sentiment_label", "avg_sentiment", "price_last", "price_change_pct", "latest_news_time", "window_start", "window_end", "computed_at", "tick_count", "article_count", "alert_flag"] if c in integrated_view]].rename(columns={"latest_headline":"Matched headline","latest_sentiment_label":"Sentiment","avg_sentiment":"Gold score","price_last":"Price (₹)","price_change_pct":"Window change (%)","latest_news_time":"News available (IST)","window_start":"Window start (IST)","window_end":"Window end (IST)","computed_at":"Computed at (IST)","tick_count":"Ticks","article_count":"Articles","alert_flag":"Alert"}), hide_index=True, use_container_width=True, height=330)
            else:
                st.info("No integrated Gold records in this time range.")
        else:
            st.info("No elapsed stock windows available yet.")

    else:
        try:
            audit = audit_history(200)
            alerts = gold_alerts(100)
        except Exception as exc:
            st.error(f"Unable to load audit data: {exc}")
            return

        audit = normalize_frame(audit)
        ticks = pd.to_numeric(audit["input_tick_count"], errors="coerce").sum() if "input_tick_count" in audit else 0
        news_count = pd.to_numeric(audit["input_news_count"], errors="coerce").sum() if "input_news_count" in audit else 0
        output_count = pd.to_numeric(audit["output_row_count"], errors="coerce").sum() if "output_row_count" in audit else 0
        late_count = pd.to_numeric(audit["late_records"], errors="coerce").sum() if "late_records" in audit else 0
        kpis([
            ("TICKS PROCESSED", f"{ticks:,.0f}", "Recorded batch input ticks"),
            ("NEWS PROCESSED", f"{news_count:,.0f}", "Recorded batch article-symbol inputs"),
            ("AUDIT BATCHES", f"{len(audit):,}", "Loaded audit rows"),
            ("LATE RECORDS", f"{late_count:,.0f}" if pd.notna(late_count) else "—", "Recorded pipeline late count"),
            ("GOLD OUTPUT ROWS", f"{output_count:,.0f}", "Recorded output rows"),
            ("AVAILABLE ALERTS", f"{len(alerts):,}", "Latest 100 alert records"),
        ])

        st.markdown('<div class="panel-title">Processing summary</div>', unsafe_allow_html=True)
        if not audit.empty:
            summary = audit.groupby(["job_name", "status"], dropna=False).agg(
                batches=("audit_id", "count"),
                input_tick_count=("input_tick_count", "sum"),
                input_news_count=("input_news_count", "sum"),
                output_row_count=("output_row_count", "sum"),
                late_records=("late_records", "sum"),
                duration_ms=("duration_ms", "sum"),
            ).reset_index()
            st.dataframe(summary.rename(columns={"job_name":"Job name","status":"Status","batches":"Batches","input_tick_count":"Ticks","input_news_count":"News","output_row_count":"Output rows","late_records":"Late records","duration_ms":"Duration (ms)"}), hide_index=True, use_container_width=True, height=220)

            st.markdown('<div class="panel-title">Recent audit batches</div>', unsafe_allow_html=True)
            audit_view = audit.copy()
            st.dataframe(audit_view.rename(columns={"audit_id":"Audit ID","run_id":"Run ID","batch_id":"Batch ID","job_name":"Job name","status":"Status","input_tick_count":"Ticks","input_news_count":"News","output_row_count":"Output rows","rows_with_news":"Rows with news","late_records":"Late records","started_at":"Started (IST)","completed_at":"Completed (IST)","duration_ms":"Duration (ms)","error_message":"Error"}), hide_index=True, use_container_width=True, height=420)

            st.markdown('<div class="panel-title">Gold alert records</div>', unsafe_allow_html=True)
            if not alerts.empty:
                alerts = normalize_frame(alerts)
                st.dataframe(alerts.rename(columns={"alert_id":"Alert ID","symbol":"Ticker","window_start":"Window start (IST)","alert_type":"Type","alert_message":"Message","sentiment_score":"Sentiment","price_change_pct":"Price change %","created_at":"Created (IST)"}), hide_index=True, use_container_width=True, height=280)
            else:
                st.info("No available Gold alerts.")
        else:
            st.info("No Gold audit records are available.")


render_stream()
