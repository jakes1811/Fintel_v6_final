"""
FinTel - Real-Time Financial News & Market Dashboard
Single-page Streamlit dashboard for Gold V4 PostgreSQL tables.

Expected project-root .env:
    FINTEL_PG_HOST=localhost
    FINTEL_PG_PORT=5432
    FINTEL_PG_DB=Fintel_new
    FINTEL_PG_USER=postgres
    FINTEL_PG_PASSWORD=your_password
    FINTEL_PG_SCHEMA=fintel_gold

Run from the project root:
    streamlit run app.py
"""

from __future__ import annotations

import os
from pathlib import Path
from datetime import datetime, timedelta
from html import escape
from zoneinfo import ZoneInfo

import pandas as pd
import plotly.graph_objects as go
from plotly.subplots import make_subplots
import streamlit as st
from dotenv import load_dotenv

try:
    import psycopg
except ImportError:
    psycopg = None


IST = ZoneInfo("Asia/Kolkata")
ALL_TIME_COLS = (
    "published_at", "processed_at", "window_start", "window_end",
    "latest_news_time", "created_at", "started_at", "completed_at", "computed_at",
)

TZ_SELECT = {
    "gold_news_sentiment": {
        "published_at": "Asia/Kolkata",
        "processed_at": "Asia/Kolkata",
        "created_at": "Asia/Kolkata",
    },
    "gold_stock_metrics": {
        "window_start": "UTC",
        "window_end": "UTC",
        "computed_at": "UTC",
    },
    "gold_sentiment_price": {
        "window_start": "UTC",
        "window_end": "UTC",
        "computed_at": "Asia/Kolkata",
        "latest_news_time": "Asia/Kolkata",
    },
    "gold_alerts": {
        "window_start": "UTC",
        "window_end": "UTC",
        "created_at": "Asia/Kolkata",
        "computed_at": "UTC",
    },
}


def fmt_time(value):
    """Format every dashboard timestamp in IST; naive values are local IST wall-clock."""
    if pd.isna(value):
        return "—"
    timestamp = pd.Timestamp(value)
    if timestamp.tzinfo is None:
        timestamp = timestamp.tz_localize(IST)
    else:
        timestamp = timestamp.tz_convert(IST)
    return timestamp.strftime("%d %b %Y, %I:%M:%S %p IST")


# ---------------------------------------------------------------------
# Page setup and styling
# ---------------------------------------------------------------------
st.set_page_config(
    page_title="FinTel | Market Intelligence",
    page_icon="📈",
    layout="wide",
    initial_sidebar_state="collapsed",
)

ROOT = Path(__file__).resolve().parent.parent
_ENV_PATH = ROOT / ".env"

# Load the project-root .env file explicitly. Streamlit can launch from dashboard/
# or from the project root, so cwd-relative loading is not reliable.
load_dotenv(_ENV_PATH)

_env_fallback = {}
if _ENV_PATH.exists():
    with _ENV_PATH.open("r", encoding="utf-8") as env_file:
        for raw_line in env_file.read().splitlines():
            line = raw_line.strip()
            if not line or line.startswith("#") or "=" not in line:
                continue
            key, _, val = line.partition("=")
            _env_fallback[key.strip()] = val.strip().strip('"').strip("'")


def env(key, default=""):
    return os.getenv(key) or _env_fallback.get(key, default)

PG_HOST = env("FINTEL_PG_HOST", "localhost")
PG_PORT = int(env("FINTEL_PG_PORT", "5432"))
PG_DB = env("FINTEL_PG_DB", "Fintel_new")
PG_USER = env("FINTEL_PG_USER", "postgres")
PG_PASSWORD = env("FINTEL_PG_PASSWORD", "")
PG_SCHEMA = env("FINTEL_PG_SCHEMA", "fintel_gold")

# Schema is an identifier, not a query value. Restrict it to safe characters.
if not PG_SCHEMA.replace("_", "").isalnum():
    raise ValueError("FINTEL_PG_SCHEMA contains unsupported characters.")

st.markdown(
    """
    <style>
    @import url('https://fonts.googleapis.com/css2?family=DM+Sans:wght@400;500;600;700&family=Manrope:wght@600;700;800&display=swap');

    :root {
        --navy: #102a43;
        --blue: #2463eb;
        --ink: #17243a;
        --muted: #718096;
        --line: #e7edf5;
        --surface: #ffffff;
        --canvas: #f3f6fa;
        --green: #159b67;
        --red: #d85b5b;
    }

    html, body, [class*="css"] { font-family: 'DM Sans', sans-serif; }
    .stApp { background: var(--canvas); color: var(--ink); }
    [data-testid="stHeader"] { background: transparent; height: 0; }
    #MainMenu, footer { visibility: hidden; }
    .block-container { padding: 0.85rem 1.4rem 1.2rem !important; max-width: 1540px; }

    .ft-header {
        height: 84px;
        background: linear-gradient(118deg, #0d2542 0%, #164d73 62%, #1a6a85 100%);
        border: 1px solid rgba(255,255,255,.10);
        border-radius: 14px;
        padding: 16px 22px;
        color: white;
        margin-bottom: 10px;
        box-shadow: 0 8px 22px rgba(16,43,80,.12);
        position: relative;
        overflow: hidden;
    }
    .ft-header:after {
        content: ""; position: absolute; width: 180px; height: 180px; right: -70px; top: -120px;
        border-radius: 50%; background: rgba(255,255,255,.055);
    }
    .ft-brand {
        font-family: Manrope, sans-serif; font-size: 28px; font-weight: 800;
        letter-spacing: -.5px; line-height: 1.05;
    }
    .ft-sub { color: #bed5e5; font-size: 11.5px; margin-top: 7px; letter-spacing: .65px; font-weight: 700; }
    .ft-live { color: #caffdf; font-size: 12.5px; font-weight: 800; text-align: right; letter-spacing: .25px; }
    .ft-updated { color: #c5d9e8; font-size: 11.5px; text-align: right; margin-top: 5px; }

    [data-testid="stButton"] button {
        height: 38px; border: 1px solid #dfe7f1; border-radius: 9px;
        background: #fff; color: #315170; font-size: 12px; font-weight: 700;
        box-shadow: 0 2px 8px rgba(23,36,58,.04);
    }
    [data-testid="stButton"] button:hover { border-color: #9eb5cf; color: #164d73; background: #fafdff; }
    [data-testid="stSelectbox"] label { color: #64748b; font-size: 11px; font-weight: 700; }
    [data-testid="stSelectbox"] > div > div {
        border-radius: 9px; border-color: #dfe7f1; background: white;
        min-height: 42px; color: var(--ink); box-shadow: 0 2px 8px rgba(23,36,58,.025);
    }

    .kpi {
        background: var(--surface); border: 1px solid var(--line); border-radius: 12px;
        padding: 11px 13px; min-height: 92px;
        box-shadow: 0 3px 12px rgba(23,36,58,.035);
        border-top: 2px solid #dbe7f5;
    }
    .kpi-label { color: #7e8da1; font-size: 9.5px; font-weight: 800; letter-spacing: .55px; }
    .kpi-value { color: var(--ink); font-family: Manrope,sans-serif; font-size: 24px; font-weight: 800; margin-top: 5px; line-height: 1.15; }
    .kpi-note { color: #99a4b3; font-size: 9.5px; margin-top: 3px; }

    .panel {
        background: var(--surface); border: 1px solid var(--line); border-radius: 13px;
        padding: 13px 14px; box-shadow: 0 4px 14px rgba(23,36,58,.035);
        margin-bottom: 10px;
    }
    .panel-title { color: var(--ink); font-family: Manrope,sans-serif; font-size: 14px; font-weight: 800; margin-bottom: 2px; }
    .panel-sub { color: #8b98aa; font-size: 10px; margin-bottom: 8px; }

    .news-item { border-bottom: 1px solid #eef2f7; padding: 7px 0; }
    .news-item:last-child { border-bottom: none; }
    .news-head { color: #26364b; font-weight: 700; font-size: 11.5px; line-height: 1.38; }
    .news-meta { color: #929daf; font-size: 9.5px; margin-top: 3px; }

    .pill-pos, .pill-neg, .pill-neu { border-radius: 20px; padding: 2px 7px; font-size: 9px; font-weight: 800; }
    .pill-pos { background: #e9f7f1; color: #158657; }
    .pill-neg { background: #fdeeee; color: #bd4e4e; }
    .pill-neu { background: #edf2f7; color: #66758a; }

    div[data-testid="stDataFrame"] { border: 1px solid #edf1f6; border-radius: 9px; overflow: hidden; }
    [data-testid="stDataFrame"] * { font-size: 11px !important; }
    [data-testid="stExpander"] { border: 1px solid var(--line); border-radius: 11px; background: white; }
    .small-muted { color: #909daf; font-size: 10px; }

    /* Readability overrides */
    [data-testid="stButton"] button { height: 42px; font-size: 13.5px; }
    [data-testid="stSelectbox"] label { font-size: 12.5px; }
    [data-testid="stSelectbox"] * { font-size: 13.5px !important; }

    .kpi { padding: 13px 14px; min-height: 104px; }
    .kpi-label { font-size: 11px; }
    .kpi-value { font-size: 27px; margin-top: 7px; }
    .kpi-note { font-size: 10.5px; }

    .panel { padding: 15px 16px; }
    .panel-title { font-size: 16px; }
    .panel-sub { font-size: 11.5px; margin-bottom: 10px; }

    .news-item { padding: 9px 0; }
    .news-head { font-size: 13.5px; line-height: 1.42; }
    .news-meta { font-size: 11px; }
    .pill-pos, .pill-neg, .pill-neu { font-size: 10.5px; }

    [data-testid="stDataFrame"] * { font-size: 12.5px !important; }
    [data-testid="stExpander"] * { font-size: 12px; }
    .small-muted { font-size: 11.5px; }
    </style>
    """,
    unsafe_allow_html=True,
)


# ---------------------------------------------------------------------
# Database access
# ---------------------------------------------------------------------
def get_connection():
    if psycopg is None:
        raise RuntimeError(
            "psycopg is not installed. Install it with: pip install 'psycopg[binary]>=3.2,<4'"
        )
    if not PG_PASSWORD:
        raise RuntimeError(
            "FINTEL_PG_PASSWORD is missing from the project-root .env file."
        )
    return psycopg.connect(
        host=PG_HOST,
        port=PG_PORT,
        dbname=PG_DB,
        user=PG_USER,
        password=PG_PASSWORD,
        connect_timeout=8,
        options="-c timezone=UTC",
    )


@st.cache_data(ttl=15, show_spinner=False)
def read_sql(query: str, params: tuple = ()) -> pd.DataFrame:
    with get_connection() as conn:
        return pd.read_sql_query(query, conn, params=params)


@st.cache_data(ttl=300, show_spinner=False)
def table_columns(name: str) -> list[str]:
    frame = read_sql(
        "SELECT column_name "
        "FROM information_schema.columns "
        "WHERE table_schema=%s AND table_name=%s "
        "ORDER BY ordinal_position",
        (PG_SCHEMA, name),
    )
    return frame["column_name"].tolist()


def table(name: str) -> str:
    """Return a quoted schema-qualified PostgreSQL table identifier."""
    return f'"{PG_SCHEMA}"."{name}"'


def build_select(name: str) -> str:
    """Build a quoted, timezone-neutralized SELECT for all existing table columns."""
    tzmap = TZ_SELECT.get(name, {})
    parts = []
    for column in table_columns(name):
        quoted = '"' + column.replace('"', '""') + '"'
        if column in tzmap:
            parts.append(f'{quoted} AT TIME ZONE \'{tzmap[column]}\' AS {quoted}')
        else:
            parts.append(quoted)
    if not parts:
        raise RuntimeError(f"No columns discovered for {table(name)}")
    return f'SELECT {", ".join(parts)} FROM {table(name)}'


def load_dashboard_data():
    news = read_sql(
        f"""
        {build_select("gold_news_sentiment")}
        ORDER BY "published_at" DESC NULLS LAST
        LIMIT 1500
        """
    )
    stock = read_sql(
        f"""
        {build_select("gold_stock_metrics")}
        ORDER BY "window_start" DESC
        LIMIT 5000
        """
    )
    joined = read_sql(
        f"""
        {build_select("gold_sentiment_price")}
        ORDER BY "window_start" DESC
        LIMIT 5000
        """
    )
    alerts = read_sql(
        f"""
        {build_select("gold_alerts")}
        ORDER BY "created_at" DESC
        LIMIT 100
        """
    )
    return news, stock, joined, alerts


@st.cache_data(ttl=5, show_spinner=False)
def load_v6_previews():
    try:
        prices = read_sql(f"SELECT symbol, company_name, current_price, change_percent, source, mode, event_time, fetched_at, status FROM {table('price_previews')} ORDER BY fetched_at DESC LIMIT 100")
    except Exception:
        prices = pd.DataFrame()
    try:
        headlines = read_sql(f"SELECT article_id, symbol, headline, publisher, url, sentiment, sentiment_score, event_time, classified_at, status FROM {table('classified_news_previews')} ORDER BY classified_at DESC LIMIT 100")
    except Exception:
        headlines = pd.DataFrame()
    try:
        correlations = read_sql(f"SELECT symbol, window_start AT TIME ZONE 'UTC' AS window_start, window_end AT TIME ZONE 'UTC' AS window_end, article_count, avg_sentiment, latest_headline, latest_news_time AT TIME ZONE 'UTC' AS latest_news_time, price_first, price_last, price_high, price_low, tick_count, price_change_pct, latest_sentiment_label, alert_flag, computed_at AT TIME ZONE 'UTC' AS computed_at FROM {table('gold_event_time_correlation_v6')} ORDER BY window_start DESC LIMIT 5000")
    except Exception:
        correlations = pd.DataFrame()
    return prices, headlines, correlations


# ---------------------------------------------------------------------
# Formatting helpers
# ---------------------------------------------------------------------
def safe_float(value, digits=2, suffix=""):
    try:
        if pd.isna(value):
            return "—"
        return f"{float(value):,.{digits}f}{suffix}"
    except (TypeError, ValueError):
        return "—"


def sentiment_label(value):
    try:
        x = float(value)
    except (TypeError, ValueError):
        return "Neutral"
    if x > 0.15:
        return "Positive"
    if x < -0.15:
        return "Negative"
    return "Neutral"


def sentiment_pill(label):
    label = str(label or "Neutral").strip().title()
    css = "pill-pos" if label == "Positive" else "pill-neg" if label == "Negative" else "pill-neu"
    return f'<span class="{css}">{label}</span>'


def show_empty(message: str):
    st.markdown(f'<div class="small-muted">{message}</div>', unsafe_allow_html=True)


def make_price_sentiment_chart(stock, joined, news, symbol, cutoff=None, reference_time=None):
    """Correlate stock windows, as-of sentiment, and individual classified news."""
    if not symbol:
        show_empty("Select a company…")
        return

    fig = make_subplots(specs=[[{"secondary_y": True}]])

    if not stock.empty:
        stock_plot = stock.sort_values("window_end").copy()
        stock_plot["window_end"] = pd.to_datetime(stock_plot["window_end"], errors="coerce")
        stock_plot["price_last"] = pd.to_numeric(stock_plot["price_last"], errors="coerce")
        stock_plot = stock_plot.dropna(subset=["window_end", "price_last"])
    else:
        stock_plot = stock.copy()

    if not stock_plot.empty:
        fig.add_trace(go.Scatter(
            x=stock_plot["window_end"], y=stock_plot["price_last"],
            name="Window close", mode="lines+markers", connectgaps=False,
            line=dict(color="#2463eb", width=2.5),
            marker=dict(size=5, color="#2463eb"),
        ), secondary_y=False)

    if not joined.empty:
        joined_plot = joined.sort_values("window_end").copy()
        joined_plot["window_end"] = pd.to_datetime(joined_plot["window_end"], errors="coerce")
        joined_plot["avg_sentiment"] = pd.to_numeric(joined_plot["avg_sentiment"], errors="coerce")
        joined_plot = joined_plot.dropna(subset=["window_end", "avg_sentiment"])
    else:
        joined_plot = joined.copy()

    if not joined_plot.empty:
        headlines = joined_plot.get("latest_headline", pd.Series("", index=joined_plot.index)).fillna("")
        fig.add_trace(go.Scatter(
            x=joined_plot["window_end"], y=joined_plot["avg_sentiment"],
            name="As-of sentiment", mode="lines", line=dict(
                shape="hv", color="#dc8b24", width=2, dash="dot"
            ),
            customdata=[[escape(str(headline))] for headline in headlines],
            hovertemplate="%{customdata[0]}<br>As-of sentiment: %{y:.3f}<extra></extra>",
        ), secondary_y=True)

    class_config = (
        ("Positive", "positive", "triangle-up", "#159b67"),
        ("Negative", "negative", "triangle-down", "#d85b5b"),
        ("Neutral", "neutral", "circle", "#8794a7"),
    )
    if not news.empty:
        news_plot = news.copy()
        news_plot["processed_at"] = pd.to_datetime(news_plot["processed_at"], errors="coerce")
        news_plot["published_at"] = pd.to_datetime(news_plot["published_at"], errors="coerce")
        news_plot["sentiment_score"] = pd.to_numeric(news_plot["sentiment_score"], errors="coerce")
        news_plot["label"] = news_plot["sentiment"].fillna("").astype(str).str.strip().str.lower()
        news_plot = news_plot.dropna(subset=["processed_at", "sentiment_score"])

        if cutoff is not None:
            cutoff_ts = pd.Timestamp(cutoff)
            if cutoff_ts.tzinfo is None:
                cutoff_ts = cutoff_ts.tz_localize(IST)
            news_plot["processed_at"] = news_plot["processed_at"].map(
                lambda v: v.tz_localize(IST) if pd.notna(v) and v.tzinfo is None else v
            )
            news_plot = news_plot[news_plot["processed_at"] >= cutoff_ts]
        if reference_time is not None:
            ref_ts = pd.Timestamp(reference_time)
            if ref_ts.tzinfo is None:
                ref_ts = ref_ts.tz_localize(IST)
            news_plot = news_plot[news_plot["processed_at"] <= ref_ts]

        for display_name, label_name, marker_symbol, marker_color in class_config:
            rows = news_plot[news_plot["label"] == label_name]
            if rows.empty:
                continue
            headlines = rows.get("headline", pd.Series("", index=rows.index)).fillna("").map(lambda v: escape(str(v)))
            sources = rows.get("source", pd.Series("", index=rows.index)).fillna("Unknown source").map(lambda v: escape(str(v)))
            published = [fmt_time(v) for v in rows["published_at"]]
            available = [fmt_time(v) for v in rows["processed_at"]]
            customdata = list(zip(headlines, sources, published, available))
            fig.add_trace(go.Scatter(
                x=rows["processed_at"], y=rows["sentiment_score"],
                name=f"{display_name} news", mode="markers",
                marker=dict(symbol=marker_symbol, size=11, color=marker_color,
                            line=dict(color="white", width=1.5)),
                customdata=customdata,
                hovertemplate=(
                    "<b>%{customdata[0]}</b><br>"
                    "Source: %{customdata[1]}<br>"
                    "Published: %{customdata[2]}<br>"
                    "Available: %{customdata[3]}<br>"
                    "Score: %{y:.2f}<extra></extra>"
                ),
            ), secondary_y=True)

    fig.update_yaxes(title_text="Price (₹)", secondary_y=False, gridcolor="#e7edf5")
    fig.update_yaxes(title_text="Sentiment", secondary_y=True, range=[-1.05, 1.05],
                     tickvals=[-1, 0, 1], showgrid=False)
    fig.update_xaxes(title="Window / news availability time (IST)", tickformat="%d %b %H:%M",
                     range=[cutoff, reference_time] if cutoff is not None and reference_time is not None else None)
    fig.update_layout(
        title=f"{symbol} · Stock price & news events",
        height=380, margin=dict(l=15, r=15, t=55, b=20),
        paper_bgcolor="white", plot_bgcolor="white",
        font=dict(size=13, color="#334155"),
        legend=dict(orientation="h", y=1.12, x=0),
        hovermode="closest", dragmode="zoom",
    )
    st.plotly_chart(
        fig, use_container_width=True,
        config={"scrollZoom": True, "displayModeBar": True,
                "doubleClick": "reset", "modeBarButtonsToRemove": ["lasso2d", "select2d"]},
    )
    st.caption("5-minute Gold windows · 1-minute slide · News markers use classification availability time (IST) · Missing windows are not interpolated · Elapsed windows may still be revised by late data.")

    if stock.empty:
        st.info("No stock windows for this company.")
    if joined.empty:
        st.info("No integrated Gold windows yet.")
    if news.empty:
        st.caption("No classified news in this range.")


# ---------------------------------------------------------------------
# Header
# ---------------------------------------------------------------------
left, right = st.columns([4.2, 1.25], gap="medium")
with left:
    st.markdown(
        """
        <div class="ft-header">
          <div style="position:relative;z-index:1;display:flex;align-items:center;height:52px;gap:12px">
            <div style="width:42px;height:42px;border-radius:11px;background:rgba(255,255,255,.11);border:1px solid rgba(255,255,255,.16);display:flex;align-items:center;justify-content:center;font-size:20px">↗</div>
            <div>
              <div class="ft-brand">FinTel</div>
              <div class="ft-sub">REAL-TIME FINANCIAL NEWS &amp; MARKET INTELLIGENCE</div>
            </div>
          </div>
        </div>
        """,
        unsafe_allow_html=True,
    )
with right:
    st.markdown(
        """
        <div class="ft-header" style="height:84px;display:flex;flex-direction:column;justify-content:center;align-items:flex-end;padding-right:18px">
          <div class="ft-live">● POSTGRESQL ONLINE</div>
          <div class="ft-updated">Gold V4 · 5-min windows</div>
        </div>
        """,
        unsafe_allow_html=True,
    )

refresh_col, info_col = st.columns([1, 5], gap="medium")
with refresh_col:
    if st.button("Refresh data", use_container_width=True):
        st.cache_data.clear()
        st.rerun()
with info_col:
    st.markdown(
        '<div class="small-muted" style="padding:12px 2px 4px 4px;">'
        '<span style="display:inline-block;width:7px;height:7px;border-radius:50%;background:#159b67;margin-right:7px;"></span>'
        'Live serving layer · V6 serving layer · previews + finalized Gold V6 output'
        '</div>',
        unsafe_allow_html=True,
    )


# ---------------------------------------------------------------------
# Load data
# ---------------------------------------------------------------------
try:
    with st.spinner("Loading FinTel analytics and V6 serving previews from PostgreSQL..."):
        news_df, stock_df, joined_df, alerts_df = load_dashboard_data()
except Exception as exc:
    st.error(f"Unable to load dashboard data: {exc}")
    st.info(
        "Check that PostgreSQL is running, the project-root .env contains the "
        "FINTEL_PG_* settings, and the five Gold V4 tables exist in the configured schema."
    )
    st.stop()

try:
    price_previews_df, classified_previews_df, v6_joined_df = load_v6_previews()
except Exception:
    price_previews_df, classified_previews_df, v6_joined_df = pd.DataFrame(), pd.DataFrame(), pd.DataFrame()
if not v6_joined_df.empty:
    joined_df = v6_joined_df

# Normalize timestamps for display only. Stored PostgreSQL/Gold values are unchanged.
# SQL already applies table-specific IST-neutralizing timestamp conversions.
# Python receives true IST wall-clock values and only localizes them.
for frame in (news_df, stock_df, joined_df, alerts_df):
    for col in ALL_TIME_COLS:
        if col in frame.columns:
            frame[col] = pd.to_datetime(frame[col], errors="coerce")
            if getattr(frame[col].dt, "tz", None) is None:
                frame[col] = frame[col].dt.tz_localize(IST)
            else:
                frame[col] = frame[col].dt.tz_convert(IST)

for frame, cols in [
    (news_df, ["sentiment_score", "positive_score", "negative_score", "neutral_score"]),
    (stock_df, ["price_first", "price_last", "price_high", "price_low", "price_change_pct", "day_change_pct"]),
    (joined_df, ["avg_sentiment", "price_last", "price_change_pct"]),
]:
    for col in cols:
        if col in frame.columns:
            frame[col] = pd.to_numeric(frame[col], errors="coerce")

# V6 low-latency preview and finalized analytics are deliberately shown separately.
with st.expander("V6 live previews (not finalized Gold)", expanded=True):
    pv_col, nw_col = st.columns(2)
    with pv_col:
        st.markdown("**Price previews**")
        if price_previews_df.empty: show_empty("No price previews yet. Start the stock producer.")
        else: st.dataframe(price_previews_df, use_container_width=True, hide_index=True)
    with nw_col:
        st.markdown("**Classified news previews**")
        if classified_previews_df.empty: show_empty("No classified previews yet. Start News Silver.")
        else: st.dataframe(classified_previews_df, use_container_width=True, hide_index=True)

# V6 search-to-subscription + immediate-news trigger
st.markdown("#### Search NSE company")
search_col, search_btn_col = st.columns([4, 1])
with search_col:
    search_query = st.text_input("Company name or NSE ticker", key="v6_company_search", placeholder="e.g. Reliance, TCS, DIXON")
with search_btn_col:
    st.write("")
    search_clicked = st.button("Activate", key="v6_activate_search", use_container_width=True)
if search_clicked:
    try:
        from v6.search_service import submit_company_search
        result = submit_company_search(search_query)
        st.success(f"{result['symbol']} activated for price collection. Immediate news request queued.")
        st.info("The stock producer picks up the subscription on its next cycle; the news producer processes the priority request while running.")
    except Exception as exc:
        st.error(str(exc))

# Company selector
symbols = sorted(
    set(news_df.get("symbol", pd.Series(dtype=str)).dropna().astype(str).str.upper())
    | set(stock_df.get("symbol", pd.Series(dtype=str)).dropna().astype(str).str.upper())
    | set(joined_df.get("symbol", pd.Series(dtype=str)).dropna().astype(str).str.upper())
)
company_names = {
    "RELIANCE": "Reliance Industries", "TCS": "TCS", "INFY": "Infosys",
    "HDFCBANK": "HDFC Bank", "ICICIBANK": "ICICI Bank", "TATASTEEL": "Tata Steel",
    "SBIN": "State Bank of India", "ITC": "ITC", "SUNPHARMA": "Sun Pharma",
    "BHARTIARTL": "Bharti Airtel", "ADANIENT": "Adani Enterprises",
    "COALINDIA": "Coal India", "BAJFINANCE": "Bajaj Finance",
    "HINDALCO": "Hindalco Industries", "ONGC": "ONGC",
}
selector_options = ["All companies"] + symbols
selected = st.selectbox(
    "Select company",
    selector_options,
    format_func=lambda x: "All companies" if x == "All companies" else f"{company_names.get(x, x)} ({x})",
)
selected_news = news_df.copy() if selected == "All companies" else news_df[news_df["symbol"].str.upper() == selected]
selected_stock = stock_df.copy() if selected == "All companies" else stock_df[stock_df["symbol"].str.upper() == selected]
selected_joined = joined_df.copy() if selected == "All companies" else joined_df[joined_df["symbol"].str.upper() == selected]
selected_alerts = alerts_df.copy() if selected == "All companies" else alerts_df[alerts_df["symbol"].str.upper() == selected]

# ---------------------------------------------------------------------
# KPI strip - counts are derived from Gold V4 PostgreSQL data
# ---------------------------------------------------------------------
total_news = int(len(selected_news))
stock_tickers = int(selected_stock["symbol"].nunique()) if not selected_stock.empty else 0
if not selected_news.empty and "sentiment" in selected_news:
    labels = selected_news["sentiment"].fillna("").astype(str).str.lower()
    positive_n = int(labels.str.contains("positive").sum())
    negative_n = int(labels.str.contains("negative").sum())
    neutral_n = int(labels.str.contains("neutral").sum())
else:
    positive_n = negative_n = neutral_n = 0
avg_sent = selected_joined["avg_sentiment"].mean() if not selected_joined.empty else float("nan")
latest_news_count = int(selected_news["article_id"].nunique()) if not selected_news.empty else 0

kpis = [
    ("TOTAL NEWS", f"{total_news:,}", "Gold news articles"),
    ("STOCK TICKERS", f"{stock_tickers:,}", "Companies with stock windows"),
    ("POSITIVE NEWS", f"{positive_n:,}", "Article sentiment labels"),
    ("NEGATIVE NEWS", f"{negative_n:,}", "Article sentiment labels"),
    ("AVG SENTIMENT", safe_float(avg_sent, 3), "Joined 5-minute windows"),
    ("LATEST NEWS", f"{latest_news_count:,}", "Available article records"),
]
cols = st.columns(6)
for col, (label, value, note) in zip(cols, kpis):
    with col:
        st.markdown(
            f'<div class="kpi"><div class="kpi-label">{label}</div>'
            f'<div class="kpi-value">{value}</div><div class="kpi-note">{note}</div></div>',
            unsafe_allow_html=True,
        )

st.write("")


# ---------------------------------------------------------------------
# Main row: Latest news + stock price table
# ---------------------------------------------------------------------
news_col, stock_col = st.columns([1.05, 1.35], gap="large")
with news_col:
    st.markdown('<div class="panel"><div class="panel-title">Latest News</div>'
                '<div class="panel-sub">Latest article records from Gold V4</div>', unsafe_allow_html=True)
    latest = selected_news.sort_values("published_at", ascending=False, na_position="last").head(8)
    if latest.empty:
        show_empty("No news articles are available for this selection.")
    else:
        for _, row in latest.iterrows():
            headline = str(row.get("headline") or "Headline unavailable")
            source = str(row.get("source") or "Unknown source")
            symbol = str(row.get("symbol") or "")
            label = str(row.get("sentiment") or sentiment_label(row.get("sentiment_score")))
            published = row.get("published_at")
            published_text = fmt_time(published)
            st.markdown(
                f'<div class="news-item"><div class="news-head">{headline}</div>'
                f'<div class="news-meta">{symbol} &nbsp;·&nbsp; {source} &nbsp;·&nbsp; {published_text}'
                f' &nbsp;&nbsp;{sentiment_pill(label)}</div></div>',
                unsafe_allow_html=True,
            )
    st.markdown("</div>", unsafe_allow_html=True)

with stock_col:
    st.markdown('<div class="panel"><div class="panel-title">Stock Price Tracker</div>'
                '<div class="panel-sub">Latest completed stock windows by company</div>', unsafe_allow_html=True)
    if selected_stock.empty:
        show_empty("No stock metrics are available.")
    else:
        latest_stock = (
            selected_stock.sort_values("window_end")
            .groupby("symbol", as_index=False).tail(1)
            .sort_values("symbol")
        )
        display = latest_stock[[
            c for c in ["symbol", "price_last", "price_change_pct", "day_change_pct", "tick_count", "window_end", "computed_at"]
            if c in latest_stock.columns
        ]].copy()
        rename = {
            "symbol": "Ticker", "price_last": "Last price (₹)",
            "price_change_pct": "Window change %", "day_change_pct": "Day change %",
            "tick_count": "Ticks", "window_end": "Window end (IST)",
            "computed_at": "Computed at (IST)",
        }
        display = display.rename(columns=rename)
        if "Window end (IST)" in display.columns:
            display["Window end (IST)"] = display["Window end (IST)"].map(fmt_time)
        if "Computed at (IST)" in display.columns:
            display["Computed at (IST)"] = display["Computed at (IST)"].map(fmt_time)
        st.dataframe(
            display, use_container_width=True, hide_index=True,
            column_config={
                "Last price (₹)": st.column_config.NumberColumn(format="₹ %.2f"),
                "Window change %": st.column_config.NumberColumn(format="%.3f%%"),
                "Day change %": st.column_config.NumberColumn(format="%.3f%%"),
                "Ticks": st.column_config.NumberColumn(format="%d"),
                "Window end (IST)": st.column_config.DatetimeColumn(format="DD MMM, HH:mm"),
                "Computed at (IST)": st.column_config.DatetimeColumn(format="DD MMM, HH:mm"),
            },
        )
    st.markdown("</div>", unsafe_allow_html=True)


# ---------------------------------------------------------------------
# Main comparison chart
# ---------------------------------------------------------------------
st.markdown('<div class="panel"><div class="panel-title">News vs Stock Price</div>'
            '<div class="panel-sub">5-minute Gold windows · 1-minute slide · 10-minute watermark</div>',
            unsafe_allow_html=True)
if selected == "All companies":
    chart_symbol = st.selectbox(
        "Choose a company for the comparison chart",
        symbols if symbols else ["No company data"],
        format_func=lambda x: f"{company_names.get(x, x)} ({x})",
        key="chart_company",
    )
else:
    chart_symbol = selected
chart_data = joined_df[joined_df["symbol"].str.upper() == chart_symbol] if chart_symbol in symbols else pd.DataFrame()
make_price_sentiment_chart(chart_data, chart_symbol)
st.markdown("</div>", unsafe_allow_html=True)

# Sentiment summary and trending stories
sent_col, trend_col = st.columns([1, 1], gap="large")
with sent_col:
    st.markdown('<div class="panel"><div class="panel-title">🧭 Sentiment Overview</div>'
                '<div class="panel-sub">Article-level FinBERT classifications</div>', unsafe_allow_html=True)
    sentiment_counts = pd.DataFrame({
        "Sentiment": ["Positive", "Negative", "Neutral"],
        "Articles": [positive_n, negative_n, neutral_n],
    })
    if int(sentiment_counts["Articles"].sum()) > 0:
        fig = go.Figure(data=[go.Pie(
            labels=sentiment_counts["Sentiment"], values=sentiment_counts["Articles"],
            hole=0.68, sort=False,
            marker=dict(colors=["#20a36b", "#df6868", "#7d91ad"]),
            textinfo="percent", hovertemplate="%{label}: %{value}<extra></extra>",
        )])
        fig.update_layout(
            height=245, margin=dict(l=0, r=0, t=5, b=5),
            paper_bgcolor="white", showlegend=True,
            legend=dict(orientation="h", y=-0.08, x=0.05),
            annotations=[dict(
                text=f"{int(sentiment_counts['Articles'].sum()):,}<br><span style='font-size:10px'>Articles</span>",
                x=0.5, y=0.5, showarrow=False, font=dict(size=20, color="#17243a")
            )],
        )
        st.plotly_chart(fig, use_container_width=True, config={"displayModeBar": False})
    else:
        show_empty("No article-level sentiment data is available.")
    st.markdown("</div>", unsafe_allow_html=True)

with trend_col:
    st.markdown('<div class="panel"><div class="panel-title">Trending News · Top 5</div>'
                '<div class="panel-sub">Ranked by absolute sentiment score, not by market impact</div>',
                unsafe_allow_html=True)
    if selected_news.empty:
        show_empty("No trending articles are available.")
    else:
        trending = selected_news.copy()
        trending["sentiment_score"] = pd.to_numeric(trending["sentiment_score"], errors="coerce")
        trending["strength"] = trending["sentiment_score"].abs()
        trending = trending.sort_values("strength", ascending=False).head(5)
        for rank, (_, row) in enumerate(trending.iterrows(), start=1):
            label = str(row.get("sentiment") or sentiment_label(row.get("sentiment_score")))
            st.markdown(
                f'<div class="news-item"><div class="news-head">{rank}. {row.get("headline") or "Headline unavailable"}</div>'
                f'<div class="news-meta">{row.get("symbol", "")} · {row.get("source") or "Unknown source"}'
                f' · Score: {safe_float(row.get("sentiment_score"), 3)}'
                f' &nbsp;&nbsp;{sentiment_pill(label)}</div></div>',
                unsafe_allow_html=True,
            )
    st.markdown("</div>", unsafe_allow_html=True)


# ---------------------------------------------------------------------
# Alerts and footer
# ---------------------------------------------------------------------
with st.expander(f"⚠️ Gold alerts ({len(selected_alerts)})", expanded=False):
    if selected_alerts.empty:
        show_empty("No alerts have been recorded.")
    else:
        alert_view = selected_alerts.rename(columns={
            "symbol": "Ticker", "window_start": "Window", "alert_type": "Alert type",
            "alert_message": "Reason", "sentiment_score": "Sentiment",
            "price_change_pct": "Price change %", "created_at": "Created at",
        })
        for column in ("Window", "Created at"):
            if column in alert_view.columns:
                alert_view[column] = alert_view[column].map(
                    lambda value: value.strftime("%d %b %Y, %H:%M IST")
                    if pd.notna(value) else "—"
                )
        st.dataframe(alert_view, use_container_width=True, hide_index=True)

st.markdown(
    f'<div class="small-muted" style="text-align:center;padding:18px 0 4px;">'
    f'FinTel · Gold V4 PostgreSQL Dashboard · {PG_DB}.{PG_SCHEMA} · '
    f'Refreshed {datetime.now(IST).strftime("%d %b %Y, %I:%M:%S %p IST")}</div>',
    unsafe_allow_html=True,
)

TIME_RANGES = {
    "15M": timedelta(minutes=15),
    "30M": timedelta(minutes=30),
    "1H": timedelta(hours=1),
    "1D": timedelta(days=1),
    "1W": timedelta(days=7),
}

def filter_by_time_range(df, timestamp_column, range_key, reference_time=None):
    """Filter a DataFrame to an IST rolling range without re-localizing aware timestamps."""
    if df.empty or timestamp_column not in df:
        return df.copy(), None, None

    filtered = df.copy()
    timestamps = pd.to_datetime(filtered[timestamp_column], errors="coerce")
    if getattr(timestamps.dt, "tz", None) is None:
        timestamps = timestamps.dt.tz_localize(IST)
    else:
        timestamps = timestamps.dt.tz_convert(IST)
    filtered[timestamp_column] = timestamps

    if reference_time is None:
        reference_time = timestamps.max()
    else:
        reference_time = pd.Timestamp(reference_time)
        if reference_time.tzinfo is None:
            reference_time = reference_time.tz_localize(IST)
        else:
            reference_time = reference_time.tz_convert(IST)

    if pd.isna(reference_time):
        return filtered, None, None

    cutoff = reference_time - TIME_RANGES.get(range_key, TIME_RANGES["1D"])
    return filtered[timestamps >= cutoff].copy(), cutoff, reference_time
