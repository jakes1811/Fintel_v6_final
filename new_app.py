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
from datetime import datetime, timedelta, timezone
from html import escape
from plotly.subplots import make_subplots
 
import pandas as pd
import plotly.graph_objects as go
import streamlit as st
from dotenv import load_dotenv
from zoneinfo import ZoneInfo
 
try:
    import psycopg
except ImportError:
    psycopg = None
 
 
# ---------------------------------------------------------------------
# Page setup and styling
# ---------------------------------------------------------------------
st.set_page_config(
    page_title="FinTel | Market Intelligence",
    page_icon="📈",
    layout="wide",
    initial_sidebar_state="expanded",
)
 
ROOT = Path(__file__).resolve().parent.parent
if not (ROOT / ".env").exists():
    ROOT = Path(__file__).resolve().parent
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
 
 
@st.cache_data(ttl=60, show_spinner=False)
def read_sql(query: str, params: tuple = ()) -> pd.DataFrame:
    with get_connection() as conn:
        return pd.read_sql_query(query, conn, params=params)
 
 
def table(name: str) -> str:
    return f'"{PG_SCHEMA}"."{name}"'
 
 
IST = ZoneInfo('Asia/Kolkata')
UTC = timezone.utc

def to_ist_display(value):
    """Convert stored UTC timestamps to IST for display."""
    if pd.isna(value):
        return pd.NaT

    timestamp = pd.Timestamp(value)
    if timestamp.tzinfo is None:
        timestamp = timestamp.tz_localize('UTC')

    return timestamp.tz_convert(IST)


def to_computed_at_ist(value):
    """Display computed_at as a stored wall-clock IST value."""
    if pd.isna(value):
        return pd.NaT

    timestamp = pd.Timestamp(value)
    timestamp = timestamp.tz_localize(None) if timestamp.tzinfo is not None else timestamp
    return timestamp.tz_localize(IST)


st.markdown('''<style>
/* FinTel branded sidebar: brand and app description only; main navigation uses full-width tabs. */
[data-testid="stSidebar"] {
    display: block !important;
    min-width: 255px;
    max-width: 255px;
    background: #102a43;
    border-right: 1px solid #dbe4ee;
}
[data-testid="stSidebar"] > div:first-child { padding: 1.35rem 1rem 1rem; }
[data-testid="stSidebar"] [data-testid="stMarkdownContainer"] p { color: #d8e6f2; }
[data-testid="stSidebarCollapsedControl"] { display: flex !important; }

/* Larger, more comfortable typography throughout the application. */
html, body, [class*="css"] { font-size: 16px; }
.block-container { padding: 1.15rem 1.8rem 1.6rem !important; max-width: 1800px; }
.ft-brand { font-size: 32px; }
.ft-sub { font-size: 13px; }
.ft-live { font-size: 14px; }
.ft-updated { font-size: 13px; }
[data-testid="stMarkdownContainer"] p { font-size: 15px; }
[data-testid="stCaptionContainer"] { font-size: 13px; }
[data-testid="stButton"] button { min-height: 44px; font-size: 15px; }
[data-testid="stButton"] button[kind="secondary"] { font-size: 22px; font-weight: 800; min-height: 48px; }
[data-testid="stSelectbox"] label, [data-testid="stRadio"] label { font-size: 14px !important; }
[data-testid="stSelectbox"] * { font-size: 15px !important; }
.kpi { padding: 17px 18px; min-height: 116px; }
.kpi-label { font-size: 12px; }
.kpi-value { font-size: 30px; }
.kpi-note { font-size: 12px; }
.panel { padding: 17px 19px; margin-bottom: 12px; }
.panel-title { font-size: 18px; }
.panel-sub { font-size: 13px; }
.news-item { padding: 10px 0; }
.news-head { font-size: 15px; line-height: 1.48; }
.news-meta { font-size: 12px; }
.pill-pos, .pill-neg, .pill-neu { font-size: 11px; padding: 3px 8px; }
.small-muted { font-size: 12px; }
[data-testid="stDataFrame"] * { font-size: 13.5px !important; }
[data-testid="stExpander"] * { font-size: 14px; }

/* Page-turner navigation with centered previous/next controls. */
.ft-page-nav { text-align:center; padding: 2px 8px 8px; }
.ft-page-title { color:#173b5b; font-family:Manrope,sans-serif; font-size:23px; font-weight:850; line-height:1.2; }
.ft-page-step { color:#718096; font-size:11px; font-weight:750; letter-spacing:1px; margin-top:4px; }
.ft-page-progress { height:4px; max-width:250px; margin:10px auto 0; background:#e5edf5; border-radius:99px; overflow:hidden; }
.ft-page-progress span { display:block; height:100%; background:linear-gradient(90deg,#2463eb,#14b8a6); border-radius:99px; }

/* Sidebar brand block and duplicate navigation shortcuts. */
.ft-side-brand { display:flex; align-items:center; gap:11px; padding: 8px 5px 18px; }
[data-testid="stSidebar"] [data-testid="stButton"] button {
    width:100%; min-height:46px; text-align:left; justify-content:flex-start;
    border:1px solid rgba(213,230,244,.20); border-radius:10px;
    background:rgba(255,255,255,.07); color:#edf5fb; font-size:15px;
    font-weight:750; padding:9px 13px; margin:3px 0;
}
[data-testid="stSidebar"] [data-testid="stButton"] button:hover {
    border-color:#7fb5e8; background:rgba(59,130,246,.24); color:#fff;
}
.ft-side-nav-label { color:#9fb9ce; font-size:11px; font-weight:850; letter-spacing:1.2px;
    margin:22px 4px 8px; }
.ft-side-mark { width:46px; height:46px; border-radius:13px; display:flex; align-items:center; justify-content:center;
    background:linear-gradient(135deg,#3b82f6,#14b8a6); color:#fff; font-family:Manrope,sans-serif; font-size:19px; font-weight:900;
    box-shadow:0 7px 18px rgba(0,0,0,.2); }
.ft-side-name { color:#fff; font-family:Manrope,sans-serif; font-size:23px; font-weight:850; line-height:1.05; }
.ft-side-tag { color:#a9c2d6; font-size:10px; font-weight:750; letter-spacing:1.1px; margin-top:5px; }
.ft-side-about { margin: 8px 3px 0; padding: 15px 13px; border:1px solid rgba(213,230,244,.18); border-radius:12px;
    background:rgba(255,255,255,.055); color:#dce9f3; }
.ft-side-about-title { color:#fff; font-size:14px; font-weight:800; margin-bottom:7px; }
.ft-side-about p { color:#c2d4e2 !important; font-size:12.5px !important; line-height:1.55; margin:0; }
.ft-about-strip { display:flex; align-items:flex-start; gap:12px; padding:13px 16px; margin: 4px 0 17px;
    border:1px solid #dce7f1; border-radius:12px; background:linear-gradient(100deg,#eef5fb,#ffffff); }
.ft-about-icon { font-size:22px; line-height:1.2; }
.ft-about-title { color:#173b5b; font-size:15px; font-weight:850; margin-bottom:3px; }
.ft-about-copy { color:#61758a; font-size:13px; line-height:1.5; }
</style>''', unsafe_allow_html=True)

st.sidebar.markdown('''<div class="ft-side-brand">
    <div class="ft-side-mark">FT</div>
    <div><div class="ft-side-name">FinTel</div><div class="ft-side-tag">MARKET INTELLIGENCE</div></div>
</div>
<div class="ft-side-about">
    <div class="ft-side-about-title">About this application</div>
    <p>FinTel brings financial news and stock-market data together. It presents processed market metrics, news sentiment and pipeline audit information from the Gold layer in one place.</p>
</div>''', unsafe_allow_html=True)


@st.cache_data(ttl=300, show_spinner=False, max_entries=24)
def load(name, symbol=None):
    # Cache the fully processed dataframe, not just the raw SQL result.
    # This avoids repeating copies, timezone conversions and numeric coercion
    # every time Streamlit reruns after a navigation click.
    query = f'SELECT * FROM {table(name)}'
    params = ()
    if symbol is not None:
        query += ' WHERE UPPER(symbol) = %s'
        params = (symbol,)
    df = read_sql(query, params).copy()
    for c in ('published_at','processed_at','window_start','window_end','latest_news_time','created_at','started_at','completed_at'):
        if c in df:
            df[c] = df[c].map(to_ist_display)
    if 'computed_at' in df:
        df['computed_at'] = df['computed_at'].map(to_computed_at_ist)
    for c in ('price_first','price_last','price_high','price_low','price_change_pct','day_change_pct','avg_sentiment','sentiment_score','tick_count'):
        if c in df: df[c] = pd.to_numeric(df[c], errors='coerce')
    return df


def fmt_time(v):
    if pd.isna(v):
        return '—'
    t = pd.Timestamp(v)
    if t.tzinfo is None:
        t = t.tz_localize('UTC').tz_convert(IST)
    else:
        t = t.tz_convert(IST)
    return t.strftime('%d %b %Y, %H:%M:%S') + ' IST'


def fmt_computed_at(v):
    if pd.isna(v):
        return '—'
    t = pd.Timestamp(v)
    if t.tzinfo is None:
        t = t.tz_localize(IST)
    else:
        t = t.tz_convert(IST)
    return t.strftime('%d %b %Y, %H:%M:%S') + ' IST'


def fmt_window(a,b):
    return f'{fmt_time(a)} → {fmt_time(b)}'


TIME_RANGES = {
    '15M': timedelta(minutes=15),
    '30M': timedelta(minutes=30),
    '1H': timedelta(hours=1),
    '1D': timedelta(days=1),
    '1W': timedelta(days=7),
}


def filter_by_time_range(df, timestamp_column, range_key, reference_time=None):
    """Filter a DataFrame to a rolling range ending at the latest visible timestamp."""
    if df.empty or timestamp_column not in df:
        return df.copy(), None, None

    filtered = df.copy()
    timestamps = pd.to_datetime(filtered[timestamp_column], errors='coerce')
    timestamps = timestamps.dt.tz_localize(IST) if timestamps.dt.tz is None else timestamps.dt.tz_convert(IST)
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

    cutoff = reference_time - TIME_RANGES.get(range_key, TIME_RANGES['1D'])
    return filtered[timestamps >= cutoff].copy(), cutoff, reference_time


def kpis(items):
    for col,(label,value,note) in zip(st.columns(len(items)),items):
        with col:
            st.markdown(f'<div class="kpi"><div class="kpi-label">{escape(label)}</div><div class="kpi-value">{escape(str(value))}</div><div class="kpi-note">{escape(note)}</div></div>',unsafe_allow_html=True)


def heading(title, sub=''):
    st.markdown(f'<div class="panel-title">{escape(title)}</div><div class="panel-sub">{escape(sub)}</div>',unsafe_allow_html=True)


def news_feed(df, height=430):
    if df.empty:
        st.info('No news available for this selection.')
        return
    df = df.sort_values('published_at',ascending=False,na_position='last')
    # Scroll inside the card; every stored article-symbol row remains accessible.
    parts=[]
    for r in df.itertuples():
        label=str(r.sentiment).title() if pd.notna(r.sentiment) else 'Unknown'
        css={'Positive':'pill-pos','Negative':'pill-neg'}.get(label,'pill-neu')
        headline = escape(str(r.headline))
        raw_url = getattr(r, 'url', None)
        if raw_url is not None and pd.notna(raw_url):
            raw_url = str(raw_url).strip()
            if raw_url.lower().startswith(('http://', 'https://')):
                headline = f'<a href="{escape(raw_url, quote=True)}" target="_blank" rel="noopener noreferrer">{headline}</a>'
        parts.append(f'<div class="news-item"><div class="news-head">{headline}</div><div class="news-meta">{escape(str(r.symbol))} · {escape(str(r.source))} · {fmt_time(r.published_at)} &nbsp; <span class="{css}">{escape(label)}</span></div></div>')
    st.markdown(f'<div style="max-height:{height}px;overflow-y:auto;padding-right:9px">'+''.join(parts)+'</div>',unsafe_allow_html=True)


def analytics_utc_wallclock_as_ist(values):
    """Treat a UTC wall-clock value incorrectly tagged as +05:30 as IST.

    The diagnostic query showed that Gold window_start/window_end values
    have an underlying UTC wall-clock matching the pipeline's IST clock.
    Example: stored 19:46+05:30 -> UTC wall-clock 14:16 -> intended 14:16 IST.
    This is an Analytics-only correction; it does not modify PostgreSQL.
    """
    parsed = pd.to_datetime(values, errors='coerce', utc=True)
    return (
        parsed.dt.tz_convert('UTC')
        .dt.tz_localize(None)
        .dt.tz_localize(IST)
    )


@st.cache_data(ttl=300, show_spinner=False, max_entries=48)
def load_analytics_timestamps(name, symbol):
    """Load Analytics data and apply the timestamp semantics verified in PostgreSQL.

    Gold window_start/window_end are mis-tagged by +05:30 and must be
    reinterpreted from their UTC wall-clock as IST. gold_stock_metrics.computed_at
    has the same issue. gold_sentiment_price.computed_at is already correct.
    Dashboard and Audit loaders are deliberately untouched.
    """
    if not symbol:
        return pd.DataFrame()

    query = f'SELECT * FROM {table(name)} WHERE UPPER(symbol) = %s'
    df = read_sql(query, (symbol,)).copy()

    timestamp_columns = (
        'published_at', 'processed_at', 'event_time',
        'window_start', 'window_end', 'latest_news_time',
        'computed_at', 'created_at'
    )
    for column in timestamp_columns:
        if column not in df.columns:
            continue

        if column in ('window_start', 'window_end'):
            # Both Gold tables show the same incorrect +05:30 tagging for
            # windows. Reinterpret their UTC wall-clock as the intended IST.
            df[column] = analytics_utc_wallclock_as_ist(df[column])
        elif column == 'computed_at' and name == 'gold_stock_metrics':
            # The diagnostic shows stock_metrics computed_at has the same
            # offset-tagging problem; sentiment_price computed_at is correct.
            df[column] = analytics_utc_wallclock_as_ist(df[column])
        else:
            # Other timestamps, including gold_sentiment_price.computed_at,
            # represent valid instants and receive a normal UTC -> IST conversion.
            df[column] = pd.to_datetime(
                df[column], errors='coerce', utc=True
            ).dt.tz_convert(IST)

    for column in (
        'price_first', 'price_last', 'price_high', 'price_low',
        'price_change_pct', 'day_change_pct', 'avg_sentiment',
        'sentiment_score', 'tick_count'
    ):
        if column in df.columns:
            df[column] = pd.to_numeric(df[column], errors='coerce')

    return df


def analytics_plot_timestamp(series):
    """Convert actual instants to naive IST wall-clock values for Plotly."""
    values = pd.to_datetime(series, errors='coerce', utc=True)
    return values.dt.tz_convert(IST).dt.tz_localize(None)


def chart(stock, joined, symbol, cutoff=None, reference_time=None):
    fig = make_subplots(specs=[[{'secondary_y': True}]])

    s = stock.copy()
    j = joined.copy()

    # Convert actual instants to IST wall-clock coordinates before Plotly.
    if not s.empty and 'window_end' in s:
        s['_plot_window_end'] = analytics_plot_timestamp(s['window_end'])
        s = s.sort_values('_plot_window_end')
    else:
        s['_plot_window_end'] = pd.Series(dtype='datetime64[ns]')

    if not j.empty and 'window_end' in j:
        j['_plot_window_end'] = analytics_plot_timestamp(j['window_end'])
        j = j.sort_values('_plot_window_end')
    else:
        j['_plot_window_end'] = pd.Series(dtype='datetime64[ns]')

    fig.add_trace(
        go.Scatter(
            x=s['_plot_window_end'],
            y=s.get('price_last', []),
            name='Stock price (₹)',
            mode='lines+markers',
            line=dict(color='#2463eb', width=2.5),
            connectgaps=False,
            hovertemplate='%{x|%d %b %Y, %H:%M:%S} IST<br>Price: ₹%{y:.2f}<extra></extra>',
        ),
        secondary_y=False,
    )

    if not j.empty:
        j['headline_hover'] = j['latest_headline'].fillna('').map(
            lambda x: escape(str(x))
        )

    fig.add_trace(
        go.Scatter(
            x=j['_plot_window_end'],
            y=j.get('avg_sentiment', []),
            name='Associated news sentiment',
            mode='lines+markers',
            line=dict(color='#dc8b24', width=2),
            text=j.get('headline_hover', []),
            hovertemplate=(
                '%{x|%d %b %Y, %H:%M:%S} IST<br>'
                '%{text}<br>Sentiment: %{y:.3f}<extra></extra>'
            ),
            connectgaps=False,
        ),
        secondary_y=True,
    )

    fig.update_yaxes(
        title_text='Stock price (₹)', secondary_y=False, gridcolor='#e7edf5'
    )
    fig.update_yaxes(
        title_text='Sentiment score',
        range=[-1.05, 1.05],
        secondary_y=True,
        showgrid=False,
    )

    plot_range = None
    if cutoff is not None and reference_time is not None:
        start = pd.Timestamp(cutoff)
        end = pd.Timestamp(reference_time)
        if start.tzinfo is not None:
            start = start.tz_convert(IST).tz_localize(None)
        if end.tzinfo is not None:
            end = end.tz_convert(IST).tz_localize(None)
        plot_range = [start, end]

    fig.update_xaxes(
        title='Window end (IST)',
        tickformat='%d %b %H:%M',
        rangeslider=dict(visible=False),
        range=plot_range,
    )
    fig.update_layout(
        height=390,
        margin=dict(l=14, r=14, t=18, b=18),
        paper_bgcolor='white',
        plot_bgcolor='white',
        font=dict(size=13, color='#334155'),
        legend=dict(orientation='h', y=1.12),
        hovermode='x unified',
        dragmode='zoom',
    )
    st.plotly_chart(
        fig,
        use_container_width=True,
        config={
            'scrollZoom': True,
            'displayModeBar': True,
            'doubleClick': 'reset',
            'modeBarButtonsToRemove': ['lasso2d', 'select2d'],
        },
    )

    if not symbol:
        st.caption('Select a company to load its price and sentiment history.')
    elif s.empty:
        st.info('No stock windows for this company.')
    if symbol and j.empty:
        st.info('No integrated Gold windows yet. Stock price is still displayed if available.')


AUDIT_ALIASES={
 'audit_id':('audit_id',),'run_id':('run_id', 'query_run_id'),'batch_id':('batch_id','microbatch_id','micro_batch_id'),
 'status':('status','batch_status'),'input_tick_count':('input_tick_count','input_ticks','tick_input_count','ticks_processed','tick_count'),
 'input_news_count':('input_news_count','input_news','news_input_count','news_processed','news_count'),
 'late_records':('late_records','late_record_count','late_count','dropped_late_records'),
 'started_at':('started_at','start_time','batch_start_time'),'completed_at':('completed_at','end_time','batch_end_time'),
 'duration':('duration','duration_ms','duration_seconds','duration_sec','duration_s','processing_duration_ms')}


@st.cache_data(ttl=300, show_spinner=False, max_entries=2)
def discover_audit_tables():
    """Cache schema metadata; table discovery does not need to run on every rerun."""
    return read_sql(
        "SELECT table_schema, table_name, column_name "
        "FROM information_schema.columns "
        "WHERE table_schema NOT IN ('pg_catalog','information_schema') "
        "AND table_schema NOT LIKE 'pg_toast%%' "
        "ORDER BY table_schema, table_name, ordinal_position"
    )


def audit_data():
    meta = discover_audit_tables()
    candidates=[]
    override=env('FINTEL_PG_AUDIT_TABLE','')
    for (schema,name),g in meta.groupby(['table_schema','table_name']):
        cols=set(g.column_name)
        mapping={k:next((a for a in aliases if a in cols),None) for k,aliases in AUDIT_ALIASES.items()}
        score=sum(v is not None for v in mapping.values())
        if override:
            if override not in (name,f'{schema}.{name}'): continue
        elif not ('audit' in name.lower() or (mapping['batch_id'] and mapping['run_id'] and mapping['status'])): continue
        candidates.append((score,schema==PG_SCHEMA,schema,name,mapping))
    if not candidates: return None,None,None
    candidates.sort(key=lambda x:(x[0],x[1]),reverse=True)
    options=[f'{c[2]}.{c[3]}' for c in candidates]
    choice=st.selectbox('Audit source',options) if len(options)>1 else options[0]
    _,_,schema,name,mapping=candidates[options.index(choice)]
    quote=lambda x:'"'+x.replace('"','""')+'"'
    raw=read_sql(f'SELECT * FROM {quote(schema)}.{quote(name)}').copy()
    return raw,mapping,choice

def audit_view():
    try: raw,mapping,source=audit_data()
    except Exception as exc:
        st.error(f'Unable to read audit data: {exc}'); return
    if raw is None:
        st.warning('No audit table discovered. Set FINTEL_PG_AUDIT_TABLE=schema.table in .env once the audit table is available.'); return
    out=pd.DataFrame(index=raw.index)
    for k,v in mapping.items(): out[k]=raw[v] if v else pd.NA
    for c in ('started_at','completed_at'):
        out[c]=pd.to_datetime(out[c].map(to_ist_display),utc=True).dt.tz_convert(IST)
    if not mapping['duration']:
        out['duration']=(out.completed_at-out.started_at).dt.total_seconds(); unit='seconds (derived)'
    elif mapping['duration'].endswith('_ms'): unit='ms'
    elif mapping['duration'].endswith(('_seconds','_sec','_s')): unit='seconds'
    else: unit='stored unit'
    def count(c):
        values=pd.to_numeric(out[c],errors='coerce'); return f'{values.sum():,.0f}' if values.notna().any() else '—'
    kpis([('TICKS PROCESSED',count('input_tick_count'),'Sum of recorded batch input counts'),('NEWS PROCESSED',count('input_news_count'),'Sum of recorded batch input counts')])
    st.caption(f'Source: {source}. Counts include all recorded batches/statuses and may include retries; not unique events or confirmed successful outputs.')
    with st.container(border=True):
        heading('Pipeline audit history','Batch execution records · all timestamps IST')
        missing=[k for k,v in mapping.items() if not v and k!='duration']
        if missing: st.warning('Unmapped fields: '+', '.join(missing))
        out=out.sort_values('started_at',ascending=False,na_position='last')
        for c in ('started_at','completed_at'): out[c]=out[c].map(fmt_time)
        labels={c:c.replace('_',' ').title() for c in out.columns}; labels.update({'audit_id':'Audit ID','run_id':'Run ID','batch_id':'Batch ID','duration':f'Duration ({unit})'})
        st.dataframe(out.rename(columns=labels),hide_index=True,use_container_width=True,height=360)

# Main page
# Load data lazily for the active page. This avoids reading all Gold tables
# when moving from Dashboard to Analytics or Audit.
current_page = int(st.session_state.get('fintel_current_page', 0))

@st.cache_data(ttl=300, show_spinner=False)
def get_company_symbols():
    query = f'''
        SELECT DISTINCT UPPER(symbol) AS symbol FROM {table('gold_news_sentiment')}
        UNION
        SELECT DISTINCT UPPER(symbol) AS symbol FROM {table('gold_stock_metrics')}
        UNION
        SELECT DISTINCT UPPER(symbol) AS symbol FROM {table('gold_sentiment_price')}
        ORDER BY symbol
    '''
    result = read_sql(query)
    return result['symbol'].dropna().astype(str).tolist()

try:
    if current_page == 0:
        news = load('gold_news_sentiment')
        stock = load('gold_stock_metrics')
        joined = load('gold_sentiment_price')
        symbols = sorted(set().union(*(set(d.symbol.dropna().astype(str).str.upper()) for d in (news, stock, joined))))
        latest = max(
            [df[c].max() for df, c in [(news, 'processed_at'), (stock, 'computed_at'), (joined, 'computed_at')]
             if c in df and df[c].notna().any()],
            default=pd.NaT
        )
    else:
        news = pd.DataFrame()
        stock = pd.DataFrame()
        joined = pd.DataFrame()
        symbols = get_company_symbols()
        latest = pd.NaT
except Exception as exc:
    st.error(f'Unable to load PostgreSQL Gold data: {exc}')
    st.stop()

left, right = st.columns([3, 2])
with left:
    st.markdown('<div class="ft-header"><div class="ft-brand">FinTel</div><div class="ft-sub">REAL-TIME FINANCIAL NEWS &amp; MARKET INTELLIGENCE</div></div>', unsafe_allow_html=True)
with right:
    latest_text = fmt_time(latest) if pd.notna(latest) else 'Loaded on demand'
    st.markdown(f'<div class="ft-header"><div class="ft-live">● POSTGRESQL ONLINE</div><div class="ft-updated">Latest Gold update: {latest_text}<br>Viewed: {fmt_time(datetime.now(UTC))}</div></div>', unsafe_allow_html=True)

a, b, c = st.columns([1, 4, 1])
with a:
    if st.button('Refresh data', use_container_width=True):
        st.cache_data.clear()
        st.rerun()
with b:
    st.caption('Gold V4 · 5-minute windows · India Standard Time')
with c:
    auto_refresh = st.toggle('Auto-refresh', value=True, key='global_auto_refresh')

AUTO_REFRESH_SECONDS = 15
if auto_refresh:
    @st.fragment(run_every=f"{AUTO_REFRESH_SECONDS}s")
    def global_auto_refresh():
        pass
else:
    @st.fragment(run_every=None)
    def global_auto_refresh():
        pass
global_auto_refresh()

def subset(df, s):
    return df if not s else df[df.symbol.astype(str).str.upper() == s].copy()


# ---------------------------------------------------------------------
# Page-style navigation: Dashboard -> Analytics -> Audit
# ---------------------------------------------------------------------
PAGES = ['Dashboard', 'Analytics', 'Audit']
if 'fintel_current_page' not in st.session_state:
    st.session_state['fintel_current_page'] = 0

current_page = int(st.session_state['fintel_current_page'])

# Sidebar shortcuts provide a second way to reach the same three pages.
st.sidebar.markdown('<div class="ft-side-nav-label">NAVIGATION</div>', unsafe_allow_html=True)
sidebar_page_buttons = [
    ("▦  Dashboard", 0),
    ("▤  Analytics", 1),
    ("▥  Audit", 2),
]
for button_label, page_index in sidebar_page_buttons:
    if st.sidebar.button(
        button_label,
        key=f"fintel_sidebar_page_{page_index}",
        use_container_width=True,
        type="primary" if current_page == page_index else "secondary",
    ):
        st.session_state['fintel_current_page'] = page_index
        st.rerun()

nav_left, nav_center, nav_right = st.columns([1, 5, 1], vertical_alignment='center')
with nav_left:
    if st.button('❮', key='fintel_previous_page', disabled=current_page == 0,
                 help='Go to previous page', use_container_width=True):
        st.session_state['fintel_current_page'] = max(0, current_page - 1)
        st.rerun()
with nav_center:
    st.markdown(
        f'''<div class="ft-page-nav">
            <div class="ft-page-title">{PAGES[current_page]}</div>
            <div class="ft-page-step">PAGE {current_page + 1} OF {len(PAGES)} &nbsp;·&nbsp; Use the arrows to move between sections</div>
            <div class="ft-page-progress"><span style="width:{(current_page + 1) / len(PAGES) * 100:.2f}%"></span></div>
        </div>''',
        unsafe_allow_html=True,
    )
with nav_right:
    if st.button('❯', key='fintel_next_page', disabled=current_page == len(PAGES) - 1,
                 help='Go to next page', use_container_width=True):
        st.session_state['fintel_current_page'] = min(len(PAGES) - 1, current_page + 1)
        st.rerun()

if current_page == 0:
    st.markdown('''<div class="ft-about-strip">
        <div class="ft-about-icon">📊</div>
        <div><div class="ft-about-title">Real-time financial news &amp; market intelligence</div>
        <div class="ft-about-copy">FinTel combines stock-market metrics with financial-news sentiment to help explore market movements, review company-level insights and monitor the data pipeline. Choose Dashboard for the market overview, Analytics for company-level trends, or Audit for pipeline execution details.</div></div>
    </div>''', unsafe_allow_html=True)
    selected=st.selectbox('Select company',['']+symbols,format_func=lambda s:s or 'All companies',key='dashboard_company')
    n,s,j=(subset(d,selected) for d in (news,stock,joined))
    labels=n.sentiment.fillna('').astype(str).str.strip().str.lower()
    counts=[int((labels==x).sum()) for x in ('positive','negative','neutral')]
    kpis([('TOTAL NEWS',f'{len(n):,}','Article-symbol records'),('STOCK TICKERS',s.symbol.nunique(),'Companies with stock windows'),('POSITIVE NEWS',counts[0],'FinBERT labels'),('NEGATIVE NEWS',counts[1],'FinBERT labels'),('NEUTRAL NEWS',counts[2],'FinBERT labels')])
    a,b=st.columns([1,1.25],gap='medium')
    with a:
        with st.container(border=True):
            heading('Latest News','All stored article records · newest first'); news_feed(n, height=390)
    with b:
        with st.container(border=True):
            heading('Stock Price Tracker','Latest completed window per company · IST')
            v=s.sort_values('window_end').drop_duplicates('symbol',keep='last').sort_values('symbol')
            v=v[['symbol','price_last','price_change_pct','day_change_pct','tick_count','window_end','computed_at']].copy()
            v['window_end']=v.window_end.map(fmt_time)
            v['computed_at']=v.computed_at.map(fmt_computed_at)
            v.columns=['Ticker','Last price (₹)','Window change %','Day change %','Ticks','Window end (UTC)','Computed at (IST)']
            st.dataframe(v,hide_index=True,use_container_width=True,height=390,column_config={'Last price (₹)':st.column_config.NumberColumn(format='₹ %.2f'),'Window change %':st.column_config.NumberColumn(format='%.3f%%'),'Day change %':st.column_config.NumberColumn(format='%.3f%%')})
    a,b=st.columns(2)
    with a:
        with st.container(border=True):
            heading('Sentiment Overview','Article-symbol classifications')
            if sum(counts):
                fig=go.Figure(go.Pie(labels=['Positive','Negative','Neutral'],values=counts,hole=.65,marker_colors=['#159b67','#d85b5b','#8794a7'])); fig.update_layout(height=290,margin=dict(l=8,r=8,t=8,b=8)); st.plotly_chart(fig,use_container_width=True)
            else: st.info('No classified news.')
    with b:
        with st.container(border=True):
            heading('Trending News · Top 5','Ranked by absolute sentiment score')
            news_feed(n.assign(strength=n.sentiment_score.abs()).nlargest(5,'strength'),height=290)
    if 'alert_flag' in j:
        flagged=j[j.alert_flag.astype(str).str.lower().isin(['true','1','t'])]
        with st.expander(f'Gold alerts ({len(flagged)})'):
            st.dataframe(flagged[['symbol','window_end','latest_headline','alert_reason']].assign(window_end=lambda x:x.window_end.map(fmt_time)),hide_index=True,use_container_width=True)

elif current_page == 1:
    st.markdown('''<div class="ft-about-strip">
        <div class="ft-about-icon">📊</div>
        <div><div class="ft-about-title">Real-time financial news &amp; market intelligence</div>
        <div class="ft-about-copy">FinTel combines stock-market metrics with financial-news sentiment to help explore market movements, review company-level insights and monitor the data pipeline. Choose Dashboard for the market overview, Analytics for company-level trends, or Audit for pipeline execution details.</div></div>
    </div>''', unsafe_allow_html=True)

    company_col,time_col=st.columns([1,1])
    with company_col:
        symbol=st.selectbox('Select company',['']+symbols,format_func=lambda x:x or 'Choose a company…',key='analytics_company')
    with time_col:
        st.markdown('<div style="height:1px"></div>',unsafe_allow_html=True)
        time_range=st.radio('Time range',list(TIME_RANGES.keys()),index=3,horizontal=True,key='analytics_time_range')

    # Analytics-only raw reads: convert database instants from UTC to IST once.
    # The Dashboard continues using its original dataframes and conversion logic.
    ss = load_analytics_timestamps('gold_stock_metrics', symbol)
    jj = load_analytics_timestamps('gold_sentiment_price', symbol)
    nn = load('gold_news_sentiment', symbol) if symbol else pd.DataFrame()

    reference_candidates=[]
    for df in (ss,jj):
        if not df.empty and 'window_end' in df:
            valid=df['window_end'].dropna()
            if not valid.empty:
                reference_candidates.append(pd.Timestamp(valid.max()))
    reference_time=max(reference_candidates) if reference_candidates else None

    cutoff=None
    if reference_time is not None:
        ss,cutoff,reference_time=filter_by_time_range(ss,'window_end',time_range,reference_time)
        jj,_,_=filter_by_time_range(jj,'window_end',time_range,reference_time)
        # Keep Selected Company News independent of the chart time-range filter.
        # Selecting a company shows every available article for that company.

    with st.container(border=True):
        heading('News vs Stock Price','Blue: stock price · Orange: stored associated news sentiment · shared IST timeline')
        chart(ss,jj,symbol,cutoff=cutoff,reference_time=reference_time)
    with st.container(border=True):
        heading('Integrated News & Price','One row per joined stock window · repeated headlines reflect Gold carry-forward logic')
        v=jj.sort_values('window_end',ascending=False)[['latest_headline','latest_sentiment_label','avg_sentiment','price_last','price_change_pct','latest_news_time','window_start','window_end','computed_at']].copy()
        v['window_start']=[fmt_window(a,b) for a,b in zip(v.window_start,v.window_end)]; v=v.drop(columns='window_end')
        for c in ('latest_news_time','computed_at'): v[c]=v[c].map(fmt_time)
        v.columns=['Associated news','Sentiment','Gold score','Price (₹)','Window change %','News time (IST)','Processed window (IST)','Computed at (IST)']
        st.dataframe(v,hide_index=True,use_container_width=True,height=270,column_config={'Associated news':st.column_config.TextColumn(width='large'),'Processed window (IST)':st.column_config.TextColumn(width='large'),'Price (₹)':st.column_config.NumberColumn(format='₹ %.2f'),'Gold score':st.column_config.NumberColumn(format='%.3f')})
        if symbol and v.empty: st.caption('No joined records yet. No artificial price/news matches are created.')
    with st.container(border=True):
        if symbol:
            heading('Selected Company News', f'{symbol} · Article-level FinBERT output · includes articles not yet associated with a stock window')
            if nn.empty:
                st.info(f'No article-level news is available for {symbol}.')
            else:
                news_feed(nn, height=300)
        else:
            heading('Selected Company News','Choose a company to view article-level FinBERT output')
            st.info('Select a company above to view its news.')

elif current_page == 2:
    st.markdown('''<div class="ft-about-strip">
        <div class="ft-about-icon">📊</div>
        <div><div class="ft-about-title">Real-time financial news &amp; market intelligence</div>
        <div class="ft-about-copy">FinTel combines stock-market metrics with financial-news sentiment to help explore market movements, review company-level insights and monitor the data pipeline. Choose Dashboard for the market overview, Analytics for company-level trends, or Audit for pipeline execution details.</div></div>
    </div>''', unsafe_allow_html=True)
    audit_view()