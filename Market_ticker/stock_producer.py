import os
import json
import time
import warnings
import threading
from datetime import datetime, timezone
import random
import sys
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[1]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

try:
    from dotenv import load_dotenv
    load_dotenv(PROJECT_ROOT / ".env")
except ImportError:
    pass

import requests
import truststore
from kafka import KafkaProducer
from common.durable_outbox import DurableOutbox


# ============================================================
# CONFIGURATION
# ============================================================

truststore.inject_into_ssl()

warnings.filterwarnings("ignore")

API_KEY = os.getenv("INDIANAPI_KEY", "").strip()

INDIANAPI_URL = "https://stock.indianapi.in/stock"

YAHOO_URL = (
    "https://query1.finance.yahoo.com/v8/finance/chart/"
)

ET_COMPANY_URL = (
    "https://marketservices.indiatimes.com/marketservices/company"
)


# ============================================================
# SECURITY MASTER + DYNAMIC SUBSCRIPTIONS
# Nifty 50 remains continuously active; search-triggered symbols are temporary.
# ============================================================
from dynamic_subscriptions import load_registry, active_symbols
STOCKS = load_registry()


# ============================================================
# ECONOMIC TIMES COMPANY IDS
# Existing mappings retained from your implementation.
# Additional IDs must be verified before adding.
# ============================================================

ET_COMPANY_IDS = {
    "RELIANCE": "13215",
    "TCS": "8345",
    "INFY": "10960",
    "HDFCBANK": "9195",
    "ICICIBANK": "9194",
    "TATASTEEL": "12902",
    "SBIN": "11984",
    "ITC": "13554",
    "SUNPHARMA": "9134",
    "BHARTIARTL": "2718"
}


# ============================================================
# KAFKA CONFIGURATION
# ============================================================

KAFKA_BROKER = "localhost:9092"

KAFKA_TOPIC = "stock-prices"
PRICE_MODE = os.getenv("FINTEL_PRICE_MODE", "live").strip().lower()
if PRICE_MODE not in {"live", "simulation"}:
    raise ValueError("FINTEL_PRICE_MODE must be live or simulation")
OUTBOX = DurableOutbox(os.getenv("FINTEL_STOCK_OUTBOX_DIR", "data/outbox/stock"), "stock_ticks")


# ============================================================
# INTERVAL CONFIGURATION
# ============================================================

POLL_INTERVAL = float(os.getenv("FINTEL_STOCK_POLL_SECONDS", "60"))

KAFKA_PUBLISH_INTERVAL = 0.1

REQUEST_TIMEOUT = 15

REQUEST_GAP = 0.2


# ============================================================
# KAFKA PRODUCER
# ============================================================

producer = KafkaProducer(
    bootstrap_servers=KAFKA_BROKER,
    value_serializer=lambda value: json.dumps(value).encode("utf-8"),
    key_serializer=lambda key: key.encode("utf-8") if isinstance(key, str) else key,
    acks="all",
    retries=5
)


# ============================================================
# HTTP SESSIONS
# ============================================================

api_session = requests.Session()

api_session.headers.update({
    "x-api-key": API_KEY
})


yahoo_session = requests.Session()

yahoo_session.headers.update({
    "User-Agent": "Mozilla/5.0"
})


et_session = requests.Session()

et_session.headers.update({
    "User-Agent": "Mozilla/5.0",
    "Accept": "application/json"
})


# ============================================================
# SHARED DATA AND THREAD CONTROL
# ============================================================

latest_stock_data = {}

cache_lock = threading.Lock()

stop_event = threading.Event()


def get_timestamp():

    return datetime.now(timezone.utc).isoformat()


# ============================================================
# UPDATE LATEST PRICE CACHE
# ============================================================

def update_cache(message):
    symbol = message["symbol"]
    normalized = message.copy()
    normalized.setdefault("fetched_at", get_timestamp())
    normalized.setdefault("timestamp", normalized["fetched_at"])
    normalized.setdefault("event_time", normalized["timestamp"])
    with cache_lock:
        latest_stock_data[symbol] = normalized
    # In live mode each upstream refresh is a distinct event; simulation emits
    # its own 100 ms ticks from the cached session baseline.
    if PRICE_MODE == "live":
        OUTBOX.enqueue(normalized, event_id=f"{symbol}:{normalized['fetched_at']}")


# ============================================================
# INDIANAPI - PRIMARY SOURCE
# ============================================================

def fetch_indianapi(symbol):

    stock = STOCKS[symbol]

    response = api_session.get(
        INDIANAPI_URL,
        params={"name": stock["name"]},
        timeout=REQUEST_TIMEOUT
    )

    response.raise_for_status()

    data = response.json()

    current_price = (
        data.get("currentPrice", {}).get("NSE")
    )

    if current_price is None:

        raise ValueError("NSE price unavailable")

    current_price = float(current_price)

    percent_change = data.get("percentChange")

    change = None

    if percent_change is not None:

        percent_change = float(percent_change)

        if percent_change > -100:

            previous_close = (
                current_price / (1 + percent_change / 100)
            )

            change = current_price - previous_close

    return {
        "symbol": symbol,
        "yahoo_symbol": stock["yahoo_symbol"],
        "current_price": current_price,
        "previous_close": float(data.get("previousClose") or data.get("previous_close") or (current_price - change if change is not None else current_price)),
        "change": change,
        "change_percent": percent_change,
        "currency": "INR",
        "source": "IndianAPI",
        "timestamp": get_timestamp(),
        "fetched_at": get_timestamp()
    }


# ============================================================
# YAHOO FINANCE - FALLBACK 1
# ============================================================

def fetch_yahoo(symbol):

    stock = STOCKS[symbol]

    yahoo_symbol = stock["yahoo_symbol"]

    response = yahoo_session.get(
        f"{YAHOO_URL}{yahoo_symbol}",
        params={
            "range": "1d",
            "interval": "1m"
        },
        timeout=REQUEST_TIMEOUT
    )

    response.raise_for_status()

    data = response.json()

    results = data.get("chart", {}).get("result")

    if not results:

        raise ValueError("Yahoo data unavailable")

    stock_data = results[0]

    meta = stock_data.get("meta", {})

    current_price = meta.get("regularMarketPrice")

    previous_close = meta.get("previousClose")

    if previous_close is None:

        previous_close = meta.get("chartPreviousClose")

    if current_price is None:

        raise ValueError("Yahoo current price unavailable")

    if previous_close is None:

        raise ValueError("Yahoo previous close unavailable")

    current_price = float(current_price)

    previous_close = float(previous_close)

    if previous_close == 0:

        raise ValueError("Previous close is zero")

    change = current_price - previous_close

    change_percent = (
        change / previous_close
    ) * 100

    market_timestamp = meta.get("regularMarketTime")

    if market_timestamp:

        source_timestamp = datetime.fromtimestamp(
            market_timestamp,
            tz=timezone.utc
        ).isoformat()

    else:

        source_timestamp = get_timestamp()

    return {
        "symbol": symbol,
        "yahoo_symbol": yahoo_symbol,
        "current_price": current_price,
        "previous_close": previous_close,
        "change": change,
        "change_percent": change_percent,
        "currency": meta.get("currency", "INR"),
        "source": "Yahoo Finance",
        "timestamp": source_timestamp,
        "fetched_at": get_timestamp()
    }


# ============================================================
# ECONOMIC TIMES - FALLBACK 2
# ============================================================

def fetch_economic_times(symbol):

    stock = STOCKS[symbol]

    company_id = ET_COMPANY_IDS.get(symbol)

    if not company_id:

        raise ValueError(
            f"ET company ID not configured for {symbol}"
        )

    response = et_session.get(
        ET_COMPANY_URL,
        params={
            "companyid": company_id,
            "companytype": "equity"
        },
        timeout=REQUEST_TIMEOUT
    )

    response.raise_for_status()

    data = response.json()

    nse = data.get("nse")

    if not isinstance(nse, dict):

        raise ValueError("ET NSE data unavailable")

    current_price = nse.get("current")

    change = nse.get("absoluteChange")

    change_percent = nse.get("percentChange")

    if current_price is None:

        raise ValueError("ET current price missing")

    if change_percent is None:

        raise ValueError("ET percentage change missing")

    return {
        "symbol": symbol,
        "yahoo_symbol": stock["yahoo_symbol"],
        "current_price": float(current_price),
        "previous_close": float(nse.get("previousClose") or (float(current_price) - float(change or 0))),
        "change": (
            float(change) if change is not None else None
        ),
        "change_percent": float(change_percent),
        "currency": "INR",
        "source": "Economic Times",
        "timestamp": (
            nse.get("updatedDateTime") or get_timestamp()
        ),
        "fetched_at": get_timestamp()
    }


# ============================================================
# STOCK FETCHING WITH FALLBACK
# ============================================================

def process_stock(symbol):

    # --------------------------------------------------------
    # STEP 1: INDIANAPI
    # --------------------------------------------------------

    try:

        message = fetch_indianapi(symbol)
        message.setdefault("fetched_at", get_timestamp())
        message.setdefault("timestamp", message["fetched_at"])

        update_cache(message)

        return message

    except Exception as error:

        print()

    # --------------------------------------------------------
    # STEP 2: YAHOO FINANCE
    # --------------------------------------------------------

    try:

        message = fetch_yahoo(symbol)
        message.setdefault("fetched_at", get_timestamp())
        message.setdefault("timestamp", message["fetched_at"])

        update_cache(message)

        return message

    except Exception as error:

        print(
            f"[YAHOO FAILED] {symbol}: {error}"
        )

    # --------------------------------------------------------
    # STEP 3: ECONOMIC TIMES
    # --------------------------------------------------------

    try:

        message = fetch_economic_times(symbol)
        message.setdefault("fetched_at", get_timestamp())
        message.setdefault("timestamp", message["fetched_at"])

        update_cache(message)

        return message

    except Exception as error:

        print(
            f"[ET FAILED] {symbol}: {error}"
        )

    print(
        f"[ALL SOURCES FAILED] {symbol}"
    )

    return None


# ============================================================
# STOCK FETCHER THREAD - CONFIGURABLE POLLING INTERVAL
# ============================================================

def stock_fetcher():
    print("[FETCHER] Started | mode=", PRICE_MODE)
    while not stop_event.is_set():
        cycle_start = time.monotonic()
        current_symbols = active_symbols()
        print(f"[FETCHER] Active symbols: {len(current_symbols)}")
        for symbol in current_symbols:
            if stop_event.is_set(): break
            message = process_stock(symbol)
            if message:
                print(f"[FETCHED] {symbol} | ₹{message['current_price']:.2f} | {message.get('source')}")
            if stop_event.wait(REQUEST_GAP): break
        if PRICE_MODE == "simulation":
            # One real provider snapshot initializes previous-session/current baseline.
            print("[SIMULATION] Baselines initialized; GBM ticks are generated by publisher.")
            return
        remaining=max(0, POLL_INTERVAL-(time.monotonic()-cycle_start))
        if not stop_event.is_set(): stop_event.wait(remaining)
    print("[FETCHER] Stopped")


# ============================================================
# KAFKA PUBLISHER THREAD - EVERY 100 MILLISECONDS
# ============================================================

simulation_prices = {}

def _simulation_tick(snapshot):
    """Generate GBM ticks at 100 ms, initialized from previous session close."""
    dt = 0.1 / (252.0 * 6.5 * 60.0 * 60.0)
    sigma = float(os.getenv("FINTEL_GBM_ANNUAL_VOLATILITY", "0.25"))
    mu = float(os.getenv("FINTEL_GBM_ANNUAL_DRIFT", "0.05"))
    now = get_timestamp(); events=[]
    for item in snapshot:
        symbol=item["symbol"]
        previous=float(simulation_prices.get(symbol) or item.get("previous_close") or item["current_price"])
        z=random.gauss(0.0,1.0)
        price=max(0.01,previous*__import__('math').exp((mu-0.5*sigma*sigma)*dt+sigma*(dt**0.5)*z))
        simulation_prices[symbol]=price
        session_base=float(item.get("previous_close") or item["current_price"])
        simulated=item.copy()
        simulated.update({"current_price":price,"previous_close":session_base,"change":price-session_base,
            "change_percent":((price-session_base)/session_base)*100.0 if session_base else 0.0,
            "source":"GBM Simulation","mode":"simulation","timestamp":now,
            "event_time":now,"fetched_at":now,"ingested_at":now})
        with cache_lock: latest_stock_data[symbol]=simulated
        simulated["event_id"]=f"{symbol}:{now}"; events.append(simulated)
    if events: OUTBOX.enqueue_many(events)


def kafka_publisher():
    print(f"[KAFKA PUBLISHER] Started | mode={PRICE_MODE} | outbox={OUTBOX.pending}")
    interval = 0.1 if PRICE_MODE == "simulation" else KAFKA_PUBLISH_INTERVAL
    published_count = 0
    preview_last_written = {}
    while not stop_event.is_set():
        loop_start=time.monotonic()
        if PRICE_MODE == "simulation":
            active=set(active_symbols())
            with cache_lock:
                known=set(latest_stock_data)
            missing=sorted(active-known)
            for symbol in missing:
                process_stock(symbol)  # establish baseline for a newly searched ticker
            with cache_lock:
                snapshot=[latest_stock_data[s].copy() for s in sorted(active) if s in latest_stock_data]
            if snapshot: _simulation_tick(snapshot)
        pending=OUTBOX.peek(limit=500)
        acked=[]
        for item in pending:
            if stop_event.is_set(): break
            event=item.get('event',{})
            if event.get('symbol') not in set(active_symbols()):
                # Keep outbox event durable; a later renewal can publish it.
                continue
            try:
                future=producer.send(KAFKA_TOPIC, key=event.get('symbol'), value=event)
                future.get(timeout=30)
                acked.append(item['event_id']); published_count += 1
                try:
                    from v6.serving import upsert_price_preview
                    company=STOCKS.get(event.get('symbol'),{}).get('name')
                    upsert_price_preview(event, company_name=company, mode=PRICE_MODE)
                except Exception as preview_error:
                    print(f"[PREVIEW WARNING] {preview_error}")
            except Exception as error:
                print(f"[KAFKA SEND FAILED] {event.get('symbol')}: {error}")
                break
        OUTBOX.acknowledge(acked)
        remaining=interval-(time.monotonic()-loop_start)
        if remaining>0: stop_event.wait(remaining)
    producer.flush()
    print(f"[KAFKA PUBLISHER] Acknowledged messages: {published_count}; pending outbox: {OUTBOX.size()}")


# ============================================================
# MAIN
# ============================================================

if __name__ == "__main__":

    print("=" * 65)

    print("       FINTEL V6 STOCK PRICE PRODUCER")

    print("=" * 65)

    print("Primary source       : IndianAPI")

    print("Fallback 1           : Yahoo Finance Direct JSON")

    print("Fallback 2           : Economic Times JSON")

    print(f"Price mode           : {PRICE_MODE}")
    print(f"Stock fetch interval : {POLL_INTERVAL:g} seconds (live mode)")

    print("Simulation tick rate : 100 milliseconds per active symbol (simulation mode)")
    print("Durable outbox        :", OUTBOX.pending)

    print("Registry securities  :", len(STOCKS))
    print("Initially active     :", len(active_symbols()), "(Nifty 50 + subscriptions)")

    print(
        "Expected message rate:",
        len(active_symbols()) * 10,
        "messages/sec"
    )

    print("Kafka broker         :", KAFKA_BROKER)

    print("Kafka topic          :", KAFKA_TOPIC)

    print("\nDisplay format       : Canonical NSE symbols")

    print("\nPress Ctrl+C to stop.")

    if not API_KEY:

        print(
            "\n[WARNING] INDIANAPI_KEY missing. "
            "Yahoo fallback will be used."
        )

    fetcher_thread = threading.Thread(
        target=stock_fetcher,
        name="StockFetcher",
        daemon=True
    )

    publisher_thread = threading.Thread(
        target=kafka_publisher,
        name="KafkaPublisher",
        daemon=True
    )

    try:
        fetcher_thread.start()

        # Simulation requires one provider snapshot per active symbol before
        # the GBM publisher starts. The fetcher intentionally exits after
        # initializing those baselines, so do not treat that as shutdown.
        if PRICE_MODE == "simulation":
            fetcher_thread.join()
            with cache_lock:
                missing = sorted(set(active_symbols()) - set(latest_stock_data))
            if missing:
                raise RuntimeError(
                    "Simulation baseline missing for: " + ", ".join(missing)
                )
            publisher_thread.start()
        else:
            publisher_thread.start()

        while publisher_thread.is_alive():
            time.sleep(1)

    except KeyboardInterrupt:

        print("\nStopping producer...")

        stop_event.set()

    finally:

        stop_event.set()

        fetcher_thread.join(timeout=20)

        publisher_thread.join(timeout=20)

        producer.flush()

        producer.close()

        api_session.close()
        yahoo_session.close()

        et_session.close()

        print("\nProducer stopped successfully.")