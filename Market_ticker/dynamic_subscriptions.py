"""File-backed dynamic NSE subscriptions. Nifty 50 is always active; searched symbols expire."""
from __future__ import annotations
import csv, json, os, tempfile
from datetime import datetime, timedelta, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parent
REGISTRY = ROOT / "security_master.csv"
STATE = ROOT / "runtime" / "symbol_subscriptions.json"

def load_registry():
    with REGISTRY.open(encoding="utf-8", newline="") as f:
        rows = list(csv.DictReader(f))
    required = {"symbol", "company_name", "yahoo_symbol", "is_nifty50"}
    missing = required.difference(rows[0].keys() if rows else required)
    if missing:
        raise ValueError(f"security_master.csv is missing columns: {sorted(missing)}")
    registry = {}
    for row in rows:
        symbol = row["symbol"].strip().upper()
        if not symbol:
            continue
        registry[symbol] = {
            "name": row["company_name"].strip(),
            "yahoo_symbol": row["yahoo_symbol"].strip(),
            "exchange": row.get("exchange", "NSE").strip().upper(),
            "is_nifty50": row["is_nifty50"].strip().lower() in {"true", "1", "yes", "y"},
        }
    if not registry:
        raise ValueError("security_master.csv contains no securities")
    return registry

def _read_state():
    if not STATE.exists(): return {}
    try: return json.loads(STATE.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError): return {}

def _write_state(data):
    STATE.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp = tempfile.mkstemp(prefix="subscriptions_", suffix=".tmp", dir=STATE.parent)
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as f: json.dump(data, f, indent=2)
        os.replace(tmp, STATE)
    finally:
        if os.path.exists(tmp): os.unlink(tmp)

def subscribe(symbol: str, ttl_hours: int = 24, reason: str = "search"):
    registry = load_registry(); symbol = symbol.strip().upper()
    if symbol not in registry: raise ValueError(f"Unknown NSE symbol: {symbol}")
    state = _read_state(); now = datetime.now(timezone.utc)
    state[symbol] = {"reason": reason, "created_at": now.isoformat(), "expires_at": (now + timedelta(hours=max(1, ttl_hours))).isoformat()}
    _write_state(state); return symbol

def active_symbols():
    registry = load_registry(); state = _read_state(); now = datetime.now(timezone.utc); changed = False
    # Only rows explicitly marked as Nifty 50 are always active.
    # Other registry entries become active only through an unexpired subscription.
    active = {symbol for symbol, item in registry.items() if item["is_nifty50"]}
    for symbol, entry in list(state.items()):
        try: expiry = datetime.fromisoformat(entry["expires_at"])
        except Exception: expiry = now
        if expiry <= now or symbol not in registry:
            state.pop(symbol, None); changed = True
        else: active.add(symbol)
    if changed: _write_state(state)
    return sorted(active)

def main():
    import argparse
    p=argparse.ArgumentParser(description="Manage FinTel temporary NSE subscriptions")
    p.add_argument("symbol", help="A symbol already present in security_master.csv")
    p.add_argument("--ttl-hours", type=int, default=24)
    p.add_argument("--reason", default="search")
    a = p.parse_args()
    print("Subscribed:", subscribe(a.symbol, a.ttl_hours, a.reason))
    print("Active symbols:", len(active_symbols()))
if __name__ == "__main__": main()
