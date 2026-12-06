"""Dashboard search bridge for temporary stock subscriptions and immediate news."""
from __future__ import annotations

import json
import os
import tempfile
import uuid
from datetime import datetime, timezone
from pathlib import Path

from Market_ticker.dynamic_subscriptions import load_registry, subscribe

ROOT = Path(__file__).resolve().parents[1]
QUEUE_DIR = ROOT / "v6" / "runtime" / "immediate_news_search"


def resolve_company(query):
    q = (query or "").strip().lower()
    if not q:
        raise ValueError("Enter a company name or NSE ticker.")

    registry = load_registry()
    exact = []
    for symbol, item in registry.items():
        if q in {symbol.lower(), symbol.lower().removesuffix(".ns"), item["name"].lower()}:
            exact.append((symbol, item))

    if not exact:
        matches = [
            (symbol, item)
            for symbol, item in registry.items()
            if q in symbol.lower() or q in item["name"].lower()
        ]
        if len(matches) == 1:
            exact = matches
        elif len(matches) > 1:
            raise ValueError(
                "More than one company matched: "
                + ", ".join(symbol for symbol, _ in matches[:10])
                + ". Enter a more specific name or ticker."
            )

    if not exact:
        raise ValueError(
            f"{query!r} is not in security_master.csv. "
            "Add and verify its NSE symbol first."
        )
    return exact[0]


def submit_company_search(query, ttl_hours=24):
    symbol, item = resolve_company(query)
    subscribe(symbol, ttl_hours=ttl_hours, reason="dashboard_search")

    # Each request is written to a unique temporary file and atomically renamed
    # into the queue directory. The producer can claim it without racing a
    # concurrent append to a shared JSONL file.
    QUEUE_DIR.mkdir(parents=True, exist_ok=True)
    request = {
        "symbol": symbol,
        "company_name": item["name"],
        "requested_at": datetime.now(timezone.utc).isoformat(),
    }
    request_path = QUEUE_DIR / f"{uuid.uuid4().hex}.json"
    fd, temporary_path = tempfile.mkstemp(
        prefix="search_", suffix=".tmp", dir=QUEUE_DIR
    )
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as handle:
            handle.write(json.dumps(request, ensure_ascii=False) + "\n")
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(temporary_path, request_path)
    finally:
        if os.path.exists(temporary_path):
            os.unlink(temporary_path)

    return request
