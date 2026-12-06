"""Registry-driven news company configuration.

The verified NSE security master is the single source of truth. Curated aliases
preserve familiar names used by the original news producer.
"""
from __future__ import annotations
import csv
import json
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[2]
SECURITY_MASTER = PROJECT_ROOT / "Market_ticker" / "security_master.csv"

CURATED_ALIAS_PATH = PROJECT_ROOT / "silver_news" / "config" / "company_aliases.json"


def _load_curated_aliases() -> dict[str, list[str]]:
    if not CURATED_ALIAS_PATH.is_file():
        return {}
    with CURATED_ALIAS_PATH.open("r", encoding="utf-8") as handle:
        data = json.load(handle)
    return {
        str(symbol).strip().upper(): [str(alias) for alias in aliases if alias]
        for symbol, aliases in data.items()
        if isinstance(aliases, list)
    }


CURATED_ALIASES = _load_curated_aliases()


def _unique(values: list[str]) -> list[str]:
    seen, result = set(), []
    for value in values:
        value = " ".join(str(value or "").split()).strip(" ,")
        key = value.casefold()
        if value and key not in seen:
            seen.add(key)
            result.append(value)
    return result

def load_companies() -> dict[str, dict]:
    """Load all registered NSE securities from the project security master."""
    if not SECURITY_MASTER.is_file():
        raise FileNotFoundError(f"Required NSE security master is missing: {SECURITY_MASTER}")
    companies = {}
    with SECURITY_MASTER.open("r", encoding="utf-8-sig", newline="") as handle:
        for row in csv.DictReader(handle):
            symbol = (row.get("symbol") or "").strip().upper()
            name = (row.get("company_name") or "").strip()
            if not symbol or not name:
                continue
            aliases = [
                name, name.replace(" and ", " & "), name.replace(" & ", " and "),
                *CURATED_ALIASES.get(symbol, []),
            ]
            # Avoid noisy one- and two-character ticker tokens (for example LT).
            if symbol.isalnum() and len(symbol) >= 4:
                aliases.append(symbol)
            companies[symbol] = {
                "name": name,
                "aliases": _unique(aliases),
                "is_nifty50": (row.get("is_nifty50") or "").strip().lower()
                    in {"true", "1", "yes", "y"},
            }
    if not companies:
        raise ValueError(f"No valid securities found in {SECURITY_MASTER}")
    return companies

COMPANIES = load_companies()
