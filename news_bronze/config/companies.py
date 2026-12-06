"""Registry-driven news company configuration.

The verified NSE security master is the single source of truth. Curated aliases
preserve familiar names used by the original news producer.
"""
from __future__ import annotations
import csv
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[2]
SECURITY_MASTER = PROJECT_ROOT / "Market_ticker" / "security_master.csv"

CURATED_ALIASES = {
    "RELIANCE": ["Reliance Industries Limited", "Reliance Industries Ltd", "Reliance", "RIL"],
    "TCS": ["Tata Consultancy Services", "Tata Consultancy", "TCS"],
    "INFY": ["Infosys Limited", "Infosys Ltd", "Infosys"],
    "HDFCBANK": ["HDFC Bank Limited", "HDFC Bank Ltd", "HDFC Bank", "HDFC"],
    "ICICIBANK": ["ICICI Bank Limited", "ICICI Bank Ltd", "ICICI Bank", "ICICI"],
    "TATASTEEL": ["Tata Steel Limited", "Tata Steel Ltd", "Tata Steel"],
    "SBIN": ["State Bank of India", "SBI"],
    "ITC": ["ITC Limited", "ITC Ltd", "ITC"],
    "SUNPHARMA": ["Sun Pharmaceutical Industries", "Sun Pharmaceutical", "Sun Pharma"],
    "BHARTIARTL": ["Bharti Airtel Limited", "Bharti Airtel Ltd", "Bharti Airtel", "Airtel"],
    "ADANIENT": ["Adani Enterprises Limited", "Adani Enterprises Ltd", "Adani Enterprises", "AEL"],
    "COALINDIA": ["Coal India Limited", "Coal India Ltd", "Coal India", "CIL"],
    "BAJFINANCE": ["Bajaj Finance Limited", "Bajaj Finance Ltd", "Bajaj Finance"],
}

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
