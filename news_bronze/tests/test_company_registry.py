import csv
import sys
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[2]
NEWS_ROOT = PROJECT_ROOT / "news_bronze"
sys.path.insert(0, str(NEWS_ROOT))

from config.companies import COMPANIES, SECURITY_MASTER


def test_news_company_registry_matches_security_master():
    with SECURITY_MASTER.open("r", encoding="utf-8-sig", newline="") as handle:
        expected = {
            row["symbol"].strip().upper()
            for row in csv.DictReader(handle)
            if row.get("symbol") and row.get("company_name")
        }

    assert set(COMPANIES) == expected
    assert len(COMPANIES) >= 50


def test_registry_aliases_include_new_nifty_symbols():
    assert "HINDALCO" in COMPANIES
    assert "ONGC" in COMPANIES
    assert "HINDALCO" in COMPANIES["HINDALCO"]["aliases"]
    assert "ONGC" in COMPANIES["ONGC"]["aliases"]


def test_original_curated_aliases_are_preserved():
    assert "RIL" in COMPANIES["RELIANCE"]["aliases"]
    assert "Tata Consultancy" in COMPANIES["TCS"]["aliases"]
    assert "State Bank of India" in COMPANIES["SBIN"]["aliases"]
