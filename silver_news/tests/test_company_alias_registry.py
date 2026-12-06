import sys
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(PROJECT_ROOT))
sys.path.insert(0, str(PROJECT_ROOT / "silver_news" / "src"))

from extract_tickers import load_company_aliases


def test_silver_aliases_cover_registry_symbols():
    aliases = load_company_aliases()
    assert len(aliases) >= 50
    assert "HINDALCO" in aliases
    assert "ONGC" in aliases
    assert "Hindalco Industries" in aliases["HINDALCO"]


def test_broad_bank_group_shortcuts_are_not_used_for_bank_ticker_extraction():
    aliases = load_company_aliases()
    assert "HDFC" not in aliases["HDFCBANK"]
    assert "ICICI" not in aliases["ICICIBANK"]
