from pathlib import Path
import sys

PROJECT_ROOT = Path(__file__).resolve().parents[2]
NEWS_ROOT = PROJECT_ROOT / "news_bronze"
if str(NEWS_ROOT) not in sys.path:
    sys.path.insert(0, str(NEWS_ROOT))

from producers.news.company_filter import (
    find_matching_companies,
    is_relevant_article
)
 
 
def test_relevant_articles():
    matches = find_matching_companies(
        "Reliance Industries shares rise after strong Q2 results"
    )
 
    assert "RELIANCE" in matches
    assert is_relevant_article(
        "Infosys announces quarterly results"
    )
 
    print("Relevant article tests passed!")
 
 
def test_unrelated_articles():
    matches = find_matching_companies(
        "India wins the cricket match against Australia"
    )
 
    assert matches == []
    assert not is_relevant_article(
        "India wins the cricket match against Australia"
    )
 
    print("Unrelated article tests passed!")
 
 
def test_multiple_companies():
    matches = find_matching_companies(
        "Reliance Industries and HDFC Bank shares rise"
    )
 
    assert "RELIANCE" in matches
    assert "HDFCBANK" in matches
 
    print("Multiple company detection test passed!")
 
 
if __name__ == "__main__":
    test_relevant_articles()
    test_unrelated_articles()
    test_multiple_companies()

def test_expanded_registry_tickers_and_ambiguous_names():
    assert "BEL" in find_matching_companies(
        "BEL receives a major defence electronics order"
    )
    assert "LT" in find_matching_companies(
        "L&T shares rise after securing an infrastructure order"
    )
    assert "BHARTIARTL" in find_matching_companies(
        "Bharti Airtel expands its 5G network"
    )
    assert "BHARTIARTL" not in find_matching_companies(
        "Airtel Payments Bank launches a new savings product"
    )
