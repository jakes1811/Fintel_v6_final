
import csv
import json
import re
from pathlib import Path

from pyspark.sql.functions import (
    col,
    lit,
    when,
    array,
    filter as array_filter,
    explode,
    size
)


# --------------------------------------------------
# 1. PROJECT PATHS
# --------------------------------------------------

PROJECT_ROOT = Path(__file__).resolve().parents[2]

ALIAS_PATH = (
    PROJECT_ROOT
    / "silver_news"
    / "config"
    / "company_aliases.json"
)


# --------------------------------------------------
# 2. LOAD COMPANY ALIASES
# --------------------------------------------------

def load_company_aliases():
    """Merge curated aliases with every company in the verified NSE registry."""
    if not ALIAS_PATH.exists():
        raise FileNotFoundError(f"Alias file not found: {ALIAS_PATH}")

    with ALIAS_PATH.open("r", encoding="utf-8") as file:
        company_aliases = json.load(file)

    registry_path = PROJECT_ROOT / "Market_ticker" / "security_master.csv"
    if not registry_path.is_file():
        raise FileNotFoundError(f"NSE security master not found: {registry_path}")

    with registry_path.open("r", encoding="utf-8-sig", newline="") as handle:
        for row in csv.DictReader(handle):
            ticker = (row.get("symbol") or "").strip().upper()
            name = (row.get("company_name") or "").strip()
            if not ticker or not name:
                continue

            aliases = list(company_aliases.get(ticker, []))
            aliases.extend([name, name.replace(" and ", " & "), name.replace(" & ", " and ")])
            # Ticker tokens of at least four alphanumeric characters are useful
            # identifiers; short/generic tokens are intentionally not inferred.
            if ticker.isalnum() and len(ticker) >= 4:
                aliases.append(ticker)

            # Avoid overly broad bank-group aliases that frequently refer to
            # unrelated financial subsidiaries rather than the listed bank.
            if ticker == "HDFCBANK":
                aliases = [alias for alias in aliases if alias.casefold() != "hdfc"]
            if ticker == "ICICIBANK":
                aliases = [alias for alias in aliases if alias.casefold() != "icici"]

            seen = set()
            company_aliases[ticker] = [
                alias for alias in aliases
                if alias and not (alias.casefold() in seen or seen.add(alias.casefold()))
            ]

    print("Number of companies loaded:", len(company_aliases))
    return company_aliases

# --------------------------------------------------
# 3. EXTRACT TICKERS
# --------------------------------------------------

def extract_tickers(cleaned_df):

    print("\n========== STARTING TICKER EXTRACTION ==========")

    company_aliases = load_company_aliases()

    analysis_text = col("text_for_analysis")

    ticker_conditions = []

    for ticker, aliases in company_aliases.items():

        patterns = []

        for alias in aliases:

            escaped_alias = re.escape(alias)

            pattern = (
                r"(?i)(^|[^A-Za-z0-9])"
                + escaped_alias
                + r"([^A-Za-z0-9]|$)"
            )

            patterns.append(pattern)

        combined_pattern = "|".join(patterns)

        condition = analysis_text.rlike(combined_pattern)

        # Avoid attributing group subsidiaries to a listed bank when the
        # article only names an insurance or asset-management arm.
        context_requirements = {
            "RELIANCE": r"(?i)\b(reliance\s+industries|RIL|shares?|stock|earnings|revenue|quarter|Jio|retail|refinery)\b",
            "BHARTIARTL": r"(?i)\b(bharti\s+airtel|telecom|5G|mobile|network|shares?|stock|earnings|revenue|market)\b",
            "ETERNAL": r"(?i)\b(eternal\s+(limited|ltd)|Zomato|Blinkit|food\s+delivery|shares?|stock|earnings|revenue|profit|quarter|market)\b",
            "TITAN": r"(?i)\b(titan\s+company|watches|jewellery|jewelry|shares?|stock|earnings|revenue|quarter|market)\b",
            "HINDUNILVR": r"(?i)\b(hindustan\s+unilever|HUL|FMCG|consumer|shares?|stock|earnings|revenue|quarter|market)\b",
            "M&M": r"(?i)\b(mahindra|automotive|automobile|SUV|tractor|shares?|stock|earnings|revenue|quarter)\b",
            "BEL": r"(?i)\b(bharat\s+electronics|defen[cs]e|radar|shares?|stock|earnings|revenue|order|quarter)\b",
            "LT": r"(?i)\b(larsen\s+(and|&)\s+toubro|L\s*&\s*T|infrastructure|construction|shares?|stock|earnings|revenue|order|quarter)\b",
        }
        if ticker in context_requirements:
            condition = condition & analysis_text.rlike(context_requirements[ticker])

        exclusions = {
            "SBIN": r"(?i)\bSBI\s+(Life|General|Mutual\s+Fund)\b",
            "HDFCBANK": r"(?i)\bHDFC\s+(Life|ERGO|AMC|Asset\s+Management)\b",
            "ICICIBANK": r"(?i)\bICICI\s+(Prudential|Lombard)\b",
            "BHARTIARTL": r"(?i)\bAirtel\s+Payments\s+Bank\b",
        }
        if ticker in exclusions:
            condition = condition & ~analysis_text.rlike(exclusions[ticker])

        ticker_conditions.append(
            when(condition, lit(ticker))
        )

    # Create an array containing matched tickers.
    df_with_tickers = cleaned_df.withColumn(
        "matched_tickers",
        array_filter(
            array(*ticker_conditions),
            lambda ticker: ticker.isNotNull()
        )
    )

    # Avoid count() actions here. They force Spark to execute the
    # ticker-expression plan before semantic deduplication needs it.

    # --------------------------------------------------
    # 5. CREATE NEWS BY TICKER
    # --------------------------------------------------

    news_by_ticker_df = (
        df_with_tickers
        .withColumn(
            "ticker",
            explode(col("matched_tickers"))
        )
    )

    # Avoid .count() and .show() here: semantic deduplication and
    # sentiment processing consume these DataFrames downstream.
    print("Ticker extraction transformations prepared.")

    return df_with_tickers, news_by_ticker_df