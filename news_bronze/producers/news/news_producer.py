import sys
from pathlib import Path
from datetime import datetime, timezone

NEWS_ROOT = Path(__file__).resolve().parents[2]
PROJECT_ROOT = NEWS_ROOT.parent
for _path in (str(NEWS_ROOT), str(PROJECT_ROOT)):
    while _path in sys.path:
        sys.path.remove(_path)
sys.path.insert(0, str(NEWS_ROOT))
sys.path.insert(1, str(PROJECT_ROOT))

import time
import json

try:
    from dotenv import load_dotenv
    load_dotenv(NEWS_ROOT.parent / ".env")
except ImportError:
    pass

from config.companies import COMPANIES
from config.settings import RSS_POLL_INTERVAL_SECONDS
from Market_ticker.dynamic_subscriptions import active_symbols

from producers.news.rss_fetcher import (
    fetch_initial_news,
    fetch_incremental_news,
    fetch_google_news_for_company,
    get_latest_valid_article
)

from producers.news.metrics import NewsMetrics

from producers.news.article_identity import generate_article_id
from producers.news.deduplicator import (
    initialize_database,
    is_article_seen,
    mark_article_published,
)
from producers.news.news_state import (
    is_initial_run,
    load_checkpoints,
    update_company_checkpoint,
    print_state_summary,
)
from producers.news.kafka_publisher import NewsKafkaPublisher
from producers.news.buffer_manager import BufferManager
from producers.news.metrics import NewsMetrics


class NewsProducer:

    SEARCH_QUEUE = Path(__file__).resolve().parents[3] / "v6" / "runtime" / "immediate_news_search.jsonl"
    SEARCH_QUEUE_DIR = Path(__file__).resolve().parents[3] / "v6" / "runtime" / "immediate_news_search"

    def __init__(self):
        initialize_database()

        self.kafka = NewsKafkaPublisher()
        self.buffer = BufferManager()
        self.metrics = NewsMetrics()

    # --------------------------------------------------------
    # ARTICLE CONVERSION
    # --------------------------------------------------------

    def prepare_article(self, article):

        url = article.get("link", "")
        guid = article.get("guid") or article.get("id")

        article_id = generate_article_id(
            guid=guid,
            url=url
        )

        filter_result = article.get("filter_result", {})

        return {
            "article_id": article_id,
            "company_symbol": article.get("company_symbol"),
            "company_name": article.get("company_name"),
            "headline": article.get("title", ""),
            "publisher": article.get("publisher", "Unknown"),
            "published": article.get("published"),
            "published_at": article.get("published_at"),
            "description": article.get("summary", ""),
            "url": url,
            "source": article.get("retrieved_via", "Google News RSS"),
            "search_query": article.get("search_query", ""),
            "news_category": filter_result.get("category", "unclassified"),
            "quality_score": filter_result.get("score", 0),
            "filter_reason": filter_result.get("reason", ""),
            "ingested_at": datetime.now(
                timezone.utc
            ).isoformat(),
        }

    # --------------------------------------------------------
    # BUFFERED ARTICLE IDS
    # --------------------------------------------------------

    def get_pending_article_ids(self):

        return {
            article["article_id"]
            for _, article in self.buffer.get_pending()
        }

    # --------------------------------------------------------
    # PUBLISH ARTICLE
    # --------------------------------------------------------

    def publish_article(self, article):

        article_id = article["article_id"]

        if is_article_seen(article_id):
            print(f"[DUPLICATE] Already published: {article_id}")
            return True

        try:
            success = self.kafka.publish(article)

            if success:
                mark_article_published(article_id)

                self.metrics.increment("kafka_published")

                return True

        except Exception as error:
            print(f"[KAFKA ERROR] {error}")

        # Kafka failed. Persist the article before treating it
        # as safely queued for future delivery.
        try:
            self.buffer.save(article)

            self.metrics.increment("buffered_articles")

            print(f"[BUFFERED] {article_id}")

            return True

        except Exception as error:
            print(f"[BUFFER ERROR] {error}")

            return False

    # --------------------------------------------------------
    # REPLAY BUFFER
    # --------------------------------------------------------

    def replay_buffer(self):

        print("\n========== BUFFER REPLAY ==========")

        pending = self.buffer.get_pending()

        if not pending:
            print("No pending articles.")
            return

        print(f"Pending articles: {len(pending)}")

        for file_path, article in pending:

            article_id = article["article_id"]

            if is_article_seen(article_id):
                self.buffer.remove(file_path)
                continue

            success = self.kafka.publish(article)

            if success:
                mark_article_published(article_id)
                self.buffer.remove(file_path)

                self.metrics.increment("buffer_replayed")

            else:
                print("Kafka unavailable. Preserving buffer order.")
                break

    def process_search_results(
        self,
        articles,
        successful_symbols
    ):

        # Fetch helpers return articles newest-first. Keep the first article
        # for each company so immediate-search batches do not overwrite the
        # latest result with an older article later in the list.
        articles_by_company = {}
        for article in articles:
            symbol = article.get("company_symbol")
            if symbol:
                articles_by_company.setdefault(symbol, article)

        pending_ids = self.get_pending_article_ids()

        for symbol in successful_symbols:

            article = articles_by_company.get(symbol)

            # No new valid article for this company.
            if article is None:
                update_company_checkpoint(symbol)

                print(
                    f"[NO NEW NEWS] {symbol} | "
                    "Checkpoint updated."
                )

                continue

            kafka_article = self.prepare_article(article)
            article_id = kafka_article["article_id"]

            # Already published previously.
            if is_article_seen(article_id):
                update_company_checkpoint(symbol)

                self.metrics.increment("duplicates_skipped")

                print(f"[DUPLICATE SKIPPED] {symbol}")

                continue

            # Already safely stored in the pending disk buffer.
            if article_id in pending_ids:
                update_company_checkpoint(symbol)

                print(f"[ALREADY BUFFERED] {symbol}")

                continue

            # Publish or safely buffer.
            safely_stored = self.publish_article(kafka_article)

            if not safely_stored:

                print(
                    f"[STATE NOT UPDATED] {symbol} | "
                    "Kafka and disk buffering failed."
                )

                continue

            # Update the company checkpoint only after
            # successful Kafka acknowledgement or disk buffering.
            update_company_checkpoint(symbol)

            self.metrics.increment("articles_processed")

            print(
                f"[STATE UPDATED] {symbol} | "
                f"{kafka_article['headline']}"
            )

    def _process_search_request(self, request):
        symbol = str(request.get("symbol") or "").strip().upper()
        company_name = request.get("company_name")
        if not symbol:
            return
        company = COMPANIES.get(symbol, {"name": company_name})
        articles = fetch_google_news_for_company(symbol, company)
        selected = get_latest_valid_article(articles, symbol)
        if selected:
            self.process_search_results(selected, [symbol])
            print(f"[IMMEDIATE NEWS] {symbol}: {len(selected)} eligible article(s)")
        else:
            print(f"[IMMEDIATE NEWS] {symbol}: no eligible article found; regular polling remains active")

    def process_immediate_search_queue(self):
        """Process atomic per-request files and drain any legacy JSONL queue."""
        request_dir = self.SEARCH_QUEUE_DIR.resolve()
        request_dir.mkdir(parents=True, exist_ok=True)

        # New dashboard requests are atomically published as individual files.
        # Claiming one file cannot race a writer to a different request file.
        candidates = sorted(request_dir.glob("*.processing"))
        candidates += sorted(request_dir.glob("*.json"))
        for candidate in candidates:
            claim = candidate if candidate.suffix == ".processing" else candidate.with_suffix(".processing")
            original = candidate.with_suffix(".json")
            if candidate != claim:
                try:
                    candidate.replace(claim)
                except FileNotFoundError:
                    continue
                except OSError as exc:
                    print(f"[SEARCH QUEUE] Could not claim {candidate.name}: {exc}")
                    continue
            try:
                request = json.loads(claim.read_text(encoding="utf-8"))
                self._process_search_request(request)
                claim.unlink(missing_ok=True)
            except Exception as exc:
                print(f"[IMMEDIATE SEARCH] {claim.name} failed; preserving for retry: {exc}")
                if not original.exists():
                    try:
                        claim.replace(original)
                    except OSError as move_error:
                        print(f"[SEARCH QUEUE] Could not restore {claim.name}: {move_error}")

        # Backward compatibility for requests queued by an older dashboard.
        # New dashboard writes no longer append to this shared JSONL file.
        queue = self.SEARCH_QUEUE.resolve()
        legacy_claim = queue.with_suffix(queue.suffix + ".processing")
        if not legacy_claim.exists() and queue.exists():
            try:
                queue.replace(legacy_claim)
            except FileNotFoundError:
                return
        if not legacy_claim.exists():
            return
        try:
            lines = legacy_claim.read_text(encoding="utf-8").splitlines()
        except OSError as exc:
            print(f"[SEARCH QUEUE] Legacy queue read failed; preserving it: {exc}")
            return

        remaining = []
        for line in lines:
            if not line.strip():
                continue
            try:
                self._process_search_request(json.loads(line))
            except Exception as exc:
                print(f"[IMMEDIATE SEARCH] Legacy request failed; preserving it: {exc}")
                remaining.append(line)
        if remaining:
            with queue.open("a", encoding="utf-8") as handle:
                for line in remaining:
                    handle.write(line + "\n")
                handle.flush()
        legacy_claim.unlink(missing_ok=True)

    # ONE INGESTION CYCLE
    # --------------------------------------------------------

    def run_once(self):

        cycle_start = time.perf_counter()

        print("\n" + "=" * 90)
        print("                 FINTEL NEWS INGESTION CYCLE")
        print("=" * 90)

        with self.metrics.track("Buffer Replay", "producer"):
            # Replay previously buffered articles first.
            self.replay_buffer()

        active_news_symbols = active_symbols()
        print(f"Active news companies (Nifty 50 + temporary subscriptions): {len(active_news_symbols)}")

        with self.metrics.track("RSS News Search", "producer"):
            if is_initial_run():
                print("\nMODE: INITIAL SEARCH FOR ACTIVE COMPANIES")
                articles, successful_symbols = fetch_initial_news(symbols=active_news_symbols)
            else:
                print("\nMODE: INCREMENTAL SEARCH FOR ACTIVE COMPANIES")
                checkpoints = load_checkpoints()
                articles, successful_symbols = fetch_incremental_news(checkpoints, symbols=active_news_symbols)

        print("\n========== SEARCH RESULTS ==========")

        print(f"Articles selected: {len(articles)}")
        print(f"Successful companies: {len(successful_symbols)}")

        with self.metrics.track("Article Processing and Publishing", "producer"):
            # Publish selected articles and update state.
            self.process_search_results(
                articles,
                successful_symbols
            )

        with self.metrics.track("State Summary and Metrics Reporting", "producer"):
            print_state_summary()

        self.metrics.report()

        print("\n========== INGESTION CYCLE COMPLETED ==========")

    # --------------------------------------------------------
    # CONTINUOUS PRODUCER
    # --------------------------------------------------------

    def run(self):
        print("FinTel News Producer started.")
        print(f"Registered news companies: {len(COMPANIES)}")
        print(f"RSS polling interval: {RSS_POLL_INTERVAL_SECONDS} seconds")
        print("Periodic latest-news snapshot publishing: disabled")
        next_fetch = time.monotonic()
        try:
            while True:
                current_time = time.monotonic()
                try:
                    self.process_immediate_search_queue()
                except Exception as error:
                    print(f"[IMMEDIATE SEARCH ERROR] {error}")
                if current_time >= next_fetch:
                    try:
                        self.run_once()
                    except Exception as error:
                        print(f"[RSS CYCLE ERROR] {error}")
                    next_fetch = time.monotonic() + RSS_POLL_INTERVAL_SECONDS
                time.sleep(1)
        except KeyboardInterrupt:
            print("\nStopping FinTel News Producer...")
        finally:
            self.kafka.close()
            print("FinTel News Producer stopped.")


if __name__ == "__main__":

    producer = NewsProducer()
    producer.run()