"""
tests/test_review_fixes.py
Regression tests for the Dec-2026 code-review fixes. No network or browser.
"""

import gc
import sqlite3
import sys
import warnings
from datetime import datetime, timezone, timedelta
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent.parent))

import healthcheck
from scraper.autotrader import _PART_EXCHANGE_RE, _chrome_ua, _mentions
from scraper.database import ListingDatabase
from scraper.emailer import _car_card, _error_banner


class TestMentions:
    def test_whole_word_only(self):
        assert not _mentions("lovely car in soho london", ("soh",))
        assert not _mentions("dealer in fleetwood", ("fleet",))
        assert _mentions("ex fleet vehicle", ("fleet",))

    def test_plural_and_phrases(self):
        assert _mentions("no write-offs here", ("write-off",))
        assert _mentions("used as a cat s", ("cat s",))
        assert not _mentions("a bobcat sitting", ("cat s",))


class TestPartExchangeRegex:
    def test_matches(self):
        assert _PART_EXCHANGE_RE.search("part exchange welcome")
        assert _PART_EXCHANGE_RE.search("we take your trade-ins")

    def test_no_mid_word_match(self):
        assert not _PART_EXCHANGE_RE.search("rapx welcome")


class TestChromeUA:
    class _B:
        def __init__(self, v): self.version = v

    def test_uses_real_major_version(self):
        assert "Chrome/141.0.0.0" in _chrome_ua(self._B("141.0.7390.37"))

    def test_falls_back_on_garbage(self):
        assert "Chrome/124.0.0.0" in _chrome_ua(self._B("weird"))


class TestDatabaseClosesConnections:
    def test_with_block_closes(self, tmp_path):
        db = ListingDatabase(str(tmp_path / "x.db"))
        with db._connect() as conn:
            conn.execute("SELECT 1")
        try:
            conn.execute("SELECT 1")
            closed = False
        except sqlite3.ProgrammingError:
            closed = True
        assert closed

    def test_no_resource_warnings(self, tmp_path):
        with warnings.catch_warnings():
            warnings.simplefilter("error", ResourceWarning)
            db = ListingDatabase(str(tmp_path / "y.db"))
            db.get_stats()
            db.get_all_active()
            gc.collect()


class TestEmailerEscaping:
    def _listing(self, **kw):
        base = {
            "listing_id": "1", "title": "Honda Jazz", "price": 5000, "year": 2018,
            "mileage": 40000, "location": "Leeds", "distance_miles": 10,
            "url": "https://example.com/a?x=1&y=2", "search_name": "Honda Jazz",
            "source": "autotrader", "image_urls": [], "attention_check": "",
            "spec_summary": "", "seller_name": "Bob",
        }
        base.update(kw)
        return base

    def test_html_in_scraped_fields_is_escaped(self):
        html = _car_card(self._listing(
            title="<script>alert(1)</script>", seller_name="<b>x</b>",
            attention_check="<i>flag</i>", spec_summary="<u>s</u>",
        ))
        assert "<script>" not in html and "&lt;script&gt;" in html
        assert "<b>x</b>" not in html and "<i>flag</i>" not in html
        assert "x=1&amp;y=2" in html

    def test_ai_reason_escaped(self):
        html = _car_card(self._listing(), ai_review={"action": "approved", "reason": "<img src=x>"})
        assert "<img src=x>" not in html

    def test_none_fields_do_not_crash(self):
        _car_card(self._listing(spec_summary=None, attention_check=None,
                                seller_name=None, location=None, distance_miles=None))

    def test_error_banner_escaped(self):
        assert "<b>" not in _error_banner(["boom <b>bad</b>"])


class TestHealthcheckTimestamps:
    def test_db_check_handles_aware_timestamp(self, tmp_path):
        p = tmp_path / "h.db"
        db = ListingDatabase(str(p))
        run_id = db.mark_run_start()
        db.mark_run_end(run_id, 3, 1)
        ok, msg = healthcheck.check_db(str(p))
        assert ok, msg

    def test_db_check_flags_stale_run(self, tmp_path):
        p = tmp_path / "s.db"
        ListingDatabase(str(p))
        old = (datetime.now(timezone.utc) - timedelta(hours=48)).isoformat()
        with sqlite3.connect(p) as c:
            c.execute("INSERT INTO run_log (started_at) VALUES (?)", (old,))
        ok, msg = healthcheck.check_db(str(p))
        assert not ok and "48" in msg

    def test_parse_utc_naive_local(self):
        naive = datetime.now().isoformat()
        age = datetime.now(timezone.utc) - healthcheck._parse_utc(naive, naive_is_local=True)
        assert abs(age.total_seconds()) < 5
