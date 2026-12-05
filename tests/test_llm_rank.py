"""Tests for the heuristic shortlist and the local-LLM ranking (no network)."""
from unittest.mock import patch, MagicMock

from scraper.emailer import score_listing, shortlist
from scraper import llm_rank


def _l(i, price, miles, year=2019, flags="", name="Toyota Yaris"):
    return dict(listing_id=str(i), search_name=name, title=f"Car {i}", price=price,
                mileage=miles, year=year, attention_check=flags,
                spec_summary="Gearbox: Manual", seller_type="dealer", url="u")


def test_model_order_not_used_in_score():
    a = _l(1, 5000, 40000, name="Toyota Yaris")
    b = _l(2, 5000, 40000, name="Dacia Duster")
    assert score_listing(a, 0, 0) == score_listing(b, 0, 0)


def test_shortlist_prefers_cheap_low_mileage_and_part_exchange():
    cars = [_l(1, 9000, 75000), _l(2, 4000, 20000), _l(3, 4000, 20000, flags="➕ Part-exchange welcome")]
    top = shortlist(cars, None, 2)
    assert [c["listing_id"] for c in top] == ["3", "2"]


def test_writeoff_and_fleet_penalised():
    good = _l(1, 5000, 40000)
    bad = _l(2, 5000, 40000, flags="🚨 Write-off language detected — check HPI")
    assert shortlist([bad, good], None, 1)[0]["listing_id"] == "1"


def _cfg():
    return {"llm": {"enabled": True, "top_n": 2, "pool": 5}, "defaults": {"price_max": 10000}}


def _pre(ls, n):
    return shortlist(ls, None, n)


def test_llm_picks_become_ranked_annotations():
    cars = [_l(i, 4000 + i * 100, 30000) for i in range(4)]
    pool = _pre(cars, 5)
    resp = MagicMock()
    resp.json.return_value = {"response": '{"picks":[1,{"id":0}],"verdict":"v"}'}
    with patch.object(llm_rank.httpx, "post", return_value=resp):
        ann, verdict = llm_rank.rank_with_llm(_cfg(), cars, _pre)
    assert verdict == "v"
    assert [k for k, _ in sorted(ann.items(), key=lambda kv: kv[1]["rank"])] == [
        pool[1]["listing_id"], pool[0]["listing_id"]]
    assert all(a["action"] == "approved" for a in ann.values())


def test_llm_failure_falls_back_to_empty():
    with patch.object(llm_rank.httpx, "post", side_effect=RuntimeError("down")):
        assert llm_rank.rank_with_llm(_cfg(), [_l(1, 4000, 1000)], _pre) == ({}, "")


def test_llm_garbage_and_bad_ids_ignored():
    resp = MagicMock()
    resp.json.return_value = {"response": '{"picks":[99,"x"]}'}
    with patch.object(llm_rank.httpx, "post", return_value=resp):
        assert llm_rank.rank_with_llm(_cfg(), [_l(1, 4000, 1000)], _pre) == ({}, "")


def test_llm_disabled():
    assert llm_rank.rank_with_llm({"llm": {"enabled": False}}, [_l(1, 1, 1)], _pre) == ({}, "")
