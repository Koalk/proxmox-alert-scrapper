"""
tests/test_cazoo.py — Cazoo scraper unit tests (no network).

Fixture: tests/fixtures/cazoo_vehicles.json holds 3 REAL vehicle objects taken
from a live Cazoo search page (Toyota Yaris hybrids, Dec 2026). The HTML wrapper
is rebuilt here in Cazoo's Next.js RSC format (`self.__next_f.push([1,"..."])`).
"""

import copy
import json
import sys
from pathlib import Path
from urllib.parse import parse_qs, urlparse

sys.path.insert(0, str(Path(__file__).parent.parent))

from scraper.autotrader import PART_EXCHANGE_FLAG
from scraper.cazoo import (
    CAZOO_BASE, _cazoo_fuels, _is_plugin, _slug, _snap_radius,
    _vehicle_to_listing, build_cazoo_url, parse_cazoo_page,
)
from scraper.emailer import _car_card
from main import dedup_across_sources

FIXTURE = Path(__file__).parent / "fixtures" / "cazoo_vehicles.json"


def _vehicles() -> list:
    return copy.deepcopy(json.loads(FIXTURE.read_text(encoding="utf-8")))


def _html(vehicles: list, total: int | None = None, start: int = 0) -> str:
    """Wrap vehicles in an RSC payload split over several push chunks, with
    noise before/after, exactly how the page delivers it."""
    payload = (
        '1f:["$","div",null,{"total":123}]\n'
        '44:{"numberOfMatchingVehicles":%d,"start":%d,"numberOfVehiclesSentBack":%d,"vehicles":%s}\n'
        '45:["$","footer",null,{}]\n'
    ) % (len(vehicles) if total is None else total, start, len(vehicles),
         json.dumps(vehicles, separators=(",", ":")))
    third = len(payload) // 3
    chunks = [payload[:third], payload[third:2 * third], payload[2 * third:]]
    scripts = "".join(
        f"<script>self.__next_f.push([1,{json.dumps(c)}])</script>" for c in chunks
    )
    return f"<html><head><title>x</title></head><body>{scripts}</body></html>"


def _params(url: str) -> dict:
    return {k: v[0] for k, v in parse_qs(urlparse(url).query).items()}


CFG = {
    "make": "Toyota", "model": "Yaris", "year_from": 2018, "mileage_max": 70000,
    "postcode": "EH14 2PG", "radius": 100, "price_max": 10000,
    "fuel_type": ["Petrol", "Petrol Hybrid"],
}


# ---------------------------------------------------------------------------
# URL building
# ---------------------------------------------------------------------------

class TestBuildUrl:
    def test_path_and_params(self):
        url = build_cazoo_url(CFG)
        u = urlparse(url)
        assert f"{u.scheme}://{u.netloc}" == CAZOO_BASE
        assert u.path == "/cars/toyota/yaris/"
        assert _params(url) == {
            "fuels": "Petrol,Hybrid - Petrol/Electric",
            "maxPrice": "10000", "oldestYear": "2018", "carMileageMax": "70000",
            "postcode": "EH142PG", "radius": "100", "sort": "cheapest",
        }

    def test_fuels_use_cazoo_encoding(self):
        # Matches what Cazoo's own filter UI produces
        assert "fuels=Petrol%2CHybrid+-+Petrol%2FElectric" in build_cazoo_url(CFG)

    def test_page_param_only_after_page_one(self):
        assert "page" not in _params(build_cazoo_url(CFG, 1))
        assert _params(build_cazoo_url(CFG, 2))["page"] == "2"

    def test_multiword_and_hyphenated_models(self):
        assert urlparse(build_cazoo_url({**CFG, "model": "Yaris Cross"})).path == "/cars/toyota/yaris-cross/"
        assert urlparse(build_cazoo_url({**CFG, "make": "Honda", "model": "HR-V"})).path == "/cars/honda/hr-v/"
        assert urlparse(build_cazoo_url({**CFG, "make": "SEAT", "model": "Ibiza"})).path == "/cars/seat/ibiza/"
        assert urlparse(build_cazoo_url({**CFG, "make": "Peugeot", "model": "2008"})).path == "/cars/peugeot/2008/"

    def test_all_eleven_config_searches_build_valid_paths(self):
        pairs = [("Toyota", "Yaris"), ("Toyota", "Yaris Cross"), ("Honda", "Jazz"),
                 ("Honda", "HR-V"), ("Skoda", "Fabia"), ("Skoda", "Kamiq"),
                 ("SEAT", "Ibiza"), ("SEAT", "Arona"), ("Peugeot", "2008"),
                 ("Dacia", "Sandero"), ("Dacia", "Duster")]
        for make, model in pairs:
            path = urlparse(build_cazoo_url({**CFG, "make": make, "model": model})).path
            assert path == f"/cars/{make.lower()}/{model.lower().replace(' ', '-')}/"

    def test_slug(self):
        assert _slug("Yaris Cross") == "yaris-cross"
        assert _slug("  Mercedes-Benz ") == "mercedes-benz"
        assert _slug("ID.4") == "id4"

    def test_fuel_mapping(self):
        assert _cazoo_fuels("Petrol") == ["Petrol"]
        assert _cazoo_fuels(["Petrol", "Petrol Hybrid"]) == ["Petrol", "Hybrid - Petrol/Electric"]
        assert _cazoo_fuels(["petrol hybrid", "Hybrid"]) == ["Hybrid - Petrol/Electric"]  # de-duped
        assert _cazoo_fuels(None) == ["Petrol", "Hybrid - Petrol/Electric"]
        assert _cazoo_fuels(["Plug-in Hybrid"]) == ["Petrol", "Hybrid - Petrol/Electric"]  # unknown → safe default

    def test_radius_snaps_up_to_supported_value(self):
        assert _snap_radius(100) == 100
        assert _snap_radius(120) == 200
        assert _snap_radius(45) == 50
        assert _snap_radius(5) == 10
        assert _snap_radius(300) is None
        assert "radius" not in _params(build_cazoo_url({**CFG, "radius": 300}))

    def test_missing_optional_filters_omitted(self):
        url = build_cazoo_url({"make": "Honda", "model": "Jazz"})
        p = _params(url)
        assert set(p) == {"fuels", "sort"}
        assert "postcode" not in p

    def test_postcode_normalised(self):
        assert _params(build_cazoo_url({**CFG, "postcode": "eh14 2pg"}))["postcode"] == "EH142PG"


# ---------------------------------------------------------------------------
# Payload parsing
# ---------------------------------------------------------------------------

class TestParsePage:
    def test_parses_vehicles_and_meta(self):
        vs = _vehicles()
        meta, out = parse_cazoo_page(_html(vs, total=57))
        assert meta == {"total": 57, "start": 0, "sent": 3}
        assert [v["id"] for v in out] == [v["id"] for v in vs]
        assert out[0]["make"] == "Toyota"

    def test_survives_nested_escaped_quotes(self):
        # Regression: a dealer tagline containing quotes broke naive \" unescaping
        vs = _vehicles()
        vs[1]["salesTagLine"] = 'Mr "Fast" Eddie\'s \\ cars\nnew line'
        meta, out = parse_cazoo_page(_html(vs))
        assert len(out) == 3
        assert out[1]["salesTagLine"] == vs[1]["salesTagLine"]

    def test_zero_results_is_not_a_missing_payload(self):
        meta, out = parse_cazoo_page(_html([], total=0))
        assert meta == {"total": 0, "start": 0, "sent": 0}
        assert out == []

    def test_no_payload_returns_none(self):
        assert parse_cazoo_page("<html><body>Vercel Security Checkpoint</body></html>") == (None, [])
        assert parse_cazoo_page("") == (None, [])

    def test_start_offset_preserved(self):
        meta, _ = parse_cazoo_page(_html(_vehicles(), total=100, start=24))
        assert meta["start"] == 24


# ---------------------------------------------------------------------------
# Vehicle → Listing
# ---------------------------------------------------------------------------

class TestVehicleToListing:
    def test_maps_all_fields(self):
        v = _vehicles()[0]
        l = _vehicle_to_listing(v, "Toyota Yaris")
        assert l.listing_id == f"cz_{v['id']}"
        assert l.source == "cazoo"
        assert l.search_name == "Toyota Yaris"
        assert l.price == v["price"]["currentFullPriceIncVAT"]
        assert l.year == v["year"] and l.mileage == v["mileage"]
        assert l.title.startswith(f"{v['year']} Toyota Yaris ")
        assert "  " not in l.title
        assert l.url == CAZOO_BASE + v["links"]["self"]
        assert l.seller_type == "dealer"
        assert l.seller_name == v["seller"]["displayName"]
        assert l.location == v["seller"]["locality"].title()
        assert l.scraped_at
        assert 1 <= len(l.image_urls) <= 3 and all(u.startswith("https://") for u in l.image_urls)

    def test_spec_summary_has_fuel_gearbox_mileage_first(self):
        v = _vehicles()[0]
        spec = _vehicle_to_listing(v, "x").spec_summary
        assert spec.startswith("Fuel Type: Hybrid - Petrol/Electric | Gearbox: Automatic | Mileage: ")
        assert f"{v['mileage']:,} miles" in spec
        assert "Engine: 1.5L (116 bhp)" in spec
        # the email card shows spec_summary[:120] — gearbox must survive that
        assert "Gearbox: Automatic" in spec[:120]

    def test_distance_rounded_to_int_and_undefined_is_none(self):
        v = _vehicles()[0]
        v["distance"] = 28.05548932644494
        assert _vehicle_to_listing(v, "x").distance_miles == 28
        v["distance"] = "$undefined"
        assert _vehicle_to_listing(v, "x").distance_miles is None
        del v["distance"]
        assert _vehicle_to_listing(v, "x").distance_miles is None

    def test_missing_id_gives_none(self):
        v = _vehicles()[0]
        v.pop("id"); v.pop("businessVehicleId", None)
        assert _vehicle_to_listing(v, "x") is None

    def test_tolerates_sparse_vehicle(self):
        l = _vehicle_to_listing({"id": 1, "make": "Honda", "model": "Jazz"}, "x")
        assert l.listing_id == "cz_1"
        assert l.price is None and l.mileage is None and l.image_urls == []
        assert l.url == f"{CAZOO_BASE}/cars-for-sale/1/"

    def test_image_cap(self):
        v = _vehicles()[0]
        v["images"]["images"] = [{"medium": f"https://img/{i}.jpg"} for i in range(9)]
        assert len(_vehicle_to_listing(v, "x", max_images=2).image_urls) == 2

    def test_listing_id_cannot_collide_with_autotrader(self):
        assert _vehicle_to_listing(_vehicles()[0], "x").listing_id.startswith("cz_")

    # ---- flags ----
    def test_mileage_flag_bands(self):
        v = _vehicles()[0]
        for miles, expect in [(10000, "Low mileage"), (40000, None),
                              (70000, "Higher mileage"), (90000, "Very high mileage")]:
            v["mileage"] = miles
            flags = _vehicle_to_listing(v, "x").attention_check
            if expect:
                assert expect in flags
            else:
                assert "mileage" not in flags.lower()

    def test_very_low_price_flag_uses_threshold(self):
        v = _vehicles()[0]
        v["price"]["currentFullPriceIncVAT"] = 3000
        assert "Very low price" in _vehicle_to_listing(v, "x", low_price=3500).attention_check
        assert "Very low price" not in _vehicle_to_listing(v, "x", low_price=2500).attention_check

    def test_part_exchange_flag_from_dealer_tagline(self):
        v = _vehicles()[0]
        v["salesTagLine"] = "FINANCE AVAILABLE - PART EXCHANGE WELCOME"
        l = _vehicle_to_listing(v, "x")
        assert PART_EXCHANGE_FLAG in l.attention_check
        # and the emailer draws its big "+" off that same flag
        assert "+" in _car_card({**l.to_dict(), "is_new": True})

    def test_no_part_exchange_flag_without_wording(self):
        v = _vehicles()[0]
        v["salesTagLine"] = "We make car buying easy"
        assert PART_EXCHANGE_FLAG not in _vehicle_to_listing(v, "x").attention_check

    def test_commercial_use_flag(self):
        v = _vehicles()[0]
        v["title"] = "2019 1.5 Hybrid Icon ex-fleet"
        assert "Commercial use" in _vehicle_to_listing(v, "x").attention_check
        v["title"] = "2019 1.5 Hybrid Icon"
        v["salesTagLine"] = "Fleetwood's finest"           # whole-word match only
        assert "Commercial use" not in _vehicle_to_listing(v, "x").attention_check

    def test_hpi_flags(self):
        v = _vehicles()[0]
        v["hpiCheck"] = {**v.get("hpiCheck", {}), "scrapped": True}
        assert "HPI" in _vehicle_to_listing(v, "x").attention_check
        v["hpiCheck"] = {"imported": True}
        assert "imported" in _vehicle_to_listing(v, "x").attention_check

    def test_private_seller_flag(self):
        v = _vehicles()[0]
        v["sellerType"] = "PRIVATE"
        l = _vehicle_to_listing(v, "x")
        assert l.seller_type == "private" and "Private seller" in l.attention_check


# ---------------------------------------------------------------------------
# Plug-in rejection (Cazoo files PHEVs under "Hybrid - Petrol/Electric")
# ---------------------------------------------------------------------------

class TestPluginDetection:
    def test_real_titles(self):
        plugins = [
            "2022 1.4 TSI 13kWh GTE Hatchback 5dr Petrol Plugin Hybrid DSG Euro 6 (s/s) (245",
            "2021 2.4 PHEV Dynamic 5dr Auto Estate",
            "2017 2.0h 12kWh 5h CVT 4WD Euro 6 (s/s) 5dr",
            "2023 1.4 TSI eHybrid Style 5dr DSG",
            "2018 1.4 TSI GTE 5dr DSG",
            "2020 1.6 Plug-in Hybrid Premium",
        ]
        for t in plugins:
            assert _is_plugin({"title": t}), t

    def test_self_charging_hybrids_and_petrols_pass(self):
        ok = [
            "2023 1.5 Hybrid GR Sport 5dr CVT",
            "2020 1.5 VVT-i Icon Tech 5dr",
            "2018 1.0 TSI 95 SE Design 5dr",
            "2022 1.5 TSI 150 FR 5dr DSG",
            "2021 1.0 eTSI 110 SE L 5dr DSG",     # mild hybrid, not plug-in
            "2022 1.5 i-MMD Hybrid EX 5dr CVT",
        ]
        for t in ok:
            assert not _is_plugin({"title": t}), t

    def test_trim_is_checked_too(self):
        assert _is_plugin({"title": "2021 1.4 Hatchback", "trim": "GTE"})


# ---------------------------------------------------------------------------
# Cross-source behaviour
# ---------------------------------------------------------------------------

class TestCrossSource:
    def test_autotrader_wins_dedup_against_cazoo(self):
        from scraper.autotrader import Listing
        cz = _vehicle_to_listing(_vehicles()[0], "x")
        at = Listing(listing_id="123", title="t", price=cz.price, year=cz.year,
                     mileage=cz.mileage, location="", distance_miles=None,
                     seller_type="dealer", seller_name="", spec_summary="",
                     url="u", source="autotrader")
        out = dedup_across_sources([at, cz])
        assert [l.source for l in out] == ["autotrader"]

    def test_emailer_labels_cazoo(self):
        l = _vehicle_to_listing(_vehicles()[0], "x")
        html = _car_card({**l.to_dict(), "is_new": True})
        assert "Cazoo" in html
