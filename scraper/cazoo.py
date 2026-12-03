"""
scraper/cazoo.py — Cazoo (cazoo.co.uk) Playwright scraper

Cazoo is no longer a retailer: it is a dealer marketplace (a Next.js app-router
site, ~330k used cars from 5000+ dealers). Nothing here resembles the old
Motors scraper.

ARCHITECTURE:
  CazooScraper.scrape_all(searches, on_search_done, known_ids)
    → _scrape_search()      one fresh browser context per search, pages 1..N
      → _fetch_page()         loads a search page, returns parse_cazoo_page()
      → _vehicle_to_listing() maps one vehicle JSON object to a Listing
  Imports Listing, _jitter, _STEALTH_JS, _chrome_ua (+ part-exchange helpers)
  from autotrader.py.

HOW CAZOO WORKS (verified Dec 2026, headless Chromium, en-GB):
  - Search URL:  /cars/{make-slug}/{model-slug}/?fuels=...&maxPrice=...
                 (see build_cazoo_url). An unknown make/model slug is a 404.
  - The results are SERVER-RENDERED. The page ships its data as a Next.js RSC
    payload in `self.__next_f.push([1,"..."])` <script> chunks; concatenated and
    decoded it contains
        {"numberOfMatchingVehicles":N,"start":S,"numberOfVehiclesSentBack":K,
         "vehicles":[ {...full vehicle JSON...}, ... ]}
    so NO CSS selectors, XHR sniffing or detail-page visits are needed. 24
    vehicles per page; pagination is `&page=N`.
  - There is no __NEXT_DATA__ (app router) and the JSON-LD is not the results.
  - Plug-in hybrids are NOT a separate fuel: they live inside
    "Hybrid - Petrol/Electric" with no flag in the JSON, so they are rejected
    by title text (PHEV / plug-in / GTE / eHybrid / NN kWh) in _is_plugin().
  - Dealer free text exists only as the card's `salesTagLine` (the detail page
    has no description), so the part-exchange flag is matched against that.
    The detail page's generic "I have a vehicle to part exchange" form checkbox
    appears on EVERY listing and must not be treated as a signal.
  - Cazoo remembers the postcode/radius in a cookie, so a stale filter can leak
    between searches. Every search therefore uses its own browser context.
  - Plain HTTP clients get a Vercel "Security Checkpoint" (HTTP 429); headless
    Chromium with the stealth script passes. CazooBlocked is raised if that
    checkpoint ever shows up in the browser, and the run stops hitting Cazoo.

KEY GOTCHAS:
  - Listing IDs are prefixed 'cz_'.
  - Radius only takes the UI's values (10-60 step 10, 100, 200, national);
    build_cazoo_url snaps UP to the next one (>200 miles = no radius = national).
  - maxPrice makes Cazoo 308-redirect to /under-N/ — harmless.
  - Config block is still search["autotrader"] (same keys as autotrader.py).

CONFIG KEYS (search["autotrader"]): make, model, price_max, year_from,
  mileage_max, postcode, radius, fuel_type (str or list). `flags.very_low_price`
  is honoured like in autotrader.py. `limits.cazoo_search_timeout_s` (120).
"""

import asyncio
import json
import logging
import re
from datetime import datetime, timezone
from typing import Optional
from urllib.parse import urlencode

from playwright.async_api import (
    async_playwright, BrowserContext, Page, TimeoutError as PWTimeout,
)

from scraper.autotrader import (
    Listing, PART_EXCHANGE_FLAG, _PART_EXCHANGE_RE, _chrome_ua, _jitter,
    _mentions, _STEALTH_JS,
)

logger = logging.getLogger(__name__)

CAZOO_BASE = "https://www.cazoo.co.uk"
PAGE_SIZE = 24                       # vehicles per search page (fixed by Cazoo)

# Cazoo's own fuel facet values (exact strings it expects in ?fuels=).
FUEL_PETROL         = "Petrol"
FUEL_HYBRID_PETROL  = "Hybrid - Petrol/Electric"
_FUEL_MAP: dict[str, str] = {
    "petrol":         FUEL_PETROL,
    "petrol hybrid":  FUEL_HYBRID_PETROL,
    "hybrid":         FUEL_HYBRID_PETROL,
    "diesel":         "Diesel",
    "diesel hybrid":  "Hybrid - Diesel/Electric",
    "electric":       "Full Electric",
}
_DEFAULT_FUELS = [FUEL_PETROL, FUEL_HYBRID_PETROL]

# Distances Cazoo's filter accepts (miles). Anything above 200 = national.
_RADII = (10, 20, 30, 40, 50, 60, 100, 200)

# "Hybrid - Petrol/Electric" also contains plug-in hybrids. The user wants
# self-charging hybrids only, and Cazoo gives no flag, so go by the title text.
_PLUGIN_RE = re.compile(
    r"\bphevs?\b|plug[\s-]?in|\bgte\b|\be-?hybrid\b|\b4xe\b|\brecharge\b|"
    r"\btfsi\s*e\b|\btwin\s*engine\b|\bphv\b|\d\s*kwh",
    re.I,
)

_COMMERCIAL_SIGNALS = (
    "pco", "private hire", "taxi", "uber", "bolt driver", "lyft",
    "fleet", "rental", "hire car", "ex fleet", "ex-fleet",
    "company car", "lease return", "minicab", "hackney",
)

_PUSH_RE = re.compile(r'self\.__next_f\.push\(\[1,("(?:[^"\\]|\\.)*")\]\)')
_VEHICLES_RE = re.compile(
    r'"numberOfMatchingVehicles":(\d+),"start":(\d+),'
    r'"numberOfVehiclesSentBack":(\d+),"vehicles":'
)


class CazooBlocked(Exception):
    """Cazoo served its bot checkpoint instead of search results."""


# ---------------------------------------------------------------------------
# URL building
# ---------------------------------------------------------------------------

def _slug(text: str) -> str:
    """'Yaris Cross' → 'yaris-cross', 'HR-V' → 'hr-v', 'ID.4' → 'id4' (Cazoo's form)."""
    s = re.sub(r"[.'’]", "", str(text).lower())
    s = re.sub(r"[^a-z0-9]+", "-", s)
    return s.strip("-")


def _cazoo_fuels(fuel_type) -> list[str]:
    """Map config fuel_type (str or list, AutoTrader wording) to Cazoo facets."""
    if fuel_type is None or fuel_type == "" or fuel_type == []:
        return list(_DEFAULT_FUELS)
    values = [fuel_type] if isinstance(fuel_type, str) else list(fuel_type)
    out: list[str] = []
    for v in values:
        mapped = _FUEL_MAP.get(str(v).strip().lower())
        if mapped is None:
            logger.warning(f"  Cazoo: unsupported fuel_type {v!r} — ignored")
        elif mapped not in out:
            out.append(mapped)
    return out or list(_DEFAULT_FUELS)


def _snap_radius(radius) -> Optional[int]:
    """Smallest Cazoo-supported radius >= the requested one; None = national."""
    try:
        r = float(radius)
    except (TypeError, ValueError):
        return None
    for allowed in _RADII:
        if r <= allowed:
            return allowed
    return None


def build_cazoo_url(cfg: dict, page_num: int = 1) -> str:
    """
    Build a Cazoo search URL from a search["autotrader"] config block.
    e.g. /cars/toyota/yaris/?fuels=Petrol%2CHybrid+-+Petrol%2FElectric
         &maxPrice=10000&oldestYear=2018&carMileageMax=70000
         &postcode=EH142PG&radius=100&sort=cheapest
    """
    path = f"/cars/{_slug(cfg.get('make', ''))}/{_slug(cfg.get('model', ''))}/"
    path = path.replace("//", "/")

    params: list[tuple[str, object]] = [
        ("fuels", ",".join(_cazoo_fuels(cfg.get("fuel_type")))),
    ]
    if cfg.get("price_max") is not None:
        params.append(("maxPrice", int(cfg["price_max"])))
    if cfg.get("year_from") is not None:
        params.append(("oldestYear", int(cfg["year_from"])))
    if cfg.get("mileage_max") is not None:
        params.append(("carMileageMax", int(cfg["mileage_max"])))
    postcode = str(cfg.get("postcode") or "").replace(" ", "").upper()
    if postcode:
        params.append(("postcode", postcode))
        radius = _snap_radius(cfg.get("radius"))
        if radius is not None:
            params.append(("radius", radius))
    params.append(("sort", "cheapest"))
    if page_num > 1:
        params.append(("page", page_num))
    return f"{CAZOO_BASE}{path}?{urlencode(params)}"


# ---------------------------------------------------------------------------
# Parsing (pure functions — unit-tested against saved fixtures)
# ---------------------------------------------------------------------------

def parse_cazoo_page(html: str) -> tuple[Optional[dict], list]:
    """
    Pull the vehicle list out of a Cazoo search page's HTML.
    Returns (meta, vehicles); meta is None when the page carries no result
    payload at all (404 / blocked / layout change), {"total","start","sent"}
    otherwise (vehicles may legitimately be [] for a zero-hit search).
    """
    chunks = []
    for raw in _PUSH_RE.findall(html):
        try:
            chunks.append(json.loads(raw))
        except ValueError:
            continue
    text = "".join(chunks)
    m = _VEHICLES_RE.search(text)
    if not m:
        return None, []
    meta = {"total": int(m.group(1)), "start": int(m.group(2)), "sent": int(m.group(3))}
    try:
        vehicles, _ = json.JSONDecoder().raw_decode(text, m.end())
    except ValueError as exc:
        logger.warning(f"  Cazoo: vehicle JSON undecodable: {exc}")
        return meta, []
    return meta, [v for v in vehicles if isinstance(v, dict)]


def _is_plugin(vehicle: dict) -> bool:
    text = f"{vehicle.get('title') or ''} {vehicle.get('trim') or ''}"
    return bool(_PLUGIN_RE.search(text))


def _to_int(value) -> Optional[int]:
    try:
        return int(round(float(value)))
    except (TypeError, ValueError):
        return None


def _vehicle_to_listing(
    v: dict, search_name: str, low_price: int = 13000, max_images: int = 3,
) -> Optional[Listing]:
    vid = v.get("id") or v.get("businessVehicleId")
    if not vid:
        return None
    make, model = (v.get("make") or "").strip(), (v.get("model") or "").strip()
    year = _to_int(v.get("year"))
    mileage = _to_int(v.get("mileage"))
    price = _to_int((v.get("price") or {}).get("currentFullPriceIncVAT"))
    fuel = (v.get("fuelType") or "").strip()
    gearbox = (v.get("transmission") or "").strip()
    tagline = (v.get("salesTagLine") or "").strip()

    rest = re.sub(r"^\s*\d{4}\s+", "", v.get("title") or "").strip()
    title = " ".join(p for p in (str(year or ""), make, model, rest) if p)

    # Spec line. The email card shows spec_summary[:120] and relies on
    # "Gearbox:", so the important parts go first.
    spec_parts = []
    if fuel:
        spec_parts.append(f"Fuel Type: {fuel}")
    if gearbox:
        spec_parts.append(f"Gearbox: {gearbox}")
    if mileage is not None:
        spec_parts.append(f"Mileage: {mileage:,} miles")
    cc = _to_int(v.get("engineSize"))
    if cc:
        bhp = _to_int(v.get("bhp"))
        spec_parts.append(f"Engine: {cc / 1000:.1f}L" + (f" ({bhp} bhp)" if bhp else ""))
    if v.get("bodyType"):
        spec_parts.append(f"Body Type: {v['bodyType']}")

    seller = v.get("seller") or {}
    seller_name = (seller.get("displayName")
                   or (v.get("dealerHighlight") or {}).get("name") or "").strip()
    location = (seller.get("locality")
                or ((v.get("dealerHighlight") or {}).get("address") or {}).get("town")
                or "").strip().title()
    seller_type = "private" if str(v.get("sellerType", "")).upper() == "PRIVATE" else "dealer"

    links = v.get("links") or {}
    url = CAZOO_BASE + (links.get("self") or f"/cars-for-sale/{vid}/")

    images = [
        img.get("medium") or img.get("thumbnail") or ""
        for img in ((v.get("images") or {}).get("images") or [])
    ]
    image_urls = [i for i in images if i.startswith("http")][:max_images]

    # ---- attention flags (mirrors autotrader.py where Cazoo has the data) ----
    flags: list[str] = []
    if mileage is not None:
        if mileage < 25000:
            flags.append("✅ Low mileage")
        elif mileage > 85000:
            flags.append(f"🔴 Very high mileage — check service history ({mileage:,}mi)")
        elif mileage > 60000:
            flags.append(f"⚠️ Higher mileage ({mileage:,}mi)")
    hpi = v.get("hpiCheck") or {}
    if hpi.get("stolen") or hpi.get("scrapped"):
        flags.append("🚨 HPI shows stolen/scrapped — check HPI")
    elif hpi.get("imported") or hpi.get("importedEU"):
        flags.append("⚠️ HPI shows imported vehicle")
    if seller_type == "private":
        flags.append("👤 Private seller")
    if tagline and seller_type != "private" and _PART_EXCHANGE_RE.search(tagline):
        flags.append(PART_EXCHANGE_FLAG)
    if price and price < low_price:
        flags.append("💰 Very low price — verify condition carefully")
    text = f"{title} {tagline}".lower()
    if _mentions(text, _COMMERCIAL_SIGNALS):
        flags.append("🚕 Commercial use signals found — verify history")

    return Listing(
        listing_id=f"cz_{vid}",
        title=title or f"Cazoo listing {vid}",
        price=price,
        year=year,
        mileage=mileage,
        location=location,
        distance_miles=_to_int(v.get("distance")),   # "$undefined" → None
        seller_type=seller_type,
        seller_name=seller_name,
        spec_summary=" | ".join(spec_parts),
        url=url,
        source="cazoo",
        image_urls=image_urls,
        attention_check=" | ".join(flags),
        search_name=search_name,
        scraped_at=datetime.now(timezone.utc).isoformat(),
    )


# ---------------------------------------------------------------------------
# Scraper
# ---------------------------------------------------------------------------

class CazooScraper:
    """
    Playwright-based Cazoo scraper with the same scrape_all / on_search_done /
    known_ids interface as CarGurusScraper so main.py can treat it alike.
    """

    def __init__(self, config: dict):
        self.config = config
        lim = config.get("limits", {})
        self.timeout        = lim.get("page_timeout_ms", 30000)
        self.request_delay  = lim.get("request_delay_ms", 3000) / 1000
        self.search_delay   = lim.get("search_delay_ms", 8000) / 1000
        self.max_per_search = lim.get("max_listings_per_search", 20)
        self.max_pages      = lim.get("max_pages_per_search", 2)
        self.max_images     = lim.get("max_images_per_listing", 3)
        self.search_timeout = lim.get("cazoo_search_timeout_s", 120)
        self.low_price      = (config.get("flags") or {}).get("very_low_price", 13000)

    async def scrape_all(
        self,
        searches: list,
        on_search_done=None,
        known_ids: set | None = None,
    ) -> list:
        """Run all enabled searches sequentially, one browser instance."""
        all_listings: list[Listing] = []
        async with async_playwright() as p:
            browser = await p.chromium.launch(
                headless=True,
                args=[
                    "--no-sandbox", "--disable-dev-shm-usage", "--disable-gpu",
                    "--js-flags=--max-old-space-size=256",
                ],
            )
            try:
                for i, search in enumerate(searches):
                    if not search.get("enabled", True):
                        continue
                    logger.info(f"[Cazoo {i+1}/{len(searches)}] {search['name']}")
                    try:
                        results = await asyncio.wait_for(
                            self._scrape_search(browser, search, known_ids),
                            timeout=self.search_timeout,
                        )
                        all_listings.extend(results)
                        logger.info(f"  → {len(results)} listings for {search['name']}")
                        if on_search_done and results:
                            on_search_done(results)
                    except CazooBlocked as exc:
                        logger.error(f"Cazoo blocked the browser ({exc}) — stopping Cazoo")
                        break
                    except asyncio.TimeoutError:
                        logger.error(
                            f"Cazoo search '{search['name']}' timed out after "
                            f"{self.search_timeout}s — skipping"
                        )
                    except Exception as exc:
                        logger.error(
                            f"Cazoo search '{search['name']}' failed: {exc}",
                            exc_info=True,
                        )
                    if i < len(searches) - 1:
                        await asyncio.sleep(_jitter(self.search_delay))
            finally:
                await browser.close()
        return all_listings

    async def _new_context(self, browser) -> BrowserContext:
        context = await browser.new_context(
            viewport={"width": 1440, "height": 900},
            user_agent=_chrome_ua(browser, "Windows NT 10.0; Win64; x64"),
            locale="en-GB",
            timezone_id="Europe/London",
        )
        await context.add_init_script(_STEALTH_JS)
        # Trackers/fonts/images aren't needed — the data is in the HTML.
        await context.route(
            re.compile(
                r"\.(woff2?|ttf|otf|png|jpe?g|webp|avif|gif|svg)(\?|$)|"
                r"(google-analytics|googletagmanager|hotjar|doubleclick|"
                r"criteo|onetrust|trustpilot|sentry\.io|growthbook)"
            ),
            lambda r: r.abort(),
        )
        return context

    async def _scrape_search(
        self, browser, search: dict, known_ids: set | None,
    ) -> list[Listing]:
        cfg         = search["autotrader"]
        require     = [k.lower() for k in search.get("require_keywords", [])]
        exclude     = [k.lower() for k in search.get("exclude_keywords", [])]
        require_one = [k.lower() for k in search.get("require_one_of", [])]
        allowed_fuels = {f.lower() for f in _cazoo_fuels(cfg.get("fuel_type"))}
        price_max   = cfg.get("price_max")
        mileage_max = cfg.get("mileage_max")
        year_from   = cfg.get("year_from")

        listings: list[Listing] = []
        context = await self._new_context(browser)
        try:
            page = await context.new_page()
            for page_num in range(1, self.max_pages + 1):
                url = build_cazoo_url(cfg, page_num)
                meta, vehicles = await self._fetch_page(page, url)
                if meta is None:
                    logger.info(f"  Page {page_num}: no results payload (unknown model or empty)")
                    break
                logger.info(
                    f"  Page {page_num}: {len(vehicles)} vehicles "
                    f"({meta['total']} matching in total)"
                )
                if not vehicles:
                    break

                for v in vehicles:
                    if len(listings) >= self.max_per_search:
                        break
                    listing = _vehicle_to_listing(
                        v, search["name"], self.low_price, self.max_images)
                    if not listing:
                        continue
                    if (v.get("sellStatus") or "FOR_SALE") != "FOR_SALE":
                        continue
                    # Server filters should already guarantee all of these;
                    # re-check so a changed/ignored param can never leak a
                    # diesel, a plug-in or an over-budget car into the email.
                    if (v.get("fuelType") or "").lower() not in allowed_fuels:
                        continue
                    if _is_plugin(v):
                        logger.debug(f"  Skipping plug-in: '{listing.title[:60]}'")
                        continue
                    if price_max is not None and (listing.price is None or listing.price > price_max):
                        continue
                    if mileage_max is not None and listing.mileage is not None and listing.mileage > mileage_max:
                        continue
                    if year_from is not None and listing.year is not None and listing.year < year_from:
                        continue
                    if known_ids and listing.listing_id in known_ids:
                        continue
                    combined = f"{listing.title} {listing.spec_summary}".lower()
                    if require and not all(k in combined for k in require):
                        continue
                    if any(k in combined for k in exclude):
                        continue
                    if require_one and not any(k in combined for k in require_one):
                        continue
                    listings.append(listing)

                if len(listings) >= self.max_per_search:
                    break
                if meta["start"] + len(vehicles) >= meta["total"] or len(vehicles) < PAGE_SIZE:
                    break                       # that was the last page
                if page_num < self.max_pages:
                    await asyncio.sleep(_jitter(self.request_delay))
        finally:
            await context.close()
        return listings

    async def _fetch_page(self, page: Page, url: str) -> tuple[Optional[dict], list]:
        """Load one search page; return parse_cazoo_page() of its HTML."""
        try:
            resp = await page.goto(url, timeout=self.timeout, wait_until="domcontentloaded")
        except PWTimeout:
            logger.warning("  Cazoo: page load timed out")
            return None, []
        status = resp.status if resp else 0
        try:
            title = await asyncio.wait_for(page.title(), timeout=5)
        except Exception:
            title = ""
        if status == 429 or "security checkpoint" in title.lower():
            raise CazooBlocked(f"HTTP {status}, title {title!r}")
        if status == 404:
            return None, []
        if status >= 400:
            logger.warning(f"  Cazoo: HTTP {status} for {url[:110]}")
            return None, []

        # The RSC payload is part of the initial document, but give streaming a
        # moment before concluding there is none.
        for attempt in range(4):
            html = await page.content()
            meta, vehicles = parse_cazoo_page(html)
            if meta is not None:
                return meta, vehicles
            await asyncio.sleep(1.5)
        logger.warning(f"  Cazoo: no results payload at {url[:110]} (title {title!r})")
        return None, []
