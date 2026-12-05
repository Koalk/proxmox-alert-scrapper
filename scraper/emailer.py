"""
scraper/emailer.py — HTML email digest builder and sender

ENTRY POINT:
  send_email(config, new_listings, updated_listings, all_active, stats,
             update_info=None, run_errors=None, max_email_listings=20)
  All listing args are plain dicts (as returned by database.get_unsent_listings).

STRUCTURE:
  _car_card(listing, badge)  → HTML string for one car card (inline styles,
                                images, price, mileage, flags, link).
  send_email()               → builds full HTML, connects via SMTP STARTTLS,
                                honours max_email_listings (excess → JSON only).

KEY GOTCHAS:
  - All CSS is inline — email clients strip <style> blocks.
  - Images embedded as <img src="url"> (hotlinked, not attached) to keep
    message size small.
  - subject_prefix comes from config.email.subject_prefix; look/copy/language
    come from config.email.theme (scraper/email_theme.py).
  - config.email.cc adds Cc recipients (header + SMTP envelope).
  - If run_errors is non-empty a red error banner is prepended to the email.
"""

import html
import json
import logging
import smtplib
import ssl
from datetime import datetime
from email.mime.image import MIMEImage
from email.mime.multipart import MIMEMultipart
from email.mime.text import MIMEText
from pathlib import Path
from typing import Optional

from scraper.email_theme import (
    ASSETS_DIR, PLAIN, build_subject, italian_date, pick_intro, pick_theme,
)

logger = logging.getLogger(__name__)


def _e(value) -> str:
    """HTML-escape untrusted text (scraped listing data, AI review text, errors)."""
    return html.escape("" if value is None else str(value), quote=True)

# ---------------------------------------------------------------------------
# Candidate reference info — shown as a collapsible spoiler on each card.
# Keys are matched against listing search_name (case-insensitive substring).
# ---------------------------------------------------------------------------
_CANDIDATE_INFO: dict[str, dict] = {
    # NB: matched by substring, first hit wins — longer names must come first
    # ("Yaris Cross" before "Yaris").
    "Toyota Yaris Cross": {
        "status": "WATCH",
        "blurb": "Stessa meccanica ibrida della Yaris, con più spazio e posizione di guida alta. In UK esiste solo ibrida.",
        "gotcha": "Usata costa di norma più di £10.000: la teniamo d'occhio per i primi esemplari che scendono sotto budget.",
    },
    "Toyota Yaris": {
        "status": "ACTIVE",
        "blurb": "Il riferimento per affidabilità, con assicurazione e ricambi economici. Dal 2020 (4ª generazione) è quasi sempre full hybrid, e consuma pochissimo; la 1.5 benzina della 3ª generazione (2018-2020) è semplice e collaudata.",
        "gotcha": "Controlla che i tagliandi siano stati fatti in rete ufficiale: la garanzia estesa Toyota Relax si rinnova solo così.",
    },
    "Honda Jazz": {
        "status": "ACTIVE",
        "blurb": "La 1.3 i-VTEC benzina (GK, 2015-2020) è semplice, affidabile e molto spaziosa per la categoria grazie ai sedili Magic Seat. Dal 2020 (GR) esiste solo l'ibrida e:HEV.",
        "gotcha": "Disponibile con manuale o CVT automatico; la GR sotto £10.000 è rara.",
    },
    "Honda HR-V": {
        "status": "ACTIVE",
        "blurb": "La 1.5 i-VTEC benzina (2015-2021) è un crossover compatto con Magic Seat, tra i più affidabili della sua fascia. Dal 2022 è solo ibrida e di solito sopra budget.",
        "gotcha": "Se è con CVT automatico, chiedi se l'olio del cambio è stato sostituito come da programma.",
    },
    "Skoda Fabia": {
        "status": "ACTIVE",
        "blurb": "Meccanica semplice del gruppo VW (1.0 MPI/TSI), ricambi ovunque ed economici, ottimo spazio per la classe.",
        "gotcha": "Se automatica, il DSG a 7 marce a secco è la parte più da guardare con diffidenza con un budget stretto: meglio il manuale.",
    },
    "Skoda Kamiq": {
        "status": "WATCH",
        "blurb": "SUV compatto su base Fabia/Scala (dal 2019), di solito con l'1.0 TSI. Spazioso e ben fatto.",
        "gotcha": "Sotto £10.000 si trovano solo gli esemplari più vecchi o chilometrati. Stessa cautela sul DSG.",
    },
    "Seat Ibiza": {
        "status": "ACTIVE",
        "blurb": "Ibiza MK5 (dal 2017): stessa piattaforma della Fabia, assicurazione economica e guida piacevole.",
        "gotcha": "Come la Fabia: meglio il manuale del DSG, e controlla il libretto tagliandi dell'1.0 TSI.",
    },
    "Seat Arona": {
        "status": "ACTIVE",
        "blurb": "Un'Ibiza rialzata (dal 2017): più spazio e seduta alta, stessa meccanica.",
        "gotcha": "Costa un po' più dell'Ibiza equivalente: confronta le due prima di decidere.",
    },
    "Peugeot 2008": {
        "status": "WATCH",
        "blurb": "Alternativa valida dal 2019 con l'1.2 PureTech, ma meno in alto per affidabilità rispetto alle giapponesi.",
        "gotcha": "Il PureTech ha la cinghia di distribuzione “a bagno d'olio”: chiedi la prova dei controlli/sostituzioni previsti e lo stato dell'olio motore.",
    },
    "Dacia Sandero": {
        "status": "ACTIVE",
        "blurb": "La più economica da comprare e da mantenere, con meccanica semplice e ricambi a poco prezzo.",
        "gotcha": "Finiture e insonorizzazione sono basilari: prova un viaggio lungo prima di scegliere.",
    },
    "Dacia Duster": {
        "status": "ACTIVE",
        "blurb": "SUV economico e robusto, comodo per le uscite fuori Edimburgo.",
        "gotcha": "Verifica motore e tagliandi: le 4x4 consumano di più delle 2WD.",
    },
}


def _candidate_info_block(search_name: str, theme: dict | None = None) -> str:
    """Return a collapsible <details> block with candidate notes for this model.

    Matches by checking if any key from _CANDIDATE_INFO appears as a
    case-insensitive substring of search_name.  Returns "" if no match.
    """
    theme = theme or PLAIN
    search_lower = search_name.lower()
    info = None
    for key, val in _CANDIDATE_INFO.items():
        if key.lower() in search_lower:
            info = val
            break
    if info is None:
        return ""

    status_color = "#1a6b3a" if info["status"] == "ACTIVE" else "#7c5a00"
    status_bg    = "#d4edda" if info["status"] == "ACTIVE" else "#fff3cd"
    status_border= "#28a745" if info["status"] == "ACTIVE" else "#ffc107"

    gotcha_html = (
        f'<p style="margin:6px 0 0;font-size:12px;color:#7b3f00;">'
        f'<strong>⚠️ {theme["gotcha"]}:</strong> {info["gotcha"]}</p>'
    ) if info.get("gotcha") else ""

    return f"""
    <details style="margin-top:10px;">
      <summary style="cursor:pointer;font-size:12px;color:#555;
                      padding:4px 0;list-style:none;-webkit-appearance:none;">
        <span style="text-decoration:underline;text-decoration-style:dotted;">
          {theme["about"]}
        </span>
        &nbsp;<span style="background:{status_bg};border:1px solid {status_border};
          color:{status_color};border-radius:8px;padding:1px 7px;
          font-size:11px;font-weight:bold;">{info["status"]}</span>
      </summary>
      <div style="margin-top:8px;padding:10px 12px;background:#f8f9fa;
                  border-left:3px solid {status_border};border-radius:0 6px 6px 0;
                  font-size:12px;color:#444;">
        <p style="margin:0 0 4px;">{info["blurb"]}</p>
        {gotcha_html}
      </div>
    </details>
    """


def _car_card(listing: dict, badge: str = "", ai_review: dict | None = None,
              theme: dict | None = None) -> str:
    """Render one car listing as an HTML card.

    ai_review: optional dict with keys 'action' ('approved'|'flagged') and 'reason' (str).
    theme: optional email theme (see scraper/email_theme.py); default = plain.
    """
    theme = theme or PLAIN
    images_html = ""
    for img_url in (listing.get("image_urls") or [])[:3]:
        images_html += (
            f'<img src="{_e(img_url)}" style="width:200px;height:130px;'
            f'object-fit:cover;border-radius:6px;margin:3px;" '
            f'alt="car photo">'
        )

    price_str = (
        f"£{listing['price']:,}" if listing.get("price") else "POA"
    )
    mileage_str = (
        theme["miles"].format(m=f"{listing['mileage']:,}") if listing.get("mileage") else "—"
    )
    year_str = _e(listing.get("year") or "—")
    dist_str = (
        theme["miles_away"].format(d=listing["distance_miles"])
        if listing.get("distance_miles")
        else _e(listing.get("location"))
    )
    attention = listing.get("attention_check") or ""

    # Dealer takes trade-ins (flag set by scraper/autotrader.py): big green "+"
    px_html = (
        '<span title="Part-exchange welcome" style="display:inline-block;'
        'background:#28a745;color:#fff;font-size:26px;font-weight:bold;'
        'line-height:30px;width:30px;height:30px;text-align:center;'
        'border-radius:50%;margin-right:8px;vertical-align:middle;">+</span>'
        if "Part-exchange" in attention else ""
    )
    flags_html = ""
    if attention:
        for flag in attention.split(" | "):
            if flag.strip():
                flags_html += (
                    f'<span style="display:inline-block;background:#f0f4ff;'
                    f'border:1px solid #c5d0f5;border-radius:12px;padding:2px 8px;'
                    f'font-size:12px;margin:2px;">{_e(flag.strip())}</span>'
                )

    badge_html = ""
    if badge:
        is_new_badge = badge == theme["badge_new"]
        color = "#d4edda" if is_new_badge else "#fff3cd"
        border = "#28a745" if is_new_badge else "#ffc107"
        badge_html = (
            f'<span style="background:{color};border:1px solid {border};'
            f'color:#333;border-radius:10px;padding:2px 10px;'
            f'font-size:12px;font-weight:bold;">{badge}</span> '
        )

    ai_badge_html = ""
    if ai_review:
        action = ai_review.get("action", "")
        reason = ai_review.get("reason", "")
        if action == "approved":
            ai_badge_html = (
                f'<div style="margin-top:8px;padding:6px 10px;'
                f'background:#eaf7ec;border-left:3px solid #28a745;'
                f'border-radius:4px;font-size:12px;color:#155724;">'
                f'✅ <strong>AI Pick:</strong> {_e(reason)}</div>'
            )
        elif action == "flagged":
            ai_badge_html = (
                f'<div style="margin-top:8px;padding:6px 10px;'
                f'background:#fff8e1;border-left:3px solid #ffc107;'
                f'border-radius:4px;font-size:12px;color:#856404;">'
                f'⚠️ <strong>AI Flag:</strong> {_e(reason)}</div>'
            )

    seller_str = _e(listing.get("seller_name") or listing.get("seller_type") or "")
    spec = _e((listing.get("spec_summary") or "")[:120])
    url = _e(listing.get("url") or "")
    source_labels = {
        "autotrader": "AutoTrader",
        "cargurus": "CarGurus",
        "motors": "Motors.co.uk",
        "cazoo": "Cazoo",
    }
    source_label = source_labels.get(listing.get("source", ""), "AutoTrader")

    return f"""
    <div style="border:1px solid #ddd;border-radius:10px;padding:16px;
                margin-bottom:16px;background:#fafafa;max-width:700px;">
      <div style="margin-bottom:8px;">
        {badge_html}
        <span style="font-size:11px;color:#888;">
          {_e(listing.get('search_name'))}
        </span>
      </div>
      <h3 style="margin:0 0 4px;font-size:16px;">
        <a href="{url}" style="color:{theme['link']};text-decoration:none;">
          {_e(listing.get('title'))}
        </a>
      </h3>
      <div style="font-size:22px;font-weight:bold;color:#222;margin:4px 0;">
        {px_html}{price_str}
        <span style="font-size:14px;font-weight:normal;color:#666;margin-left:8px;">
          {year_str} &bull; {mileage_str} &bull; {dist_str}
        </span>
      </div>
      {f'<div style="color:#555;font-size:13px;margin:4px 0;">{spec}</div>' if spec else ''}
      {f'<div style="color:#777;font-size:12px;margin:4px 0;">{theme["seller"]}: {seller_str}</div>' if seller_str else ''}
      <div style="margin:8px 0;">{images_html}</div>
      <div style="margin-top:8px;">{flags_html}</div>
      {ai_badge_html}
      {_candidate_info_block(listing.get('search_name', ''), theme)}
      <div style="margin-top:10px;">
        <a href="{url}"
           style="background:{theme['accent']};color:{theme['accent_fg']};padding:8px 18px;
                  border-radius:6px;text-decoration:none;font-size:13px;font-weight:bold;">
          {theme["btn"].format(source=source_label)}
        </a>
      </div>
    </div>
    """


def _update_banner(update_info: dict) -> str:
    behind = update_info["behind"]
    local  = update_info["local"]
    remote = update_info["remote"]
    commit_word = "commit" if behind == 1 else "commits"
    update_cmd = (
        "pct exec 300 -- su -s /bin/bash evscraper -c "
        "&quot;cd /opt/ev-scraper &amp;&amp; git pull &amp;&amp; "
        "venv/bin/pip install -q -r requirements.txt&quot;"
    )
    return f"""
    <div style="background:#fff8e1;border:1px solid #ffe082;border-radius:8px;
                padding:14px 18px;margin:20px 0;">
      <strong style="color:#f57c00;">⬆️ Update available</strong>
      <p style="margin:6px 0 10px;color:#555;font-size:13px;">
        Your scraper is <strong>{behind} {commit_word}</strong> behind the remote
        (<code>{local}</code> → <code>{remote}</code>).
        Run this on your Proxmox host to update:
      </p>
      <code style="display:block;background:#fff3e0;border:1px solid #ffcc80;
                   border-radius:4px;padding:8px 12px;font-size:12px;
                   word-break:break-all;color:#333;">{update_cmd}</code>
    </div>
    """


def _error_banner(errors: list[str], theme: dict | None = None) -> str:
    theme = theme or PLAIN
    items = "".join(f"<li style='margin:4px 0;'>{_e(e)}</li>" for e in errors)
    return f"""
    <div style="background:#fff0f0;border:1px solid #f5c6cb;border-radius:8px;
                padding:14px 18px;margin:20px 0;">
      <strong style="color:#c0392b;">{theme["error_title"]}</strong>
      <p style="margin:6px 0 4px;color:#555;font-size:13px;">
        {theme["error_body"]}
      </p>
      <ul style="margin:4px 0;padding-left:18px;color:#555;font-size:13px;">
        {items}
      </ul>
    </div>
    """


def _ai_summary_banner(annotations: dict) -> str:
    """Render a compact AI review summary banner."""
    approved = [v for v in annotations.values() if isinstance(v, dict) and v.get("action") == "approved"]
    flagged  = [v for v in annotations.values() if isinstance(v, dict) and v.get("action") == "flagged"]
    verdict  = annotations.get("_verdict", "")
    parts = []
    if approved:
        parts.append(f"{len(approved)} recommended")
    if flagged:
        parts.append(f"{len(flagged)} flagged")
    summary_line = " &bull; ".join(parts) if parts else "No listings reviewed"
    verdict_html = f'<p style="margin:4px 0 0;font-size:13px;color:#555;">{_e(verdict)}</p>' if verdict else ""
    return f"""
    <div style="background:#f0f7ff;border:1px solid #b8d4f8;border-radius:8px;
                padding:14px 18px;margin:20px 0;">
      <strong style="color:#1a4fa3;">🤖 AI Review</strong>
      <span style="font-size:13px;color:#555;margin-left:8px;">{summary_line}</span>
      {verdict_html}
    </div>
    """


def score_listing(l: dict, rank: int, n_ranks: int, price_max: int = 10000) -> float:
    """Interest score used to shortlist listings (higher = more interesting)."""
    sc = 0.0
    # model priority (config order): up to 30
    sc += 30.0 * (1 - rank / max(n_ranks, 1)) if rank < n_ranks else 0.0
    price, miles, year = l.get("price"), l.get("mileage"), l.get("year")
    if price:
        sc += 20.0 * max(0.0, 1 - price / max(price_max, 1))
    if miles:
        sc += 20.0 * max(0.0, 1 - miles / 80000)
    if year:
        sc += min(max(year - 2015, 0) * 2.5, 20)
    flags = (l.get("attention_check") or "")
    spec = (l.get("spec_summary") or "").lower()
    if "Part-exchange" in flags:
        sc += 15
    if "Warranty" in flags:
        sc += 5
    if "Service history" in flags:
        sc += 5
    if "gearbox: manual" in spec:
        sc += 3
    if "Private seller" in flags:
        sc -= 5
    if "Write-off" in flags:
        sc -= 50
    if "Commercial use" in flags:
        sc -= 15
    if "Very high mileage" in flags:
        sc -= 10
    if "Very low price" in flags:
        sc -= 3   # suspiciously cheap: verify first
    return sc


def shortlist(listings: list, search_order: list[str] | None, n: int,
              price_max: int = 10000) -> list:
    """Top-n most interesting listings, best first (model order only counts if search_order is given)."""
    order = [x.lower() for x in (search_order or [])]
    rank = {name: i for i, name in enumerate(order)}

    def rk(l):
        return rank.get((l.get("search_name") or "").lower(), len(order))

    best = sorted(listings, key=lambda l: -score_listing(l, rk(l), len(order), price_max))[:n]
    return best  # already ordered best-first


def build_html_email(
    new_listings: list,
    updated_listings: list,
    all_listings: list,
    stats: dict,
    run_date: str,
    update_info: dict | None = None,
    run_errors: list[str] | None = None,
    max_email_listings: int = 20,
    annotations: dict | None = None,
    theme: dict | None = None,
    recipient_name: str = "",
    welcome: bool = False,
    banner_cid: str | None = None,
    search_order: list[str] | None = None,
    price_max: int = 10000,
) -> str:
    """Build the full HTML email body.

    theme: look/copy/language (scraper/email_theme.py); None = plain English.
    recipient_name / welcome: used by the Italian themes' intro + welcome block.
    banner_cid: Content-ID of the inline banner image, if one is attached.

    annotations: optional dict keyed by listing_id → {action, reason}.
    A special '_verdict' key may hold the AI's overall verdict string.
    Listings with action=='flagged' are sorted to the bottom of the email.
    """

    theme = theme or PLAIN
    # Combine new and price-changed, sort by price ascending (None/POA last)
    ann = annotations or {}

    def _ai(l):
        return ann.get(l.get("listing_id")) or ann.get(str(l.get("listing_id")))

    all_unsent = new_listings + updated_listings

    # Priority = order of the searches in config (most wanted model first),
    # then cheapest first within a model (POA / None last).
    rank = {n.lower(): i for i, n in enumerate(search_order or [])}

    def _rank(name) -> int:
        return rank.get((name or "").lower(), len(rank))

    def _sort_key(l):
        return (
            _rank(l.get("search_name")),
            (l.get("price") or 0) == 0,
            l.get("price") or 0,
        )

    def _ann_rank(l):
        a = ann.get(l.get("listing_id")) or ann.get(str(l.get("listing_id") or "")) or {}
        return a.get("rank", 10**6)

    approved_listings = sorted(
        [l for l in all_unsent if (ann.get(l.get("listing_id")) or ann.get(str(l.get("listing_id"))or"") or {}).get("action") == "approved"],
        key=lambda l: (_ann_rank(l),) + _sort_key(l),
    )
    unreviewed_listings = sorted(
        [l for l in all_unsent if not ann.get(l.get("listing_id")) and not ann.get(str(l.get("listing_id") or ""))],
        key=_sort_key,
    )
    flagged_listings = [
        l for l in all_unsent
        if (ann.get(l.get("listing_id")) or ann.get(str(l.get("listing_id") or "")) or {}).get("action") == "flagged"
    ]

    # Approved first, then unreviewed; flagged excluded from main list
    # Strict shortlist: only the most interesting few (see score_listing); the
    # rest are counted in the overflow note. AI-approved picks always lead.
    priority_listings = approved_listings + unreviewed_listings
    if approved_listings:
        # the local LLM already chose the few worth showing: show only those
        to_show = approved_listings[:max_email_listings]
    else:
        to_show = shortlist(unreviewed_listings, search_order, max_email_listings, price_max)
    total_omitted = len(priority_listings) - len(to_show)

    def _badge(l):
        return theme["badge_new"] if l.get("is_new") else theme["badge_changed"]

    h2_style = (
        f"font-family:{theme['heading_font']};color:{theme['heading']};"
        f"border-bottom:2px solid {theme['heading_border']};padding-bottom:6px;"
    )
    listings_section = ""
    if to_show:
        cards = "".join(_car_card(l, _badge(l), ai_review=_ai(l), theme=theme) for l in to_show)
        flagged_note = (
            f'<p style="color:#856404;font-size:12px;margin-top:8px;">'
            + theme["flagged_note"].format(f=len(flagged_listings)) + '</p>'
        ) if flagged_listings else ""
        listings_section = f"""
        <h2 style="{h2_style}">
          {theme["listings_title"]} {theme["listings_counts"].format(a=len(approved_listings), u=len(unreviewed_listings), f=len(flagged_listings))}
        </h2>
        {flagged_note}
        {cards}
        """
    else:
        listings_section = f"""
        <h2 style="{h2_style}">
          {theme["listings_title"]}
        </h2>
        <p style="color:#666;">{theme["no_new"]}</p>
        """

    overflow_note = ""
    if total_omitted > 0:
        overflow_note = f"""
    <div style="background:#f0f4ff;border:1px solid #c5d0f5;border-radius:8px;
                padding:12px 18px;margin:16px 0;font-size:13px;color:#555;">
      {theme["overflow"].format(n=total_omitted)}
    </div>
    """

    # Summary table by search
    from collections import defaultdict
    by_search = defaultdict(list)
    for l in all_listings:
        by_search[l.get("search_name", "Other")].append(l)

    summary_rows = ""
    for name, items in sorted(by_search.items(), key=lambda kv: (_rank(kv[0]), kv[0])):
        prices = [i["price"] for i in items if i.get("price")]
        min_p = f"£{min(prices):,}" if prices else "—"
        summary_rows += f"""
        <tr>
          <td style="padding:6px 10px;">{_e(name)}</td>
          <td style="padding:6px 10px;text-align:center;">{len(items)}</td>
          <td style="padding:6px 10px;text-align:right;">{min_p}</td>
        </tr>
        """

    name = recipient_name or "amico"
    stat_line = theme["stat_line"].format(
        date=run_date, n_new=len(new_listings), n_chg=len(updated_listings),
        total=stats.get("total_in_db", 0),
    )

    # --- Header: banner image (themed) + coloured bar with the stats line ---
    banner_html = ""
    if banner_cid and theme.get("banner"):
        banner_html = (
            f'<img src="cid:{banner_cid}" alt="{theme["alt"]}" width="720" '
            f'style="display:block;width:100%;max-width:720px;height:auto;'
            f'border-radius:10px 10px 0 0;border:0;">'
        )
    header_radius = "0 0 10px 10px" if banner_html else "10px"
    title_html = (
        "" if banner_html else
        f'<h1 style="margin:0;font-size:22px;font-family:{theme["heading_font"]};">'
        f'{theme["title"]}</h1>'
    )
    header_html = f"""
      {banner_html}
      <div style="background:{theme['header_bg']};color:{theme['header_fg']};padding:{'14px 20px' if banner_html else '20px'};
                  border-radius:{header_radius};margin-bottom:24px;">
        {title_html}
        <p style="margin:{'0' if banner_html else '6px 0 0'};opacity:0.9;font-size:14px;">
          {stat_line}
        </p>
      </div>
    """

    # --- Intro + one-off welcome (themed only) ---
    intro_text = pick_intro(theme).format(nome=name) if theme.get("intros") else ""
    intro_html = ""
    if intro_text:
        intro_html = f"""
      <div style="background:{theme['intro_bg']};color:{theme['intro_fg']};
                  border-left:5px solid {theme['accent']};border-radius:6px;
                  padding:14px 18px;margin:0 0 20px;font-size:15px;line-height:1.5;">
        {intro_text}
      </div>
        """
    welcome_html = ""
    if welcome and theme.get("welcome"):
        welcome_html = f"""
      <div style="background:#fffbea;border:2px dashed {theme['accent']};border-radius:10px;
                  padding:14px 18px;margin:0 0 20px;font-size:14px;line-height:1.5;color:#333;">
        {theme["welcome"].format(nome=name)}
      </div>
        """

    summary_heading = (
        f'<h2 style="{h2_style}font-size:18px;">{theme["summary_title"]}</h2>'
        if theme.get("summary_title") else ""
    )
    c_search, c_found, c_cheap = theme["summary_cols"]
    head_font = (
        f"<link href=\"{theme['font_link']}\" rel=\"stylesheet\">" if theme.get("font_link") else ""
    )

    return f"""
    <!DOCTYPE html>
    <html>
    <head>
      <meta charset="utf-8">
      <meta name="viewport" content="width=device-width, initial-scale=1">
      {head_font}
    </head>
    <body style="margin:0;padding:0;background:{theme['page_bg']};">
    <div style="font-family:{theme['body_font']};max-width:760px;
                 margin:0 auto;padding:20px;color:#333;">

      {header_html}
      {welcome_html}
      {intro_html}

      <!-- Summary Table -->
      {summary_heading}
      <table style="width:100%;border-collapse:collapse;
                    margin-bottom:24px;font-size:14px;">
        <thead>
          <tr style="background:#f0f4ff;">
            <th style="padding:8px 10px;text-align:left;">{c_search}</th>
            <th style="padding:8px 10px;text-align:center;">{c_found}</th>
            <th style="padding:8px 10px;text-align:right;">{c_cheap}</th>
          </tr>
        </thead>
        <tbody>{summary_rows}</tbody>
      </table>

      {_error_banner(run_errors, theme) if run_errors else ""}
      {_ai_summary_banner(ann) if ann and any(k != '_verdict' for k in ann) else ""}
      {listings_section}
      {overflow_note}

      {_update_banner(update_info) if update_info else ""}

      <hr style="margin:30px 0;border:none;border-top:1px solid #eee;">
      <p style="color:#999;font-size:11px;text-align:center;">
        {theme["footer"]}
      </p>
    </div>
    </body>
    </html>
    """


def _addr_list(value) -> list[str]:
    """Accept 'a@x, b@y' or ['a@x', 'b@y'] (or None) → ['a@x', 'b@y']."""
    if not value:
        return []
    if isinstance(value, str):
        value = value.replace(";", ",").split(",")
    return [v.strip() for v in value if v and v.strip()]


def _candidate_info(search_name: str) -> dict | None:
    low = (search_name or "").lower()
    for key, val in _CANDIDATE_INFO.items():
        if key.lower() in low:
            return val
    return None


def build_chatbot_prompt(config: dict, listings: list, lang: str = "en",
                         search_order: list[str] | None = None,
                         max_listings: int = 10) -> str:
    """Plain-text prompt the buyer can paste into any chatbot to dig into the results."""
    d = config.get("defaults", {}) or {}
    it = lang == "it"
    ordered = shortlist(listings, search_order, max_listings, d.get("price_max", 10000))
    fuels = ", ".join(d.get("fuel_type", ["Petrol", "Petrol Hybrid"]))
    who = (config.get("email", {}) or {}).get("recipient_name") or "the buyer"

    blocks = []
    for n, l in enumerate(ordered, 1):
        info = _candidate_info(l.get("search_name", "")) or {}
        px = "Part-exchange" in (l.get("attention_check") or "")
        lines = [
            f"{n}. {l.get('title', '')}",
            f"   Modello cercato: {l.get('search_name', '')}" if it else f"   Searched model: {l.get('search_name', '')}",
            f"   Prezzo: £{l['price']:,}" if (it and l.get("price")) else (f"   Price: £{l['price']:,}" if l.get("price") else "   Price: POA"),
            f"   Anno: {l.get('year') or '?'} | Miglia: {l.get('mileage') or '?'} | {l.get('location') or ''}",
            f"   Venditore: {l.get('seller_name') or l.get('seller_type') or '?'}" if it else f"   Seller: {l.get('seller_name') or l.get('seller_type') or '?'}",
            f"   Specifiche: {l.get('spec_summary') or '-'}" if it else f"   Specs: {l.get('spec_summary') or '-'}",
            f"   Segnali: {l.get('attention_check') or '-'}" if it else f"   Signals: {l.get('attention_check') or '-'}",
            ("   ➕ Il concessionario accetta permuta" if it else "   ➕ Dealer accepts part-exchange") if px else "",
            (f"   Nota modello: {info.get('blurb', '')} Attenzione: {info.get('gotcha', '')}" if it
             else f"   Model note: {info.get('blurb', '')} Watch out: {info.get('gotcha', '')}") if info else "",
            f"   Link: {l.get('url', '')}",
        ]
        blocks.append("\n".join(x for x in lines if x))
    data = "\n\n".join(blocks) or ("(nessun annuncio)" if it else "(no listings)")

    if it:
        return f"""Sei un esperto di auto usate nel Regno Unito. Ti aiuto a scegliere un'auto per {who}.

CONTESTO
- Cerca un'auto usata ({fuels}) con budget massimo £{d.get('price_max', 10000)}, vicino a {d.get('postcode', 'Edimburgo')} (raggio {d.get('radius', 100)} miglia).
- Priorità: affidabilità e bassi costi di gestione (assicurazione, consumi, ricambi). Cambio manuale preferito, automatico accettabile.
- Vuole togliersi il pensiero dell'auto attuale: vale poco (circa £800), quindi una permuta presso il concessionario (segnalata con ➕) è un vantaggio.
- Gli annunci sono elencati dal più interessante (secondo un punteggio automatico).

ANNUNCI
{data}

COSA TI CHIEDO
1. Scegli i 3 migliori acquisti e spiega perché (affidabilità, costi, rapporto qualità/prezzo, permuta).
2. Segnala per ogni annuncio i rischi o i punti deboli (chilometraggio, età, cambio, motore noto per problemi, venditore).
3. Per i primi 3 scrivimi le domande da fare al venditore e i controlli da fare di persona (storico tagliandi, HPI, MOT, cinghia/catena, ecc.).
4. Stima i costi annui (assicurazione in classe bassa, bollo, consumi) e un prezzo di trattativa realistico.
5. Dimmi se qualche annuncio sembra troppo bello per essere vero.
Rispondi in italiano, in modo breve e pratico."""
    return f"""You are a UK used-car expert. Help me choose a car for {who}.

CONTEXT
- Looking for a used car ({fuels}) up to £{d.get('price_max', 10000)}, near {d.get('postcode', 'Edinburgh')} (within {d.get('radius', 100)} miles).
- Priorities: reliability and low running costs (insurance, fuel, parts). Manual preferred, automatic acceptable.
- Wants to get rid of the current car: worth about £800, so a dealer part-exchange (marked ➕) is a plus.
- Listings are listed most-interesting first (automatic score).

LISTINGS
{data}

WHAT I NEED
1. Pick the top 3 buys and say why (reliability, costs, value, part-exchange).
2. List the risks/weak points of each listing (mileage, age, gearbox, known engine issues, seller).
3. For the top 3, give questions to ask the seller and checks to do in person (service history, HPI, MOT, belt/chain, etc.).
4. Estimate yearly costs (insurance, road tax, fuel) and a realistic negotiation price.
5. Tell me if any listing looks too good to be true.
Keep it short and practical."""



def build_message(
    config: dict,
    new_listings: list,
    updated_listings: list,
    all_listings: list,
    stats: dict,
    subject_override: str = "",
    update_info: dict | None = None,
    run_errors: list[str] | None = None,
    max_email_listings: int = 20,
    json_path: str | None = None,
    annotations: dict | None = None,
    now: datetime | None = None,
) -> tuple[MIMEMultipart, list[str]]:
    """Build the MIME message; returns (message, all SMTP recipients to + cc)."""
    email_cfg = config.get("email", {})
    now = now or datetime.now()
    theme = pick_theme(email_cfg, now)
    subject_prefix = email_cfg.get("subject_prefix", "🚗 Car Alert")
    run_date = (
        italian_date(now) if theme.get("lang") == "it"
        else now.strftime("%A %d %B %Y, %H:%M")
    )

    subject = subject_override or build_subject(
        theme, subject_prefix, len(new_listings), len(updated_listings),
        bool(run_errors), run_date,
    )

    banner_path = ASSETS_DIR / theme["banner"] if theme.get("banner") else None
    banner_bytes = None
    if banner_path is not None:
        try:
            banner_bytes = banner_path.read_bytes()
        except OSError as exc:
            logger.warning(f"Banner image unavailable (non-fatal): {exc}")

    html_body = build_html_email(
        new_listings, updated_listings, all_listings, stats, run_date,
        update_info=update_info,
        run_errors=run_errors,
        max_email_listings=max_email_listings,
        annotations=annotations,
        theme=theme,
        recipient_name=email_cfg.get("recipient_name", ""),
        welcome=bool(email_cfg.get("welcome")),
        banner_cid="banner" if banner_bytes else None,
        price_max=(config.get("defaults") or {}).get("price_max", 10000),
    )

    to_addrs = _addr_list(email_cfg.get("to"))
    cc_addrs = _addr_list(email_cfg.get("cc"))

    # 'mixed' = body (+ inline banner) and the JSON attachment
    msg = MIMEMultipart("mixed")
    msg["Subject"] = subject
    msg["From"] = email_cfg.get("smtp_user", "")
    msg["To"] = ", ".join(to_addrs)
    if cc_addrs:
        msg["Cc"] = ", ".join(cc_addrs)

    # HTML body goes inside a nested alternative part
    body_part = MIMEMultipart("alternative")
    body_part.attach(MIMEText(html_body, "html"))
    if banner_bytes:
        related = MIMEMultipart("related")
        related.attach(body_part)
        image = MIMEImage(banner_bytes, _subtype="png")
        image.add_header("Content-ID", "<banner>")
        image.add_header("Content-Disposition", "inline", filename=banner_path.name)
        related.attach(image)
        msg.attach(related)
    else:
        msg.attach(body_part)

    # Attach a ready-to-paste chatbot prompt (replaces the old raw JSON export)
    try:
        prompt = build_chatbot_prompt(
            config, new_listings + updated_listings, theme.get("lang", "en"),
        )
        attachment = MIMEText(prompt, "plain", "utf-8")
        attachment.add_header(
            "Content-Disposition", "attachment", filename="prompt_chatbot.txt",
        )
        msg.attach(attachment)
    except Exception as exc:
        logger.warning(f"Could not attach chatbot prompt (non-fatal): {exc}")

    return msg, to_addrs + cc_addrs


def send_email(
    config: dict,
    new_listings: list,
    updated_listings: list,
    all_listings: list,
    stats: dict,
    subject_override: str = "",
    update_info: dict | None = None,
    run_errors: list[str] | None = None,
    max_email_listings: int = 20,
    json_path: str | None = None,
    annotations: dict | None = None,
) -> bool:
    """Send the digest email (to + optional cc). Returns True on success."""
    email_cfg = config.get("email", {})
    msg, recipients = build_message(
        config, new_listings, updated_listings, all_listings, stats,
        subject_override=subject_override, update_info=update_info,
        run_errors=run_errors, max_email_listings=max_email_listings,
        json_path=json_path, annotations=annotations,
    )
    try:
        context = ssl.create_default_context()
        with smtplib.SMTP(
            email_cfg["smtp_host"], int(email_cfg["smtp_port"]), timeout=30
        ) as server:
            server.ehlo()
            server.starttls(context=context)
            server.login(email_cfg["smtp_user"], email_cfg["smtp_password"])
            server.sendmail(
                email_cfg["smtp_user"],
                recipients,
                msg.as_string()
            )
        logger.info(f"Email sent to {', '.join(recipients)}")
        return True
    except Exception as e:
        logger.error(f"Failed to send email: {e}")
        return False
