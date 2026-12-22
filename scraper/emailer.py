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
  - subject_prefix comes from config.email.subject_prefix.
  - Optional per-search `notes:` (status, blurb, gotcha) render on each card.
  - config.email.cc adds Cc recipients (header + SMTP envelope).
  - If run_errors is non-empty a red error banner is prepended to the email.
"""

import html
import json
import logging
import smtplib
import ssl
from datetime import datetime
from email.mime.multipart import MIMEMultipart
from email.mime.text import MIMEText
from pathlib import Path
from typing import Optional

logger = logging.getLogger(__name__)


def _e(value) -> str:
    """HTML-escape untrusted text (scraped listing data, AI review text, errors)."""
    return html.escape("" if value is None else str(value), quote=True)

def _notes_block(notes: dict | None) -> str:
    """Collapsible "About this model" block from a search's `notes:` config."""
    if not notes or not notes.get("blurb"):
        return ""

    gotcha_html = (
        f'<p style="margin:6px 0 0;font-size:12px;color:#7b3f00;">'
        f'<strong>⚠️ Gotcha:</strong> {_e(notes["gotcha"])}</p>'
    ) if notes.get("gotcha") else ""
    status_html = (
        f'&nbsp;<span style="background:#d4edda;border:1px solid #28a745;'
        f'color:#1a6b3a;border-radius:8px;padding:1px 7px;'
        f'font-size:11px;font-weight:bold;">{_e(notes["status"])}</span>'
    ) if notes.get("status") else ""

    return f"""
    <details style="margin-top:10px;">
      <summary style="cursor:pointer;font-size:12px;color:#555;
                      padding:4px 0;list-style:none;-webkit-appearance:none;">
        <span style="text-decoration:underline;text-decoration-style:dotted;">
          📋 About this model
        </span>
        {status_html}
      </summary>
      <div style="margin-top:8px;padding:10px 12px;background:#f8f9fa;
                  border-left:3px solid #28a745;border-radius:0 6px 6px 0;
                  font-size:12px;color:#444;">
        <p style="margin:0 0 4px;">{_e(notes["blurb"])}</p>
        {gotcha_html}
      </div>
    </details>
    """


def _notes_by_search(config: dict) -> dict:
    return {
        s["name"]: s["notes"]
        for s in config.get("searches", []) if s.get("notes")
    }


def _car_card(listing: dict, badge: str = "", ai_review: dict | None = None,
              notes: dict | None = None) -> str:
    """Render one car listing as an HTML card.

    ai_review: optional dict with keys 'action' ('approved'|'flagged') and 'reason' (str).
    notes: optional per-model notes, see _notes_block().
    """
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
        f"{listing['mileage']:,} miles" if listing.get("mileage") else "—"
    )
    year_str = _e(listing.get("year") or "—")
    dist_str = (
        f"{listing['distance_miles']} miles away"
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
        is_new_badge = badge == "🆕 New"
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
        <a href="{url}" style="color:#1a4fa3;text-decoration:none;">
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
      {f'<div style="color:#777;font-size:12px;margin:4px 0;">Seller: {seller_str}</div>' if seller_str else ''}
      <div style="margin:8px 0;">{images_html}</div>
      <div style="margin-top:8px;">{flags_html}</div>
      {ai_badge_html}
      {_notes_block(notes)}
      <div style="margin-top:10px;">
        <a href="{url}"
           style="background:#1a4fa3;color:#ffffff;padding:8px 18px;
                  border-radius:6px;text-decoration:none;font-size:13px;font-weight:bold;">
          View on {source_label} →
        </a>
      </div>
    </div>
    """


def _update_banner(update_info: dict) -> str:
    behind = update_info["behind"]
    local  = update_info["local"]
    remote = update_info["remote"]
    commit_word = "commit" if behind == 1 else "commits"
    update_cmd = "git pull"
    return f"""
    <div style="background:#fff8e1;border:1px solid #ffe082;border-radius:8px;
                padding:14px 18px;margin:20px 0;">
      <strong style="color:#f57c00;">⬆️ Update available</strong>
      <p style="margin:6px 0 10px;color:#555;font-size:13px;">
        Your scraper is <strong>{behind} {commit_word}</strong> behind the remote
        (<code>{local}</code> → <code>{remote}</code>).
        Run this in the install directory, then restart:
      </p>
      <code style="display:block;background:#fff3e0;border:1px solid #ffcc80;
                   border-radius:4px;padding:8px 12px;font-size:12px;
                   word-break:break-all;color:#333;">{update_cmd}</code>
    </div>
    """


def _error_banner(errors: list[str]) -> str:
    items = "".join(f"<li style='margin:4px 0;'>{_e(e)}</li>" for e in errors)
    return f"""
    <div style="background:#fff0f0;border:1px solid #f5c6cb;border-radius:8px;
                padding:14px 18px;margin:20px 0;">
      <strong style="color:#c0392b;">⚠️ Run completed with errors</strong>
      <p style="margin:6px 0 4px;color:#555;font-size:13px;">
        The scraper encountered the following problems during this run.
        Partial results may be incomplete.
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
    notes_by_search: dict | None = None,
    search_order: list[str] | None = None,
    price_max: int = 10000,
) -> str:
    """Build the full HTML email body.

    notes_by_search: optional {search name: notes dict}, see _notes_block().

    annotations: optional dict keyed by listing_id → {action, reason}.
    A special '_verdict' key may hold the AI's overall verdict string.
    Listings with action=='flagged' are sorted to the bottom of the email.
    """

    notes_by_search = notes_by_search or {}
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
        return "🆕 New" if l.get("is_new") else "💲 Price Changed"

    h2_style = "color:#155724;border-bottom:2px solid #28a745;padding-bottom:6px;"
    listings_section = ""
    if to_show:
        cards = "".join(_car_card(l, _badge(l), ai_review=_ai(l),
                                  notes=notes_by_search.get(l.get("search_name")))
                        for l in to_show)
        flagged_note = (
            f'<p style="color:#856404;font-size:12px;margin-top:8px;">'
            f'⚠️ {len(flagged_listings)} listing(s) flagged by AI and hidden from this view.</p>'
        ) if flagged_listings else ""
        listings_section = f"""
        <h2 style="{h2_style}">
          Listings ({len(approved_listings)} ✅ approved · {len(unreviewed_listings)} unreviewed · {len(flagged_listings)} 🚩 hidden)
        </h2>
        {flagged_note}
        {cards}
        """
    else:
        listings_section = f"""
        <h2 style="{h2_style}">
          Listings
        </h2>
        <p style="color:#666;">No new listings since last run.</p>
        """

    overflow_note = ""
    if total_omitted > 0:
        overflow_note = f"""
    <div style="background:#f0f4ff;border:1px solid #c5d0f5;border-radius:8px;
                padding:12px 18px;margin:16px 0;font-size:13px;color:#555;">
      ℹ️ <strong>{total_omitted} more listing(s)</strong> not shown here to keep
      the email readable. The full list is in <code>latest_results.json</code>.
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

    return f"""
    <!DOCTYPE html>
    <html>
    <head>
      <meta charset="utf-8">
      <meta name="viewport" content="width=device-width, initial-scale=1">
    </head>
    <body style="margin:0;padding:0;">
    <div style="font-family:Arial,sans-serif;max-width:760px;
                 margin:0 auto;padding:20px;color:#333;">

      <div style="background:#1a4fa3;color:#ffffff;padding:20px;
                  border-radius:10px;margin-bottom:24px;">
        <h1 style="margin:0;font-size:22px;">🚗 Car Alert Digest</h1>
        <p style="margin:6px 0 0;opacity:0.9;font-size:14px;">
          {run_date} &bull; {len(new_listings)} new, {len(updated_listings)} price changes
          &bull; {stats.get("total_in_db", 0)} total in database
        </p>
      </div>

      <!-- Summary Table -->
      <table style="width:100%;border-collapse:collapse;
                    margin-bottom:24px;font-size:14px;">
        <thead>
          <tr style="background:#f0f4ff;">
            <th style="padding:8px 10px;text-align:left;">Search</th>
            <th style="padding:8px 10px;text-align:center;">Found</th>
            <th style="padding:8px 10px;text-align:right;">Cheapest</th>
          </tr>
        </thead>
        <tbody>{summary_rows}</tbody>
      </table>

      {_error_banner(run_errors) if run_errors else ""}
      {_ai_summary_banner(ann) if ann and any(k != '_verdict' for k in ann) else ""}
      {listings_section}
      {overflow_note}

      {_update_banner(update_info) if update_info else ""}

      <hr style="margin:30px 0;border:none;border-top:1px solid #eee;">
      <p style="color:#999;font-size:11px;text-align:center;">
        Generated by car-alert-scraper &bull;
        Always verify listings independently before travelling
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


def build_chatbot_prompt(config: dict, listings: list,
                         search_order: list[str] | None = None,
                         max_listings: int = 10) -> str:
    """Plain-text prompt you can paste into any chatbot to dig into the results."""
    d = config.get("defaults", {}) or {}
    ordered = shortlist(listings, search_order, max_listings, d.get("price_max", 10000))
    fuel = d.get("fuel_type") or "any fuel"
    fuels = fuel if isinstance(fuel, str) else ", ".join(fuel)
    notes = _notes_by_search(config)

    blocks = []
    for n, l in enumerate(ordered, 1):
        info = notes.get(l.get("search_name")) or {}
        px = "Part-exchange" in (l.get("attention_check") or "")
        lines = [
            f"{n}. {l.get('title', '')}",
            f"   Searched model: {l.get('search_name', '')}",
            f"   Price: £{l['price']:,}" if l.get("price") else "   Price: POA",
            f"   Year: {l.get('year') or '?'} | Miles: {l.get('mileage') or '?'} | {l.get('location') or ''}",
            f"   Seller: {l.get('seller_name') or l.get('seller_type') or '?'}",
            f"   Specs: {l.get('spec_summary') or '-'}",
            f"   Signals: {l.get('attention_check') or '-'}",
            "   ➕ Dealer accepts part-exchange" if px else "",
            f"   Model note: {info.get('blurb', '')} Watch out: {info.get('gotcha', '')}" if info else "",
            f"   Link: {l.get('url', '')}",
        ]
        blocks.append("\n".join(x for x in lines if x))
    data = "\n\n".join(blocks) or "(no listings)"

    return f"""You are a UK used-car expert. Help me choose a car.

CONTEXT
- Looking for a used car ({fuels}) up to £{d.get('price_max', 10000)}, within {d.get('radius', 100)} miles of {d.get('postcode', 'my home')}.
- Priorities: reliability and low running costs (insurance, fuel, parts).
- Listings are listed most-interesting first (automatic score).

LISTINGS
{data}

WHAT I NEED
1. Pick the top 3 buys and say why (reliability, costs, value).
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
    subject_prefix = email_cfg.get("subject_prefix", "🚗 Car Alert")
    run_date = now.strftime("%A %d %B %Y, %H:%M")

    n_new = len(new_listings)
    error_tag = " ⚠️ errors" if run_errors else ""
    subject = subject_override or (
        f"{subject_prefix}: {n_new} new listing{'s' if n_new != 1 else ''}"
        f"{error_tag} — {run_date}"
    )

    html_body = build_html_email(
        new_listings, updated_listings, all_listings, stats, run_date,
        update_info=update_info,
        run_errors=run_errors,
        max_email_listings=max_email_listings,
        annotations=annotations,
        notes_by_search=_notes_by_search(config),
        price_max=(config.get("defaults") or {}).get("price_max", 10000),
    )

    to_addrs = _addr_list(email_cfg.get("to"))
    cc_addrs = _addr_list(email_cfg.get("cc"))

    # 'mixed' = body and the prompt attachment
    msg = MIMEMultipart("mixed")
    msg["Subject"] = subject
    msg["From"] = email_cfg.get("smtp_user", "")
    msg["To"] = ", ".join(to_addrs)
    if cc_addrs:
        msg["Cc"] = ", ".join(cc_addrs)

    # HTML body goes inside a nested alternative part
    body_part = MIMEMultipart("alternative")
    body_part.attach(MIMEText(html_body, "html"))
    msg.attach(body_part)

    # Attach a ready-to-paste chatbot prompt (replaces the old raw JSON export)
    try:
        prompt = build_chatbot_prompt(
            config, new_listings + updated_listings,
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
