"""
scraper/llm_rank.py — pick the few most interesting listings with a LOCAL LLM (Ollama).

The heuristic score (emailer.score_listing) pre-selects a candidate pool; the
local model then chooses and ranks the best `top_n` with a short Italian reason.
Result is a dict of annotations {listing_id: {action, reason, rank}} in the same
shape emailer.py already renders as "AI Pick" badges. If Ollama is down, slow or
returns garbage, returns {} so the caller falls back to the heuristic shortlist.

Config (config.yaml):
  llm:
    enabled: true
    url: "http://host.docker.internal:11434"   # Ollama on MEDIACENTRE
    model: "qwen2.5:7b"
    top_n: 6
    pool: 20          # candidates sent to the model
    timeout_s: 240
"""

import json
import logging
import re

import httpx

logger = logging.getLogger(__name__)


def _line(i: int, l: dict) -> str:
    flags = (l.get("attention_check") or "").replace(" | ", "; ")
    return (
        f"[{i}] {l.get('title', '')[:70]} | £{l.get('price') or '?'} | "
        f"{l.get('year') or '?'} | {l.get('mileage') or '?'} mi | "
        f"{(l.get('spec_summary') or '')[:90]} | {l.get('seller_type') or ''} | {flags[:160]}"
    )


def _facts(l: dict) -> str:
    """Reason text built from the listing's own data (a 7B model invents numbers)."""
    bits = []
    if l.get("price"):
        bits.append(f"£{l['price']:,}")
    if l.get("year"):
        bits.append(str(l["year"]))
    if l.get("mileage"):
        bits.append(f"{l['mileage']:,} miglia")
    fl = l.get("attention_check") or ""
    for key, txt in (("Part-exchange", "permuta"), ("Warranty", "garanzia"),
                     ("Service history", "storico tagliandi")):
        if key in fl:
            bits.append(txt)
    return " · ".join(bits)


def rank_with_llm(config: dict, listings: list, pre_rank) -> tuple[dict, str]:
    """Return (annotations, verdict). `pre_rank(listings, n)` gives the candidate pool."""
    cfg = config.get("llm") or {}
    if not cfg.get("enabled") or not listings:
        return {}, ""
    top_n = int(cfg.get("top_n", 6))
    pool = pre_rank(listings, int(cfg.get("pool", 20)))
    if len(pool) <= top_n:
        top_n = len(pool)
    d = config.get("defaults") or {}
    prompt = (
        "Sei un esperto di auto usate nel Regno Unito. Scegli le migliori offerte per "
        f"un acquirente di Edimburgo. Budget max £{d.get('price_max', 10000)}, benzina o ibrido. "
        "Conta: affidabilità e bassi costi di gestione, basso chilometraggio, anno recente, "
        "prezzo basso rispetto al valore, garanzia, storico tagliandi, concessionario "
        "che accetta la permuta (➕ Part-exchange: l'acquirente vuole liberarsi dell'auto attuale). "
        "Evita rischi (ex-flotta/taxi, chilometraggio alto, segnali di allarme).\n\n"
        "ANNUNCI:\n" + "\n".join(_line(i, l) for i, l in enumerate(pool)) +
        f"\n\nScegli i {top_n} più interessanti, dal migliore. Rispondi SOLO con JSON: "
        '{"picks":[<numero>,<numero>,...],'
        '"verdict":"una frase in italiano sul perché, senza citare numeri specifici"}'
    )
    try:
        r = httpx.post(
            cfg.get("url", "http://host.docker.internal:11434").rstrip("/") + "/api/generate",
            json={"model": cfg.get("model", "qwen2.5:7b"), "prompt": prompt,
                  "stream": False, "format": "json",
                  "options": {"temperature": 0.2, "num_ctx": 8192}},
            timeout=float(cfg.get("timeout_s", 240)),
        )
        r.raise_for_status()
        raw = r.json().get("response", "")
        m = re.search(r"\{.*\}", raw, re.S)
        data = json.loads(m.group(0) if m else raw)
    except Exception as exc:
        logger.warning(f"Local LLM ranking failed, using heuristic shortlist: {exc}")
        return {}, ""

    ann: dict = {}
    for rank, pick in enumerate(data.get("picks") or []):
        try:
            if isinstance(pick, dict):
                pick = pick["id"]
            l = pool[int(pick)]
        except (KeyError, ValueError, IndexError, TypeError):
            continue
        lid = str(l["listing_id"])
        if lid in ann:
            continue
        ann[lid] = {"action": "approved", "reason": _facts(l), "rank": rank}
        if len(ann) >= top_n:
            break
    if not ann:
        logger.warning("Local LLM returned no usable picks, using heuristic shortlist")
        return {}, ""
    logger.info(f"Local LLM ({cfg.get('model')}) picked {len(ann)} of {len(pool)} candidates")
    return ann, str(data.get("verdict", ""))[:300]
