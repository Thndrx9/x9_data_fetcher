"""
fo_symbols.py — F&O-eligible underlying list, sourced from OpenAlgo.

Problem this solves: NSE's Closing Auction Session (CAS) only applies to
stocks that have active F&O (futures & options) contracts — those stocks
stop continuous trading when the auction starts (15:15 before 2026-12-07,
15:30 from then on — see market_time.cas_continuous_end), while every other
stock keeps trading normally to 15:30. candle_archiver.py needs to know,
per symbol, which group it's in, so it can stop building candles at that
cutoff for F&O symbols specifically, without cutting off real trading data
for everyone else.

Rather than scraping NSE's website (session/cookie handling, a daily-
changing download URL), this asks OpenAlgo directly — it already
maintains a master instrument list, including the NFO (F&O) segment,
via its own /api/v1/instruments endpoint. Every NFO row carries a
"name" field: the underlying's symbol. Collecting that field across
every NFO row gives the complete, current F&O-eligible set, in the
same OpenAlgo standard symbol format symbols.csv already uses — no
separate mapping needed.

The F&O-eligible list itself changes rarely (NSE reviews it every few
months, not daily — see SEBI's periodic eligibility criteria), so this
doesn't need to be fetched on every archiver run. It's cached to a
local JSON file and only re-fetched once the cache is older than
FO_LIST_MAX_AGE_HOURS (default 24h — i.e. refreshed at most once a
day), matching how often OpenAlgo's own master contracts typically
refresh.

Every time a fresh fetch happens, this also writes cas_symbols.csv —
one row per symbol in symbols.csv, flagged True/False for whether it
goes through NSE's Closing Auction Session (continuous trading ends
15:15 before 2026-12-07, 15:30 after) or trades normally to 15:30.
Same daily cadence as the underlying list itself,
no separate script or schedule needed to keep it current.

Usage:
    from x9_data_fetcher.fo_symbols import get_fo_underlyings
    fo_set = get_fo_underlyings(api_key)
    is_fo = "RELIANCE" in fo_set

Safe to call even if the fetch fails (network issue, OpenAlgo down,
bad API key) — falls back to whatever's in the cache file, however
stale, or an empty set if there's no cache at all yet. Never raises.
"""

from __future__ import annotations

import csv
import json
import os
import time
from pathlib import Path
from typing import Optional, Set
from urllib import request
from urllib.error import URLError

from x9_data_fetcher.symbols import load_symbols

FO_LIST_MAX_AGE_HOURS = float(os.getenv("FO_LIST_MAX_AGE_HOURS", "24").strip() or "24")

_CACHE_FILENAME = "fo_symbols_cache.json"
_CAS_CSV_FILENAME = "cas_symbols.csv"


def _cache_path() -> Path:
    """
    Same directory as this module (mirrors symbols.py's own path
    resolution) — so the cache lives alongside the code regardless of
    which directory the process was launched from.
    """
    return Path(__file__).resolve().parent / _CACHE_FILENAME


def _cas_csv_path() -> Path:
    override = os.getenv("CAS_SYMBOLS_CSV_PATH", "").strip()
    if override:
        return Path(override)
    return Path(__file__).resolve().parent / _CAS_CSV_FILENAME


def _instruments_endpoint() -> str:
    override = os.getenv("OPENALGO_INSTRUMENTS_URL", "").strip()
    if override:
        return override
    host = os.getenv("OPENALGO_HOST", "http://127.0.0.1:5000").rstrip("/")
    return f"{host}/api/v1/instruments"


def _fetch_nfo_underlyings(api_key: str) -> Optional[Set[str]]:
    """
    Calls OpenAlgo's instruments API, filtered to the NFO exchange, and
    returns the set of unique underlying names (uppercased) across every
    NFO row. Returns None (not an empty set) on any failure, so the
    caller can tell "genuinely fetched zero rows" apart from "the fetch
    itself failed" — the latter should fall back to cache, not overwrite
    a good cache with an empty result.
    """
    url = f"{_instruments_endpoint()}?apikey={api_key}&exchange=NFO&format=json"
    http_request = request.Request(url, method="GET")
    try:
        with request.urlopen(http_request, timeout=30) as response:
            raw_response = response.read().decode("utf-8")
            payload = json.loads(raw_response)
    except (URLError, TimeoutError, json.JSONDecodeError, ValueError) as exc:
        print(f"[FO_SYMBOLS][ERROR] instruments fetch failed: {exc}", flush=True)
        return None

    rows = payload.get("data") if isinstance(payload, dict) else payload
    if not isinstance(rows, list):
        print(f"[FO_SYMBOLS][ERROR] unexpected instruments response shape", flush=True)
        return None

    underlyings: Set[str] = set()
    for row in rows:
        if not isinstance(row, dict):
            continue
        name = (row.get("name") or "").strip().upper()
        if name:
            underlyings.add(name)
    return underlyings


def _load_cache() -> Optional[dict]:
    path = _cache_path()
    if not path.exists():
        return None
    try:
        return json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return None


def _save_cache(underlyings: Set[str]) -> None:
    path = _cache_path()
    payload = {
        "fetched_at": time.time(),
        "underlyings": sorted(underlyings),
    }
    try:
        path.write_text(json.dumps(payload), encoding="utf-8")
    except OSError as exc:
        print(f"[FO_SYMBOLS][ERROR] cache write failed: {exc}", flush=True)


def _write_cas_symbols_csv(underlyings: Set[str]) -> None:
    """
    Cross-references the fresh F&O set against symbols.csv and writes
    cas_symbols.csv — one row per symbol you actually track, flagged
    True/False for whether it goes through NSE's Closing Auction
    Session (ends continuous trading at 15:15 before 2026-12-07, 15:30
    from then on) or trades normally to 15:30. Called automatically after every successful fresh fetch in
    get_fo_underlyings() below, so this file stays in sync with the
    same once-a-day refresh cadence — no separate script or schedule
    needed.

    Best-effort only: symbols.csv might not be found (e.g. running from
    an unexpected working directory), and that's fine — this file is a
    convenience report, not something anything else in this app reads
    from, so a failure here is logged and swallowed rather than
    affecting the F&O lookup itself.
    """
    try:
        symbols = load_symbols("symbols.csv")
    except FileNotFoundError as exc:
        print(f"[FO_SYMBOLS][WARN] cas_symbols.csv not written — {exc}", flush=True)
        return

    rows = []
    cas_count = 0
    for entry in symbols:
        symbol = entry["symbol"].upper()
        goes_through_cas = symbol in underlyings
        if goes_through_cas:
            cas_count += 1
        rows.append({
            "exchange": entry["exchange"],
            "symbol": symbol,
            "goes_through_cas": goes_through_cas,
        })

    path = _cas_csv_path()
    try:
        with path.open("w", newline="", encoding="utf-8") as f:
            writer = csv.DictWriter(f, fieldnames=["exchange", "symbol", "goes_through_cas"])
            writer.writeheader()
            writer.writerows(rows)
    except OSError as exc:
        print(f"[FO_SYMBOLS][ERROR] cas_symbols.csv write failed: {exc}", flush=True)
        return

    print(
        f"[FO_SYMBOLS] cas_symbols.csv refreshed — {len(rows)} symbol(s), "
        f"{cas_count} go through CAS (candles cut at the day's CAS start: 15:15 before 2026-12-07, 15:30 after)",
        flush=True,
    )


def normalize_symbol(symbol: str) -> str:
    """
    Same cleaning the quote_<symbol> tables and archive folders apply to a
    symbol name (M&M -> MM, BAJAJ-AUTO -> BAJAJAUTO). Apply to BOTH sides
    when matching a name taken from a table/folder against the F&O list.
    """
    return "".join(c for c in symbol if c.isalnum() or c == "_").upper()


def get_fo_underlyings(api_key: str, max_age_hours: float = FO_LIST_MAX_AGE_HOURS) -> Set[str]:
    """
    Returns the current set of F&O-eligible underlying symbols
    (uppercased, OpenAlgo standard format — matches symbols.csv).

    Re-fetches from OpenAlgo only if the cache is missing or older than
    max_age_hours; otherwise returns the cached set as-is, no network
    call. This means calling it once per archiver run costs nothing
    extra on a normal day — it only actually hits OpenAlgo roughly
    once a day.

    Never raises. If a fresh fetch is needed but fails, falls back to
    whatever's in the cache (even if stale) rather than blocking
    archiving on a network hiccup. Returns an empty set only if there's
    no usable cache AND the fetch also failed — callers should treat an
    empty set as "unknown / not verified" rather than "confirmed no
    symbols are F&O".
    """
    cache = _load_cache()
    cache_age_hours = None
    if cache and isinstance(cache.get("fetched_at"), (int, float)):
        cache_age_hours = (time.time() - cache["fetched_at"]) / 3600.0

    if cache_age_hours is not None and cache_age_hours < max_age_hours:
        return set(cache.get("underlyings", []))

    fresh = _fetch_nfo_underlyings(api_key)
    if fresh is not None:
        _save_cache(fresh)
        _write_cas_symbols_csv(fresh)
        print(f"[FO_SYMBOLS] refreshed — {len(fresh)} F&O-eligible underlying(s)", flush=True)
        return fresh

    # Fetch failed — fall back to whatever cache exists, however stale.
    if cache:
        print(
            f"[FO_SYMBOLS][WARN] using stale cache "
            f"({cache_age_hours:.1f}h old) — refresh failed",
            flush=True,
        )
        return set(cache.get("underlyings", []))

    print("[FO_SYMBOLS][WARN] no cache and refresh failed — treating as empty (unknown)", flush=True)
    return set()
