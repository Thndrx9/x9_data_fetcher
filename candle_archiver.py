"""
candle_archiver.py — archive aging-out raw ticks into 1-minute candles.

Problem this solves: pg_writer.purge_old_data() keeps only the last
LIVE_TICK_RETENTION_TRADING_DAYS (default 3) trading days of raw ticks
in quote_<symbol>/depth_<symbol>, deleting anything older every day at
market close. That multi-day window is genuinely needed — both this
repo's own BackfillManager (min_days, gap detection against outages
spanning more than a day) and the downstream x9 client's Tier-2 rollover
fallback (_fetch_1m_candles_from_main_db) depend on it — but keeping
that much *raw tick* data (potentially tens of thousands of rows per
symbol per day) just to serve those two consumers is far more storage
and query cost than either actually needs once a day is more than a
day or two old: both only ever want OHLCV at 1-minute resolution for
anything that isn't "yesterday or today", not individual ticks.

This module builds 1-minute candles (subtraction-method volume — see
_BUILD_1M_CANDLES_SQL's inline comment) from a day's raw ticks and
stores them in a NEW per-symbol table, candle1m_<symbol> — a distinct
name from quote_<symbol>/depth_<symbol>/daily_<symbol>, so it can't
collide with or interfere with any existing table, retention rule, or
reader. Running this BEFORE purge_old_data() each day means any day
that's about to fall out of raw-tick retention already has its candle
archive in place by the time its raw ticks are deleted — so shrinking
LIVE_TICK_RETENTION_TRADING_DAYS later (if desired) becomes safe rather
than lossy for anything reading multi-day history.

Wire this in once, in start_data.py's daily-close loop, immediately
before the existing purge_old_data() call:

    from x9_data_fetcher.candle_archiver import archive_aging_out_days
    ...
    await asyncio.to_thread(archive_aging_out_days, api_key)
    await asyncio.to_thread(purge_old_data)

Safe to call even if PostgreSQL isn't configured/reachable — logs and
returns rather than raising, matching purge_old_data()'s own contract
(so it can't take down the daily loop either).

Manual/backfill use (e.g. the first time this is deployed, to archive
days that are already sitting in quote_<symbol> from before this
existed):
    python3 -m x9_data_fetcher.candle_archiver --run
"""

from __future__ import annotations

import os
import sys
import time
from datetime import date, datetime, timedelta
from typing import Optional

import psycopg2
import psycopg2.extras

from x9_data_fetcher.market_time import cas_continuous_end_ms, now_kolkata, tz_kolkata
from x9_data_fetcher.pg_writer import (
    _conn_params,
    _safe_print,
    _cutoff_ms,
    LIVE_TICK_RETENTION_TRADING_DAYS,
    _last_n_trading_days,
)
from x9_data_fetcher.fo_symbols import get_fo_underlyings, normalize_symbol

# This module only ever touches the PRIMARY database — the one holding raw
# live ticks (quote_<symbol>/depth_<symbol>). It never touches the separate
# history database (PG_HDBNAME) even though pg_writer.py's other functions
# (purge_old_data, table setup, etc.) loop over both — that history db holds
# PRE-BUILT candles straight from the broker API, not raw ticks, so there's
# nothing here for this module to read or archive there, and touching it
# needlessly caused lock contention with whatever else uses that database.
def _primary_dbname() -> str:
    return os.getenv("PG_DBNAME", "market").strip() or "market"

# Raw ticks for today and this many trading days back stay tick-level —
# only days OLDER than this get archived to candle1m_<symbol> and are
# fair game for purge_old_data() to delete afterward. 1 means "today
# and yesterday stay raw; day-before-yesterday and older get archived."
# Must stay comfortably below LIVE_TICK_RETENTION_TRADING_DAYS so a day
# always gets its candle archive built at least one full day before
# purge_old_data() would otherwise delete its raw ticks.
KEEP_RAW_TICK_TRADING_DAYS = int(
    os.getenv("X9_KEEP_RAW_TICK_TRADING_DAYS", "1").strip() or "1"
)


def _quote_ident(identifier: str) -> str:
    return '"' + identifier.replace('"', '""') + '"'


def _ensure_candle1m_table(conn, symbol: str) -> str:
    """
    Create candle1m_<symbol> if it doesn't exist yet. Schema matches
    the downstream x9 client's own Candle1mCache table (ts_ms primary
    key, OHLCV) so the client can read this directly with no
    translation if it's ever pointed at this table as an additional
    fallback source, alongside its own local cache.
    """
    table = f"candle1m_{symbol}".lower()
    cur = conn.cursor()
    cur.execute(f"""
        CREATE TABLE IF NOT EXISTS {_quote_ident(table)} (
            ts_ms  BIGINT PRIMARY KEY,
            open   DOUBLE PRECISION,
            high   DOUBLE PRECISION,
            low    DOUBLE PRECISION,
            close  DOUBLE PRECISION,
            volume BIGINT
        )
    """)
    conn.commit()
    return table


# IST minute-bucket boundary via UTC-ms arithmetic, done server-side in SQL
# (no per-row Python datetime conversion).
#
# This is the SQL twin of parquet_archiver._build_candles — the two MUST
# stay in step, because the same day's candles can be produced by either
# and are compared. Rules (checked against the broker's own 1m candles for
# ADANIPORTS and RELIANCE on 23-11, 27-11, 01-12 and 02-12-2026):
#
#   1. Bucket by ltt (exchange time), ticks ordered by (ltt, ingest_ns).
#      timestamp is our receive time (~0.6 s after ltt) and is only the
#      fallback for a tick whose ltt is missing/0 (the "clock_ms" below).
#   2. Pre-open ticks (clock 09:00-09:15) fold into the 09:15 candle: open
#      is the opening price and the volume includes the pre-open volume.
#   3. High/low are widened with the feed's running DAY high/low: when the
#      day high rises (or the day low falls) between two consecutive ticks,
#      a trade happened that never showed up as an ltp, so that tick's
#      candle takes the new extreme. NULL/0 day fields never widen.
#
# {fo_cutoff_clause} is filled in by _build_1m_candles_for_day: for an
# F&O-eligible symbol (goes through NSE's Closing Auction Session), it's
# a hard upper bound at that DAY's CAS start (15:15 before 2026-12-07,
# 15:30 from then on — market_time.cas_continuous_end) — continuous
# trading genuinely ends there for these symbols, so anything after simply
# never enters candle-building at all, rather than trying to detect the
# CAS artifacts after the fact. For a non-F&O symbol it's empty — real
# continuous trading keeps going normally to market close, unchanged from
# how this always worked.
#
# {day_high_expr} / {day_low_expr}: normally the quote table's own running
# day high/low columns. A table that hasn't been reconciled to the current
# schema yet (columns missing) is retried with NULL there, i.e. candles
# without the high/low widening, instead of failing the whole archive pass.
#
# Query parameters: %(start)s / %(end)s = IST day bounds in UTC ms.
_BUILD_1M_CANDLES_SQL = """
    WITH a AS (
        SELECT
            ingest_ns,
            ltp,
            COALESCE(volume, 0) AS cum_volume,
            {day_high_expr} AS day_high,
            {day_low_expr} AS day_low,
            CASE WHEN ltt IS NOT NULL AND ltt > 0 THEN ltt ELSE timestamp END AS clock_ms
        FROM {table}
        -- timestamp window = index-friendly pre-filter only; the real day
        -- window is applied to clock_ms below.
        WHERE timestamp >= %(start)s AND timestamp < %(end)s
          AND ltp IS NOT NULL
    ),
    b AS (
        SELECT a.*, MOD(clock_ms + 19800000, 86400000) AS since_midnight
        FROM a
        WHERE clock_ms >= %(start)s AND clock_ms < %(end)s
    ),
    c AS (
        -- 32400000 = 09:00 IST: earliest pre-open tick that is folded into
        -- the 09:15 candle; anything earlier (a stale ltt) is dropped.
        SELECT * FROM b
        WHERE since_midnight >= 32400000
          {fo_cutoff_clause}
    ),
    g AS (
        SELECT
            clock_ms,
            ingest_ns,
            ltp,
            cum_volume,
            day_high,
            day_low,
            since_midnight,
            -- minute bucket; pre-open ticks (before 09:15) land in 09:15
            (
                (clock_ms - since_midnight)
                + 33300000
                + (GREATEST(since_midnight - 33300000, 0) / 60000) * 60000
            ) AS bucket_ms,
            LAG(clock_ms)       OVER w AS prev_clock,
            LAG(since_midnight) OVER w AS prev_since_midnight,
            LAG(cum_volume)     OVER w AS prev_cum_volume,
            LAG(day_high)       OVER w AS prev_day_high,
            LAG(day_low)        OVER w AS prev_day_low
        FROM c
        WINDOW w AS (ORDER BY clock_ms ASC, ingest_ns ASC)
    ),
    d AS (
        -- "volume" is the feed's CUMULATIVE volume-traded-today counter,
        -- not a per-tick quantity — diff consecutive readings to recover
        -- each tick's own contribution rather than summing last_quantity
        -- (which double-counts on any duplicate/depth-only re-broadcast
        -- tick that carries no new trade). Scoped to one calendar day, so
        -- no cross-day counter reset to handle. The first tick of the day
        -- keeps its whole cumulative value (LAG -> NULL): that is the
        -- pre-open volume, which the broker also counts in the 09:15
        -- candle.
        --
        -- GENERAL GAP GUARD: a tick arriving more than 90s after the
        -- previous one — a genuine websocket outage — carries EVERYTHING
        -- that traded during the silence, so its volume is zeroed rather
        -- than dumped into one bucket (its price is still used). The step
        -- from the pre-open snapshot to the first live tick is not an
        -- outage and is exempt. GREATEST also guards against any
        -- out-of-order tick producing a negative diff.
        SELECT
            bucket_ms,
            clock_ms,
            ingest_ns,
            ltp,
            CASE
                WHEN prev_clock IS NULL THEN cum_volume
                WHEN (clock_ms - prev_clock) > 90000 AND prev_since_midnight >= 33300000 THEN 0
                ELSE GREATEST(cum_volume - prev_cum_volume, 0)
            END AS tick_volume,
            CASE WHEN day_high > prev_day_high THEN day_high END AS new_high,
            CASE WHEN day_low  < prev_day_low  THEN day_low  END AS new_low
        FROM g
    )
    SELECT
        bucket_ms,
        (array_agg(ltp ORDER BY clock_ms ASC,  ingest_ns ASC))[1]  AS open,
        GREATEST(MAX(ltp), MAX(new_high))                           AS high,
        LEAST(MIN(ltp), MIN(new_low))                               AS low,
        (array_agg(ltp ORDER BY clock_ms DESC, ingest_ns DESC))[1] AS close,
        SUM(tick_volume)                                            AS volume
    FROM d
    GROUP BY bucket_ms
    ORDER BY bucket_ms
"""

_DAY_HIGH_EXPR = "CASE WHEN high > 0 THEN high END"
_DAY_LOW_EXPR = "CASE WHEN low  > 0 THEN low  END"
_NO_DAY_EXPR = "NULL::double precision"


def _build_1m_candles_for_day(conn, quote_table: str, day_start_ms: int, day_end_ms: int, is_fo: bool) -> list:
    """
    Build 1-minute OHLCV candles for one symbol/day from its raw
    quote_<symbol> ticks, using the subtraction (diffed cumulative
    volume) method — see _BUILD_1M_CANDLES_SQL's inline comment.

    is_fo: whether this symbol has active F&O contracts (goes through
    NSE's Closing Auction Session). When True, ticks at/after that day's
    CAS start are excluded outright — 15:15 IST before 2026-12-07, 15:30
    from then on (market_time.cas_continuous_end) — continuous trading
    genuinely ends there for these symbols, so there's nothing genuine to
    build a candle from past that point. When False, no upper time bound
    is added — trading continues normally to market close. Ticks are
    bucketed by ltt and pre-open ticks fold into 09:15; see
    _BUILD_1M_CANDLES_SQL.

    Returns a list of (ts_ms, open, high, low, close, volume) tuples,
    empty if the table doesn't exist or has no ticks in this window.
    """
    if is_fo:
        # day_start_ms is IST midnight in UTC ms, so this is the trading day
        day = datetime.fromtimestamp(day_start_ms / 1000, tz=tz_kolkata).date()
        fo_cutoff_clause = f"AND since_midnight < {cas_continuous_end_ms(day)}"
    else:
        fo_cutoff_clause = ""
    params = {"start": day_start_ms, "end": day_end_ms}

    def _run(day_high_expr: str, day_low_expr: str) -> list:
        sql = _BUILD_1M_CANDLES_SQL.format(
            table=_quote_ident(quote_table),
            fo_cutoff_clause=fo_cutoff_clause,
            day_high_expr=day_high_expr,
            day_low_expr=day_low_expr,
        )
        cur = conn.cursor()
        cur.execute(sql, params)
        return cur.fetchall()

    try:
        return _run(_DAY_HIGH_EXPR, _DAY_LOW_EXPR)
    except psycopg2.errors.UndefinedTable:
        conn.rollback()
        return []
    except psycopg2.errors.UndefinedColumn:
        # Table predates the high/low columns (pg_writer adds them when its
        # writer starts). Build without the day high/low widening rather
        # than aborting the whole archive pass.
        conn.rollback()
        _safe_print(
            f"[CANDLE_ARCHIVER][WARN] {quote_table} has no high/low columns yet "
            f"— building candles without day high/low widening"
        )
        try:
            return _run(_NO_DAY_EXPR, _NO_DAY_EXPR)
        except psycopg2.errors.UndefinedTable:
            conn.rollback()
            return []


def _day_bounds_ms(day: date) -> tuple:
    start = datetime.combine(day, datetime.min.time(), tzinfo=tz_kolkata)
    end = start + timedelta(days=1)
    return int(start.timestamp() * 1000), int(end.timestamp() * 1000)


def _quote_symbol_from_table(table: str) -> Optional[str]:
    if not table.startswith("quote_"):
        return None
    return table[len("quote_"):]


def _archive_db(dbname: str, keep_recent_trading_days: int, now: datetime, api_key: str) -> int:
    """
    Returns the number of candle rows written for this database (0 if
    everything was already archived, i.e. this db was already up to date).
    """
    tag = f"[CANDLE_ARCHIVER:{dbname}]"
    try:
        conn = psycopg2.connect(**_conn_params(dbname))
    except Exception as exc:
        _safe_print(f"{tag}[ERROR] connect failed: {exc}")
        return 0

    # Fetched once per db pass (not per symbol) — get_fo_underlyings()
    # itself only hits OpenAlgo when its cache is stale (see
    # fo_symbols.py), so this is cheap even called this often.
    # normalized: table names have special characters stripped
    fo_underlyings = {normalize_symbol(s) for s in get_fo_underlyings(api_key)}

    try:
        conn.autocommit = False
        cur = conn.cursor()
        cur.execute(
            "SELECT tablename FROM pg_tables WHERE schemaname='public' AND tablename LIKE 'quote_%'"
        )
        quote_tables = [row[0] for row in cur.fetchall()]
        if not quote_tables:
            _safe_print(f"{tag} no quote_* tables found — nothing to archive")
            return 0

        # Candidate days: everything from LIVE_TICK_RETENTION_TRADING_DAYS
        # back up to (but not including) keep_recent_trading_days back —
        # i.e. exactly the days that still have raw ticks available right
        # now but are old enough that this run should archive them.
        # Going one day past the current retention window as a harmless
        # no-op safety margin, in case retention was ever widened after a
        # gap in running this archiver.
        all_days = _last_n_trading_days(now, LIVE_TICK_RETENTION_TRADING_DAYS + 1)
        cutoff_day = _last_n_trading_days(now, keep_recent_trading_days)[0] if keep_recent_trading_days > 0 else now.date()
        candidate_days = [d for d in all_days if d < cutoff_day]

        if not candidate_days:
            _safe_print(f"{tag} no days old enough to archive yet (keep_recent_trading_days={keep_recent_trading_days})")
            return 0

        total_symbols_archived = 0
        total_candles_written = 0

        # Which symbols already have a candle1m_<symbol> table — checked
        # once up front (cheap catalog lookup) rather than re-querying
        # pg_tables per symbol per day inside the hot loop below.
        cur.execute(
            "SELECT tablename FROM pg_tables WHERE schemaname='public' AND tablename LIKE 'candle1m_%'"
        )
        existing_candle_tables = {row[0] for row in cur.fetchall()}

        for table in quote_tables:
            symbol = _quote_symbol_from_table(table)
            if not symbol:
                continue
            is_fo = normalize_symbol(symbol) in fo_underlyings

            candle_table = f"candle1m_{symbol}".lower()
            table_exists = candle_table in existing_candle_tables
            symbol_had_new_data = False

            for day in candidate_days:
                day_start_ms, day_end_ms = _day_bounds_ms(day)

                # Idempotent skip — checked BEFORE running the expensive
                # tick-aggregation build, not after, so a day that's
                # already archived costs one cheap indexed lookup on
                # every subsequent run rather than repeating the full
                # LAG/GROUP BY build over that day's raw ticks forever.
                if table_exists:
                    cur.execute(
                        f"SELECT 1 FROM {_quote_ident(candle_table)} WHERE ts_ms >= %s AND ts_ms < %s LIMIT 1",
                        (day_start_ms, day_end_ms),
                    )
                    if cur.fetchone():
                        continue

                rows = _build_1m_candles_for_day(conn, table, day_start_ms, day_end_ms, is_fo)
                if not rows:
                    continue

                if not table_exists:
                    _ensure_candle1m_table(conn, symbol)
                    existing_candle_tables.add(candle_table)
                    table_exists = True

                psycopg2.extras.execute_values(
                    cur,
                    f"INSERT INTO {_quote_ident(candle_table)} (ts_ms, open, high, low, close, volume) "
                    f"VALUES %s ON CONFLICT (ts_ms) DO UPDATE SET "
                    f"open=EXCLUDED.open, high=EXCLUDED.high, low=EXCLUDED.low, "
                    f"close=EXCLUDED.close, volume=EXCLUDED.volume",
                    rows,
                    page_size=2000,
                )
                conn.commit()
                total_candles_written += len(rows)
                symbol_had_new_data = True

            if symbol_had_new_data:
                total_symbols_archived += 1

        _safe_print(
            f"{tag} archived {total_candles_written} candle row(s) across "
            f"{total_symbols_archived}/{len(quote_tables)} symbol(s) for "
            f"{len(candidate_days)} day(s) ({candidate_days[0]} → {candidate_days[-1]})"
        )
        return total_candles_written
    except Exception as exc:
        _safe_print(f"{tag}[ERROR] archive pass failed: {exc}")
        try:
            conn.rollback()
        except Exception:
            pass
        return 0
    finally:
        try:
            conn.close()
        except Exception:
            pass


def archive_aging_out_days(
    api_key: str,
    keep_recent_trading_days: int = KEEP_RAW_TICK_TRADING_DAYS,
    now=None,
) -> int:
    """
    Build and store 1-minute candles (candle1m_<symbol>) in the PRIMARY
    database only, for every trading day that's older than
    `keep_recent_trading_days` but still has raw ticks present — i.e.
    every day about to (or already eligible to) fall out of
    purge_old_data()'s raw-tick retention window. Deliberately does NOT
    touch the separate history database (PG_HDBNAME) — that one holds
    pre-built candles from the broker API already, not raw ticks, so
    there's nothing there for this to read.

    api_key: OpenAlgo API key — used to fetch (or read from cache) the
    current F&O-eligible symbol list, so a symbol that goes through
    NSE's Closing Auction Session gets its candles cut off at that day's
    CAS start (15:15 before 2026-12-07, 15:30 from then on) instead of
    continuing to market close. See fo_symbols.py — the
    actual network fetch only happens roughly once a day, not on every
    call, so passing this through here is cheap.

    Call this BEFORE purge_old_data() in the daily loop so a day's
    candle archive always exists before its raw ticks are deleted.
    Idempotent — already-archived days are skipped, so calling this
    daily only ever does new work for the newly-aging-out day. That
    same idempotency is also what makes this safe to call again at
    startup as an "up to date?" check — see run_startup_catch_up()
    below: a normal restart finds nothing new to do and returns 0
    almost instantly; only a real backlog (e.g. this process having
    missed one or more market closes while down) costs real work.

    Returns the total number of candle rows written — 0 means
    everything was already up to date, nothing to do. This is a plain
    read of what was written, not a fresh lookup, so it costs nothing
    extra beyond the archive pass itself.

    Safe to call even if PostgreSQL isn't configured/reachable — logs
    and returns 0 rather than raising.
    """
    now = now or now_kolkata()
    start = time.monotonic()
    _safe_print(
        f"[CANDLE_ARCHIVER] starting — archiving days older than "
        f"{keep_recent_trading_days} trading day(s) back"
    )
    total_written = _archive_db(_primary_dbname(), keep_recent_trading_days, now, api_key)
    _safe_print(f"[CANDLE_ARCHIVER] done in {time.monotonic() - start:.1f}s")
    return total_written


def run_startup_catch_up(
    api_key: str,
    keep_recent_trading_days: int = KEEP_RAW_TICK_TRADING_DAYS,
    now=None,
) -> int:
    """
    Startup entry point: check whether the candle archive is up to
    date and, if not, catch it up before returning — so a process that
    was down across one or more market closes doesn't leave a gap
    (those days would otherwise go straight to purge_old_data() with
    no candle archive ever built for them, once they age past
    keep_recent_trading_days).

    This is a thin, explicitly-named wrapper around
    archive_aging_out_days() — same idempotent logic, same safe-if-PG-
    unreachable behavior — kept separate only so the startup call site
    reads as "make sure this is up to date" rather than "run the daily
    job again", and so its log line is unambiguous either way:
        - returns 0  → archive was already up to date, nothing done
        - returns >0 → was behind, caught up now, returns row count
    """
    written = archive_aging_out_days(api_key, keep_recent_trading_days, now)
    if written:
        _safe_print(
            f"[CANDLE_ARCHIVER] startup check: was behind — archived "
            f"{written} candle row(s), now up to date"
        )
    else:
        _safe_print("[CANDLE_ARCHIVER] startup check: already up to date")
    return written


# ---------------------------------------------------------------------------
# Purge — candle1m_<symbol> retention.
#
# This deliberately lives here (not in pg_writer.py's purge_old_data())
# since this module owns the candle1m_<symbol> table's creation and
# schema. Reuses pg_writer's own cutoff math (_cutoff_ms) and connection
# helpers so this stays byte-for-byte consistent with how the tick-data
# purge computes its cutoff, but keeps the DELETE itself — and the
# ts_ms column name (candle1m_<symbol> doesn't use the "timestamp"
# column quote_/depth_/daily_ tables use) — self-contained here.
# ---------------------------------------------------------------------------

def _purge_candles_db(dbname: str, cutoff_ms: int) -> None:
    tag = f"[CANDLE_ARCHIVER:{dbname}]"
    try:
        conn = psycopg2.connect(**_conn_params(dbname))
    except Exception as exc:
        _safe_print(f"{tag}[ERROR] purge connect failed: {exc}")
        return

    try:
        conn.autocommit = False
        cur = conn.cursor()
        cur.execute(
            "SELECT tablename FROM pg_tables WHERE schemaname='public' AND tablename LIKE 'candle1m_%'"
        )
        tables = [row[0] for row in cur.fetchall()]
        if not tables:
            _safe_print(f"{tag} no candle1m_* tables found — nothing to purge")
            return

        total_deleted = 0
        tables_affected = 0
        for table in tables:
            try:
                cur.execute(f"DELETE FROM {_quote_ident(table)} WHERE ts_ms < %s", (cutoff_ms,))
                deleted = cur.rowcount
                if deleted:
                    tables_affected += 1
                    total_deleted += deleted
            except Exception as exc:
                _safe_print(f"{tag}[ERROR] purge delete failed for {table}: {exc}")
                conn.rollback()
                cur = conn.cursor()  # cursor is dead after rollback — get a fresh one
                continue

        conn.commit()
        _safe_print(
            f"{tag} 1m candles: purged {total_deleted} row(s) across "
            f"{tables_affected}/{len(tables)} table(s) (cutoff={cutoff_ms})"
        )

        # Same rationale as pg_writer's own purge: reclaim disk space after
        # a large delete. Only worth the ACCESS EXCLUSIVE lock/rewrite cost
        # when something was actually deleted, and only runs once per
        # trading day right after close.
        if total_deleted:
            conn.autocommit = True
            vac_cur = conn.cursor()
            for table in tables:
                try:
                    vac_cur.execute(f"VACUUM FULL {_quote_ident(table)}")
                except Exception as exc:
                    _safe_print(f"{tag}[WARN] vacuum full failed for {table}: {exc}")
            _safe_print(f"{tag} 1m candles: vacuum full complete")

    except Exception as exc:
        _safe_print(f"{tag}[ERROR] purge pass failed: {exc}")
        try:
            conn.rollback()
        except Exception:
            pass
    finally:
        try:
            conn.close()
        except Exception:
            pass


def purge_old_candles(
    keep_trading_days: int = LIVE_TICK_RETENTION_TRADING_DAYS,
    now=None,
) -> None:
    """
    Delete candle1m_<symbol> rows older than `keep_trading_days` trading
    days, in the PRIMARY database only (never the history database —
    same reasoning as archive_aging_out_days() above: candle1m_<symbol>
    only ever exists in the primary db in the first place, since that's
    the only db this module ever writes to). Same cutoff window as
    pg_writer.purge_old_data() uses for raw tick data (quote_*/depth_*),
    computed the exact same way via pg_writer._cutoff_ms(), so both
    purges agree on what "3 trading days" means down to the millisecond.

    Call this at market close, alongside (order doesn't matter relative
    to) purge_old_data() — this only ever touches candle1m_* tables, so
    it can't interact with or be affected by the tick-data purge.

    Safe to call even if PostgreSQL isn't configured/reachable — logs
    and returns rather than raising, matching this module's other
    functions and pg_writer.purge_old_data()'s own contract.
    """
    now = now or now_kolkata()
    start = time.monotonic()
    cutoff_ms = _cutoff_ms(now, keep_trading_days)
    _safe_print(
        f"[CANDLE_ARCHIVER] starting 1m-candle purge — keep last "
        f"{keep_trading_days} trading day(s) (cutoff={cutoff_ms})"
    )
    _purge_candles_db(_primary_dbname(), cutoff_ms)
    _safe_print(f"[CANDLE_ARCHIVER] 1m-candle purge done in {time.monotonic() - start:.1f}s")


# ---------------------------------------------------------------------------
# CLI — manual/backfill run:
#     python3 -m x9_data_fetcher.candle_archiver --run
#     python3 -m x9_data_fetcher.candle_archiver --run --keep-recent-days 2
# ---------------------------------------------------------------------------

def _main() -> int:
    import argparse

    ap = argparse.ArgumentParser(description="candle_archiver maintenance CLI")
    ap.add_argument("--run", action="store_true", help="Run the archive pass once, now")
    ap.add_argument("--purge", action="store_true", help="Run the candle1m_* purge pass once, now")
    ap.add_argument("--keep-recent-days", type=int, default=KEEP_RAW_TICK_TRADING_DAYS,
                     help=f"Trading days to leave as raw ticks (default {KEEP_RAW_TICK_TRADING_DAYS})")
    ap.add_argument("--keep-trading-days", type=int, default=LIVE_TICK_RETENTION_TRADING_DAYS,
                     help=f"Trading days of candle1m_* data to keep before purge (default {LIVE_TICK_RETENTION_TRADING_DAYS})")
    ap.add_argument("--api-key", type=str, default=os.getenv("API_KEY", ""),
                     help="OpenAlgo API key, for the F&O-eligible symbol lookup (defaults to the API_KEY env var)")
    args = ap.parse_args()

    if args.run:
        if not args.api_key:
            print("[CANDLE_ARCHIVER][ERROR] no API key — pass --api-key or set API_KEY", flush=True)
            return 1
        archive_aging_out_days(args.api_key, keep_recent_trading_days=args.keep_recent_days)
        return 0
    if args.purge:
        purge_old_candles(keep_trading_days=args.keep_trading_days)
        return 0

    ap.print_help()
    return 1


if __name__ == "__main__":
    sys.exit(_main())
