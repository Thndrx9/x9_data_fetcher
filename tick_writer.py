import collections
import json
import os
import re
import sqlite3
import threading
import time
import traceback
from datetime import datetime, timedelta
from functools import lru_cache
from pathlib import Path
from typing import Dict, List, Set, Tuple
from zoneinfo import ZoneInfo

from x9_data_fetcher.console import colorize as _colorize

_builtin_print = print


def print(*args, **kwargs):  # noqa: A001 — shadow builtin so every existing
    # print() call in this file picks up the shared color scheme without
    # having to edit each call site individually.
    if args and isinstance(args[0], str):
        args = (_colorize(args[0]),) + args[1:]
    _builtin_print(*args, **kwargs)


IST = ZoneInfo("Asia/Kolkata")

# How long before an hour boundary to pre-create the next hour's tables
# (no inserts yet — just DDL, so it's not competing with live writes right
# at the boundary itself).
PRE_OPEN_SECONDS = 60

# How long before an hour boundary to start writing every incoming tick to
# BOTH the closing hour's file and the next hour's file. Ticks in this
# window are deliberately duplicated across both hourly files so a boundary
# race can never silently drop one; merge_daily() in parquet_archiver.py
# collapses the duplicates back to one copy each at end of day.
DUAL_WRITE_SECONDS = 9

_VALID_PREFIXES = ("depth", "quote")


def _env_num(name: str, default, cast):
    """Read a numeric env var, falling back to `default` if unset/invalid."""
    try:
        return cast(os.getenv(name, default))
    except (TypeError, ValueError):
        return cast(default)


# ---------------------------------------------------------------------------
# Writer in-memory queue limits
# ---------------------------------------------------------------------------
# enqueue() never blocks (it is called from the asyncio loop), so if a writer
# thread stalls or dies, ticks pile up in memory. Before this limit existed an
# unbounded queue behind a dead Depth writer grew until the kernel OOM-killed
# the whole process. Now the OLDEST ticks are dropped once the backlog exceeds
# EITHER limit, whichever is hit first:
#   - age:   a tick waiting longer than MAX_QUEUE_AGE_SEC is dropped
#   - count: a hard cap, because memory held under an age limit alone depends
#            on the tick rate (which spikes at the open)
# Normal operation keeps the queue near-empty (flushes every ~1s), so neither
# limit is reached unless a writer is genuinely stuck.
MAX_QUEUE_ITEMS   = _env_num("X9_WRITER_QUEUE_MAX_ITEMS", "100000", int)
MAX_QUEUE_AGE_SEC = _env_num("X9_WRITER_QUEUE_MAX_AGE_SEC", "600", float)
DROP_REPORT_INTERVAL_SEC = 60.0   # at most one "dropped N ticks" line per minute

# ---------------------------------------------------------------------------
# Retry / restart policy
# ---------------------------------------------------------------------------
SQLITE_RETRY_TRIES      = 5       # attempts per DDL step on a transient error
SQLITE_RETRY_BASE_DELAY = 0.2     # sleeps 0.2s, 0.4s, 0.6s, ...
WRITER_RESTART_BASE_DELAY  = 2.0  # crashed writer thread restarts after 2s, 4s, ...
WRITER_RESTART_MAX_DELAY   = 30.0
WRITER_RESTART_RESET_AFTER = 300.0  # a run this long counts as healthy again

# Transient SQLite errors worth retrying. "schema has changed" is what killed
# the Depth writer on 2026-12-15 (a sibling connection changed the schema of
# the same hourly file mid-statement).
_RETRYABLE_SQLITE = ("schema has changed", "database is locked", "database table is locked")

# Quote and Depth are two threads in ONE process pointed at the SAME hourly
# SQLite file by default, so every schema change (CREATE TABLE/INDEX) from
# either thread goes through this lock. Only one thread runs DDL at a time,
# which removes the interleaved-schema-change race. Never hold this lock while
# holding an open SQLite write transaction (see _ensure_table).
_ddl_lock = threading.Lock()

# ---------------------------------------------------------------------------
# Per-symbol table strategy
# ---------------------------------------------------------------------------
# Each symbol gets its own table:  depth_RELIANCE, depth_TCS, depth_WIPRO ...
# (or quote_RELIANCE / quote_TCS / ... for the quote writer)
#
# New symbol mid-day:
#   → first enqueue() for that symbol hits _ensure_table()
#   → CREATE TABLE IF NOT EXISTS <prefix>_SYMBOL runs once
#   → rows start inserting immediately — no restart needed
#
# New symbol mid-week:
#   → same flow — existing DB opened, new table created inside it
#   → other symbols' tables untouched
#
# Process restart mid-week:
#   → _load_existing_tables() reads sqlite_master and pre-populates
#     known_tables so CREATE TABLE is skipped for existing ones
#
# Hourly rollover (top of every IST hour):
#   → old DB closed, new DB opened
#   → known_tables reset to empty — tables re-created as ticks arrive
#   → the just-closed file is picked up and archived to Parquet by the
#     separate parquet_archiver.py process (never by this writer itself)
#
# Two independent TickWriter instances are created — one with
# prefix="depth", one with prefix="quote" — each with its own thread,
# queue, and SQLite connections. They do NOT share row data, but by default
# they DO share the same hourly SQLite file, and therefore its schema — so
# all DDL is serialized through _ddl_lock (see below).
# ---------------------------------------------------------------------------


def _safe_symbol(symbol: str) -> str:
    """Strip anything that isn't alphanumeric or underscore — safe for table names."""
    return "".join(c for c in symbol if c.isalnum() or c == "_")


def _hourly_db_path(base_dir: Path, at: "datetime | None" = None) -> Path:
    """Returns e.g. <base_dir>/market_2026-06-12_14.db — rolls over every hour.

    Hour is zero-padded (00-23) so filenames sort correctly and
    parquet_archiver.py can parse the hour back out unambiguously.

    `at` defaults to now (IST) — pass a future datetime (e.g. now + 1h) to
    compute the *next* hour's path ahead of time for pre-opening.
    """
    stamp = (at or datetime.now(IST)).strftime("%Y-%m-%d_%H")
    return base_dir / f"market_{stamp}.db"


def _seconds_to_next_hour(now: "datetime | None" = None) -> float:
    """Seconds remaining until the next IST clock-hour boundary."""
    now = now or datetime.now(IST)
    next_hour = (now.replace(minute=0, second=0, microsecond=0)
                 + timedelta(hours=1))
    return (next_hour - now).total_seconds()


# Quote and Depth run as two independent TickWriter threads, and by
# default they point at the SAME base_dir (X9_QUOTE_OUTPUT_DIR and
# X9_DEPTH_OUTPUT_DIR both default to "data") — so they share the exact
# same hourly file, one writing quote_* tables, the other depth_* tables.
# Creating a brand-new SQLite file and flipping it into WAL mode briefly
# needs an exclusive lock; if both threads hit _open_db() for the same
# not-yet-existing file at nearly the same instant (both pre-open the next
# hour's file at T-60s independently), that's a real race that can outlast
# even a 5s busy_timeout and raise "database is locked".
#
# Fix: coordinate by resolved file path. Whichever thread gets here first
# does the actual create + WAL-enable and signals an Event when done; the
# other thread waits for that Event instead of racing to also create/init
# the same file, then opens its own ordinary connection to the now-ready
# file. If Quote and Depth are ever pointed at different directories, the
# paths simply never collide and this is a no-op for both.
_open_lock = threading.Lock()
_open_events: Dict[Path, threading.Event] = {}


def _open_db(db_path: Path, tag: str) -> sqlite3.Connection:
    """Open (or create) the hourly SQLite file and set performance pragmas.

    Safe to call concurrently, from different threads, for the same path —
    only the first caller creates the file and enables WAL; any other
    caller for that same path waits for it, then opens its own connection.
    """
    db_path.parent.mkdir(parents=True, exist_ok=True)
    resolved = db_path.resolve()

    with _open_lock:
        event = _open_events.get(resolved)
        is_first = event is None
        if is_first:
            event = threading.Event()
            _open_events[resolved] = event

    if not is_first:
        # Another writer (Quote or Depth) is creating/initializing this
        # exact file right now — wait for it rather than racing the same
        # CREATE + WAL-enable ourselves. journal_mode is a property of the
        # file itself once set, so once the first connection has enabled
        # WAL, every later connection to this file is already in WAL mode.
        ready = event.wait(timeout=10)
        if not ready:
            print(
                f"{tag}[WARN] timed out waiting for sibling writer to "
                f"finish creating {db_path.name} — opening independently",
                flush=True,
            )
        conn = sqlite3.connect(str(db_path), check_same_thread=False)
        conn.execute("PRAGMA busy_timeout=5000")
        conn.execute("PRAGMA journal_mode=WAL")
        conn.execute("PRAGMA synchronous=NORMAL")
        conn.execute("PRAGMA cache_size=500")
        conn.execute("PRAGMA page_size=4096")
        conn.commit()
        print(f"{tag} DB opened: {db_path.name}", flush=True)
        return conn

    try:
        is_new = not db_path.exists()
        conn = sqlite3.connect(str(db_path), check_same_thread=False)
        # Wait up to 5s for a momentary lock to clear instead of raising
        # "database is locked" immediately — must be set before
        # journal_mode, since enabling WAL itself briefly takes an
        # exclusive lock and is exactly the kind of short-lived
        # contention this is meant to absorb.
        conn.execute("PRAGMA busy_timeout=5000")
        conn.execute("PRAGMA journal_mode=WAL")    # batched disk writes
        conn.execute("PRAGMA synchronous=NORMAL")  # no fsync on every commit
        conn.execute("PRAGMA cache_size=500")      # 500 × 4 KB = 2 MB RAM
        conn.execute("PRAGMA page_size=4096")
        conn.commit()
        action = "created" if is_new else "opened"
        print(f"{tag} DB {action}: {db_path.name}", flush=True)
        return conn
    finally:
        # Signal any waiting sibling regardless of outcome — an exception
        # here must not leave the other writer's thread hanging forever.
        event.set()


_MALFORMED_TABLE_RE = re.compile(r"^(depth|quote)_\1")  # e.g. quote_quote..., depth_depth...


def _load_existing_tables(conn: sqlite3.Connection, prefix: str, tag: str) -> Set[str]:
    """
    On startup or restart, read which <prefix>_* tables already exist in the
    DB. Prevents redundant CREATE TABLE calls for symbols already seen.

    Tables matching a doubled prefix (quote_quote_..., depth_depth_...) are
    a known artifact of a since-fixed bug in the pre-open step and are
    quietly excluded here rather than propagated — carrying them into
    known_tables would faithfully round-trip them into every future hourly
    file forever (strip one layer, _ensure_table re-adds it, net no-op),
    which is exactly what kept them alive across restarts after the
    original fix stopped new ones from being created.
    """
    cur = conn.execute(
        f"SELECT name FROM sqlite_master WHERE type='table' AND name LIKE '{prefix}_%'"
    )
    all_names = {row[0] for row in cur.fetchall()}
    tables = {name for name in all_names if not _MALFORMED_TABLE_RE.match(name)}
    skipped = len(all_names) - len(tables)
    if tables:
        print(f"{tag} found {len(tables)} existing tables in DB", flush=True)
    if skipped:
        print(
            f"{tag}[WARN] ignored {skipped} malformed table(s) with a "
            f"doubled prefix (pre-existing corruption, not re-created)",
            flush=True,
        )
    return tables


def _with_retry(fn, what: str, tag: str, tries: int = SQLITE_RETRY_TRIES):
    """
    Call fn(); on a transient SQLite error ("schema has changed", "database is
    locked") sleep briefly and try again, up to `tries` attempts. Any other
    error, or running out of attempts, is re-raised. Sleeps happen with no
    lock held, so a retrying thread never blocks its sibling writer.
    """
    for attempt in range(1, tries + 1):
        try:
            return fn()
        except sqlite3.OperationalError as exc:
            msg = str(exc).lower()
            if attempt >= tries or not any(m in msg for m in _RETRYABLE_SQLITE):
                raise
            delay = SQLITE_RETRY_BASE_DELAY * attempt
            print(
                f"{tag}[WARN] {what} failed ({exc}); "
                f"retry {attempt}/{tries - 1} in {delay:.1f}s",
                flush=True,
            )
            time.sleep(delay)


def _table_ddl(table: str) -> Tuple[str, str]:
    """The CREATE TABLE and CREATE INDEX statements for one symbol table."""
    return (
        f"""
        CREATE TABLE IF NOT EXISTS {table} (
            timestamp INTEGER,
            ingest_ns INTEGER,
            raw_json  TEXT
        )
        """,
        f"CREATE INDEX IF NOT EXISTS idx_{table} ON {table} (timestamp)",
    )


def _ensure_table(
    conn: sqlite3.Connection, sym: str, known_tables: Set[str], prefix: str
) -> Tuple[str, bool]:
    """
    Return (table_name, created) for sym, creating the table the first time it
    is seen. After creation the name is added to known_tables so this is
    called only once per symbol per DB file. `created` lets the caller batch
    a single summary log line per flush instead of printing per symbol —
    printing here directly produced ~200 lines every hourly rollover.

    DDL runs under _ddl_lock and is retried on transient SQLite errors.
    """
    table = f"{prefix}_{_safe_symbol(sym)}"
    if table in known_tables:
        return table, False

    tag = f"[TICK_WRITER:{prefix.upper()}]"

    # Commit any open implicit transaction (rows from earlier symbols in this
    # flush) BEFORE waiting for _ddl_lock. Otherwise this thread would hold the
    # SQLite write lock while waiting for _ddl_lock, while the thread holding
    # _ddl_lock waits for that same SQLite write lock — a deadlock that only
    # clears when busy_timeout expires. Committing here is what the old code
    # did right after its DDL anyway, so no behaviour changes.
    if conn.in_transaction:
        _with_retry(conn.commit, "commit pending rows before DDL", tag)

    def _create() -> None:
        with _ddl_lock:
            try:
                for stmt in _table_ddl(table):
                    conn.execute(stmt)
                conn.commit()
            except BaseException:
                if conn.in_transaction:
                    conn.rollback()
                raise

    _with_retry(_create, f"create table {table}", tag)
    known_tables.add(table)
    return table, True


def _precreate_tables(
    conn: sqlite3.Connection,
    symbols: Set[str],
    known_tables: Set[str],
    prefix: str,
) -> int:
    """
    Create every missing <prefix>_<symbol> table (and index) in ONE
    transaction under _ddl_lock — ~400 schema changes become one commit, and
    the sibling writer cannot interleave its own DDL on the same file.
    Returns the number of tables created.
    """
    tag = f"[TICK_WRITER:{prefix.upper()}]"
    todo = sorted(
        f"{prefix}_{_safe_symbol(s)}" for s in symbols
        if f"{prefix}_{_safe_symbol(s)}" not in known_tables
    )
    if not todo:
        return 0

    def _batch() -> None:
        if conn.in_transaction:
            conn.commit()
        with _ddl_lock:
            try:
                conn.execute("BEGIN IMMEDIATE")
                for table in todo:
                    for stmt in _table_ddl(table):
                        conn.execute(stmt)
                conn.commit()
            except BaseException:
                if conn.in_transaction:
                    conn.rollback()
                raise

    _with_retry(_batch, f"pre-create {len(todo)} tables", tag)
    known_tables.update(todo)
    return len(todo)


@lru_cache(maxsize=512)
def _insert_sql(table: str) -> str:
    """Cache INSERT SQL per table — 3 columns (timestamp, ingest_ns, raw_json), built once per symbol."""
    placeholders = ",".join(["?"] * 3)
    return f"INSERT INTO {table} VALUES ({placeholders})"


def _is_open(conn) -> bool:
    try:
        conn.in_transaction
        return True
    except sqlite3.ProgrammingError:      # "Cannot operate on a closed database"
        return False


def _insert_rows(
    conn: sqlite3.Connection, sql: str, parsed: List[tuple], tag: str, sym: str
) -> None:
    """
    executemany() for one symbol's batch, retried on transient SQLite errors
    ("database is locked", "schema has changed").

    The batch runs inside a SAVEPOINT so each attempt is all-or-nothing: if an
    attempt fails after inserting some rows, ROLLBACK TO undoes them before the
    retry, so a retry can never leave duplicate rows. An explicit BEGIN is
    issued first when no transaction is open, so the SAVEPOINT is nested and
    RELEASE does not commit — _flush still commits once for all symbols.
    """
    def _attempt() -> None:
        if not conn.in_transaction:
            conn.execute("BEGIN")
        conn.execute("SAVEPOINT x9_ins")
        try:
            conn.executemany(sql, parsed)
        except BaseException:
            try:
                conn.execute("ROLLBACK TO x9_ins")
                conn.execute("RELEASE x9_ins")
            except sqlite3.Error:
                pass            # surface the original error, not this one
            raise
        conn.execute("RELEASE x9_ins")

    _with_retry(_attempt, f"insert {len(parsed)} row(s) for {sym}", tag)


def _parse_row(row: dict) -> tuple:
    """
    Store only the broker-provided timestamp, ingest timestamp, and raw JSON.
    """
    raw = row.get("raw_json", "{}")
    d = json.loads(raw) if isinstance(raw, str) else raw

    return (
        d.get("timestamp"),
        row.get("ingest_ns"),
        raw if isinstance(raw, str) else json.dumps(raw),
    )


# ---------------------------------------------------------------------------
# Writer class — shared by both the depth and quote writers via `prefix`
# ---------------------------------------------------------------------------

class TickWriter:
    """
    Buffered single-writer for tick-level rows — depth snapshots or quote
    ticks, depending on `prefix`.

    Storage layout inside <base_dir>/market_YYYY-MM-DD_HH.db (rolls over hourly):
        <prefix>_RELIANCE   ← one table per symbol
        <prefix>_TCS
        <prefix>_WIPRO      ← created automatically on first tick

    New symbols can be added mid-day or mid-week with no restart.

    Public interface:
        writer = TickWriter(base_dir, prefix="depth", known_symbols=["ABB", "TCS"])
        writer.enqueue(symbol, row)
        writer.shutdown()
    """

    def __init__(
        self,
        base_dir: str,
        prefix: str,
        known_symbols=None,
        flush_batch_size: int = 200,
        flush_interval_sec: float = 1.0,
        max_queue_items: "int | None" = None,
        max_queue_age_sec: "float | None" = None,
    ):
        if prefix not in _VALID_PREFIXES:
            raise ValueError(f"prefix must be one of {_VALID_PREFIXES}, got {prefix!r}")

        self.prefix = prefix
        self.tag = f"[TICK_WRITER:{prefix.upper()}]"

        self.base_dir = Path(base_dir)
        self.base_dir.mkdir(parents=True, exist_ok=True)
        self.flush_batch_size   = max(1,   int(flush_batch_size))
        self.flush_interval_sec = max(0.2, float(flush_interval_sec))

        # Canonical universe of symbols to pre-create tables for ahead of
        # each rollover — driven directly from the configured symbol list,
        # not reverse-parsed from existing table names. Only ever mutated
        # from inside the writer thread (see _flush), so no lock needed.
        self.known_symbols: Set[str] = (
            {str(s).upper() for s in known_symbols} if known_symbols else set()
        )

        # Pending ticks: (monotonic_enqueue_time, wall_enqueue_time, symbol, row).
        # Guarded by _cond. Bounded by age and count — see MAX_QUEUE_* above.
        self.max_queue_items   = max(1, int(max_queue_items or MAX_QUEUE_ITEMS))
        self.max_queue_age_sec = float(max_queue_age_sec or MAX_QUEUE_AGE_SEC)
        self._conns: list = []          # connections opened by _run, closed on a crash
        self._buf: collections.deque = collections.deque()
        self._cond = threading.Condition()
        self.dropped_total = 0          # ticks dropped since process start
        self._drop_pending = 0          # dropped since the last report line
        self._drop_first_wall = 0.0     # wall time of first/last dropped tick
        self._drop_last_wall = 0.0      #   in the current report window
        # -inf: the FIRST drop is reported immediately, later ones at most
        # once per DROP_REPORT_INTERVAL_SEC.
        self._drop_reported_at = float("-inf")
        self._stop = threading.Event()
        self._thread = threading.Thread(
            target=self._run_guarded, name=f"{prefix}-tick-writer", daemon=True
        )
        self._thread.start()

    # ------------------------------------------------------------------
    # Public API
    # ------------------------------------------------------------------

    def enqueue(self, symbol: str, row: dict) -> None:
        """
        Add a tick to the write queue. Never blocks. If the backlog exceeds the
        age or count limit (a stalled/dead writer), the OLDEST ticks are
        dropped and counted, so memory stays bounded and the newest data is
        what survives.
        """
        now_m = time.monotonic()
        report = None
        with self._cond:
            self._buf.append((now_m, time.time(), symbol.upper(), dict(row)))

            cutoff = now_m - self.max_queue_age_sec
            while self._buf and (
                len(self._buf) > self.max_queue_items or self._buf[0][0] < cutoff
            ):
                _m, wall, _sym, _row = self._buf.popleft()
                if self._drop_pending == 0:
                    self._drop_first_wall = wall
                self._drop_last_wall = wall
                self._drop_pending += 1
                self.dropped_total += 1

            self._cond.notify()

            if self._drop_pending and now_m - self._drop_reported_at >= DROP_REPORT_INTERVAL_SEC:
                report = (self._drop_pending, self._drop_first_wall,
                          self._drop_last_wall, len(self._buf))
                self._drop_pending = 0
                self._drop_reported_at = now_m

        if report:   # print outside the lock
            n, first, last, backlog = report
            fmt = lambda w: datetime.fromtimestamp(w, IST).strftime("%H:%M:%S")
            print(
                f"{self.tag}[WARN] writer backlog over limit — dropped {n} oldest "
                f"tick(s) enqueued {fmt(first)}–{fmt(last)} IST "
                f"(backlog now {backlog}, total dropped {self.dropped_total})",
                flush=True,
            )

    def _take(self, timeout: float):
        """Pop the oldest pending (symbol, row), waiting up to `timeout`; None if empty."""
        with self._cond:
            if not self._buf:
                self._cond.wait(timeout)
            if self._buf:
                _m, _wall, symbol, row = self._buf.popleft()
                return symbol, row
        return None

    def _pending_empty(self) -> bool:
        with self._cond:
            return not self._buf

    def _open(self, path: Path) -> sqlite3.Connection:
        """_open_db(), remembering the connection so a crash can close it."""
        conn = _open_db(path, self.tag)
        self._conns = [c for c in self._conns if _is_open(c)] + [conn]
        return conn

    def _close_all(self) -> None:
        """
        Close every connection this writer opened. Called after a crash BEFORE
        the thread restarts: a connection left holding an open write
        transaction keeps SQLite's write lock, which would make the restarted
        thread — and the sibling writer on the same file — fail with
        "database is locked". close() rolls back anything uncommitted.
        """
        conns, self._conns = self._conns, []
        for c in conns:
            try:
                c.close()
            except Exception:
                pass

    def shutdown(self, timeout: float | None = None) -> None:
        """Drain the queue, flush remaining rows, close DB, stop thread."""
        self._stop.set()
        self._thread.join(timeout=timeout)
        if self._thread.is_alive():
            print(
                f"{self.tag}[ERROR] shutdown timed out before final flush completed",
                flush=True,
            )

    # ------------------------------------------------------------------
    # Internal — everything below runs inside the writer thread only
    # ------------------------------------------------------------------

    def _run_guarded(self) -> None:
        """
        Wraps _run() so an unhandled exception is logged loudly AND the writer
        thread is restarted (with backoff) instead of staying dead. The two
        writers run on independent threads, so one crashing must not take the
        other (or the process) down; before this restart loop a single crash
        left that stream unwritten until someone restarted the service, while
        its queue grew without bound.

        Pending ticks live on self (not inside _run), so they survive the
        restart. Only rows already moved into _run's local flush buffer
        (at most ~1s worth) are lost when the thread crashes.
        """
        failures = 0
        while True:
            started = time.monotonic()
            try:
                self._run()
                return                      # normal exit (shutdown requested)
            except Exception:
                print(
                    f"{self.tag}[ERROR] writer thread crashed:\n"
                    f"{traceback.format_exc()}",
                    flush=True,
                )
                self._close_all()           # release any write lock the crash left behind

            if self._stop.is_set():
                return
            if time.monotonic() - started >= WRITER_RESTART_RESET_AFTER:
                failures = 0                # it ran healthily for a while
            failures += 1
            delay = min(WRITER_RESTART_BASE_DELAY * failures, WRITER_RESTART_MAX_DELAY)
            print(
                f"{self.tag}[WARN] restarting writer thread in {delay:.0f}s "
                f"(consecutive crash #{failures})",
                flush=True,
            )
            if self._stop.wait(delay):      # returns early if shutdown requested
                return

    def _run(self) -> None:
        buffered: Dict[str, List[dict]] = {}
        last_flush = time.monotonic()

        current_db_path = _hourly_db_path(self.base_dir)
        conn = self._open(current_db_path)
        known_tables = _load_existing_tables(conn, self.prefix, self.tag)  # pre-load on restart

        # Pre-opened next-hour connection, live only during the window from
        # T-60s to the boundary. None outside that window.
        next_conn = None
        next_db_path = None
        next_known_tables: Set[str] = set()
        next_buffered: Dict[str, List[dict]] = {}

        while True:
            should_exit = self._stop.is_set() and self._pending_empty()
            if should_exit:
                break

            now_dt = datetime.now(IST)
            secs_left = _seconds_to_next_hour(now_dt)

            # --- T-60s: pre-open the next hour's file and create tables,
            # no rows written yet. ---
            if next_conn is None and secs_left <= PRE_OPEN_SECONDS:
                next_db_path = _hourly_db_path(
                    self.base_dir, at=now_dt + timedelta(seconds=secs_left + 1)
                )
                next_conn = self._open(next_db_path)
                next_known_tables = set()
                # Driven directly from self.known_symbols (the canonical
                # symbol list) rather than reverse-parsed from existing
                # table names — no bare-symbol extraction here means no way
                # to reintroduce the doubled-prefix corruption a table-name
                # parsing approach was previously vulnerable to. Also fixes
                # a gap the table-name approach had: a symbol with no ticks
                # yet this hour had no table to parse from, so it silently
                # never got pre-created either — iterating the real symbol
                # list instead means every configured symbol is pre-created
                # every hour regardless of whether it's ticked yet.
                #
                # Created in ONE transaction under _ddl_lock (see
                # _precreate_tables) so the sibling writer pre-creating its
                # own tables in this same file cannot interleave schema
                # changes with ours.
                pre_created = _precreate_tables(
                    next_conn, self.known_symbols, next_known_tables, self.prefix
                )
                if pre_created:
                    print(
                        f"{self.tag} pre-created {pre_created} table(s) on "
                        f"{next_db_path.name} ahead of rollover",
                        flush=True,
                    )

            # Check for hourly rollover BEFORE pulling the next row off the
            # queue. This must happen first: if a row is popped and appended
            # to `buffered` ahead of this check, a tick that arrives right at
            # the hour boundary gets appended under the OLD hour's buffer,
            # and then flushed straight into the OLD hour's (about to close)
            # connection instead of the new one — misfiling it by up to one
            # row. Checking first means any row popped this iteration is
            # appended only after the writer has already switched to
            # whichever connection is actually current.
            #
            # The DUAL_WRITE_SECONDS window below is the actual fix for that
            # residual race: for the last few seconds before a boundary,
            # every tick is written to both the closing and next files, so
            # even if this check's timing is off by a poll cycle, the tick
            # already landed in whichever file turns out to be current.
            new_db_path = _hourly_db_path(self.base_dir, at=now_dt)
            if new_db_path != current_db_path:
                self._flush(conn, buffered, known_tables, self.prefix, self.tag, self.known_symbols)
                conn.close()

                if next_conn is not None and next_db_path == new_db_path:
                    # Normal path: the pre-opened connection is exactly the
                    # new current hour — hand it straight over.
                    self._flush(next_conn, next_buffered, next_known_tables, self.prefix, self.tag, self.known_symbols)
                    conn = next_conn
                    known_tables = next_known_tables
                else:
                    # Fallback (e.g. writer started < 60s before a boundary,
                    # so there was no time to pre-open): open fresh as before.
                    if next_conn is not None:
                        self._flush(next_conn, next_buffered, next_known_tables, self.prefix, self.tag, self.known_symbols)
                        next_conn.close()
                    conn = self._open(new_db_path)
                    known_tables = _load_existing_tables(conn, self.prefix, self.tag)

                current_db_path = new_db_path
                next_conn = None
                next_db_path = None
                next_known_tables = set()
                next_buffered = {}
                buffered = {}
                print(
                    f"{self.tag} hourly rollover → {current_db_path.name}",
                    flush=True,
                )

            item = self._take(timeout=0.25)
            if item is not None:
                symbol, row = item
                buffered.setdefault(symbol, []).append(row)
                # --- T-9s to T-0: also write this tick into the next hour's
                # file, straight from the live stream — no buffering-and-
                # copying-back-off-disk, just the same row appended a second
                # time into the other buffer. ---
                if next_conn is not None and secs_left <= DUAL_WRITE_SECONDS:
                    next_buffered.setdefault(symbol, []).append(row)

            now = time.monotonic()
            due_time  = (now - last_flush) >= self.flush_interval_sec
            due_batch = any(
                len(rows) >= self.flush_batch_size for rows in buffered.values()
            )

            if due_time or due_batch:
                self._flush(conn, buffered, known_tables, self.prefix, self.tag, self.known_symbols)
                if next_conn is not None and next_buffered:
                    self._flush(next_conn, next_buffered, next_known_tables, self.prefix, self.tag, self.known_symbols)
                last_flush = now

        # final flush before exit
        self._flush(conn, buffered, known_tables, self.prefix, self.tag, self.known_symbols)
        conn.close()
        if next_conn is not None:
            self._flush(next_conn, next_buffered, next_known_tables, self.prefix, self.tag, self.known_symbols)
            next_conn.close()

    @staticmethod
    def _flush(
        conn: sqlite3.Connection,
        buffered: Dict[str, List[dict]],
        known_tables: Set[str],
        prefix: str,
        tag: str,
        known_symbols: Set[str],
    ) -> None:
        """
        For each symbol:
          1. ensure its table exists (CREATE once, skipped after that)
          2. parse all buffered rows
          3. executemany into that symbol's table
        One commit at the end covers all symbols.

        `known_symbols` is the canonical set future rollovers pre-create
        tables from — any symbol seen here that isn't in it yet (e.g. a
        genuinely new mid-day listing) gets added, so it's proactively
        pre-created on future rollovers too, not just created reactively
        on demand every time it happens to tick.
        """
        any_rows = False
        new_tables = 0

        for sym, rows in buffered.items():
            if not rows:
                continue

            known_symbols.add(sym)
            table, created = _ensure_table(conn, sym, known_tables, prefix)
            if created:
                new_tables += 1
            sql   = _insert_sql(table)
            parsed: List[tuple] = []

            for row in rows:
                try:
                    parsed.append(_parse_row(row))
                except Exception as exc:
                    print(
                        f"{tag}[ERROR] parse failed for {sym}: {exc}",
                        flush=True,
                    )

            if parsed:
                try:
                    _insert_rows(conn, sql, parsed, tag, sym)
                    any_rows = True
                except Exception as exc:
                    print(
                        f"{tag}[ERROR] insert failed for {sym}: {exc}",
                        flush=True,
                    )

            buffered[sym] = []

        if new_tables:
            print(f"{tag} created {new_tables} new table(s) this flush", flush=True)

        if any_rows:
            try:
                # one commit covers all symbols; retried if the file is busy
                _with_retry(conn.commit, "commit", tag)
            except Exception as exc:
                print(f"{tag}[ERROR] commit failed: {exc}", flush=True)
