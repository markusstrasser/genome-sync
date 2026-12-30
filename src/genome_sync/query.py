"""Option 1 stateless `genome-sync query`: pinned DuckDB, pre/post currency check, distinct SQL vs hold errors."""

from __future__ import annotations

import math
import os
import re
import stat
import tempfile
from collections.abc import Callable, Sequence
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import UTC, date, datetime, time
from decimal import Decimal
from pathlib import Path
from typing import Any

import duckdb

from . import store, wire
from .storage import (
    Refused,
    SnapshotStaleWithdrawn,
    directory,
    encode,
    instant,
    read,
    require,
)

MAX_ROWS = 100_000
MAX_RESULT_BYTES = 64 * 1024 * 1024
MAX_TEMP_DIRECTORY_SIZE = "2GB"

_ALLOWED_STATEMENT_TYPES = frozenset({
    duckdb.StatementType.SELECT,
})
_PATH_RE = re.compile(r"(?:/[^\s'\"`,;()]+)+")
_QUOTED_LIT_RE = re.compile(r"'(?:[^']|'')*'")

_BASE_CONFIG: dict[str, str] = {
    # DuckDB 2.0.1 optimizer bug guards (duckdb#29456 & duckdb#30706).
    "disabled_optimizers": "statistics_propagation,common_subplan",
    "threads": "2",
    "memory_limit": "3GB",
    "python_enable_replacements": "false",
    "autoload_known_extensions": "false",
    "autoinstall_known_extensions": "false",
    "allow_unsigned_extensions": "false",
    "allow_community_extensions": "false",
}


class SQLQueryError(Refused):
    """Caller SQL failed while folder verification remained intact (CLI exit 2)."""

    def __init__(self, error_type: str, sanitized_message: str):
        self.error_type = error_type
        self.sanitized_message = sanitized_message
        super().__init__(
            f"SQL error ({error_type}: {sanitized_message}). "
            "Folder verification is intact; fix your SQL and retry."
        )


class QueryWithheld(Refused):
    """Cryptographic, anti-rollback, integrity, or withdrawal hold (CLI exit 3)."""


@dataclass(frozen=True)
class QueryResult:
    rows: list[dict[str, Any]]
    freshness: dict[str, Any]


def _sanitize_sql_error(exc: Exception) -> tuple[str, str]:
    """Return (ErrorType, sanitized single-line message) with no filesystem paths or row values."""
    first_line = str(exc).splitlines()[0] if str(exc) else type(exc).__name__
    cleaned = _PATH_RE.sub("<path>", first_line)
    cleaned = _QUOTED_LIT_RE.sub("'<redacted>'", cleaned).strip()
    if len(cleaned) > 220:
        cleaned = cleaned[:217] + "..."
    return type(exc).__name__, cleaned


def _resolve_allowed_dirs(allowed_directories: Sequence[Path | str]) -> list[str]:
    resolved: list[str] = []
    for item in allowed_directories:
        raw = Path(item).expanduser()
        if not raw.is_absolute():
            raw = Path.cwd() / raw
        require(".." not in raw.parts, "traversal in allowed directory forbidden")
        # Walk from `/` with O_NOFOLLOW on EVERY path component — rejects both leaf and intermediate symlinks!
        with directory(raw):
            st = raw.lstat()
            require(stat.S_ISDIR(st.st_mode) and not stat.S_ISLNK(st.st_mode), "symlink allowed directory forbidden")
        resolved.append(str(raw))
    return resolved


@contextmanager
def _connect_readonly(path: Path, *, allowed_directories: Sequence[Path | str] = ()):
    """Open one read-only DuckDB file with private 0700 spill dir, optimizer guards, and locked config."""
    allowed = _resolve_allowed_dirs(allowed_directories)
    with tempfile.TemporaryDirectory(prefix="genome-sync-spill-") as tmp:
        spill = Path(tmp).resolve() / "spill"
        spill.mkdir(mode=0o700, exist_ok=True)
        os.chmod(spill, 0o700)
        config = {
            **_BASE_CONFIG,
            "temp_directory": str(spill),
            "max_temp_directory_size": MAX_TEMP_DIRECTORY_SIZE,
        }
        with duckdb.connect(str(path), read_only=True, config=config) as db:
            if allowed:
                db.execute("SET allowed_directories = ?", [allowed])
            db.execute("SET enable_external_access = false")
            db.execute("SET lock_configuration = true")
            wire.verify_optimizer_guard(db)
            yield db


@contextmanager
def _connect_scratch():
    """Open an empty guarded `:memory:` DuckDB for D12 cross-version view DDL verification."""
    with duckdb.connect(":memory:", config={"disabled_optimizers": wire.FAULTY_DUCKDB_OPTIMIZERS}) as db:
        db.execute("SET enable_external_access = false")
        yield db


def _validate_single_select(db, sql: str) -> None:
    if not isinstance(sql, str) or not sql.strip():
        raise SQLQueryError("InvalidInputException", "empty SQL query")
    if "\0" in sql:
        raise SQLQueryError("InvalidInputException", "NUL byte in SQL query")
    try:
        statements = db.extract_statements(sql)
    except duckdb.Error as exc:
        kind, msg = _sanitize_sql_error(exc)
        raise SQLQueryError(kind, msg) from None
    if len(statements) != 1:
        raise SQLQueryError("InvalidInputException", "provide exactly one SQL statement")
    if statements[0].type not in _ALLOWED_STATEMENT_TYPES:
        raise SQLQueryError("InvalidInputException", "only read-only SELECT statements are permitted")


def _unique_columns(raw_columns: Sequence[str]) -> list[str]:
    """Disambiguate duplicate SQL column names deterministically without dropping values."""
    reserved = set(raw_columns)
    seen: dict[str, int] = {}
    used: set[str] = set()
    out: list[str] = []
    for col in raw_columns:
        if col not in used:
            used.add(col)
            seen[col] = 1
            out.append(col)
        else:
            n = seen.get(col, 1) + 1
            candidate = f"{col}_{n}"
            while candidate in reserved or candidate in used:
                n += 1
                candidate = f"{col}_{n}"
            seen[col] = n
            used.add(candidate)
            out.append(candidate)
    return out


def _jsonify_value(value: Any) -> Any:
    """Convert DuckDB result values (Decimal, date, datetime, bytes, etc.) into JSON-safe values."""
    t = type(value)
    if value is None or t is bool or t is int or t is str:
        return value
    if isinstance(value, float):
        if not math.isfinite(value):
            raise SQLQueryError("ConversionException", "non-finite float in query result")
        return 0.0 if value == 0.0 else value
    if isinstance(value, Decimal):
        if not value.is_finite():
            raise SQLQueryError("ConversionException", "non-finite decimal in query result")
        return str(value)
    if isinstance(value, (bytes, bytearray, memoryview)):
        return bytes(value).hex()
    if isinstance(value, (datetime, date, time)):
        return value.isoformat()
    if isinstance(value, (list, tuple)):
        return [_jsonify_value(item) for item in value]
    if isinstance(value, dict):
        return {str(k): _jsonify_value(v) for k, v in value.items()}
    return str(value)


def _snapshot_stamp(db_path: Path) -> tuple[int, int, int, int]:
    st = db_path.lstat()
    require(stat.S_ISREG(st.st_mode) and not stat.S_ISLNK(st.st_mode), "unsafe database file")
    return (st.st_dev, st.st_ino, st.st_size, st.st_mtime_ns)


def run_query(
    destination: Path | str,
    sql: str,
    parameters: Sequence[Any] | None = None,
    *,
    pubkeys: dict[str, str] | None = None,
    allowed_directories: Sequence[Path | str] = (),
    remote_current_provider: Callable[[], bytes] | None = None,
    strict_open: bool = False,
    verify_db: bool | None = None,
    max_age_hours: float | None = None,
) -> QueryResult:
    """Execute one read-only SELECT with lightweight pre/post currency checks (or full hash+EXPLAIN under strict_open)."""
    root = Path(destination).resolve()
    offline = remote_current_provider is None
    strict = bool(strict_open or (verify_db is True))
    if max_age_hours is not None and not (
        isinstance(max_age_hours, (int, float))
        and not isinstance(max_age_hours, bool)
        and math.isfinite(max_age_hours)
        and max_age_hours >= 0
    ):
        raise QueryWithheld("invalid max_age_hours")

    def _check_currency(*, full_file_verify: bool) -> dict[str, Any]:
        if remote_current_provider is not None:
            raw_remote = remote_current_provider()
            local_raw, _ = store.load_local_current(root, pubkeys=pubkeys, allow_untrusted_prior=True)
            # Zero read-side disk writes when remote CURRENT.json is unchanged;
            # accept immediately whenever control_seq/withdrawals advance.
            if raw_remote != local_raw:
                store.accept_control(root, raw_remote, pubkeys=pubkeys)
        info = (
            store.verify_local(root, pubkeys=pubkeys, verify_db=False)
            if full_file_verify
            else store.check_currency(root, pubkeys=pubkeys)
        )
        if offline and max_age_hours is not None:
            checked_dt = instant(info["checked_at"]).astimezone(UTC)
            age_hours = (datetime.now(UTC) - checked_dt).total_seconds() / 3600.0
            if age_hours < -(5.0 / 60.0):
                raise SnapshotStaleWithdrawn(
                    "offline snapshot timestamp is in the future; "
                    "check system clock and run genome-sync sync --only results"
                )
            if age_hours > max_age_hours:
                raise SnapshotStaleWithdrawn(
                    f"offline snapshot is {age_hours:.1f}h old (limit {max_age_hours:g}h); "
                    "run genome-sync sync --only results"
                )
        return info

    # 1. Pre-SQL currency, anti-rollback floor, and active generation check (O(1) by default; full hash under strict_open).
    try:
        before = _check_currency(full_file_verify=strict)
        db_path = Path(before["db_path"])
        before_stamp = _snapshot_stamp(db_path)
    except (SnapshotStaleWithdrawn, Refused, OSError) as exc:
        raise QueryWithheld(str(exc)) from None

    rows: list[dict[str, Any]] = []
    pending_sql_error: SQLQueryError | None = None

    # 2. Open pinned RO DuckDB (plus signed tables/views/EXPLAIN under strict_open) and buffer rows in memory.
    try:
        with _connect_readonly(db_path, allowed_directories=allowed_directories) as db:
            if strict:
                resolved = store.resolve_pubkeys(pubkeys)
                gen_dir = store.generation_dir(root, before["active_prefix"])
                raw_manifest = read(gen_dir / "manifest.json", before["manifest_sha256"])
                _, manifest, _ = wire.verify_manifest(
                    raw_manifest,
                    pubkeys=resolved,
                    expected_donor_id=before["donor_id"],
                    expected_generation=before["generation"],
                    expected_manifest_sha256=before["manifest_sha256"],
                )
                with _connect_scratch() as scratch:
                    wire.verify_signed_database(manifest, db, scratch_db=scratch)

            try:
                _validate_single_select(db, sql)
                cursor = db.execute(sql, parameters) if parameters is not None else db.execute(sql)
                columns = _unique_columns([col[0] for col in (cursor.description or ())])
                total_bytes = 0
                while True:
                    batch = cursor.fetchmany(1024)
                    if not batch:
                        break
                    for raw_row in batch:
                        if len(rows) >= MAX_ROWS:
                            raise SQLQueryError("OutOfRangeException", f"result exceeded {MAX_ROWS} rows")
                        record = {
                            col: _jsonify_value(val)
                            for col, val in zip(columns, raw_row, strict=True)
                        }
                        total_bytes += len(encode(record, wire=True))
                        if total_bytes > MAX_RESULT_BYTES:
                            raise SQLQueryError("OutOfRangeException", f"result exceeded {MAX_RESULT_BYTES} bytes")
                        rows.append(record)
            except SQLQueryError as exc:
                pending_sql_error = exc
            except duckdb.Error as exc:
                kind, msg = _sanitize_sql_error(exc)
                pending_sql_error = SQLQueryError(kind, msg)
    except (SnapshotStaleWithdrawn, Refused, OSError) as exc:
        raise QueryWithheld(str(exc)) from None

    # 3. Post-SQL currency & withdrawal check (ALWAYS runs, even after failed SQL! O(1) — zero DB hashing!).
    try:
        after = _check_currency(full_file_verify=False)
        after_stamp = _snapshot_stamp(Path(after["db_path"]))
        require(
            after["donor_id"] == before["donor_id"]
            and after["generation"] == before["generation"]
            and after["manifest_sha256"] == before["manifest_sha256"]
            and after["control_seq"] >= before["control_seq"]
            and after_stamp == before_stamp,
            "generation or database changed during query",
        )
    except (SnapshotStaleWithdrawn, Refused, OSError) as exc:
        rows.clear()
        raise QueryWithheld(str(exc)) from None

    if pending_sql_error is not None:
        raise pending_sql_error

    freshness = {
        "donor_id": after["donor_id"],
        "generation": after["generation"],
        "manifest_sha256": after["manifest_sha256"],
        "active_prefix": after["active_prefix"],
        "control_seq": after["control_seq"],
        "checked_at": after["checked_at"],
        "offline": offline,
        "assays": after["assays"],
        "notices": after["notices"],
        "update_available": bool(after.get("update_available", False)),
    }
    if offline:
        freshness["warning"] = (
            f"offline query (last synced {after['checked_at']}); "
            "run 'genome-sync sync --only results' to check remote withdrawals"
        )
    return QueryResult(rows=rows, freshness=freshness)
