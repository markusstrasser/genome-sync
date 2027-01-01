"""Stateless `genome-sync query`: pinned DuckDB, a currency check before and after the SQL, and distinct SQL and hold errors."""

from __future__ import annotations

import math
import os
import secrets
import shutil
from collections.abc import Sequence
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import UTC, date, datetime, time
from decimal import Decimal
from pathlib import Path
from typing import Any

import duckdb

from . import storage, store, wire
from .storage import (
    Refused,
    encode,
    exists,
    instant,
    read,
    remove_tree,
    require,
)

MAX_ROWS = 100_000
MAX_RESULT_BYTES = 64 * 1024 * 1024
MAX_TEMP_DIRECTORY_SIZE = "2GB"
_SPILL_CREATE_ATTEMPTS = 8

_BASE_CONFIG: dict[str, str | float | list[str]] = {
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
    """Caller SQL failed while folder verification remained intact (CLI exit 2). Keeps DuckDB's own hints."""

    def __init__(self, error_type: str, detail: str):
        self.error_type = error_type
        super().__init__(
            f"SQL error ({error_type}): {detail}\nFolder verification is intact; fix your SQL and retry."
        )


class QueryWithheld(Refused):
    """Cryptographic, anti-rollback, integrity, or withdrawal hold (CLI exit 3)."""


@dataclass(frozen=True)
class QueryResult:
    rows: list[dict[str, Any]]
    freshness: dict[str, Any]


def validate_allowed_directories(allowed_directories: Sequence[Path | str]) -> list[Path]:
    """Validate and resolve `--allow-dir` paths. Raises ValueError on invalid arguments."""
    allowed: list[Path] = []
    for folder in allowed_directories:
        raw = Path(folder).expanduser()
        if ".." in raw.parts:
            raise ValueError("--allow-dir cannot contain '..'")
        try:
            resolved = raw.resolve(strict=True)
        except OSError as exc:
            raise ValueError(f"--allow-dir {folder} cannot be opened: {exc}") from None
        if not resolved.is_dir():
            raise ValueError(f"--allow-dir needs a folder: {folder}")
        allowed.append(resolved)
    return allowed


def _default_temp_roots() -> tuple[str, ...]:
    """OS-standard temporary roots (never cwd, which is often the donor folder)."""
    if not storage.WINDOWS:
        return ("/tmp", "/var/tmp", "/usr/tmp")
    roots: list[str] = []
    home_temp = os.path.expanduser(r"~\AppData\Local\Temp")
    if not home_temp.startswith("~"):
        roots.append(home_temp)
    if system_root := os.environ.get("SYSTEMROOT"):
        roots.append(os.path.join(system_root, "Temp"))
    roots.extend((r"c:\temp", r"c:\tmp", r"\temp", r"\tmp"))
    return tuple(roots)


def _spill_candidates() -> list[str]:
    """Candidate parent folders for a private DuckDB spill dir.

    Reads TMPDIR/TEMP/TMP followed by OS-standard temp roots. Never reads the global
    `tempfile.tempdir` cache (which may hold a stale dir or a cached `cwd` fallback)
    and never falls back to `os.getcwd()`.
    """
    raw = [value for name in ("TMPDIR", "TEMP", "TMP") if (value := os.environ.get(name))]
    raw.extend(_default_temp_roots())
    return list(dict.fromkeys(raw))


def _create_spill_dir(parent: str) -> Path | None:
    """Create one private 0700 spill folder inside `parent`, bounded against Windows ACL retry loops."""
    try:
        base = os.path.abspath(parent)
    except OSError:
        return None
    for _ in range(_SPILL_CREATE_ATTEMPTS):
        candidate = Path(base) / f"genome-sync-spill-{secrets.token_hex(12)}"
        try:
            os.mkdir(candidate, 0o700)
        except FileExistsError:
            continue
        except PermissionError:
            # On Windows, mkdir raises PermissionError both for denied ACLs and existing directories.
            # Retry only if the path already exists; denied parent ACLs fail in a single syscall.
            if storage.WINDOWS and os.path.lexists(candidate):
                continue
            return None
        except OSError:
            return None
        # Probe with a tiny write so full filesystems (e.g. 0-byte-free tmpfs with spare inodes) fall through.
        probe = candidate / ".probe"
        try:
            fd = os.open(probe, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
            try:
                os.write(fd, b"x")
            finally:
                os.close(fd)
            os.unlink(probe)
        except OSError:
            shutil.rmtree(candidate, ignore_errors=True)
            return None
        return candidate
    return None


def _cleanup_spill_dir(spill: Path) -> None:
    """Remove the private spill folder directly without requiring chmod (sandbox-friendly)."""
    try:
        shutil.rmtree(spill)
    except FileNotFoundError:
        return
    except PermissionError:
        remove_tree(spill)


@contextmanager
def _spill_directory():
    """Create a private 0700 DuckDB spill folder when temp space is writable, or yield None in read-only sandboxes."""
    spill: Path | None = None
    for candidate in _spill_candidates():
        spill = _create_spill_dir(candidate)
        if spill is not None:
            break
    if spill is None:
        yield None
        return
    try:
        yield str(spill)
    finally:
        _cleanup_spill_dir(spill)


@contextmanager
def _connect_readonly(path: Path, *, allowed_directories: Sequence[Path | str] = ()):
    """Open one read-only DuckDB file with optimizer guards, a locked configuration, and an optional spill folder."""
    allowed = validate_allowed_directories(allowed_directories)
    with _spill_directory() as spill:
        if spill is not None:
            config = {**_BASE_CONFIG, "temp_directory": spill, "max_temp_directory_size": MAX_TEMP_DIRECTORY_SIZE}
        else:
            config = {**_BASE_CONFIG, "temp_directory": "", "max_temp_directory_size": "0B"}
        with duckdb.connect(str(path), read_only=True, config=config) as db:
            if allowed:
                db.execute("SET allowed_directories = ?", [[str(folder) for folder in allowed]])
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
        raise SQLQueryError(type(exc).__name__, str(exc)) from None
    if len(statements) != 1:
        raise SQLQueryError("InvalidInputException", "provide exactly one SQL statement")
    if statements[0].type != duckdb.StatementType.SELECT:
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


def _control_bytes(root: Path) -> list[bytes | None]:
    """Everything that a withdrawal or an update rewrites: CURRENT.json, state.json and the external floor."""
    state = store.load_local_state(root)
    paths = [store.current_path(root), store.state_path(root)]
    if state is not None:
        paths.append(store.floor_path(state["donor_id"]))
    return [read(path) if exists(path) else None for path in paths]


def _file_identity(path: Path) -> tuple[int, int, int, int]:
    """Tells a repaired database from the damaged one that it replaced, even at the same size."""
    found = path.stat()
    return found.st_dev, found.st_ino, found.st_size, found.st_mtime_ns


def _check_age(checked_at: str, max_age_hours: float) -> None:
    age_hours = (datetime.now(UTC) - instant(checked_at).astimezone(UTC)).total_seconds() / 3600
    require(
        age_hours >= -5 / 60,
        "offline snapshot timestamp is in the future; check system clock and run genome-sync sync --only results",
    )
    require(
        age_hours <= max_age_hours,
        f"offline snapshot is {age_hours:.1f}h old (limit {max_age_hours:g}h); run genome-sync sync --only results",
    )


def _fetch_rows(db, sql: str, parameters: Sequence[Any] | None) -> list[dict[str, Any]]:
    """Run one SELECT and buffer its rows, within the row and byte limits."""
    _validate_single_select(db, sql)
    rows: list[dict[str, Any]] = []
    total_bytes = 0
    try:
        cursor = db.execute(sql, parameters) if parameters is not None else db.execute(sql)
        columns = _unique_columns([col[0] for col in (cursor.description or ())])
        while batch := cursor.fetchmany(1024):
            for raw_row in batch:
                if len(rows) >= MAX_ROWS:
                    raise SQLQueryError("OutOfRangeException", f"result exceeded {MAX_ROWS} rows")
                record = {col: _jsonify_value(val) for col, val in zip(columns, raw_row, strict=True)}
                total_bytes += len(encode(record))
                if total_bytes > MAX_RESULT_BYTES:
                    raise SQLQueryError("OutOfRangeException", f"result exceeded {MAX_RESULT_BYTES} bytes")
                rows.append(record)
    except duckdb.Error as exc:
        raise SQLQueryError(type(exc).__name__, str(exc)) from None
    return rows


def run_query(
    destination: Path | str,
    sql: str,
    parameters: Sequence[Any] | None = None,
    *,
    pubkeys: dict[str, str] | None = None,
    allowed_directories: Sequence[Path | str] = (),
    strict_open: bool = False,
    max_age_hours: float | None = None,
) -> QueryResult:
    """Run one read-only SELECT after one currency check, or after full verification with `strict_open`.

    The check runs again after the SQL if the local control or state changed in the meantime. The database
    must still be the same file, and `max_age_hours` must hold at the end as well.
    """
    root = Path(destination).resolve()
    allowed = validate_allowed_directories(allowed_directories)
    if max_age_hours is not None and not (math.isfinite(max_age_hours) and max_age_hours >= 0):
        raise QueryWithheld("invalid max_age_hours")

    rows: list[dict[str, Any]] = []
    sql_error: SQLQueryError | None = None
    try:
        before_control = _control_bytes(root)  # Read before the check, so that no change in between is missed.
        before = after = (
            store.verify_local(root, pubkeys=pubkeys, verify_labs=False)
            if strict_open
            else store.check_currency(root, pubkeys=pubkeys)
        )
        if max_age_hours is not None:
            _check_age(before["checked_at"], max_age_hours)
        database = Path(before["db_path"])
        opened = _file_identity(database)
        with _connect_readonly(database, allowed_directories=allowed) as db:
            try:
                rows = _fetch_rows(db, sql, parameters)
            except SQLQueryError as exc:  # Reported only if the results are still current.
                sql_error = exc
        if _control_bytes(root) != before_control:
            after = store.check_currency(root, pubkeys=pubkeys)
            require(
                all(after[name] == before[name] for name in ("donor_id", "generation", "manifest_sha256")),
                "generation changed during query",
            )
        require(_file_identity(database) == opened, "database changed during query")
        if max_age_hours is not None:
            _check_age(after["checked_at"], max_age_hours)
    except (Refused, OSError, duckdb.Error) as exc:
        raise QueryWithheld(str(exc)) from None
    if sql_error is not None:
        raise sql_error

    names = ("donor_id", "generation", "manifest_sha256", "active_prefix", "control_seq", "checked_at",
             "assays", "notices", "update_available")
    freshness = {name: after[name] for name in names} | {
        "offline": True,
        "warning": f"offline query (last synced {after['checked_at']}); "
        "run 'genome-sync sync --only results' to check remote withdrawals",
    }
    return QueryResult(rows=rows, freshness=freshness)
