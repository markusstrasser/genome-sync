"""Shared constants, canonical JSON, checksums and atomic local files."""

from __future__ import annotations

import errno
import fcntl
import hashlib
import json
import os
import re
import sys
import tempfile
from contextlib import contextmanager
from datetime import datetime
from pathlib import Path

from .wire import Refused

BUCKET = "computational-genomics"
STATE_DIR = ".genome-sync"
CURRENT_FILE = "CURRENT.json"
STATE_FILE = "state.json"
CONTROL_LOCK = "control.lock"
GC_LOCK = "gc.lock"
SYNC_LOCK = "sync.lock"
GENERATIONS_DIR = "generations"
RETAINED_DIR = "_retained"
DB = "genome.duckdb"
GUIDE = "START_HERE.md"
REPORT = "donor_report.txt"
EVIDENCE_GUIDE = "EVIDENCE.md"


class SnapshotStaleWithdrawn(Refused):
    pass


def sync(fd: int) -> None:
    if sys.platform == "darwin" and hasattr(fcntl, "F_FULLFSYNC"):
        try:
            fcntl.fcntl(fd, fcntl.F_FULLFSYNC)
            return
        except OSError as exc:
            if exc.errno not in {
                errno.ENOTSUP,
                errno.EOPNOTSUPP,
                errno.ENOTTY,
                errno.EINVAL,
            }:
                raise
    os.fsync(fd)


def require(ok: object, message: str) -> None:
    if not ok:
        raise Refused(message)


def _canonical_json_value(obj: object) -> object:
    t = type(obj)
    if obj is None or t is int or t is bool or t is str:
        return obj
    if t is float:
        return 0.0 if obj == 0.0 else obj
    if t is dict:
        return {k: _canonical_json_value(v) for k, v in obj.items()}
    if t is list or t is tuple:
        return [_canonical_json_value(item) for item in obj]
    return obj


def encode(obj: object, *, wire: bool = False) -> bytes:
    payload = _canonical_json_value(obj) if wire else obj
    return json.dumps(
        payload,
        ensure_ascii=not wire,
        sort_keys=True,
        allow_nan=False,
        separators=(",", ":"),
    ).encode("utf-8")


def sha(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def decode(data: bytes | str):
    def unique(items):
        obj = dict(items)
        require(len(items) == len(obj), "duplicate JSON key")
        return obj

    def reject_constant(token: str):
        raise ValueError(f"nonfinite JSON constant {token!r}")

    try:
        obj = json.loads(data, object_pairs_hook=unique, parse_constant=reject_constant)
        encode(obj, wire=True)  # reject nonfinite numbers and lone surrogates
        return obj
    except Refused:
        raise
    except (UnicodeError, ValueError) as exc:
        raise Refused("invalid JSON") from exc


def integer(n: object, minimum: int = 0) -> int:
    require(type(n) is int and n >= minimum, "invalid integer")
    assert isinstance(n, int)
    return n


def hexdigest(text: object, length: int = 64) -> str:
    require(
        isinstance(text, str) and re.fullmatch(f"[0-9a-f]{{{length}}}", text) is not None,
        "invalid hex digest",
    )
    assert isinstance(text, str)
    return text


def instant(text: object) -> datetime:
    require(isinstance(text, str), "invalid timestamp")
    assert isinstance(text, str)
    try:
        value = datetime.fromisoformat(text)
    except ValueError as exc:
        raise Refused("invalid timestamp") from exc
    require(value.utcoffset() is not None, "naive timestamp")
    return value


def canonical(path: object, *, bound: bool = True, selected: bool = True) -> str:
    require(
        isinstance(path, str)
        and bool(path)
        and "\0" not in path
        and (not selected or path.isprintable())
        and "\\" not in path
        and (not bound or not set(path) & set("*?[]{}"))
        and all(part and part not in (".", "..") for part in path.split("/")),
        f"noncanonical path {path!r}",
    )
    assert isinstance(path, str)
    return path


def sync_dir(path: Path) -> None:
    """Make a rename, creation or deletion inside `path` durable."""
    fd = os.open(path, os.O_RDONLY)
    try:
        sync(fd)
    finally:
        os.close(fd)


def mkdir(path: Path) -> None:
    """Create missing folders as private 0700. Existing folders and symlinks stay as they are."""
    for folder in reversed((path, *path.parents)):
        if not folder.is_dir():
            folder.mkdir(mode=0o700, exist_ok=True)
            sync_dir(folder.parent)


def exists(path: Path) -> bool:
    """True for any entry, even a dangling link, so that withdrawal never overlooks one."""
    return os.path.lexists(path)


@contextmanager
def lock(path: Path, mode: int, *, busy: str | None = None):
    mkdir(path.parent)
    with os.fdopen(os.open(path, os.O_RDWR | os.O_CREAT, 0o600), "rb") as handle:
        try:
            fcntl.flock(handle, mode)
        except BlockingIOError as exc:
            raise Refused(busy) if busy else exc from None
        yield


def read(path: Path, expected: str | None = None) -> bytes:
    data = path.read_bytes()
    require(expected is None or sha(data) == expected, f"SHA-256 mismatch {path.name}")
    return data


def load(path: Path):
    return decode(read(path))


def check(path: Path, expected: str, size: int | None = None) -> None:
    with path.open("rb") as source:
        require(
            size is None or os.fstat(source.fileno()).st_size == size,
            f"size mismatch {path}",
        )
        require(
            hashlib.file_digest(source, "sha256").hexdigest() == expected,
            f"SHA-256 mismatch {path}",
        )


def matches(path: Path, expected: str, size: int) -> bool:
    try:
        check(path, expected, size)
        return True
    except (OSError, Refused):
        return False


def rename(source: Path, target: Path) -> None:
    mkdir(target.parent)
    os.replace(source, target)
    sync_dir(target.parent)
    sync_dir(source.parent)


def prune_empty_parents(path: Path, root: Path) -> None:
    require(root in path.parents, "invalid prune root")
    for folder in path.parents:
        if folder == root:
            break
        try:
            folder.rmdir()
        except OSError:
            break


def remove(path: Path, *, prune_to: Path | None = None) -> None:
    path.unlink()
    sync_dir(path.parent)
    if prune_to is not None:
        prune_empty_parents(path, prune_to)


@contextmanager
def atomic(path: Path, mode: int = 0o600):
    """Write beside `path`, then replace it in one step. A failure leaves the old file."""
    mkdir(path.parent)
    fd, name = tempfile.mkstemp(prefix=".genome-temp-", dir=path.parent)
    try:
        with os.fdopen(fd, "wb") as output:
            yield output
            output.flush()
            os.fchmod(fd, mode)
            sync(fd)
        os.replace(name, path)
        sync_dir(path.parent)
    except BaseException:
        Path(name).unlink(missing_ok=True)
        raise


def put(path: Path, data: bytes, mode: int = 0o600) -> None:
    with atomic(path, mode) as output:
        output.write(data)


def copy(source: Path, target: Path, expected: str, mode: int = 0o400) -> None:
    with source.open("rb") as src, atomic(target, mode) as out:
        digest = hashlib.sha256()
        while chunk := src.read(1024 * 1024):
            out.write(chunk)
            digest.update(chunk)
        require(digest.hexdigest() == expected, f"SHA-256 mismatch {source.name}")
