"""Shared constants, checksums and atomic local files. JSON and digests are those of `wire.py`."""

from __future__ import annotations

import errno
import hashlib
import os
import re
import secrets
import shutil
import stat
import sys
import tempfile
import time
from collections.abc import Callable
from contextlib import contextmanager
from datetime import datetime
from pathlib import Path

from . import wire
from .wire import Refused, canonical_json, decode_json, sha256_hex

require = wire.require
encode = canonical_json
decode = decode_json
sha = sha256_hex

# fcntl exists only on POSIX and msvcrt only on Windows, so each is imported where it is used.
WINDOWS = os.name == "nt"

BUCKET = "computational-genomics"
STATE_DIR = ".genome-sync"
CURRENT_FILE = "CURRENT.json"
STATE_FILE = "state.json"
CONTROL_LOCK = "control.lock"
SYNC_LOCK = "sync.lock"
GENERATIONS_DIR = "generations"
RETAINED_DIR = "_retained"
DB = "genome.duckdb"
GUIDE = "START_HERE.md"
REPORT = "donor_report.txt"
EVIDENCE_GUIDE = "EVIDENCE.md"
SURVEY = "survey.md"


class SnapshotStaleWithdrawn(Refused):
    pass


def advice(exc: BaseException) -> str:
    """How the donor can clear a refused delete or replace. Windows blocks both while a file is open."""
    if getattr(exc, "winerror", None) in (5, 32, 33):  # access denied, sharing and lock violation
        return " Close any open genome-sync/DuckDB query and retry."
    return ""


def sync(fd: int) -> None:
    if sys.platform == "darwin":
        import fcntl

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
    """Make a rename, creation or deletion inside `path` durable. Windows cannot open a folder."""
    if WINDOWS:
        return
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
    """True for any entry, even a dangling link, so that withdrawal never overlooks one.

    Only a missing entry is absent. An unreadable or locked one raises, unlike in `os.path.lexists`.
    """
    try:
        os.lstat(path)
    except FileNotFoundError:
        return False
    return True


def _acquire(fd: int, blocking: bool) -> None:
    """Lock an open file. Raises BlockingIOError if it is busy."""
    if not WINDOWS:
        import fcntl

        fcntl.flock(fd, fcntl.LOCK_EX | (0 if blocking else fcntl.LOCK_NB))
        return
    import msvcrt

    while True:  # LK_LOCK would give up after ten seconds.
        try:
            msvcrt.locking(fd, msvcrt.LK_NBLCK, 1)
            return
        except OSError as exc:
            if exc.errno not in (errno.EACCES, errno.EDEADLK):
                raise
        if not blocking:
            raise BlockingIOError(errno.EAGAIN, "the lock is busy")
        time.sleep(0.05)


def _release(fd: int) -> None:
    if WINDOWS:  # POSIX unlocks on close.
        import msvcrt

        msvcrt.locking(fd, msvcrt.LK_UNLCK, 1)


@contextmanager
def lock(path: Path, blocking: bool = True, *, busy: str | None = None):
    """Hold an exclusive lock. A busy lock is never confused with a file that cannot be opened."""
    mkdir(path.parent)
    fd = os.open(path, os.O_RDWR | os.O_CREAT, 0o600)
    try:
        try:
            _acquire(fd, blocking)
        except BlockingIOError as exc:
            raise Refused(busy) if busy else exc from None
        try:
            yield
        finally:
            _release(fd)
    finally:
        os.close(fd)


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


def _writable(path: Path) -> None:
    """Windows refuses to delete or replace a read-only file. POSIX asks only the folder."""
    if WINDOWS and path.is_file() and not path.is_symlink():
        os.chmod(path, 0o600)


def _distinct_hard_links(source: Path, target: Path) -> bool:
    """True iff `source` and `target` are distinct directory entries for the same non-directory inode."""
    try:
        src = os.lstat(source)
        dst = os.lstat(target)
    except FileNotFoundError:
        return False
    if not (
        src.st_ino != 0
        and src.st_nlink > 1
        and not stat.S_ISDIR(src.st_mode)
        and os.path.samestat(src, dst)
    ):
        return False
    if not os.path.samestat(os.stat(source.parent), os.stat(target.parent)):
        return True
    return source.name != target.name and {source.name, target.name} <= set(os.listdir(source.parent))


def rename(source: Path, target: Path) -> None:
    """Move `source` to `target`. Unlinks `source` when both are distinct hard links to the same inode,
    because POSIX `rename(2)` is a no-op on hard links to the same file."""
    mkdir(target.parent)
    if _distinct_hard_links(source, target):
        sync_dir(target.parent)
        remove(source)
        return
    _writable(target)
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
    _writable(path)
    path.unlink()
    sync_dir(path.parent)
    if prune_to is not None:
        prune_empty_parents(path, prune_to)


def remove_tree(folder: Path) -> None:
    """Delete a folder, even a read-only generation. Never deletes what a link points to.

    Deletes as much as it can, then raises the first error if anything is left.
    """
    if folder.is_symlink():
        folder.unlink()
        return
    if not exists(folder):
        return
    for parent, _, names in os.walk(folder):
        os.chmod(parent, 0o700)
        for name in names:
            _writable(Path(parent, name))
    failures: list[BaseException] = []
    shutil.rmtree(folder, onexc=lambda _call, _path, exc: failures.append(exc))
    if exists(folder):
        raise failures[0]


@contextmanager
def atomic(path: Path, mode: int = 0o600):
    """Write beside `path`, then replace it in one step. A failure leaves the old file."""
    mkdir(path.parent)
    fd, name = tempfile.mkstemp(prefix=".genome-temp-", dir=path.parent)
    try:
        with os.fdopen(fd, "wb") as output:
            yield output
            output.flush()
            os.chmod(name, mode)  # os.fchmod needs Python 3.13 on Windows.
            sync(fd)
        _writable(path)
        os.replace(name, path)
        sync_dir(path.parent)
    except BaseException:
        _writable(Path(name))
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

_cow_devices: dict[int, bool] = {}


def _clone(source: Path, target: Path) -> str:
    if sys.platform == "darwin":
        import ctypes

        clone = ctypes.CDLL(None, use_errno=True).clonefile
        if clone(os.fsencode(source), os.fsencode(target), 0x0003):  # NOFOLLOW | NOOWNERCOPY
            error = ctypes.get_errno()
            raise OSError(error, os.strerror(error))
        return "clonefile"
    if sys.platform == "linux":
        import fcntl

        with source.open("rb") as src, target.open("xb") as dst:
            fcntl.ioctl(dst.fileno(), 0x40049409, src.fileno())  # FICLONE
        return "ficlone"
    raise OSError(errno.ENOTSUP, "no clone support")


def supports_cow(directory: Path) -> bool:
    device = directory.stat().st_dev
    if device not in _cow_devices:
        try:
            with tempfile.TemporaryDirectory(dir=directory) as sub:
                probe = Path(sub) / "probe"
                probe.write_bytes(b"x")
                _clone(probe, probe.with_suffix(".clone"))
            _cow_devices[device] = True
        except OSError:
            _cow_devices[device] = False
    return _cow_devices[device]


def is_regular(path: Path) -> bool:
    """True iff `path` itself (without following symlinks) is a regular file."""
    try:
        return stat.S_ISREG(os.lstat(path).st_mode)
    except OSError:
        return False


def human(count: int) -> str:
    for unit, size in (("GB", 1e9), ("MB", 1e6), ("KB", 1e3)):
        if count >= size:
            return f"{count / size:.{0 if unit == 'KB' else 2}f} {unit}"
    return f"{count} B"


def free_bytes(path: Path) -> int:
    return shutil.disk_usage(next(p for p in (path, *path.parents) if p.is_dir())).free


def cow_clone(
    source: Path,
    target: Path,
    expected: str,
    size: int,
    *,
    allow_hardlink: bool = False,
    reserve_bytes: int = 0,
    free_space: Callable[[Path], int] | None = None,
) -> str:
    """Install only verified regular files. Only immutable source documents may share an inode."""
    mkdir(target.parent)
    tmp = target.parent / f".genome-temp-{secrets.token_hex(8)}"
    try:
        src_stat = os.lstat(source)
        require(stat.S_ISREG(src_stat.st_mode), f"cannot reuse non-regular file {source.name}")
        require(src_stat.st_size == size, f"size mismatch {source}")
        try:
            method = _clone(source, tmp)
        except OSError:
            tmp.unlink(missing_ok=True)
            method = "copy"
            link_stat = os.lstat(source)
            if (
                allow_hardlink
                and not WINDOWS
                and stat.S_ISREG(link_stat.st_mode)
                and stat.S_IMODE(link_stat.st_mode) == 0o444
            ):
                try:
                    os.link(source, tmp)
                    method = "hardlink"
                except OSError:
                    pass
            if method == "copy":
                available = (free_space or free_bytes)(target.parent)
                needed = size + size // 10 + reserve_bytes
                require(
                    available >= needed,
                    f"Not enough free disk space to copy {source.name}. "
                    f"This needs {human(needed)} and {human(available)} is free",
                )
                with source.open("rb") as src, tmp.open("xb") as dst:
                    os.chmod(tmp, 0o600)
                    shutil.copyfileobj(src, dst, 1 << 20)
                    dst.flush()
                    sync(dst.fileno())
        require(stat.S_ISREG(os.lstat(tmp).st_mode), f"refused non-regular staged file {source.name}")
        check(tmp, expected, size)
        rename(tmp, target)
        return method
    except OSError as exc:
        raise Refused(f"cannot reuse {source.name}: {exc}") from exc
    finally:
        tmp.unlink(missing_ok=True)
