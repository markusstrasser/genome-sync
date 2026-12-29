"""Local POSIX primitives shared by sync, store, and stateless query."""

from __future__ import annotations

import errno
import fcntl
import hashlib
import json
import os
import re
import stat
import sys
import unicodedata
import uuid
from contextlib import contextmanager
from datetime import datetime
from pathlib import Path

BUCKET = "computational-genomics"
STATE_DIR = ".genome-sync"
CURRENT_FILE = "CURRENT.json"
STATE_FILE = "state.json"
CONTROL_LOCK = "control.lock"
GC_LOCK = "gc.lock"
GENERATIONS_DIR = "generations"
RETAINED_DIR = "_retained"
DB = "genome.duckdb"
GUIDE = "START_HERE.md"
REPORT = "donor_report.txt"
EVIDENCE_GUIDE = "EVIDENCE.md"

RESERVED_ASSAY_IDS = frozenset({
    "_retained",
    "activations",
    "combined",
    "current",
    "generations",
    "labs",
    "results",
    "sources",
})
RESERVED_ROOT_NAMES = frozenset({
    STATE_DIR.casefold(),
    GENERATIONS_DIR.casefold(),
    RETAINED_DIR.casefold(),
    GUIDE.casefold(),
    REPORT.casefold(),
    EVIDENCE_GUIDE.casefold(),
    "current",
    ".ds_store",
    ".genome-manifest.json",
    ".genome-withdrawals.json",
    ".genome-state",
})
TEMP_DIR_NAME = re.compile(r"\.genome-download-tmp\.[A-Za-z0-9_-]{6,}")
TEMP_MARKER = ".genome-sync-temp"
TEMP_MARKER_BYTES = b"genome-sync-temp/v1\n"


class Refused(RuntimeError):
    pass


class SnapshotStaleWithdrawn(Refused):
    pass


class Corrupt(Refused):
    """A regular file no longer has its recorded content."""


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


def encode(obj: object, *, wire: bool = False) -> bytes:
    return json.dumps(
        obj,
        ensure_ascii=not wire,
        sort_keys=True,
        allow_nan=False,
        separators=(",", ":"),
    ).encode("utf-8")


def sha(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def digest(obj: object) -> str:
    return sha(encode(obj))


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


def fields(obj: object, keys: str) -> None:
    require(
        isinstance(obj, dict) and set(obj) == set(keys.split()),
        f"expected fields {keys}",
    )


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


def segment(value: object) -> str:
    require(
        isinstance(value, str)
        and re.fullmatch(r"[A-Za-z0-9._-]+", value) is not None
        and value not in (".", ".."),
        "noncanonical identifier",
    )
    assert isinstance(value, str)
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


def alias(name: str) -> str:
    return unicodedata.normalize("NFD", name).casefold()


def distinct(paths, *, bound: bool = True) -> None:
    seen: dict[str, str] = {}
    for path in paths:
        prefix = ""
        for part in canonical(path, bound=bound).split("/"):
            prefix += "/" + part
            require(
                seen.setdefault(alias(prefix), prefix) == prefix, f"case alias {path}"
            )


def section_of(path: str) -> str:
    section, sep, rest = path.partition("/")
    require(
        bool(sep and rest and section in {"labs", "generations", "results"}),
        f"unknown section in path {path!r}",
    )
    return "lab" if section == "labs" else "results"


@contextmanager
def directory(path: Path, create: bool = False):
    """Walk from / without following even intermediate symlinks."""
    require(path.is_absolute() and ".." not in path.parts, "unsafe local path")
    flags = os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW
    fd = os.open("/", flags)
    try:
        for part in path.parts[1:]:
            if create:
                try:
                    os.mkdir(part, 0o700, dir_fd=fd)
                    sync(fd)
                except FileExistsError:
                    pass
            before = os.stat(part, dir_fd=fd, follow_symlinks=False)
            require(stat.S_ISDIR(before.st_mode), f"unsafe directory {part}")
            child = os.open(part, flags, dir_fd=fd)
            os.close(fd)
            fd = child
            require(os.path.samestat(os.fstat(fd), before), "directory changed")
        yield fd
    finally:
        os.close(fd)


def mkdir(path: Path) -> None:
    with directory(path, True):
        pass


def exists(path: Path) -> bool:
    try:
        with directory(path.parent) as fd:
            found = os.stat(path.name, dir_fd=fd, follow_symlinks=False)
            require(not stat.S_ISLNK(found.st_mode), f"symlink at {path}")
        return True
    except FileNotFoundError:
        return False


def regular(path: Path, flags: int = os.O_RDONLY):
    with directory(path.parent) as fd:
        leaf = os.open(
            path.name, flags | os.O_NOFOLLOW | os.O_NONBLOCK, 0o600, dir_fd=fd
        )
        try:
            info = os.fstat(leaf)
            require(
                stat.S_ISREG(info.st_mode) and info.st_nlink == 1, f"unsafe file {path}"
            )
            require(
                os.path.samestat(
                    info, os.stat(path.name, dir_fd=fd, follow_symlinks=False)
                ),
                f"replaced {path}",
            )
            return os.fdopen(leaf, "ab" if flags & os.O_WRONLY else "rb")
        except BaseException:
            os.close(leaf)
            raise


def lock(path: Path, mode: int):
    handle = regular(path)
    try:
        fcntl.flock(handle, mode)
        require(
            os.path.samestat(os.fstat(handle.fileno()), path.lstat()), "lock replaced"
        )
        return handle
    except BaseException:
        handle.close()
        raise


def read(path: Path, expected: str | None = None) -> bytes:
    with regular(path) as source:
        data = source.read()
    require(expected is None or sha(data) == expected, f"SHA-256 mismatch {path.name}")
    return data


def load(path: Path):
    return decode(read(path))


def check(path: Path, expected: str, size: int | None = None) -> None:
    with regular(path) as source:
        require(
            size is None or os.fstat(source.fileno()).st_size == size,
            f"size mismatch {path}",
        )
        require(
            hashlib.file_digest(source, "sha256").hexdigest() == expected,
            f"SHA-256 mismatch {path}",
        )


def remove(path: Path, *, prune_to: Path | None = None) -> None:
    with directory(path.parent) as fd:
        os.unlink(path.name, dir_fd=fd)
        sync(fd)
    if prune_to is not None:
        require(prune_to in path.parents, "invalid prune root")
        for ancestor in path.parents:
            if ancestor == prune_to:
                break
            with directory(ancestor.parent) as fd:
                try:
                    os.rmdir(ancestor.name, dir_fd=fd)
                except OSError as error:
                    if error.errno in {errno.ENOTEMPTY, errno.EEXIST}:
                        break
                    raise
                sync(fd)


@contextmanager
def atomic(path: Path, mode: int = 0o600):
    with directory(path.parent, True) as parent:
        name = ".genome-temp-" + uuid.uuid4().hex
        fd = os.open(
            name,
            os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW,
            0o600,
            dir_fd=parent,
        )
        try:
            with os.fdopen(fd, "wb") as output:
                yield output
                output.flush()
                os.fchmod(fd, mode)
                sync(fd)
            if exists(path):
                with regular(path):
                    pass
            os.replace(name, path.name, src_dir_fd=parent, dst_dir_fd=parent)
            sync(parent)
        except BaseException:
            try:
                os.unlink(name, dir_fd=parent)
            except FileNotFoundError:
                pass
            raise


def put(path: Path, data: bytes, mode: int = 0o600) -> None:
    with atomic(path, mode) as output:
        output.write(data)


@contextmanager
def staged_put(path: Path, data: bytes, mode: int = 0o600):
    """Write and fsync replacement bytes to a temp file, renaming only when committed."""
    with directory(path.parent, True) as parent:
        name = ".genome-temp-" + uuid.uuid4().hex
        fd = os.open(
            name,
            os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW,
            0o600,
            dir_fd=parent,
        )
        committed = False
        try:
            with os.fdopen(fd, "wb") as output:
                output.write(data)
                output.flush()
                os.fchmod(fd, mode)
                sync(fd)
            if exists(path):
                with regular(path):
                    pass

            def commit():
                nonlocal committed
                os.replace(name, path.name, src_dir_fd=parent, dst_dir_fd=parent)
                committed = True
                sync(parent)

            yield commit
        finally:
            if not committed:
                try:
                    os.unlink(name, dir_fd=parent)
                except FileNotFoundError:
                    pass


def is_owned_temp_dir(parent_fd: int, name: str) -> bool:
    """True only for a non-symlink dir matching TEMP_DIR_NAME with our regular ownership marker."""
    if not TEMP_DIR_NAME.fullmatch(name):
        return False
    try:
        info = os.stat(name, dir_fd=parent_fd, follow_symlinks=False)
        if not stat.S_ISDIR(info.st_mode):
            return False
        dir_fd = os.open(
            name, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW, dir_fd=parent_fd
        )
    except OSError:
        return False
    try:
        try:
            marker_fd = os.open(
                TEMP_MARKER,
                os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK,
                dir_fd=dir_fd,
            )
        except OSError:
            return False
        try:
            st = os.fstat(marker_fd)
            if (
                not stat.S_ISREG(st.st_mode)
                or st.st_nlink != 1
                or st.st_size != len(TEMP_MARKER_BYTES)
            ):
                return False
            return os.read(marker_fd, len(TEMP_MARKER_BYTES) + 1) == TEMP_MARKER_BYTES
        finally:
            os.close(marker_fd)
    finally:
        os.close(dir_fd)


def is_owned_temp_path(path: Path) -> bool:
    """Path wrapper for is_owned_temp_dir without following symlinks."""
    if not TEMP_DIR_NAME.fullmatch(path.name):
        return False
    try:
        with directory(path.parent) as parent_fd:
            return is_owned_temp_dir(parent_fd, path.name)
    except (OSError, Refused):
        return False


def copy(source: Path, target: Path, expected: str, mode: int = 0o400, *, sha1: str | None = None) -> None:
    with regular(source) as src, atomic(target, mode) as out:
        h = hashlib.sha256()
        transport = hashlib.sha1(usedforsecurity=False) if sha1 else None
        while chunk := src.read(1024 * 1024):
            out.write(chunk)
            h.update(chunk)
            if transport:
                transport.update(chunk)
        if h.hexdigest() != expected:
            raise Corrupt(f"SHA-256 mismatch {source.name}")
        if transport and transport.hexdigest() != sha1:
            raise Corrupt(f"SHA-1 mismatch {source.name}")


def children(folder: Path):
    """Ignore Finder metadata only when it is a regular file."""
    with directory(folder) as fd:
        for name in os.listdir(fd):
            item = os.stat(name, dir_fd=fd, follow_symlinks=False)
            if name != ".DS_Store" or not stat.S_ISREG(item.st_mode):
                yield folder / name


def members(path: Path) -> set[str]:
    def walk(folder: Path):
        with directory(folder) as fd:
            for name in os.listdir(fd):
                item = os.stat(name, dir_fd=fd, follow_symlinks=False)
                if stat.S_ISDIR(item.st_mode):
                    yield from walk(folder / name)
                else:
                    require(stat.S_ISREG(item.st_mode), f"unsafe file {name}")
                    if name != ".DS_Store":
                        yield (folder / name).relative_to(path).as_posix()

    return set(walk(path))
