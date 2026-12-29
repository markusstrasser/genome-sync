"""Local POSIX primitives shared by the writer and leased readers."""

from __future__ import annotations

import errno
import fcntl
import hashlib
import json
import os
import re
import shutil
import stat
import sys
import unicodedata
import uuid
from contextlib import contextmanager
from datetime import datetime
from pathlib import Path

SELECTOR = ".genome-manifest.json"
HISTORY = ".genome-withdrawals.json"
# This directory owns the withdrawal journal and locks across delivery formats.
BASE = ".genome-state"
DB = "genome.duckdb"
GUIDE = "START_HERE.md"
SCHEMA = 8
REPORT = "results/donor_report.txt"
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
TEMP_DIR_NAME = re.compile(r"\.genome-download-tmp\.[A-Za-z0-9_-]{6,}")
LEGACY_TEMP_DIR_NAME = re.compile(r"\.genome-download-tmp\.[A-Za-z0-9]{6}")
TEMP_MARKER = ".genome-sync-temp"
TEMP_MARKER_BYTES = b"genome-sync-temp/v1\n"
PRIVATE = {
    BASE,
    HISTORY,
    SELECTOR,
    "_retained",
    GUIDE.casefold(),
    ".ds_store",
    "current",
    ".lock",
    ".visibility",
    "withdrawals.journal.jsonl",
    "withdrawals.pending.json",
    "generation.json",
    "withdrawals.json",
    "generations",
    "install.json",
    ".reader.lock",
}


class Refused(RuntimeError):
    pass


class SnapshotStaleWithdrawn(Refused):
    pass


class Corrupt(Refused):
    """A regular file no longer has its recorded content."""


def sync(fd):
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


def require(ok, message):
    if not ok:
        raise Refused(message)


def encode(obj, *, wire=False):
    return json.dumps(
        obj,
        ensure_ascii=not wire,
        sort_keys=True,
        allow_nan=False,
        separators=(",", ":"),
    ).encode()


def sha(data):
    return hashlib.sha256(data).hexdigest()


def digest(obj):
    return sha(encode(obj))


def decode(data):
    def unique(items):
        obj = dict(items)
        require(len(items) == len(obj), "duplicate JSON key")
        return obj

    try:
        obj = json.loads(data, object_pairs_hook=unique)
        encode(obj, wire=True)  # reject nonfinite numbers and lone surrogates
        return obj
    except (UnicodeError, ValueError) as exc:
        raise Refused("invalid JSON") from exc


def fields(obj, keys):
    require(
        isinstance(obj, dict) and set(obj) == set(keys.split()),
        f"expected fields {keys}",
    )


def integer(n, minimum=0):
    require(type(n) is int and n >= minimum, "invalid integer")
    return n


def hexdigest(text, length=64):
    require(
        isinstance(text, str) and re.fullmatch(f"[0-9a-f]{{{length}}}", text),
        "invalid hex digest",
    )
    return text


def instant(text):
    require(isinstance(text, str), "invalid timestamp")
    try:
        value = datetime.fromisoformat(text)
    except ValueError as exc:
        raise Refused("invalid timestamp") from exc
    require(value.utcoffset() is not None, "naive timestamp")
    return value


def segment(value):
    require(
        isinstance(value, str)
        and re.fullmatch(r"[A-Za-z0-9._-]+", value)
        and value not in (".", ".."),
        "noncanonical identifier",
    )
    return value


def canonical(path, *, bound=True, selected=True):
    require(
        isinstance(path, str)
        and (not selected or path.isprintable())
        and "\\" not in path
        and (not bound or not set(path) & set("*?[]{}"))
        and all(part and part not in (".", "..") for part in path.split("/")),
        f"noncanonical path {path!r}",
    )
    return path


def alias(name):
    return unicodedata.normalize("NFD", name).casefold()


def remote_path(path, *, bound=True, suffix=False, selected=True):
    parts = canonical(path, bound=bound, selected=selected).split("/")
    # Native signed sidecars have the same basenames as client state. Only
    # exact leaves inside the verified inner inventory may take those names.
    native = parts if suffix else parts[2:] if parts[0] == "results" else []
    sidecar = native in (["v6", GUIDE], ["v6", "withdrawals.journal.jsonl"])
    for index, part in enumerate(parts):
        if sidecar and index == len(parts) - 1:
            continue
        if not bound and (index or suffix):
            continue
        require(
            alias(part) not in PRIVATE and not alias(part).startswith(".genome-"),
            f"reserved client path {path}",
        )
    return path


def section_of(path):
    section, sep, rest = path.partition("/")
    require(sep and rest and section in {"labs", "results", "sources"}, f"unknown section in path {path!r}")
    return "lab" if section == "labs" else "results"


def source_path(logical_path, logical_sha256):
    """A shared object name binds the decoded bytes across every installation."""
    parts = remote_path(logical_path, suffix=True).split("/")
    digest = hexdigest(logical_sha256)
    require(
        parts == ["sources", "papers", digest + ".pdf"]
        or len(parts) == 4 and parts[:3] == ["sources", "documents", digest],
        "invalid source path or digest",
    )
    return logical_path


def distinct(paths, *, bound=True):
    seen = {}
    for path in paths:
        prefix = ""
        for part in canonical(path, bound=bound).split("/"):
            prefix += "/" + part
            require(
                seen.setdefault(alias(prefix), prefix) == prefix, f"case alias {path}"
            )


@contextmanager
def directory(path: Path, create=False):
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


def mkdir(path):
    with directory(path, True):
        pass


def exists(path):
    try:
        with directory(path.parent) as fd:
            found = os.stat(path.name, dir_fd=fd, follow_symlinks=False)
            require(not stat.S_ISLNK(found.st_mode), f"symlink at {path}")
        return True
    except FileNotFoundError:
        return False


def regular(path, flags=os.O_RDONLY):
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


def lock(path, mode):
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


def read(path, expected=None):
    with regular(path) as source:
        data = source.read()
    require(expected is None or sha(data) == expected, f"SHA-256 mismatch {path.name}")
    return data


def load(path):
    return decode(read(path))


def check(path, expected, size=None):
    with regular(path) as source:
        require(
            size is None or os.fstat(source.fileno()).st_size == size,
            f"size mismatch {path}",
        )
        require(
            hashlib.file_digest(source, "sha256").hexdigest() == expected,
            f"SHA-256 mismatch {path}",
        )


def remove(path, *, prune_to=None):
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
def atomic(path, mode=0o600):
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


def put(path, data, mode=0o600):
    with atomic(path, mode) as output:
        output.write(data)


@contextmanager
def staged_put(path, data, mode=0o600):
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


def is_legacy_temp_path(path: Path) -> bool:
    """True only for a non-symlink dir matching the legacy 6-alnum mktemp shape."""
    if not LEGACY_TEMP_DIR_NAME.fullmatch(path.name):
        return False
    try:
        with directory(path.parent) as parent_fd:
            info = os.stat(path.name, dir_fd=parent_fd, follow_symlinks=False)
            return stat.S_ISDIR(info.st_mode)
    except (OSError, Refused):
        return False


def copy(source, target, expected, mode=0o400, *, sha1=None):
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


def _clone(fd, parent, name):
    if sys.platform != "darwin":
        return False
    import ctypes

    # Darwin clonefile(2). Use the open source descriptor, never reopen its path.
    clone = ctypes.CDLL(None, use_errno=True).fclonefileat
    clone.argtypes = (ctypes.c_int, ctypes.c_int, ctypes.c_char_p, ctypes.c_uint32)
    if clone(fd, parent, os.fsencode(name), 0x0002) == 0:  # CLONE_NOOWNERCOPY
        return True
    error = ctypes.get_errno()
    if error in (errno.EXDEV, errno.ENOTSUP, errno.EOPNOTSUPP):
        return False
    raise OSError(error, os.strerror(error))


def private_copy(source, target, expected):
    """One disposable reader snapshot in a fresh, private temporary directory."""
    with regular(source) as src, directory(target.parent) as parent:
        # A clone owns a separate inode. Neither path needs a durability barrier.
        output = None
        if not _clone(src.fileno(), parent, target.name):
            output = regular(target, os.O_CREAT | os.O_EXCL | os.O_WRONLY)
        try:
            if output is not None:
                with output:
                    shutil.copyfileobj(src, output, 1 << 20)
            # Hash exactly the private file that DuckDB or tabix will read.
            with regular(target) as captured:
                os.fchmod(captured.fileno(), 0o400)
                if hashlib.file_digest(captured, "sha256").hexdigest() != expected:
                    raise Corrupt(f"SHA-256 mismatch {source.name}")
        except BaseException:
            os.unlink(target.name, dir_fd=parent)
            raise


def children(folder):
    """Ignore Finder metadata only when it is a regular file."""
    with directory(folder) as fd:
        for name in os.listdir(fd):
            item = os.stat(name, dir_fd=fd, follow_symlinks=False)
            if name != ".DS_Store" or not stat.S_ISREG(item.st_mode):
                yield folder / name


def members(path):
    def walk(folder):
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
