"""Shell handoff: atomic lab replacement, SIGKILL rollback recovery, and temp-dir sweeping."""

from __future__ import annotations

import hashlib
import os
import shutil
import signal
import stat
import sys
import threading
from contextlib import contextmanager
from pathlib import Path
from typing import Any

from . import store
from .storage import (
    GENERATIONS_DIR,
    Corrupt,
    Refused,
    canonical,
    copy,
    directory,
    encode,
    exists,
    is_owned_temp_dir,
    load,
    put,
    read,
    regular,
    remove,
    require,
    sha,
    sync,
)

ROLLBACK_MARKER = ".genome-rollback-keep"
ROLLBACK_SCHEMA = "genome-sync-rollback/v1"

_TERMINATION_SIGNALS = tuple(
    sig for sig in (signal.SIGTERM, getattr(signal, "SIGHUP", None)) if sig is not None
)


@contextmanager
def _trap_termination():
    """Map SIGTERM and SIGHUP to SystemExit so Python rollback handlers execute."""
    if threading.current_thread() is not threading.main_thread():
        yield
        return

    def _handle(signum, _frame):
        raise SystemExit(128 + signum)

    previous = {}
    for sig in _TERMINATION_SIGNALS:
        if signal.getsignal(sig) == signal.SIG_IGN:
            continue
        previous[sig] = signal.signal(sig, _handle)
    try:
        yield
    finally:
        for sig, handler in previous.items():
            signal.signal(sig, handler)


@contextmanager
def _defer_signals():
    """Keep rollback restoration running to completion if another signal arrives."""
    if threading.current_thread() is not threading.main_thread():
        yield
        return
    signals = (*_TERMINATION_SIGNALS, signal.SIGINT)
    previous = {sig: signal.signal(sig, signal.SIG_IGN) for sig in signals}
    try:
        yield
    finally:
        for sig, handler in previous.items():
            signal.signal(sig, handler)


def _has_old_backups(folder: Path) -> bool:
    """Return True if folder (or any subdirectory, without following symlinks) holds *.old files."""

    def walk(dir_fd: int) -> bool:
        for entry in os.listdir(dir_fd):
            st = os.stat(entry, dir_fd=dir_fd, follow_symlinks=False)
            if stat.S_ISDIR(st.st_mode):
                child = os.open(
                    entry, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW, dir_fd=dir_fd
                )
                try:
                    if walk(child):
                        return True
                finally:
                    os.close(child)
            elif entry.endswith(".old"):
                return True
        return False

    try:
        with directory(folder) as fd:
            return walk(fd)
    except (OSError, Refused):
        return True  # Fail safe: preserve directory if unreadable.


def _state_digest(root: Path) -> str | None:
    p = store.state_path(root)
    return sha(read(p)) if exists(p) else None


def _recover_temp_rollback(root: Path, temp_dir: Path) -> bool:
    """Recover any interrupted lab replacement in temp_dir. Return True only if safe to sweep."""
    marker = temp_dir / ROLLBACK_MARKER
    has_marker = exists(marker)
    has_old = _has_old_backups(temp_dir)
    if not has_marker and not has_old:
        return True
    if not has_marker:
        print(
            f"genome-sync: warning: preserving {temp_dir.name} with unresolved .old backups",
            file=sys.stderr,
        )
        return False
    try:
        meta = load(marker)
        require(
            isinstance(meta, dict)
            and meta.get("schema") == ROLLBACK_SCHEMA
            and isinstance(meta.get("entries"), list),
            "invalid rollback marker",
        )
        prior_sha = meta.get("prior_state_sha256")
        require(prior_sha is None or isinstance(prior_sha, str), "invalid prior state digest")
        current_sha = _state_digest(root)
    except Exception as exc:  # noqa: BLE001 — fail safe: preserve unresolved rollback dir.
        print(
            f"genome-sync: warning: could not inspect rollback state in {temp_dir.name}: {exc}",
            file=sys.stderr,
        )
        return False

    if current_sha == prior_sha:
        all_ok = True
        for item in reversed(meta["entries"]):
            try:
                require(isinstance(item, dict), "invalid rollback entry")
                rel = canonical(item["rel"], bound=False)
                require(rel.startswith("labs/"), "invalid rollback entry path")
                target = root / rel
                if item.get("created") is True:
                    if exists(target):
                        staged_name = item.get("staged")
                        if (
                            isinstance(staged_name, str)
                            and staged_name
                            and "/" not in staged_name
                            and staged_name not in (".", "..")
                        ):
                            with directory(target.parent) as fd, directory(temp_dir) as staged_fd:
                                os.replace(target.name, staged_name, src_dir_fd=fd, dst_dir_fd=staged_fd)
                                sync(staged_fd)
                                sync(fd)
                            store._prune_empty_parents(target, root)
                        else:
                            remove(target, prune_to=root)
                    continue
                backup_name = item["backup"]
                require(
                    isinstance(backup_name, str)
                    and "/" not in backup_name
                    and backup_name.endswith(".old")
                    and backup_name not in (".", ".."),
                    "invalid rollback entry path",
                )
                old = temp_dir / backup_name
                if not exists(old):
                    continue
                with directory(target.parent) as fd, directory(temp_dir) as backup_fd:
                    os.replace(old.name, target.name, src_dir_fd=backup_fd, dst_dir_fd=fd)
                    sync(fd)
                    sync(backup_fd)
            except Exception as exc:  # noqa: BLE001 — preserve dir on any restore error.
                all_ok = False
                print(
                    f"genome-sync: warning: rollback recovery failed in {temp_dir.name}: {exc}",
                    file=sys.stderr,
                )
        if not all_ok or _has_old_backups(temp_dir):
            return False
    else:
        tracked_backups = {
            item["backup"]
            for item in meta["entries"]
            if isinstance(item, dict) and isinstance(item.get("backup"), str)
        }
        try:
            with directory(temp_dir) as backup_fd:
                for entry in os.listdir(backup_fd):
                    if entry.endswith(".old") and entry not in tracked_backups:
                        print(
                            f"genome-sync: warning: preserving {temp_dir.name} with untracked .old backups",
                            file=sys.stderr,
                        )
                        return False
            for backup_name in tracked_backups:
                if "/" in backup_name or not backup_name.endswith(".old"):
                    continue
                old = temp_dir / backup_name
                if exists(old):
                    remove(old)
        except Exception as exc:  # noqa: BLE001 — fail safe.
            print(
                f"genome-sync: warning: preserving {temp_dir.name}: {exc}",
                file=sys.stderr,
            )
            return False
        if _has_old_backups(temp_dir):
            return False

    try:
        remove(marker)
    except Exception:  # noqa: BLE001
        return False
    return True


def sweep_temp_dirs(root: Path, *, require_rollback_recovery: bool = False) -> bool:
    """Recover interrupted lab replacements and sweep safe client-owned temp/staging dirs."""
    removed = False
    with directory(root) as fd:
        try:
            for name in sorted(os.listdir(fd)):
                if not is_owned_temp_dir(fd, name):
                    continue
                temp_dir = root / name
                had_rollback_marker = exists(temp_dir / ROLLBACK_MARKER)
                if not _recover_temp_rollback(root, temp_dir):
                    if require_rollback_recovery and had_rollback_marker:
                        raise Refused(
                            f"unresolved lab rollback in {name}; resolve before updating state"
                        )
                    continue
                shutil.rmtree(name, dir_fd=fd)
                removed = True
        finally:
            if removed:
                sync(fd)

    # Recover any interrupted new-lab rollback marker in `.genome-sync/staged-labs/` (keeping verified staged blobs!).
    staged_labs = root / store.STATE_DIR / "staged-labs"
    if staged_labs.is_dir() and not staged_labs.is_symlink() and exists(staged_labs / ROLLBACK_MARKER):
        if not _recover_temp_rollback(root, staged_labs):
            if require_rollback_recovery:
                raise Refused("unresolved lab rollback in staged-labs; resolve before updating state")
        else:
            removed = True

    # Also sweep orphaned `.staging-*`, `.install-*`, or `.damaged-*` dirs inside `generations/` (even if 0o555!).
    gens_root = root / GENERATIONS_DIR
    if gens_root.is_dir() and not gens_root.is_symlink():
        with directory(gens_root) as gfd:
            names = sorted(os.listdir(gfd))
            for name in names:
                if name.startswith((".staging-", ".install-", ".damaged-")):
                    st = os.stat(name, dir_fd=gfd, follow_symlinks=False)
                    if stat.S_ISDIR(st.st_mode):
                        store._remove_readonly_tree(gens_root / name)
                        removed = True
            if removed:
                sync(gfd)
    return removed


def reuse_files(root: Path, work: Path) -> None:
    """Copy a batch of reusable local files before starting the B2 worker queue."""
    queue = work / "todo.tsv"
    remaining = []
    for line in queue.read_text(encoding="utf-8").splitlines():
        action, remote, _, _, _, rel, codec, _, digest, source = line.split("\t")
        if action != "reused-local" or not rel.startswith("generations/"):
            remaining.append(line)
            continue
        require(not exists(root / rel), "staging destination already exists")
        if codec == "zstd":
            remote = "unverified"
        try:
            copy(
                root / source,
                root / rel,
                digest,
                sha1=None if remote == "unverified" else remote,
            )
        except (FileNotFoundError, Corrupt) as error:
            raise Corrupt("Local copy changed. Run genome-sync again for a new estimate.") from error
    queue.write_text("".join(line + "\n" for line in remaining), encoding="utf-8")


@contextmanager
def replacing(root: Path, work: Path, *, retain_replaced: bool = False):
    """Atomically swap checked lab files; roll back unless `.genome-sync/state.json` advanced.

    When `retain_replaced` is True, copy each replaced original/damaged lab file into
    `_retained/<rel>` before unlinking its `.old` backup and yield a dict of retained metadata.
    """
    queue = work / "replacements.tsv"
    rows = [line.split("\t") for line in queue.read_text(encoding="utf-8").splitlines()] if queue.exists() else []
    retained_out: dict[str, dict[str, Any]] = {}
    if not rows:
        with _trap_termination():
            yield retained_out
        return

    prior_state = store.load_local_state(root)
    prior_owned_labs = dict(prior_state.get("owned_labs", {})) if prior_state else {}
    prior_state_sha = _state_digest(root)
    staged_labs_dir = (root / store.STATE_DIR / "staged-labs").resolve()
    planned = []
    backup_groups: dict[Path, list[dict[str, Any]]] = {}
    for rel, temporary_text in rows:
        require(rel.startswith("labs/"), "only lab files are replaced")
        canonical(rel, bound=False)
        target, temporary = root / rel, Path(temporary_text)
        is_new = not exists(target)
        old = temporary.with_name(temporary.name + ".old")
        require(not exists(old), "backup path already exists")
        staged_back = (
            temporary if (is_new and temporary.parent.resolve() == staged_labs_dir) else None
        )
        planned.append((rel, target, temporary, old, is_new, staged_back))
        if is_new:
            entry: dict[str, Any] = {"rel": rel, "created": True}
            if staged_back is not None:
                entry["staged"] = staged_back.name
        else:
            entry = {"rel": rel, "backup": old.name}
        backup_groups.setdefault(old.parent, []).append(entry)

    for backup_dir, entries in backup_groups.items():
        put(
            backup_dir / ROLLBACK_MARKER,
            encode({
                "schema": ROLLBACK_SCHEMA,
                "prior_state_sha256": prior_state_sha,
                "entries": entries,
            }),
        )

    kept: list[tuple[str, Path | None, Path, Path | None]] = []
    with _trap_termination():
        try:
            for rel, target, temporary, old, is_new, staged_back in planned:
                with directory(target.parent, create=is_new) as fd, directory(old.parent) as backup_fd:
                    if is_new:
                        kept.append((rel, None, target, staged_back))
                        os.replace(temporary.name, target.name, src_dir_fd=backup_fd, dst_dir_fd=fd)
                        sync(fd)
                        sync(backup_fd)
                    else:
                        kept.append((rel, old, target, None))
                        os.replace(target.name, old.name, src_dir_fd=fd, dst_dir_fd=backup_fd)
                        sync(backup_fd)
                        os.replace(temporary.name, target.name, src_dir_fd=backup_fd, dst_dir_fd=fd)
                        sync(fd)
                        sync(backup_fd)
            if retain_replaced:
                prior_retained = dict(prior_state.get("retained_labs", {})) if prior_state else {}
                for rel, old, _, _ in kept:
                    if old is not None and exists(old):
                        with regular(old) as src:
                            observed_sha = hashlib.file_digest(src, "sha256").hexdigest()
                            observed_size = os.fstat(src.fileno()).st_size
                        retained_rel = store._retained_slot(
                            root, rel, observed_sha, {**prior_retained, **retained_out}
                        )
                        copy(old, root / retained_rel, observed_sha, mode=0o400)
                        expected_sha = prior_owned_labs.get(rel, {}).get("sha256", observed_sha)
                        retained_out[retained_rel] = {
                            "original_path": rel,
                            "expected_sha256": expected_sha,
                            "observed_sha256": observed_sha,
                            "bytes": observed_size,
                            "damaged": observed_sha != expected_sha,
                        }
            yield retained_out
        except BaseException:
            with _defer_signals():
                try:
                    unchanged = _state_digest(root) == prior_state_sha
                except Exception:  # noqa: BLE001
                    unchanged = True
                if unchanged:
                    for _rel, old, target, staged_back in reversed(kept):
                        if old is None:
                            if exists(target):
                                if staged_back is not None:
                                    with directory(target.parent) as fd, directory(staged_back.parent) as staged_fd:
                                        os.replace(target.name, staged_back.name, src_dir_fd=fd, dst_dir_fd=staged_fd)
                                        sync(staged_fd)
                                        sync(fd)
                                    store._prune_empty_parents(target, root)
                                else:
                                    remove(target, prune_to=root)
                        elif exists(old):
                            with directory(target.parent) as fd, directory(old.parent) as backup_fd:
                                os.replace(old.name, target.name, src_dir_fd=backup_fd, dst_dir_fd=fd)
                                sync(fd)
                                sync(backup_fd)
                else:
                    for _rel, old, _, _ in kept:
                        if old is not None and exists(old):
                            remove(old)
                for backup_dir in backup_groups:
                    if not _has_old_backups(backup_dir):
                        marker = backup_dir / ROLLBACK_MARKER
                        if exists(marker):
                            remove(marker)
            raise
        else:
            with _defer_signals():
                for _rel, old, _, _ in kept:
                    if old is not None and exists(old):
                        remove(old)
                for backup_dir in backup_groups:
                    marker = backup_dir / ROLLBACK_MARKER
                    if exists(marker):
                        remove(marker)
