"""Atomic replacement of original lab files, with recovery after an interruption."""

from __future__ import annotations

import hashlib
import signal
import threading
from contextlib import contextmanager
from pathlib import Path
from typing import Any

from . import store
from .storage import (
    GENERATIONS_DIR,
    STATE_DIR,
    canonical,
    copy,
    encode,
    exists,
    load,
    prune_empty_parents,
    put,
    read,
    remove,
    remove_tree,
    rename,
    require,
    sha,
)

ROLLBACK_MARKER = "rollback.json"
ROLLBACK_SCHEMA = "genome-sync-rollback/v2"
DOWNLOAD_PREFIX = "download-"

# A closed terminal sends SIGHUP on POSIX and SIGBREAK on Windows.
_TERMINATION_SIGNALS = tuple(
    getattr(signal, name) for name in ("SIGTERM", "SIGHUP", "SIGBREAK") if hasattr(signal, name)
)


@contextmanager
def _signals(handler, *signals):
    """Install one handler for a while. Only the main thread may do that."""
    if threading.current_thread() is not threading.main_thread():
        yield
        return
    previous = {sig: signal.getsignal(sig) for sig in signals}
    for sig, before in previous.items():
        if before != signal.SIG_IGN:
            signal.signal(sig, handler)
    try:
        yield
    finally:
        for sig, before in previous.items():
            signal.signal(sig, before)


def trap_termination():
    """Turn a termination signal into SystemExit, so that cleanup and rollback run."""

    def stop(signum, _frame):
        raise SystemExit(128 + signum)

    return _signals(stop, *_TERMINATION_SIGNALS)


def staged_labs(root: Path) -> Path:
    """Verified lab files that wait for installation. They survive an interrupted sync."""
    return root / STATE_DIR / "staged-labs"


def _state_digest(root: Path) -> str | None:
    path = store.state_path(root)
    return sha(read(path)) if exists(path) else None


def _settle(root: Path, *, committed: bool) -> None:
    """Drop the backups of a committed replacement, or put every file back where it was."""
    staged = staged_labs(root)
    marker = staged / ROLLBACK_MARKER
    meta = load(marker)
    require(
        isinstance(meta, dict)
        and meta.get("schema") == ROLLBACK_SCHEMA
        and isinstance(meta.get("entries"), list),
        f"unreadable lab rollback record {marker}",
    )
    for entry in reversed(meta["entries"]):
        rel, name = canonical(entry["rel"], bound=False), canonical(entry["staged"])
        require(rel.startswith("labs/") and "/" not in name, f"invalid lab rollback record {marker}")
        target, waiting, backup = root / rel, staged / name, staged / f"{name}.old"
        if committed:
            if exists(backup):
                remove(backup)
            continue
        if exists(target) and not exists(waiting) and (exists(backup) or not entry["replaced"]):
            rename(target, waiting)
        if exists(backup):
            rename(backup, target)
        elif not entry["replaced"]:
            prune_empty_parents(target, root)
    remove(marker)


def recover(root: Path) -> bool:
    """Finish an interrupted lab replacement. It compares `state.json`, so run it before any change to that."""
    recovered = False
    staged = staged_labs(root)
    marker = staged / ROLLBACK_MARKER
    if exists(marker):
        record = load(marker)
        require(isinstance(record, dict), f"unreadable lab rollback record {marker}")
        _settle(root, committed=_state_digest(root) != record.get("prior_state_sha256"))
        recovered = True
    require(not list(staged.glob("*.old")), f"unresolved lab backups in {staged}; move them away and sync again")
    return recovered


def sweep(root: Path, *, keep: Path | None = None) -> bool:
    """Recover, then delete partial downloads except `keep`. Needs the sync lock."""
    recovered = recover(root)
    leftovers = [
        *(root / STATE_DIR).glob(f"{DOWNLOAD_PREFIX}*"),
        *(root / GENERATIONS_DIR).glob(".staging-*"),
        *(root / GENERATIONS_DIR).glob(".install-*"),
        *(root / GENERATIONS_DIR).glob(".damaged-*"),
    ]
    leftovers = [path for path in leftovers if path != keep]
    for leftover in leftovers:
        remove_tree(leftover)
    return recovered or bool(leftovers)


def _retain(root: Path, rel: str, state: dict[str, Any], retained: dict[str, dict[str, Any]]) -> None:
    """Copy a live lab file that is about to be replaced to `_retained/`."""
    live = root / rel
    with live.open("rb") as source:
        observed = hashlib.file_digest(source, "sha256").hexdigest()
    slot = store.retained_slot(root, rel, observed, {**state.get("retained_labs", {}), **retained})
    copy(live, root / slot, observed)
    expected = state.get("owned_labs", {}).get(rel, {}).get("sha256", observed)
    retained[slot] = {
        "original_path": rel,
        "expected_sha256": expected,
        "observed_sha256": observed,
        "bytes": live.stat().st_size,
        "damaged": observed != expected,
    }


@contextmanager
def replacing(root: Path, moves: list[tuple[str, Path]], *, retain_replaced: bool = False):
    """Install staged lab files, and put everything back unless the body commits `state.json`.

    Yields the `state.json` records of the copies that `retain_replaced` made in `_retained/`.
    """
    retained: dict[str, dict[str, Any]] = {}
    if not moves:
        yield retained
        return

    staged = staged_labs(root)
    entries = []
    for rel, waiting in moves:
        require(canonical(rel, bound=False).startswith("labs/"), "only lab files are replaced")
        require(waiting.parent == staged, "lab file is not staged")
        entries.append({"rel": rel, "staged": waiting.name, "replaced": exists(root / rel)})
    if retain_replaced:
        state = store.load_local_state(root) or {}
        for entry in entries:
            if entry["replaced"]:
                _retain(root, entry["rel"], state, retained)

    prior = _state_digest(root)
    put(
        staged / ROLLBACK_MARKER,
        encode({"schema": ROLLBACK_SCHEMA, "prior_state_sha256": prior, "entries": entries}),
    )
    try:
        for entry in entries:
            target, waiting = root / entry["rel"], staged / entry["staged"]
            if entry["replaced"]:
                rename(target, staged / f"{entry['staged']}.old")
            rename(waiting, target)
        yield retained
    except BaseException:
        with _signals(signal.SIG_IGN, *_TERMINATION_SIGNALS, signal.SIGINT):
            _settle(root, committed=_state_digest(root) != prior)
        raise
    with _signals(signal.SIG_IGN, *_TERMINATION_SIGNALS, signal.SIGINT):
        _settle(root, committed=True)
