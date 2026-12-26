"""Shell handoff. Bash holds the payload writer lock on FD 7 after capture."""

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

from . import updates
from .controls import ERRORS, initialize
from .journal import Journal
from .storage import (
    BASE,
    SELECTOR,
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


def reuse_bundles(root, work):
    """Copy a batch of reusable objects before starting the B2 worker queue."""
    queue = work / "todo.tsv"
    remaining = []
    with (work / "local-hashes.tsv").open("a", encoding="utf-8") as verified:
        for line in queue.read_text().splitlines():
            action, remote, _, _, _, rel, codec, size, digest, source = line.split("\t")
            if action != "reused-local" or not rel.startswith("results/"):
                remaining.append(line)
                continue
            require(not exists(root / rel), "immutable destination already exists")
            if codec == "zstd":
                remote = "unverified"
            try:
                copy(
                    root / source,
                    root / rel,
                    digest,
                    sha1=None if remote == "unverified" else remote,
                )
            except (FileNotFoundError, Corrupt):
                # Fall back to authenticated transport on failed local verification.
                remaining.append(
                    "new\t" + line.split("\t", 1)[1].rsplit("\t", 1)[0] + "\t"
                )
                continue
            proof = (
                "activated_plan_logical_sha256_verified"
                if codec == "zstd"
                else "activated_plan_sha256_verified"
            )
            print(rel, size, remote, digest, proof, sep="\t", file=verified)
    queue.write_text("".join(line + "\n" for line in remaining))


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
        prior_sha = meta.get("prior_selector_sha256")
        require(
            prior_sha is None or isinstance(prior_sha, str),
            "invalid prior selector digest",
        )
        current_sha = sha(read(root / SELECTOR)) if exists(root / SELECTOR) else None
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
                backup_name = item["backup"]
                require(
                    rel.startswith("labs/")
                    and isinstance(backup_name, str)
                    and "/" not in backup_name
                    and backup_name.endswith(".old")
                    and backup_name not in (".", ".."),
                    "invalid rollback entry path",
                )
                old = temp_dir / backup_name
                if not exists(old):
                    continue
                target = root / rel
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
    except Exception:  # noqa: BLE001 — leave temp dir if marker could not be removed.
        return False
    return True


def sweep_temp_dirs(root: Path, *, require_rollback_recovery: bool = False) -> bool:
    """Recover interrupted lab replacements and sweep safe client-owned temp dirs.

    Caller must hold the writer lock (`.genome-state/.lock`). When
    `require_rollback_recovery` is True (before rewriting the selector outside
    normal sync), refuse if any owned temp dir still has an unresolved
    `.genome-rollback-keep` marker so a selector digest change cannot cause a
    later sweep to discard pending `.old` backups.
    """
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
                            f"unresolved lab rollback in {name}; resolve before updating manifest"
                        )
                    continue
                shutil.rmtree(name, dir_fd=fd)
                removed = True
        finally:
            if removed:
                sync(fd)
    return removed


@contextmanager
def replacing(root, work, prior):
    """Swap in the checked lab files. Put the old ones back unless the new selector was published."""
    queue, kept = work / "replacements.tsv", []
    rows = [line.split("\t") for line in queue.read_text().splitlines()] if queue.exists() else []
    if not rows:
        with _trap_termination():
            yield
        return

    prior_selector_sha = sha(read(root / SELECTOR)) if exists(root / SELECTOR) else None
    planned = []
    backup_groups: dict[Path, list[dict[str, str]]] = {}
    for rel, temporary_text in rows:
        require(rel.startswith("labs/"), "only lab files are replaced")
        canonical(rel, bound=False)
        target, temporary = root / rel, Path(temporary_text)
        old = temporary.with_name(temporary.name + ".old")
        require(not exists(old), "backup path already exists")
        planned.append((target, temporary, old))
        backup_groups.setdefault(old.parent, []).append({"rel": rel, "backup": old.name})

    # Record durable rollback metadata before moving any live lab file, so even
    # SIGKILL prevents cleanup/sweep from destroying unresolved .old backups.
    for backup_dir, entries in backup_groups.items():
        put(
            backup_dir / ROLLBACK_MARKER,
            encode({
                "schema": ROLLBACK_SCHEMA,
                "prior_selector_sha256": prior_selector_sha,
                "entries": entries,
            }),
        )

    with _trap_termination():
        try:
            for target, temporary, old in planned:
                for path in (target, temporary):
                    with regular(path) as source:
                        sync(source.fileno())
                with directory(target.parent) as fd, directory(old.parent) as backup_fd:
                    kept.append((old, target))
                    os.replace(target.name, old.name, src_dir_fd=fd, dst_dir_fd=backup_fd)
                    sync(backup_fd)
                    os.replace(temporary.name, target.name, src_dir_fd=backup_fd, dst_dir_fd=fd)
                    sync(fd)
                    sync(backup_fd)
            yield
        except BaseException:
            with _defer_signals():
                selector_indeterminate = False
                try:
                    unchanged = (load(root / SELECTOR) if exists(root / SELECTOR) else {}) == prior
                except Exception as exc:  # noqa: BLE001 — fail-safe: attempt rollback if selector is unreadable.
                    print(f"genome-sync: could not read selector during rollback: {exc}", file=sys.stderr)
                    unchanged = True
                    selector_indeterminate = True
                failed_dirs: set[Path] = set()
                if unchanged:
                    for old, target in reversed(kept):
                        try:
                            if not exists(old):
                                continue
                            with directory(target.parent) as fd, directory(old.parent) as backup_fd:
                                os.replace(old.name, target.name, src_dir_fd=backup_fd, dst_dir_fd=fd)
                                sync(fd)
                                sync(backup_fd)
                        except Exception as exc:  # noqa: BLE001 — continue restoring remaining lab files.
                            failed_dirs.add(old.parent)
                            print(f"genome-sync: rollback failed for {target}: {exc}", file=sys.stderr)
                else:
                    for old, _ in kept:
                        if exists(old):
                            try:
                                remove(old)
                            except Exception as exc:  # noqa: BLE001 — shell cleanup can handle obsolete backups.
                                print(
                                    f"genome-sync: could not remove obsolete backup {old}: {exc}",
                                    file=sys.stderr,
                                )
                for backup_dir in backup_groups:
                    keep_dir = (
                        unchanged
                        and (
                            selector_indeterminate
                            or backup_dir in failed_dirs
                            or _has_old_backups(backup_dir)
                        )
                    )
                    if not keep_dir:
                        marker = backup_dir / ROLLBACK_MARKER
                        if exists(marker):
                            try:
                                remove(marker)
                            except Exception as exc:  # noqa: BLE001
                                print(
                                    f"genome-sync: could not clear rollback marker {marker}: {exc}",
                                    file=sys.stderr,
                                )
                    else:
                        print(
                            f"genome-sync: preserving rollback backups in {backup_dir}",
                            file=sys.stderr,
                        )
            raise
        else:
            with _defer_signals():
                for old, _ in kept:
                    if exists(old):
                        try:
                            remove(old)
                        except Exception as exc:  # noqa: BLE001 — leave obsolete backup for sweep/cleanup.
                            print(
                                f"genome-sync: could not remove obsolete backup {old}: {exc}",
                                file=sys.stderr,
                            )
                for backup_dir in backup_groups:
                    marker = backup_dir / ROLLBACK_MARKER
                    if exists(marker):
                        try:
                            remove(marker)
                        except Exception as exc:  # noqa: BLE001 — leave marker if unlink fails.
                            print(
                                f"genome-sync: could not clear rollback marker {marker}: {exc}",
                                file=sys.stderr,
                            )


def run(action, destination, donor, scratch, only, exclude, dry, prune, *args):
    root, work = Path(destination), Path(scratch)
    results = only in ("", "results") and exclude != "results"
    baseline = work / "prior.json"
    if action in ("start", "initialize", "relist"):
        if action == "initialize":
            initialize(root, donor, dry=dry == "1")
            print(root / BASE / ".lock")
        if results and dry != "1":
            # A damaged cursor cannot preempt recording new withdrawals.
            try:
                store = Journal(root, donor)
                if action == "start":
                    updates.start(store, work)
                else:
                    updates.begin(store, work, recapture=action == "relist")
            except ERRORS as exc:
                (work / "check-error").write_text(str(exc))
        return
    store = Journal(root, donor)
    require(
        os.path.samestat(os.fstat(7), (store.base / ".lock").lstat()),
        "writer lock changed",
    )
    if action == "sweep":
        # Writer lock FD 7 is held; recover any interrupted lab replacements and
        # sweep only client-owned temp dirs with no unresolved rollback backups.
        sweep_temp_dirs(root)
        return
    prior = load(baseline)
    with store.visibility(exclusive=action == "unchanged"):
        chain = store.replay()
        if action == "unchanged":
            require(load(store.selector) == prior and next(reversed(chain)) == (work / "anchor").read_text(),
                    "local state changed")
            state = updates.resolved(store, work, prior["active_results"], next(reversed(chain.values())))
            if updates.unsettled(store):
                from .activation import reopen
                reopen(store, chain, prior)
            updates.checked(store, state)
            return
    if action == "reuse":
        reuse_bundles(root, work)
        return
    if action == "retain":
        if prune != "1":
            for rel in (work / "prunes.txt").read_text().splitlines():
                if rel in prior["files"]:
                    try:
                        copy(
                            root / rel,
                            root / "_retained" / rel,
                            prior["files"][rel]["sha256"],
                        )
                    except Corrupt:
                        # Keep damaged bytes as well. The independent descriptor audit
                        # compares against the original pin and marks them unavailable.
                        with regular(root / rel) as source:
                            observed = hashlib.file_digest(source, "sha256").hexdigest()
                        copy(root / rel, root / "_retained" / rel, observed)
                    except FileNotFoundError:
                        continue
        return
    from .activation import garbage, prepare, publish

    descriptor = load(Path(args[0]))
    if action == "prepare":
        if results:
            for name, record in descriptor["active_results"].items():
                old = prior.get("active_results", {}).get(name)
                if old and old.get("install_id") == record["install_id"]:
                    descriptor["active_results"][name] = old
                else:
                    prepare(root, descriptor, name, chain)
        put(Path(args[0]), encode(descriptor))
        return
    require(action == "publish", "invalid transaction")
    with replacing(root, work, prior):
        publish(store, chain, prior, descriptor, results=results, work=work)
    with store.visibility(True):
        for rel in (work / "prunes.txt").read_text().splitlines():
            if rel in prior.get("retained_files", {}) and (
                prune == "1"
                or rel.startswith("_retained/sources/")
                and rel.removeprefix("_retained/") in descriptor["files"]
                and rel not in descriptor["retained_files"]
            ):
                require(rel.startswith("_retained/"), "unsafe attic")
            elif rel not in prior.get("files", {}) or rel.startswith("results/"):
                continue
            if exists(root / rel):
                remove(root / rel, prune_to=root if rel.startswith("_retained/") else None)
        if results:
            garbage(store, descriptor, chain, warn_unowned=True)


if __name__ == "__main__":
    with _trap_termination():
        try:
            run(*sys.argv[1:])
        except Exception as exc:
            raise SystemExit(f"genome-sync: {exc}") from exc
