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
    copy,
    directory,
    encode,
    exists,
    load,
    put,
    regular,
    remove,
    require,
    sync,
)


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

    previous = {sig: signal.signal(sig, _handle) for sig in _TERMINATION_SIGNALS}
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


@contextmanager
def replacing(root, work, prior):
    """Swap in the checked lab files. Put the old ones back unless the new selector was published."""
    queue, kept = work / "replacements.tsv", []
    rows = [line.split("\t") for line in queue.read_text().splitlines()] if queue.exists() else []
    with _trap_termination():
        try:
            for rel, temporary in rows:
                target, temporary = root / rel, Path(temporary)
                require(rel.startswith("labs/"), "only lab files are replaced")
                for path in (target, temporary):
                    with regular(path) as source:
                        sync(source.fileno())
                old = temporary.with_name(temporary.name + ".old")
                require(not exists(old), "backup path already exists")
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
                try:
                    unchanged = (load(root / SELECTOR) if exists(root / SELECTOR) else {}) == prior
                except Exception as exc:  # noqa: BLE001 — fail-safe: attempt rollback if selector is unreadable.
                    print(f"genome-sync: could not read selector during rollback: {exc}", file=sys.stderr)
                    unchanged = False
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
                            print(f"genome-sync: rollback failed for {target}: {exc}", file=sys.stderr)
            raise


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
        # Writer lock FD 7 is held; sweep stale download temp dirs left by killed syncs.
        removed = False
        with directory(root) as fd:
            for name in os.listdir(fd):
                if not name.startswith(".genome-download-tmp."):
                    continue
                info = os.stat(name, dir_fd=fd, follow_symlinks=False)
                if stat.S_ISDIR(info.st_mode):
                    shutil.rmtree(name, dir_fd=fd)
                    removed = True
            if removed:
                sync(fd)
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
            garbage(store, descriptor, chain[next(reversed(chain))])


if __name__ == "__main__":
    with _trap_termination():
        try:
            run(*sys.argv[1:])
        except Exception as exc:
            raise SystemExit(f"genome-sync: {exc}") from exc
