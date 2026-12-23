"""Shell handoff. Bash holds the payload writer lock on FD 7 after capture."""

from __future__ import annotations

import hashlib
import os
import sys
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


@contextmanager
def replacing(root, work, prior):
    """Swap in the checked lab files. Put the old ones back unless the new selector was published."""
    queue, kept = work / "replacements.tsv", []
    rows = [line.split("\t") for line in queue.read_text().splitlines()] if queue.exists() else []
    try:
        for rel, temporary in rows:
            target, temporary = root / rel, Path(temporary)
            require(rel.startswith("labs/"), "only lab files are replaced")
            for path in (target, temporary):
                with regular(path) as source:
                    sync(source.fileno())
            old = temporary.with_name(temporary.name + ".old")
            with directory(target.parent) as fd:
                os.replace(target.name, old, src_dir_fd=fd)
                kept.append((old, target))
                os.replace(temporary, target.name, dst_dir_fd=fd)
                sync(fd)
        yield
    except BaseException:
        if (load(root / SELECTOR) if exists(root / SELECTOR) else {}) == prior:
            for old, target in kept:
                with directory(target.parent) as fd:
                    os.replace(old, target.name, dst_dir_fd=fd)
                    sync(fd)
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
    try:
        run(*sys.argv[1:])
    except Exception as exc:
        raise SystemExit(f"genome-sync: {exc}") from exc
