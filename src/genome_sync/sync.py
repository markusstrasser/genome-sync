"""Download one donor's signed delivery from B2, verify it and activate it."""

from __future__ import annotations

import hashlib
import io
import os
import signal
import sys
import tempfile
import threading
import time
from collections import Counter
from collections.abc import Callable
from concurrent.futures import FIRST_COMPLETED, Future, ThreadPoolExecutor, wait
from contextlib import contextmanager, suppress
from dataclasses import dataclass, field, replace
from pathlib import Path
from typing import Any

from . import storage, store, summary, wire
from .storage import (
    BUCKET,
    CURRENT_FILE,
    GENERATIONS_DIR,
    STATE_DIR,
    Refused,
    atomic,
    copy,
    exists,
    human,
    is_regular,
    matches,
    mkdir,
    remove,
    remove_tree,
    rename,
    require,
    sync,
)
from .transport import decode_frame

STREAMS_PER_FILE = 8
# A closed terminal sends SIGHUP on POSIX and SIGBREAK on Windows.
_TERMINATION_SIGNALS = tuple(
    getattr(signal, name) for name in ("SIGTERM", "SIGHUP", "SIGBREAK") if hasattr(signal, name)
)


@contextmanager
def trap_termination():
    """Turn a termination signal into SystemExit, so that the cleanup runs."""

    def stop(signum, _frame):
        raise SystemExit(128 + signum)

    previous = {sig: signal.getsignal(sig) for sig in _TERMINATION_SIGNALS}
    for sig, before in previous.items():
        if before != signal.SIG_IGN:
            signal.signal(sig, stop)
    try:
        yield
    finally:
        for sig, before in previous.items():
            signal.signal(sig, before)


def staged_labs(root: Path) -> Path:
    """Verified lab files that wait for installation. They survive an interrupted sync."""
    return root / STATE_DIR / "staged-labs"


@contextmanager
def _b2_errors(action: str):
    """Turn B2 and network failures into one line without a traceback."""
    from b2sdk.v3.exception import B2Error, RestrictedBucket, Unauthorized
    from requests.exceptions import RequestException

    try:
        yield
    except (Unauthorized, RestrictedBucket) as exc:
        raise Refused(f"access denied while {action}; ask the sender for a new invitation") from exc
    except (B2Error, RequestException) as exc:
        raise Refused(f"B2 failed while {action} ({type(exc).__name__}); check the connection and retry") from exc


class Remote:
    """Read-only access to one donor prefix. The B2 session lives in memory only."""

    def __init__(self, donor: str, key_id: str, application_key: str, *, jobs: int = 1):
        from b2sdk.v3 import B2Api, InMemoryAccountInfo

        self.prefix = f"{donor}/"
        self.current_id: str | None = None
        api = B2Api(
            InMemoryAccountInfo(),
            max_download_workers=jobs * STREAMS_PER_FILE,
            max_download_streams_per_file=STREAMS_PER_FILE,
        )
        with _b2_errors("signing in"):
            api.authorize_account(
                application_key_id=key_id, application_key=application_key, realm="production"
            )
            self.bucket = api.get_bucket_by_name(BUCKET)

    def sizes(self) -> dict[str, int]:
        """Return the size of every object, by its path below the donor prefix."""
        with _b2_errors("listing your files"):
            rows = [version for version, _ in self.bucket.ls(self.prefix, recursive=True)]
        require(all(row.file_name.startswith(self.prefix) for row in rows), "B2 listed another prefix")
        return {row.file_name.removeprefix(self.prefix): row.size for row in rows}

    def read(self, name: str) -> bytes:
        """Return one small signed control document."""
        with _b2_errors(f"reading {name}"):
            download = self.bucket.download_file_by_name(self.prefix + name)
            require(0 < download.download_version.content_length <= wire.CONTROL_LIMIT, f"invalid {name} size")
            buffer = io.BytesIO()
            download.save(buffer)
            if name == CURRENT_FILE:
                self.current_id = download.download_version.id_
        return buffer.getvalue()

    def current_unchanged(self) -> bool:
        """Confirm the immutable version of the verified CURRENT without a second download."""
        with _b2_errors("checking the current release"):
            version = self.bucket.get_file_info_by_name(self.prefix + CURRENT_FILE)
            return bool(self.current_id) and version.id_ == self.current_id

    def fetch(self, name: str, path: Path, progress: Callable[[int], None]) -> None:
        from b2sdk.v3 import AbstractProgressListener

        class Listener(AbstractProgressListener):
            def set_total_bytes(self, total_byte_count: int) -> None:
                pass

            def bytes_completed(self, byte_count: int) -> None:
                progress(byte_count)

        with _b2_errors(f"downloading {name}"):
            self.bucket.download_file_by_name(self.prefix + name, progress_listener=Listener()).save_to(path)


@dataclass(frozen=True)
class Item:
    """One signed object: how it is stored in B2 and what it is on disk."""

    remote: str
    rel: str
    stored_bytes: int
    stored_sha256: str
    bytes: int
    sha256: str
    zstd: bool = False


@dataclass(frozen=True)
class Options:
    donor: str
    root: Path
    only: str = ""
    prune: bool = False
    jobs: int = 4
    yes: bool = False
    dry_run: bool = False
    choose: bool = False  # ask whether to include the original reads

    @property
    def results(self) -> bool:
        return self.only != "lab"

    @property
    def labs(self) -> bool:
        return self.only != "results"


@dataclass
class Plan:
    downloads: list[tuple[Item, Path]] = field(default_factory=list)
    copies: list[tuple[Path, Path, str]] = field(default_factory=list)
    moves: list[tuple[str, Path]] = field(default_factory=list)
    result_clones: list[tuple[Path, Path, str, int, bool]] = field(default_factory=list)
    unchanged: int = 0
    resumed: int = 0

    def transfer_bytes(self, *, labs: bool | None = None) -> int:
        return sum(
            item.stored_bytes
            for item, _ in self.downloads
            if labs is None or item.rel.startswith("labs/") == labs
        )

    def needed_bytes(self, jobs: int, *, cow: bool = False) -> int:
        installed = sum(item.bytes for item, _ in self.downloads)
        copied = sum(source.stat().st_size for source, _, _ in self.copies)
        if not cow:
            copied += sum(size for _, _, _, size, _ in self.result_clones)
        # A stored zstd object sits beside its decoded output while a worker handles it.
        encoded = sorted((item.stored_bytes for item, _ in self.downloads if item.zstd), reverse=True)
        return int(1.1 * (installed + copied + sum(encoded[:jobs])))


def free_bytes(root: Path) -> int:
    return storage.free_bytes(root)


def interactive() -> bool:
    return sys.stdin.isatty() and sys.stdout.isatty()


def _ask(question: str) -> str:
    return input(question).strip().lower()


def result_items(manifest: dict[str, Any], prefix: str) -> list[Item]:
    return [
        Item(
            remote=wire.file_remote_path(prefix, entry),
            rel=entry["logical_path"],
            stored_bytes=entry["compressed_bytes"],
            stored_sha256=entry["compressed_sha256"],
            bytes=entry["bytes"],
            sha256=entry["sha256"],
            zstd=entry["compression"] == "zstd",
        )
        for entry in manifest["files"]
    ]


def lab_items(manifest: dict[str, Any]) -> list[Item]:
    return [
        Item(record["remote_path"], rel, record["bytes"], record["sha256"], record["bytes"], record["sha256"])
        for rel, record in store.lab_records(manifest).items()
    ]


def _plan_labs(root: Path, items: list[Item], state: dict[str, Any], plan: Plan) -> None:
    owned = state.get("owned_labs", {})
    respelled = store.respelled_labs(root, owned, [item.rel for item in items])
    staged = staged_labs(root)
    seen: Counter[str] = Counter()
    for item in items:
        seen[item.sha256] += 1
        slot = staged / f"{item.sha256}.{seen[item.sha256]}"
        live = root / item.rel
        if matches(live, item.sha256, item.bytes):
            plan.unchanged += 1
            continue
        if exists(live):
            require(
                item.rel in owned or item.rel in respelled,
                f"{item.rel} is already in this folder with other contents and is not managed by genome-sync. "
                "Move it away or choose an empty folder. No file was replaced",
            )
        plan.moves.append((item.rel, slot))
        if matches(slot, item.sha256, item.bytes):
            plan.resumed += 1
            continue
        for rel, record in state.get("retained_labs", {}).items():
            if record["observed_sha256"] == item.sha256 and matches(root / rel, item.sha256, item.bytes):
                plan.copies.append((root / rel, slot, item.sha256))
                break
        else:
            plan.downloads.append((item, slot))


def _no_symlink_below(path: Path, base: Path) -> bool:
    if not path.is_relative_to(base):
        return False
    cur = path
    while cur != base:
        if cur.is_symlink():
            return False
        cur = cur.parent
    return True


def _active_result_index(root: Path, state: dict[str, Any]) -> dict[tuple[str, int], Path]:
    if state.get("status") != "ACTIVE" or not all(state.get(k) for k in (
        "active_prefix", "active_manifest_sha256", "donor_id", "active_generation"
    )):
        return {}
    floor = store.load_floor(state["donor_id"])
    if floor is not None and (
        state["active_generation"] < floor["minimum_generation"]
        or any(
            e["generation"] == state["active_generation"] or e["manifest_sha256"] == state["active_manifest_sha256"]
            for e in floor.get("withdrawn_generations", ())
        )
    ):
        return {}
    try:
        folder = store.generation_dir(root, state["active_prefix"])
        if not _no_symlink_below(folder, root) or not folder.is_dir():
            return {}
        _, manifest, _ = wire.verify_manifest(
            storage.read(folder / "manifest.json"), pubkeys=store.resolve_pubkeys(),
            expected_donor_id=state["donor_id"], expected_generation=state["active_generation"],
            expected_manifest_sha256=state["active_manifest_sha256"],
        )
    except (OSError, Refused):
        return {}  # Repair a damaged installation from the signed remote generation.
    return {
        (e["sha256"], e["bytes"]): path
        for e in manifest["files"]
        if _no_symlink_below(path := folder / e["logical_path"], folder) and is_regular(path)
    }


def _plan_results(stage: Path, items: list[Item], plan: Plan, *, dry_run: bool,
                  active_index: dict[tuple[str, int], Path]) -> None:
    """Prefer verified interrupted downloads, then verified files in the active generation."""
    require(not stage.parent.is_symlink(), f"generations directory cannot be a symlink: {stage.parent.name}")
    require(not stage.is_symlink(), f"staging directory cannot be a symlink: {stage.name}")
    if exists(stage):
        require(stage.is_dir(), f"staging path is not a directory: {stage.name}")
    expected = {item.rel for item in items}
    if exists(stage) and not dry_run:  # A killed process can leave a half-written temporary file.
        for path in [p for p in stage.rglob("*") if p.is_symlink() or not p.is_dir()]:
            if path.is_symlink() or path.relative_to(stage).as_posix() not in expected:
                remove(path)
    for item in items:
        target = stage / item.rel
        source = active_index.get((item.sha256, item.bytes))
        if _no_symlink_below(target, stage) and is_regular(target) and matches(target, item.sha256, item.bytes):
            plan.resumed += 1
        elif source is not None and not source.is_symlink() and is_regular(source) and matches(source, item.sha256, item.bytes):
            link = item.rel.startswith("sources/") and source.relative_to(stage.parent).parts[1] == "sources"
            plan.result_clones.append((source, target, item.sha256, item.bytes, link))
        else:
            plan.downloads.append((item, target))


def _fetch(remote: Remote, item: Item, target: Path, work: Path, progress: Callable[[int], None]) -> None:
    """Download, verify and place one object. `target` appears only with the signed content."""
    fd, name = tempfile.mkstemp(dir=work)
    os.close(fd)
    stored = Path(name)
    remote.fetch(item.remote, stored, progress)
    require(
        matches(stored, item.stored_sha256, item.stored_bytes),
        f"downloaded {item.rel} does not match the signed manifest",
    )
    if item.zstd:
        digest = hashlib.sha256()
        with stored.open("rb") as source, atomic(target) as output:
            for chunk in decode_frame(source, item.bytes):
                output.write(chunk)
                digest.update(chunk)
            require(
                output.tell() == item.bytes and digest.hexdigest() == item.sha256,
                f"decoded {item.rel} does not match the signed manifest",
            )
        stored.unlink()
    else:
        with stored.open("r+b") as source:  # Windows syncs only a writable file.
            sync(source.fileno())
        rename(stored, target)


_WORKER = "genome-sync-download"


def downloads_running(grace: float = 0) -> bool:
    """True if B2 threads are still busy after `grace` seconds. They cannot be interrupted."""
    deadline = time.monotonic() + grace
    workers = [thread for thread in threading.enumerate() if thread.name.startswith(_WORKER)]
    for thread in workers:
        thread.join(max(0, deadline - time.monotonic()))
    return any(thread.is_alive() for thread in workers)


def _download(remote: Remote, plan: Plan, work: Path, jobs: int) -> None:
    total = plan.transfer_bytes()
    received: dict[str, int] = {}
    pool = ThreadPoolExecutor(jobs, thread_name_prefix=_WORKER)
    items: dict[Future, Item] = {}
    live = sys.stdout.isatty()
    done = 0
    try:
        for item, target in plan.downloads:

            def progress(count: int, rel: str = item.rel) -> None:
                received[rel] = count

            items[pool.submit(_fetch, remote, item, target, work, progress)] = item
        pending = set(items)
        while pending:
            finished, pending = wait(pending, timeout=1, return_when=FIRST_COMPLETED)
            for future in finished:
                item = items[future]
                future.result()
                done += 1
                clear = f"\r{'':40}\r" if live else ""
                print(f"{clear}  [{done}/{len(items)}] {item.rel} ({human(item.stored_bytes)})", flush=True)
            if live and pending:
                got = sum(list(received.values()))
                print(f"\r{f'  {human(got)} of {human(total)}':40}", end="", flush=True)
    except BaseException:
        pool.shutdown(wait=False, cancel_futures=True)
        if live:
            print()
        downloads_running(grace=2)  # Files that still arrive would escape the cleanup of `work`.
        raise
    pool.shutdown()


def _space(options: Options, plan: Plan) -> int:
    cow = bool(plan.result_clones) and not options.dry_run and storage.supports_cow(options.root / GENERATIONS_DIR)
    return plan.needed_bytes(options.jobs, cow=cow)


def _confirm(options: Options, plan: Plan, free: int) -> str:
    """Return what to sync: the chosen section filter, or "cancel"."""
    needed = _space(options, plan)
    fits = needed <= free
    lab_bytes = plan.transfer_bytes(labs=True)
    if options.choose and lab_bytes and options.results and interactive() and not options.yes:
        if fits:
            answer = _ask("  [Enter] Download everything  [R] Results only  [N] Cancel  ")
        else:
            print("  Not enough free disk space for the original reads.")
            answer = _ask("  [R] Results only  [Enter] Cancel  ") or "n"
        if answer in ("r", "results"):
            return "results"
        return options.only if fits and answer in ("", "y", "yes") else "cancel"
    require(
        fits,
        f"Not enough free disk space. This sync needs {human(needed)} and {human(free)} is free",
    )
    if interactive() and not options.yes and _ask("  Apply this verified update? [Y/n] ") not in ("", "y", "yes"):
        return "cancel"
    return options.only


def _describe(options: Options, plan: Plan, manifest: dict[str, Any], state: dict[str, Any], free: int) -> int:
    """Print what will change. Return the number of lab files that leave the live folder."""
    replaced = sum(exists(options.root / rel) for rel, _ in plan.moves)
    new = len(plan.downloads) + len(plan.copies) + len(plan.result_clones) + plan.resumed - replaced
    print(f"  Changes: {new} new, {replaced} replaced, {plan.unchanged} unchanged")
    if plan.result_clones:
        print(f"  Reused: {len(plan.result_clones)} from the active generation")
    if plan.resumed or plan.copies:
        print(f"  Reused: {plan.resumed} from an interrupted sync, {len(plan.copies)} from _retained/")
    if options.results:
        print(f"  Report and results: {human(plan.transfer_bytes(labs=False))} to download")
    retired = 0
    if options.labs:
        assays = sorted({entry["assay_id"] for entry in manifest["labs"]})
        size = human(plan.transfer_bytes(labs=True))
        print(f"  Original reads: {size} to download ({', '.join(assays) or 'none in this release'})")
        current, owned = store.lab_records(manifest), state.get("owned_labs", {})
        retired = len(owned.keys() - current.keys() - set(store.respelled_labs(options.root, owned, current).values()))
        kept = len(state.get("retained_labs", {}))
        if options.prune and retired + kept:
            print(f"  Original reads to delete: {retired + kept}")
        elif retired:
            print(f"  Original reads to move to _retained/: {retired} (--prune deletes them instead)")
    else:
        print("  Original reads: skipped (--only all includes them)")
    print(f"  Disk space: {human(_space(options, plan))} needed, {human(free)} free")
    return retired


def _check_staging_currency(
    root: Path,
    donor: str,
    raw_current: bytes,
    current: dict[str, Any],
    manifest: dict[str, Any],
    planned_source: tuple[int, str, str] | None,
) -> None:
    """Refuse to stage or reuse files if the shared floor or local state advanced or withdrew a release."""
    floor = store.load_floor(donor)
    if floor is not None:
        wire.check_current_transition(current, raw_current, floor=floor)
        wire.check_manifest_withdrawal_floor(manifest, floor)
    live_state = store.load_local_state(root)
    require(live_state is not None, "local state was removed during sync; run genome-sync again")
    assert live_state is not None
    require(
        live_state.get("current_sha256") == storage.sha(raw_current),
        "the release changed or was withdrawn during sync; run genome-sync again",
    )
    if planned_source is not None:
        src_gen, src_prefix, src_sha = planned_source
        require(
            live_state.get("status") == "ACTIVE"
            and live_state.get("active_generation") == src_gen
            and live_state.get("active_prefix") == src_prefix
            and live_state.get("active_manifest_sha256") == src_sha,
            "the active generation changed or was withdrawn before reuse; run genome-sync again",
        )
        if floor is not None:
            require(
                src_gen >= floor["minimum_generation"]
                and not any(
                    e["generation"] == src_gen or e["manifest_sha256"] == src_sha
                    for e in floor.get("withdrawn_generations", ())
                ),
                "the active generation was withdrawn; run genome-sync again",
            )


def _recheck(remote: Remote, options: Options, raw_current: bytes, stage: Path) -> None:
    """Activate only what B2 still names as current. Otherwise delete the staged results and refuse."""
    try:
        try:
            if remote.current_unchanged():
                return
            latest = remote.read(CURRENT_FILE)
        except Refused as exc:
            raise Refused(f"could not confirm that this release is still current, so it was not activated: {exc}") from exc
        if latest != raw_current:
            # Record the withdrawal first, so that no cleanup error can hide it.
            store.accept_control(options.root, latest, expected_donor_id=options.donor)
            raise Refused("the release changed during the download; run genome-sync again")
    except BaseException:
        if stage.name.startswith(".staging-"):  # Otherwise it is the installed generation.
            remove_tree(stage)
        raise


def _run(remote: Remote, options: Options, work: Path) -> tuple[str, str]:
    root, donor = options.root, options.donor
    pubkeys = store.resolve_pubkeys()
    raw_current = remote.read(CURRENT_FILE)
    _, current, _ = wire.verify_current(raw_current, pubkeys=pubkeys, expected_donor_id=donor)
    if options.dry_run:
        store.check_transition(root, raw_current, current, pubkeys=pubkeys)
    else:
        # Even `--only lab` records a visible withdrawal at once. Only then clean up, so that no file
        # that cannot be deleted ever delays a withdrawal.
        with suppress(store.CleanupFailed):  # The sweep tries again and names everything that is left.
            store.accept_control(root, raw_current, pubkeys=pubkeys, expected_donor_id=donor)
    generation = current["active_generation"]
    withdrawn = generation is None or wire.has_blocking_withdrawn_notice(current, generation)
    if not options.dry_run:
        resume = None if withdrawn else current["manifest_prefix"]
        store.reclaim_generations(root, partials=True, keep=work, resume=resume)

    state = store.load_local_state(root) or {}
    if withdrawn:
        status, _ = store._effective_status(current, state or None)
        print(f"\n  Remote status is {status} (no active generation). See {root / store.GUIDE}.")
        return status, options.only

    prefix, manifest_sha = current["manifest_prefix"], current["active_manifest_sha256"]
    raw_manifest = remote.read(f"{prefix}/manifest.json")
    _, manifest, _ = wire.verify_manifest(
        raw_manifest,
        pubkeys=pubkeys,
        expected_donor_id=donor,
        expected_generation=generation,
        expected_manifest_sha256=manifest_sha,
    )
    wire.check_manifest_withdrawal_floor(manifest, store.load_floor(donor))
    names = [*(entry["logical_path"] for entry in manifest["files"]), *store.lab_records(manifest)]
    require(
        not (storage.WINDOWS and any(":" in name for name in names)),  # a drive or a hidden stream
        "Windows cannot store a file name of this release. Use Ubuntu on WSL2",
    )
    installed = (
        state.get("status") == "ACTIVE"
        and state.get("active_manifest_sha256") == manifest_sha
        and store.is_generation_intact(root, prefix, manifest, manifest_sha)
    )
    generations = root / GENERATIONS_DIR
    stage = generations / (prefix if installed else f".staging-{prefix}")
    require(_no_symlink_below(stage, root), f"staging path cannot traverse a symlink: {stage.name}")

    plan = Plan()
    if options.results and installed:
        plan.unchanged += len(manifest["files"])
    elif options.results:
        active = _active_result_index(root, state) if store._effective_status(current, state)[0] == "ACTIVE" else {}
        _plan_results(stage, result_items(manifest, prefix), plan, dry_run=options.dry_run, active_index=active)
    results = plan
    if options.labs:
        plan = replace(results, downloads=results.downloads.copy(), copies=[], moves=[])
        _plan_labs(root, lab_items(manifest), state, plan)
    sizes = remote.sizes() if plan.downloads else {}
    for item, _ in plan.downloads:
        require(sizes.get(item.remote) == item.stored_bytes, f"{item.rel} is missing or has another size in B2")

    free = free_bytes(root)
    retired = _describe(options, plan, manifest, state, free)
    if options.dry_run:
        for item, _ in plan.downloads:
            print(f"    would download {item.rel}")
        print("\n  (dry run, no files changed)")
        return "DRY RUN", options.only
    planned_source = (
        (state["active_generation"], state["active_prefix"], state["active_manifest_sha256"])
        if plan.result_clones
        else None
    )

    def _clean_withdrawn_stage() -> None:
        if stage.name.startswith(".staging-") and _no_symlink_below(stage, root):
            try:
                _check_staging_currency(root, donor, raw_current, current, manifest, planned_source)
            except Refused:
                if _no_symlink_below(stage, root):
                    remove_tree(stage)

    try:
        if plan.result_clones or plan.moves or plan.downloads or plan.resumed or retired or (options.prune and options.labs and state.get("retained_labs")):
            choice = _confirm(options, plan, free)
            if choice == "cancel":
                _clean_withdrawn_stage()
                print("  Cancelled. Run genome-sync to continue later.")
                return "CANCELLED", options.only
            if choice != options.only:
                options = replace(options, only=choice)
                plan = results
                require(_space(options, plan) <= free_bytes(root), "Not enough free disk space for results")

        reserve = plan.needed_bytes(options.jobs, cow=True)
        _check_staging_currency(root, donor, raw_current, current, manifest, planned_source)
        for src, dst, digest, size, link in plan.result_clones:
            _check_staging_currency(root, donor, raw_current, current, manifest, planned_source)
            storage.cow_clone(
                src, dst, digest, size, allow_hardlink=link, reserve_bytes=reserve, free_space=free_bytes
            )
        if plan.result_clones:
            _check_staging_currency(root, donor, raw_current, current, manifest, planned_source)
        for source, slot, digest in plan.copies:
            copy(source, slot, digest, mode=0o600)
        _download(remote, plan, work, options.jobs)
    except BaseException:
        _clean_withdrawn_stage()
        raise
    _recheck(remote, options, raw_current, stage)

    if options.results:
        store.activate_generation(root, raw_current, raw_manifest, stage, pubkeys=pubkeys, expected_donor_id=donor)
    if options.labs:
        store.install_labs(root, manifest, plan.moves, prune=options.prune, pubkeys=pubkeys)
        remove_tree(staged_labs(root))

    print(f"\n  Sync complete: {root}")
    if options.results:
        summary.present(root, donor, pubkeys=pubkeys, remember=interactive())
    else:
        print("  Only original reads were checked. Run genome-sync sync --only results for corrections.")
    return "ACTIVE", options.only


def run(options: Options, key_id: str, application_key: str) -> tuple[str, str]:
    """Sync one folder. Return the status and the section choice, which the donor can change."""
    root = options.root
    state = store.load_local_state(root)
    require(
        state is None or state["donor_id"] == options.donor,
        f"{root} belongs to another donor. Nothing was changed",
    )
    print(f"  Folder: {root}", flush=True)
    if options.dry_run:
        with tempfile.TemporaryDirectory(prefix="genome-sync-") as work:
            return _run(Remote(options.donor, key_id, application_key), options, Path(work))

    if state is None and interactive() and not options.yes and root.is_dir():
        unrelated = [path for path in root.iterdir() if not path.name.startswith(".")]
        if unrelated and _ask("  This folder has other files. Sync into it anyway? [y/N] ") not in ("y", "yes"):
            return "CANCELLED", options.only
    remote = Remote(options.donor, key_id, application_key, jobs=options.jobs)
    mkdir(root)
    with (
        store.sync_lock(root),
        tempfile.TemporaryDirectory(
            prefix=store.DOWNLOAD_PREFIX, dir=store.state_dir(root), ignore_cleanup_errors=True
        ) as work,
    ):
        return _run(remote, options, Path(work))
