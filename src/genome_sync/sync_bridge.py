"""Clean `delivery-wire-v1` bridge invoked by `download-genome.sh`."""

from __future__ import annotations

import hashlib
import os
import stat
import subprocess
import sys
from pathlib import Path
from typing import Any

from . import store, transaction, wire
from .storage import (
    CURRENT_FILE,
    GENERATIONS_DIR,
    STATE_DIR,
    Refused,
    SnapshotStaleWithdrawn,
    encode,
    exists,
    load,
    put,
    require,
)


def _b2_tool(client_src: Path, b2_version: str) -> list[str]:
    bundled = client_src / "genome_sync" / "revision"
    if bundled.is_file():
        return [str(Path(sys.executable).with_name("b2"))]
    return ["uvx", "--from", f"b2=={b2_version}", "b2"]


def _read_regular_bounded(source: Path, *, label: str) -> bytes:
    fd = os.open(source, os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0))
    try:
        st = os.fstat(fd)
        require(stat.S_ISREG(st.st_mode), f"{label} is not a regular file")
        chunks = []
        total = 0
        while True:
            chunk = os.read(fd, 1024 * 1024)
            if not chunk:
                break
            total += len(chunk)
            require(total <= wire.CONTROL_LIMIT, f"{label} exceeds control size limit")
            chunks.append(chunk)
        return b"".join(chunks)
    finally:
        os.close(fd)


def _capture_remote_json(
    listing_by_key: dict[str, dict[str, Any]],
    *,
    key: str,
    bucket: str,
    control_dir: Path,
    b2_version: str,
    client_src: Path,
    label: str,
) -> bytes:
    require(key in listing_by_key, f"missing remote {label}: {key}")
    entry = listing_by_key[key]
    size = entry["size"]
    require(isinstance(size, int) and 0 < size <= wire.CONTROL_LIMIT, f"invalid {label} size")
    dest = control_dir / f"capture-{hashlib.sha256(key.encode('utf-8')).hexdigest()[:16]}.json"
    command = [
        *_b2_tool(client_src, b2_version),
        "file",
        "download",
        f"b2://{bucket}/{key}",
        str(dest),
    ]
    try:
        completed = subprocess.run(command, text=True, capture_output=True, check=False, timeout=30)
    except subprocess.TimeoutExpired:
        raise Refused(f"timed out capturing {label}") from None
    if completed.returncode != 0:
        detail = (completed.stderr or completed.stdout).strip()[-400:]
        raise Refused(f"could not capture {label}: {detail}")
    raw = _read_regular_bounded(dest, label=label)
    require(len(raw) == size, f"{label} size differs from B2 listing")
    remote_sha1 = entry.get("contentSha1") or "unverified"
    if remote_sha1 != "unverified":
        observed_sha1 = hashlib.sha1(raw, usedforsecurity=False).hexdigest()
        require(observed_sha1 == remote_sha1, f"{label} SHA-1 differs from B2 listing")
    return raw


def _parse_listing(raw_json_path: Path, donor: str) -> dict[str, dict[str, Any]]:
    payload = load(raw_json_path)
    require(isinstance(payload, list), "B2 listing must be a list")
    prefix = f"{donor}/"
    by_key: dict[str, dict[str, Any]] = {}
    for row in payload:
        require(isinstance(row, dict), "malformed B2 listing row")
        name = row.get("fileName")
        size = row.get("size")
        sha1 = row.get("contentSha1", "unverified")
        require(
            isinstance(name, str) and name.startswith(prefix) and isinstance(size, int) and size >= 0,
            "malformed B2 listing entry",
        )
        require(name not in by_key, f"duplicate B2 object key {name}")
        by_key[name] = {
            "fileName": name,
            "size": size,
            "contentSha1": sha1 if isinstance(sha1, str) and len(sha1) == 40 else "unverified",
        }
    return by_key


def _emit_local_index(root: Path, index_path: Path, managed_path: Path) -> None:
    """Emit verified local content index (`size\\tsha1\\tsha256\\trelative`) and managed path list."""
    state = store.load_local_state(root)
    lines: list[str] = []
    managed: list[str] = []
    if state is not None:
        for rel, rec in sorted(state.get("owned_labs", {}).items()):
            managed.append(rel + "\n")
            p = root / rel
            if exists(p):
                lines.append(f"{rec['bytes']}\tunverified\t{rec['sha256']}\t{rel}\n")
        for rel, rec in sorted(state.get("retained_labs", {}).items()):
            managed.append(rel + "\n")
            p = root / rel
            if exists(p) and not rec.get("damaged"):
                lines.append(f"{rec['bytes']}\tunverified\t{rec['observed_sha256']}\t{rel}\n")
    # Index durable verified staged lab files for zero-redownload resume across interruptions.
    staged_labs = root / STATE_DIR / "staged-labs"
    if staged_labs.is_dir() and not staged_labs.is_symlink():
        for entry in sorted(staged_labs.iterdir()):
            name = entry.name
            digest_part = name.split(".", 1)[0]
            if len(digest_part) != 64 or any(c not in "0123456789abcdef" for c in digest_part):
                continue
            try:
                st = entry.lstat()
            except OSError:
                continue
            if stat.S_ISREG(st.st_mode) and st.st_nlink == 1:
                lines.append(f"{st.st_size}\tunverified\t{digest_part}\t{STATE_DIR}/staged-labs/{name}\n")
    index_path.write_text("".join(lines), encoding="utf-8")
    managed_path.write_text("".join(managed), encoding="utf-8")


def plan(args: list[str]) -> None:
    """Verify CURRENT.json + manifest.json from B2 listing and emit 8-column verified TSV plan."""
    (
        raw_json_text,
        donor,
        only,
        exclude,
        bucket,
        control_dir_text,
        b2_version,
        destination_text,
        client_src_text,
        dry_run_text,
        _prune_text,
    ) = args
    raw_json_path = Path(raw_json_text)
    control_dir = Path(control_dir_text)
    root = Path(destination_text).resolve()
    client_src = Path(client_src_text)
    dry_run = dry_run_text == "1"

    want_results = only in ("", "results") and exclude != "results"
    want_labs = only in ("", "lab") and exclude != "lab"
    listing = _parse_listing(raw_json_path, donor)

    pubkeys = store.resolve_pubkeys()
    raw_current = _capture_remote_json(
        listing,
        key=f"{donor}/{CURRENT_FILE}",
        bucket=bucket,
        control_dir=control_dir,
        b2_version=b2_version,
        client_src=client_src,
        label="CURRENT.json",
    )
    _, current, _ = wire.verify_current(raw_current, pubkeys=pubkeys, expected_donor_id=donor)

    # Validate transition against local CURRENT.json and external anti-rollback floor.
    prior_raw, prior_current = store.load_local_current(
        root, pubkeys=pubkeys, expected_donor_id=donor, allow_untrusted_prior=True
    )
    floor = store.load_floor(donor)
    wire.check_current_transition(
        current,
        raw_current,
        prior_current=prior_current,
        prior_raw=prior_raw,
        floor=floor,
    )

    if not dry_run:
        # Always accept verified CURRENT.json (including during --only lab) so visible
        # withdrawals immediately advance the external floor and unlink donor_report.txt.
        store.accept_control(root, raw_current, pubkeys=pubkeys, expected_donor_id=donor)

    (control_dir / "CURRENT.json").write_bytes(raw_current)
    _emit_local_index(root, control_dir / "local-content-index.tsv", control_dir / "managed.txt")

    has_withdrawn_notice = wire.has_blocking_withdrawn_notice(current, current["active_generation"])
    if current["active_generation"] is None or has_withdrawn_notice:
        prior_state = store.load_local_state(root)
        status, _ = store._effective_status(current, prior_state)
        (control_dir / "inactive").write_text(status, encoding="utf-8")
        return

    prefix = current["manifest_prefix"]
    active_gen = current["active_generation"]
    active_sha = current["active_manifest_sha256"]
    raw_manifest = _capture_remote_json(
        listing,
        key=f"{donor}/{prefix}/manifest.json",
        bucket=bucket,
        control_dir=control_dir,
        b2_version=b2_version,
        client_src=client_src,
        label="manifest.json",
    )
    _, manifest, _ = wire.verify_manifest(
        raw_manifest,
        pubkeys=pubkeys,
        expected_donor_id=donor,
        expected_generation=active_gen,
        expected_manifest_sha256=active_sha,
    )
    wire.check_manifest_withdrawal_floor(manifest, floor)
    (control_dir / "manifest.json").write_bytes(raw_manifest)

    state = store.load_local_state(root)
    already_active = (
        state is not None
        and state.get("status") == "ACTIVE"
        and state.get("active_generation") == active_gen
        and state.get("active_manifest_sha256") == active_sha
        and store.is_generation_intact(root, prefix, manifest, active_sha)
    )
    stage_rel_prefix = f"{GENERATIONS_DIR}/{prefix}" if already_active else f"{GENERATIONS_DIR}/.staging-{prefix}"
    meta = {
        "donor_id": donor,
        "generation": active_gen,
        "manifest_sha256": active_sha,
        "manifest_prefix": prefix,
        "stage_rel_prefix": stage_rel_prefix,
        "already_active": already_active,
        "want_results": want_results,
        "want_labs": want_labs,
        "control_seq": current["control_seq"],
    }
    put(control_dir / "plan-meta.json", encode(meta, wire=True))

    rows: list[tuple[str, int, str, str, str, str, int, str]] = []
    if want_results:
        for entry in manifest["files"]:
            key = f"{donor}/{prefix}/{entry['remote_path']}"
            require(key in listing, f"missing remote result object: {key}")
            obj = listing[key]
            require(obj["size"] == entry["compressed_bytes"], f"size mismatch for {key}")
            encoding = "zstd" if entry["compression"] == "zstd" else "identity"
            local_rel = f"{stage_rel_prefix}/{entry['logical_path']}"
            rows.append((
                obj["contentSha1"],
                entry["compressed_bytes"],
                entry["compressed_sha256"],
                key,
                local_rel,
                encoding,
                entry["bytes"],
                entry["sha256"],
            ))

    if want_labs:
        for entry in manifest["labs"]:
            key = f"{donor}/{entry['remote_path']}"
            require(key in listing, f"missing remote lab object: {key}")
            obj = listing[key]
            require(obj["size"] == entry["bytes"], f"size mismatch for {key}")
            rows.append((
                obj["contentSha1"],
                entry["bytes"],
                entry["sha256"],
                key,
                entry["local_path"],
                "identity",
                entry["bytes"],
                entry["sha256"],
            ))
            if entry["index_local_path"] is not None:
                ikey = f"{donor}/{entry['index_remote_path']}"
                require(ikey in listing, f"missing remote lab index: {ikey}")
                iobj = listing[ikey]
                require(iobj["size"] == entry["index_bytes"], f"size mismatch for {ikey}")
                rows.append((
                    iobj["contentSha1"],
                    entry["index_bytes"],
                    entry["index_sha256"],
                    ikey,
                    entry["index_local_path"],
                    "identity",
                    entry["index_bytes"],
                    entry["index_sha256"],
                ))

    for row in rows:
        print(*row, sep="\t")


def activate(args: list[str]) -> None:
    """Re-verify CURRENT.json, atomically swap labs, verify DB, and activate generation."""
    (
        raw_json_text,
        donor,
        bucket,
        control_dir_text,
        b2_version,
        destination_text,
        client_src_text,
        prune_text,
    ) = args
    raw_json_path = Path(raw_json_text)
    control_dir = Path(control_dir_text)
    root = Path(destination_text).resolve()
    client_src = Path(client_src_text)
    prune_labs = prune_text == "1"

    meta = load(control_dir / "plan-meta.json")
    raw_current_initial = (control_dir / "CURRENT.json").read_bytes()
    raw_manifest = (control_dir / "manifest.json").read_bytes()

    # Re-capture CURRENT.json from fresh listing to catch mid-download withdrawals!
    listing = _parse_listing(raw_json_path, donor)
    raw_current_recheck = _capture_remote_json(
        listing,
        key=f"{donor}/{CURRENT_FILE}",
        bucket=bucket,
        control_dir=control_dir,
        b2_version=b2_version,
        client_src=client_src,
        label="CURRENT.json (recheck)",
    )
    if raw_current_recheck != raw_current_initial:
        # Accept the newer control (e.g. mid-download withdrawal) FIRST so a cleanup error never blocks it!
        store.accept_control(root, raw_current_recheck, expected_donor_id=donor)
        # Best-effort immediate removal of staged generation directory so withdrawn data does not linger.
        staged_rel = meta.get("stage_rel_prefix", "")
        if isinstance(staged_rel, str) and staged_rel.startswith(f"{GENERATIONS_DIR}/.staging-"):
            staged_path = root / staged_rel
            if staged_path.is_dir() and not staged_path.is_symlink():
                store._remove_readonly_tree(staged_path)
        raise Refused("remote CURRENT.json changed during download; run genome-sync again")

    with transaction.replacing(root, control_dir, retain_replaced=not prune_labs) as extra_retained:
        if meta["want_results"]:
            staged_dir = root / meta["stage_rel_prefix"]
            store.activate_generation(
                root,
                raw_current_recheck,
                raw_manifest,
                staged_dir,
                expected_donor_id=donor,
                labs_synced=meta["want_labs"],
                prune_labs=prune_labs,
                extra_retained=extra_retained,
            )
        elif meta["want_labs"]:
            _, manifest, _ = wire.verify_manifest(
                raw_manifest,
                pubkeys=store.resolve_pubkeys(),
                expected_donor_id=donor,
                expected_generation=meta["generation"],
                expected_manifest_sha256=meta["manifest_sha256"],
            )
            with store.control_lock(root):
                prior_state = store.load_local_state(root)
                owned_labs, retained_labs, pending_cleanup = store._plan_lab_records(
                    root,
                    manifest,
                    prior_state,
                    labs_synced=True,
                    prune_labs=prune_labs,
                    extra_retained=extra_retained,
                )
                if prior_state is not None:
                    prior_state["owned_labs"] = owned_labs
                    prior_state["retained_labs"] = retained_labs
                    prior_state["pending_lab_cleanup"] = pending_cleanup
                    put(store.state_path(root), encode(prior_state, wire=True), mode=0o600)
            store._apply_pending_lab_cleanup(root)
    # Clean up any leftover staged-labs directory after clean activation.
    staged_labs = root / STATE_DIR / "staged-labs"
    if staged_labs.is_dir() and not staged_labs.is_symlink():
        store._remove_readonly_tree(staged_labs)


def donor_of(root: Path) -> str:
    state = store.load_local_state(root.resolve())
    if state is not None and isinstance(state.get("donor_id"), str):
        return state["donor_id"]
    return ""


def hold_sync_lock(root: Path) -> None:
    """Acquire non-blocking exclusive sync.lock, signal LOCKED on stdout, and hold until stdin closes."""
    try:
        with store.sync_lock(root.resolve(), nonblocking=True):
            print("LOCKED", flush=True)
            sys.stdin.read()
    except BlockingIOError:
        raise Refused("another genome-sync is already running on this folder") from None


def main() -> None:
    op = sys.argv[1]
    rest = sys.argv[2:]
    with transaction._trap_termination():
        if op == "plan":
            plan(rest)
        elif op == "activate":
            activate(rest)
        elif op == "sweep":
            transaction.sweep_temp_dirs(Path(rest[0]).resolve())
        elif op == "reuse":
            transaction.reuse_files(Path(rest[0]).resolve(), Path(rest[1]).resolve())
        elif op == "donor":
            print(donor_of(Path(rest[0])))
        elif op == "lock":
            hold_sync_lock(Path(rest[0]))
        else:
            raise Refused(f"unsupported sync_bridge operation: {op}")


if __name__ == "__main__":
    try:
        main()
    except (SnapshotStaleWithdrawn, Refused) as exc:
        sys.exit(f"genome-sync: {exc}")
    except Exception as exc:  # noqa: BLE001
        sys.exit(f"genome-sync: {exc}")
