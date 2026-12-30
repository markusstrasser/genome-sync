"""End an interactive results sync with verified report and `changes.json` presentation."""

from __future__ import annotations

import sys
from pathlib import Path

from . import store, wire
from .changes import CHANGES_FILE, decode_changes, matches_interval
from .storage import (
    GUIDE,
    REPORT,
    Refused,
    SnapshotStaleWithdrawn,
    encode,
    exists,
    load,
    put,
    read,
)

INTERACTIVE_CURSOR = ".last-interactive.json"


def present(root: Path, donor_id: str, *, pubkeys: dict[str, str] | None = None) -> None:
    root = root.resolve()
    resolved_keys = store.resolve_pubkeys(pubkeys)
    try:
        info = store.check_currency(root, pubkeys=resolved_keys, expected_donor_id=donor_id)
    except SnapshotStaleWithdrawn:
        print(f"  Results are withdrawn. Check {root / GUIDE} for details.")
        return
    except Refused:
        if not exists(root / REPORT):
            print(f"  No current report. Check {root / GUIDE} for availability.")
            return
        raise

    print(f"  Report: {root / REPORT}")
    print(f"  Guide:  {root / GUIDE}")

    cursor_path = store.state_dir(root) / INTERACTIVE_CURSOR
    prior = load(cursor_path) if exists(cursor_path) else None
    if prior is not None and not (
        isinstance(prior, dict)
        and isinstance(prior.get("generation"), int)
        and isinstance(prior.get("plan_sha256"), str)
        and isinstance(prior.get("db_sha256"), str)
    ):
        raise Refused("corrupt interactive summary cursor")
    current_snap = {
        "generation": info["generation"],
        "plan_sha256": info["plan_sha256"],
        "db_sha256": info["db_sha256"],
    }

    incomplete = False
    if prior is not None and (
        prior["generation"],
        prior["plan_sha256"],
        prior["db_sha256"],
    ) != (
        current_snap["generation"],
        current_snap["plan_sha256"],
        current_snap["db_sha256"],
    ):
        print("  Results or correction notices changed since your last visit.")
        prev_gen = prior["generation"]
        prev_plan = prior["plan_sha256"]
        prev_db = prior["db_sha256"]
        gen_dir = store.generation_dir(root, info["active_prefix"])
        changes_path = gen_dir / CHANGES_FILE
        raw_manifest = read(gen_dir / "manifest.json", info["manifest_sha256"])
        _, manifest, _ = wire.verify_manifest(
            raw_manifest,
            pubkeys=resolved_keys,
            expected_donor_id=donor_id,
            expected_generation=info["generation"],
            expected_manifest_sha256=info["manifest_sha256"],
        )
        expected_changes_sha = manifest["changes_sha256"]
        if (
            info["generation"] > prev_gen
            and expected_changes_sha is not None
            and exists(changes_path)
        ):
            doc = decode_changes(read(changes_path, expected_changes_sha))
            if not (
                doc["donor_id"] == donor_id
                and doc["current"]["generation"] == info["generation"]
                and doc["current"]["plan_sha256"] == info["plan_sha256"]
                and doc["current"]["genome_duckdb_sha256"] == info["db_sha256"]
            ):
                raise Refused("changes.json current snapshot mismatch")
            if doc["previous"]["generation"] == prev_gen:
                if not matches_interval(
                    doc,
                    previous_generation=prev_gen,
                    previous_plan_sha256=prev_plan,
                    previous_db_sha256=prev_db,
                    current_generation=info["generation"],
                    current_plan_sha256=info["plan_sha256"],
                    current_db_sha256=info["db_sha256"],
                    require_contiguous=(info["generation"] == prev_gen + 1),
                ):
                    raise Refused("changes.json interval mismatch")
                md_path = gen_dir / "CHANGES.md"
                shown = md_path if exists(md_path) else changes_path
                print(f"  Changes: {shown}")
            else:
                print("  No complete comparison for this interval. Recheck the current report.")
                incomplete = True
        else:
            print("  No complete comparison for this interval. Recheck the current report.")
            incomplete = True

    sys.stdout.flush()
    if not incomplete:
        put(cursor_path, encode(current_snap, wire=True), mode=0o600)


if __name__ == "__main__":
    try:
        present(Path(sys.argv[1]), sys.argv[2])
    except Exception:  # noqa: BLE001 — never print report or identifier details.
        sys.exit(
            "Could not verify the current report and change history. "
            "Run genome-sync again before using results."
        )
