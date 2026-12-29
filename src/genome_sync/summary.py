"""End an interactive results sync with verified report and `changes.json` presentation."""

from __future__ import annotations

import sys
from pathlib import Path

from . import store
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
    try:
        info = store.verify_local(root, pubkeys=pubkeys, expected_donor_id=donor_id, verify_db=False)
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
    current_snap = {
        "control_seq": info["control_seq"],
        "generation": info["generation"],
        "plan_sha256": info["plan_sha256"],
        "db_sha256": info["db_sha256"],
    }

    incomplete = False
    if isinstance(prior, dict) and prior != current_snap:
        print("  Results or correction notices changed since your last visit.")
        prev_gen = prior.get("generation")
        prev_plan = prior.get("plan_sha256")
        prev_db = prior.get("db_sha256")
        gen_dir = store.generation_dir(root, info["active_prefix"])
        changes_path = gen_dir / CHANGES_FILE
        if (
            isinstance(prev_gen, int)
            and isinstance(prev_plan, str)
            and isinstance(prev_db, str)
            and info["generation"] == prev_gen + 1
            and exists(changes_path)
        ):
            doc = decode_changes(read(changes_path))
            if not (
                doc["donor_id"] == donor_id
                and matches_interval(
                    doc,
                    previous_generation=prev_gen,
                    previous_plan_sha256=prev_plan,
                    previous_db_sha256=prev_db,
                    current_generation=info["generation"],
                    current_plan_sha256=info["plan_sha256"],
                    current_db_sha256=info["db_sha256"],
                    require_contiguous=True,
                )
            ):
                raise Refused("changes.json interval mismatch")
            md_path = gen_dir / "CHANGES.md"
            shown = md_path if exists(md_path) else changes_path
            print(f"  Changes: {shown}")
        else:
            print("  No complete comparison for this interval. Recheck the current report.")
            if prev_gen is not None:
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
