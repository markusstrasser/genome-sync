"""Show the verified report and `changes.json` at the end of a results sync."""

from __future__ import annotations

from pathlib import Path

from . import store
from .changes import CHANGES_FILE, decode_changes, snapshot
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
    require,
)

INTERACTIVE_CURSOR = ".last-interactive.json"


def present(
    root: Path, donor_id: str, *, pubkeys: dict[str, str] | None = None, remember: bool = True
) -> None:
    """Show the report and what changed. `remember` marks the changes as seen by the donor."""
    root = root.resolve()
    try:
        info = store.check_currency(root, pubkeys=pubkeys, expected_donor_id=donor_id)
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
    now = {name: info[name] for name in ("generation", "plan_sha256", "db_sha256")}
    seen = load(cursor_path) if exists(cursor_path) else now
    require(isinstance(seen, dict) and set(seen) == set(now), "corrupt interactive summary cursor")

    complete = True
    if seen != now:
        print("  Results or correction notices changed since your last visit.")
        folder = store.generation_dir(root, info["active_prefix"])
        changes_sha = info["manifest"]["changes_sha256"]
        complete = False
        if info["generation"] > seen["generation"] and changes_sha is not None:
            doc = decode_changes(read(folder / CHANGES_FILE, changes_sha))
            require(
                doc["donor_id"] == donor_id and snapshot(doc, "current") == tuple(now.values()),
                "changes.json current snapshot mismatch",
            )
            if doc["previous"]["generation"] == seen["generation"]:
                require(snapshot(doc, "previous") == tuple(seen[name] for name in now), "changes.json interval mismatch")
                complete = True
        if complete:
            readable = folder / "CHANGES.md"
            print(f"  Changes: {readable if exists(readable) else folder / CHANGES_FILE}")
        else:
            print("  No complete comparison for this interval. Recheck the current report.")

    if remember and complete:
        put(cursor_path, encode(now))
