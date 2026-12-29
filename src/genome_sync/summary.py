"""End an interactive results sync without advancing the reader's query cursor."""

import sys
from pathlib import Path

from . import updates
from .activation import heads
from .changes import CHANGES_FILE, decode_changes, matches_interval
from .journal import INTERACTIVE, Journal
from .storage import DB, REPORT, Refused, encode, exists, load, put, read


def present(store):
    with store.visibility(True):
        chain = store.replay()
        if updates.unsettled(store):
            raise ValueError("pending update")
        descriptor = heads(store, chain, verify_report=True)
        if not exists(store.root / REPORT):
            print("  No current report. Check START_HERE.md for availability.")
            return
        cursor = store.base / INTERACTIVE
        prior = load(cursor) if exists(cursor) else None
        latest = next(reversed(chain))
        files = descriptor["files"]
        active = descriptor["active_results"]
        current = {
            name: [
                record["identity"]["generation"],
                record["identity"]["plan_sha256"],
                files[f"{record['local_path']}/v6/{DB}"]["sha256"],
            ]
            for name, record in active.items()
        }
        print(f"  Report: {store.root / REPORT}")
        print(f"  Guide:  {store.root / 'START_HERE.md'}")
        incomplete = False
        if prior and prior.get("journal") != latest:
            print("  Results or correction notices changed since your last visit.")
            prior_dbs = prior.get("databases") if isinstance(prior.get("databases"), dict) else {}
            for name in sorted(set(prior_dbs) | set(current)):
                old, new = prior_dbs.get(name), current.get(name)
                if old == new:
                    continue
                if old and new and isinstance(old, list) and len(old) == 3 and new[0] == old[0] + 1:
                    json_key = f"{active[name]['local_path']}/{CHANGES_FILE}"
                    if json_key in files:
                        doc = decode_changes(read(store.root / json_key, files[json_key]["sha256"]))
                        if not (
                            doc["donor_id"] == store.donor
                            and matches_interval(
                                doc,
                                previous_generation=old[0],
                                previous_plan_sha256=old[1],
                                previous_db_sha256=old[2],
                                current_generation=new[0],
                                current_plan_sha256=new[1],
                                current_db_sha256=new[2],
                                require_contiguous=True,
                            )
                        ):
                            raise Refused("changes.json interval mismatch")
                        md_key = f"{active[name]['local_path']}/CHANGES.md"
                        shown = md_key if md_key in files else json_key
                        print(f"  Changes ({name}): {store.root / shown}")
                        continue
                print(f"  {name}: no complete comparison for this interval. Recheck the current report.")
                if old is not None:
                    incomplete = True
        sys.stdout.flush()
        if not incomplete:
            put(cursor, encode({"journal": latest, "databases": current}))


if __name__ == "__main__":
    try:
        present(Journal(Path(sys.argv[1]), sys.argv[2]))
    except Exception:  # noqa: BLE001 — do not print report or identifier details.
        sys.exit("Could not verify the current report and change history. Run genome-sync again before using results.")
