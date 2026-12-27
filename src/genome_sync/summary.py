"""End an interactive results sync without advancing the reader's query cursor."""

import sys
from pathlib import Path

from . import updates
from .activation import heads
from .journal import INTERACTIVE, Journal
from .storage import REPORT, encode, exists, load, put, read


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
            name: [record["identity"]["generation"], files[record["local_path"] + "/v6/answers.duckdb"]["sha256"]]
            for name, record in active.items()
        }
        print(f"  Report: {store.root / REPORT}")
        print(f"  Guide:  {store.root / 'START_HERE.md'}")
        if prior and prior["journal"] != latest:
            print("  Results or correction notices changed since your last visit.")
            for name in sorted(set(prior["answers"]) | set(current)):
                old, new = prior["answers"].get(name), current.get(name)
                if old == new:
                    continue
                if old and new and new[0] == old[0] + 1:
                    key = active[name]["local_path"] + "/CHANGES.md"
                    if key in files:
                        text = read(store.root / key, files[key]["sha256"]).decode()
                        if (f"- Earlier answers.duckdb SHA-256 `{old[1]}`" in text.splitlines()
                                and f"- New answers.duckdb SHA-256 `{new[1]}`" in text.splitlines()):
                            print(f"  Changes ({name}): {store.root / key}")
                            continue
                print(f"  {name}: no complete comparison for this interval. Recheck the current report.")
        sys.stdout.flush()
        put(cursor, encode({"journal": latest, "answers": current}))


if __name__ == "__main__":
    try:
        present(Journal(Path(sys.argv[1]), sys.argv[2]))
    except Exception:  # noqa: BLE001 — do not print report or identifier details.
        sys.exit("Could not verify the current report and change history. Run genome-sync again before using results.")
