"""Track outstanding releases separately from the last successful query."""

import hashlib
import os
import subprocess
import sys
from datetime import UTC, datetime
from itertools import pairwise
from pathlib import Path

from .changes import CHANGES_FILE, decode_changes, matches_interval
from .journal import (
    QUERIES,
    UPDATES,
    WITHDRAWN,
    identity,
    require_current,
    retired,
    withdrawal_guide,
)
from .storage import (
    BASE,
    DB,
    GUIDE,
    REPORT,
    SnapshotStaleWithdrawn,
    decode,
    encode,
    exists,
    instant,
    load,
    put,
    read,
    remove,
    require,
    staged_put,
)


class DeliveryError(OSError):
    """Query output delivery failed after snapshot validation."""

WAITING = b"""# Update waiting

genome-sync has seen a newer release, correction or withdrawal that is not installed here.
Do not use the files in this folder now, not even an earlier report. Run genome-sync sync --only results.
When it prints "Sync complete.", open this page again.
"""


def _read(store):
    path = store.base / QUERIES
    if not exists(path):
        return {"check": None, "pending": False, "controls": {}, "checked_at": None, "previous": None}
    state = load(path)
    required = {"check", "pending", "controls", "checked_at", "previous"}
    require(required <= set(state) <= (required | {"databases"}), "invalid query state")
    if state["checked_at"] is not None:
        instant(state["checked_at"])
    return state


def unsettled(store):
    """An update or notice already seen is not installed yet. Every reader stops here."""
    return _read(store)["pending"] or exists(store.base / UPDATES)


def blocked_guide(root, *, waiting=False, notices=None):
    """Centralized blocked-guide precedence: withdrawal explanation > waiting > current."""
    if notices:
        return withdrawal_guide(notices)
    if notices is None:
        guide = root / GUIDE
        if exists(guide):
            existing = read(guide)
            if existing.startswith(WITHDRAWN.encode()):
                return existing
    if waiting:
        return WAITING
    return None


def _close(store):
    """Until the update is settled no page leads to the old report. Its source stays in the release."""
    if not exists(store.selector):
        return
    if exists(store.root / REPORT):
        remove(store.root / REPORT)
    guide = blocked_guide(store.root, waiting=True)
    if guide is not None:
        put(store.root / GUIDE, guide)


def _pending(path):
    return load(path) if exists(path) else {"unread": [], "releases": {}}


def _controls(rows):
    """Every release, withdrawal and correction changes one of these files."""
    for row in rows:
        key = row.get("fileName") if isinstance(row, dict) else None
        if not isinstance(key, str):
            continue
        parts = key.split("/")
        if (len(parts) == 4 and parts[1] == "results"
                and parts[-1] in ("_COMPLETE.json", "_currency.json", "_WITHDRAWN.json")):
            yield key, row.get("contentSha1")


def start(store, work):
    # The writer lock comes after withdrawal capture. Remember which check
    # preceded the listing so a stalled listing cannot take over a newer one.
    (work / "before").write_bytes(encode(_read(store)))


def begin(store, work, *, recapture=False):
    """A listing with an unseen control must be resolved even if the downloader dies."""
    try:
        rows = load(work / "remote.json")
        if rows == []:
            (work / "empty").touch()
            return
    except (OSError, RuntimeError, ValueError):
        rows = None  # Let the verifier report malformed remote evidence.
    with store.visibility(True):
        state = _read(store)
        before = load(work / "before")
        # An interrupted check of a listing that shows nothing new, or of one the
        # host is deleting, says nothing against the verified local copy.
        unseen = [[key, checksum] for key, checksum in _controls(rows if isinstance(rows, list) else [])
                  if key.startswith(store.donor + "/") and (checksum in (None, "", "none")
                      or checksum not in (state["controls"].get(key), before["controls"].get(key)))]
        if unseen or rows is None:
            pending = store.base / UPDATES
            require(exists(pending) or not state["pending"], "lost pending release evidence")
            evidence = _pending(pending)
            for item in unseen:
                if item not in evidence["unread"]:
                    evidence["unread"].append(item)
            put(pending, encode(evidence))
            state["pending"] = True
        # A stale or second listing still contributes negative evidence. Only
        # the initial listing may claim the right to publish, independent of time.
        if not recapture and state["check"] == before["check"]:
            state["check"] = work.name
        elif not unseen and rows is not None:
            return
        put(store.base / QUERIES, encode(state))
        if unsettled(store):
            _close(store)


def captured(store, relative, data):
    """Under exclusive visibility, discharge only the version actually read."""
    path = store.base / UPDATES
    evidence = _pending(path)
    if not evidence["unread"]:
        return
    key = f"{store.donor}/{relative}"
    checksum = hashlib.sha1(data, usedforsecurity=False).hexdigest()
    remaining = [[name, pin] for name, pin in evidence["unread"]
                 if name != key or pin not in (None, "", "none", checksum)]
    if remaining != evidence["unread"]:
        put(path, encode(dict(evidence, unread=remaining)))


def remember(store, name, published_at):
    """Bash holds the writer lock throughout preflight, including recapture."""
    path = store.base / UPDATES
    unseen, floor, known = _pending(path)["releases"].get(name, (None, 0, None))

    def save(stamp, generation, pin):
        with store.visibility(True):
            evidence = _pending(path)
            evidence["releases"][name] = [stamp, generation, pin]
            put(path, encode(evidence))

    # Until we can read the signed generation, keep the newest completion time.
    if not unseen or instant(published_at) > instant(unseen):
        save(published_at, floor, known)

    def signed(generation, value=None):
        # generation == 0 discards only this attempt's provisional published_at
        # once an assay-bound manifest proves it is <= the journal's floor.
        if generation == 0:
            save(unseen, floor, known)
            return
        # Never pin a candidate older than an already-observed completion time.
        if value is not None and unseen and instant(value["authorized_at"]) < instant(unseen):
            return
        # A signed generation supersedes this attempt's provisional timestamp.
        # Keep earlier unresolved completions and pin only after full preflight.
        if generation < floor or (generation == floor and known):
            save(unseen, floor, known)
        else:
            save(unseen, generation, value)

    return signed


def resolved(store, work, active, journal):
    """Require the observed releases under exclusive visibility before publishing."""
    state = _read(store)
    require(state["check"] == work.name, "overlapping update check")
    path = store.base / UPDATES
    require(exists(path) or not state["pending"], "lost pending release evidence")
    evidence = _pending(path)
    require(not evidence["unread"], "unread update control")
    for name, (unseen, floor, known) in evidence["releases"].items():
        if name not in active and name in retired(journal):
            continue
        value = active.get(name, {}).get("identity")
        require(
            known and value == identity(known) and value["generation"] == floor
            and (not unseen or instant(value["authorized_at"]) >= instant(unseen)),
            "unverified newer release",
        )
    state["controls"] = dict(_controls(load(work / "remote.json")))
    return state


def checked(store, state):
    """Clear the independent release evidence last, under the publication lock."""
    state.update(pending=False, checked_at=datetime.now(UTC).isoformat())
    put(store.base / QUERIES, encode(state))
    if exists(store.base / UPDATES):
        remove(store.base / UPDATES)


def refresh(store, assays):
    """Use the bundled sync without the tool self-upgrade, prompts or SQL in argv."""
    config = os.environ.get("XDG_CONFIG_HOME") or Path.home() / ".config"
    try:
        (Path(config) / "genome-sync" / "config.json").lstat()
    except FileNotFoundError:
        return "offline"
    command = Path(__file__).with_name("download-genome.sh")
    result = subprocess.run(
        ["bash", str(command), "sync", "--only", "results", "--yes"],
        check=False,
        env={
            **os.environ,
            "GENOME_SYNC_PYTHON": sys.executable,
            "GENOME_SYNC_QUERY_ROOT": str(store.root),
            "GENOME_SYNC_QUERY_DONOR": store.donor,
        },
        stdin=subprocess.DEVNULL,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )
    if result.returncode == 79:
        return "offline"
    if result.returncode == 81:
        return "unlock_credential_store"
    if result.returncode == 82:
        return "access_denied_contact_operator"
    if result.returncode == 83:
        return "access_check_failed_retry"
    if result.returncode == 80:
        return "hosted_copy_unavailable"
    if result.returncode:
        with store.visibility():
            chain = store.replay()
            require_current(chain[next(reversed(chain))], assays)
        raise SnapshotStaleWithdrawn("update not verified, run genome-sync to inspect")
    return "current"


def _changes(before, after):
    changes = []
    for name, stream in sorted(after["streams"].items()):
        old = before["streams"].get(name, {})
        prior = old.get("reserved")
        current = stream["reserved"]
        if current != prior:
            changes.append({"assay": name, "release": current, "previous": prior})
        if stream["minimum_generation"] != old.get("minimum_generation", 0):
            changes.append({"assay": name, "minimum_generation": stream["minimum_generation"]})
        previous = old.get("withdrawals", {})
        for kind in ("entries", "corrections"):
            for target, value in stream["withdrawals"][kind].items():
                if previous.get(kind, {}).get(target) != value:
                    changes.append({"assay": name, kind: {target: value}})
    notices = after["history"]["withdrawals"]
    for key in sorted(notices.keys() - before["history"]["withdrawals"].keys()):
        changes.append({"notice": notices[key]})
    return changes


def _previous_db_sha256(root, descriptor, assay, previous, prior_dbs):
    """Resolve the verified previous genome.duckdb SHA-256 from prior_installs or the saved query cursor."""
    if not previous:
        return None
    for record in descriptor.get("prior_installs", {}).get(assay, ()):
        if record.get("manifest_sha256") == previous["manifest_sha256"]:
            manifest_path = root / BASE / assay / "generations" / record["install_id"] / "manifest.json"
            if exists(manifest_path):
                manifest = decode(read(manifest_path, previous["manifest_sha256"]))
                return manifest["database"]["sha256"]
    saved = (prior_dbs or {}).get(assay)
    if (
        isinstance(saved, list)
        and len(saved) == 3
        and saved[0] == previous["generation"]
        and saved[1] == previous["plan_sha256"]
    ):
        return saved[2]
    return None


def _details(root, descriptor, changes, prior_dbs=None):
    """Only the matching active publication may supply details for a release.

    Its list starts at the release before it. It cannot speak for a release that this store skipped."""
    for change in changes:
        if not change.get("release"):
            continue
        assay = change["assay"]
        record = descriptor["active_results"].get(assay)
        active = record and record["identity"] == change["release"]
        first, last = (change[side] and change[side]["generation"] for side in ("previous", "release"))
        covered = active and first and last == first + 1
        if first and not covered:
            change["warning"] = (f"No change list covers generation {first} to {last}. "
                                 "Check every earlier answer against the current folder and report.")
        if not active:
            continue
        for name in ("CHANGES.md", CHANGES_FILE):
            key = f"{record['local_path']}/{name}"
            if key in descriptor["files"]:
                change[name] = key
        if covered:
            if CHANGES_FILE not in change:
                change["warning"] = (f"No change list covers generation {first} to {last}. "
                                     "Check every earlier answer against the current folder and report.")
                continue
            key = change[CHANGES_FILE]
            raw = read(root / key, descriptor["files"][key]["sha256"])
            doc = decode_changes(raw)
            db_key = f"{record['local_path']}/v6/{DB}"
            curr_db = descriptor["files"][db_key]["sha256"]
            prev_db = _previous_db_sha256(root, descriptor, assay, change["previous"], prior_dbs)
            require(
                doc["donor_id"] == descriptor["donor"]
                and doc["previous"]["generation"] == first
                and doc["previous"]["plan_sha256"] == change["previous"]["plan_sha256"]
                and doc["current"]["generation"] == last
                and doc["current"]["plan_sha256"] == change["release"]["plan_sha256"]
                and doc["current"]["genome_duckdb_sha256"] == curr_db,
                "changes.json binding mismatch",
            )
            if prev_db is not None:
                require(
                    matches_interval(
                        doc,
                        previous_generation=first,
                        previous_db_sha256=prev_db,
                        current_generation=last,
                        current_db_sha256=curr_db,
                        previous_plan_sha256=change["previous"]["plan_sha256"],
                        current_plan_sha256=change["release"]["plan_sha256"],
                        require_contiguous=True,
                    ),
                    "changes.json binding mismatch",
                )
            else:
                change["warning"] = (f"No change list covers generation {first} to {last}. "
                                     "Check every earlier answer against the current folder and report.")
                continue
            if doc["confirmations"]:
                change["unsigned_confirmations"] = [
                    {
                        "question": row["question"],
                        "gene": row["gene"],
                        "before": row["before"],
                        "after": row["after"],
                        "reason": row["reason"],
                    }
                    for row in doc["confirmations"]
                ]


def notice(mode, checked_at):
    """The date of the last check goes with every answer that the host did not confirm."""
    return (f"{mode.replace('_', ' ')}. Last successful results check {checked_at or 'unknown'}. "
            "Newer corrections may exist.")


def status(store, chain, mode, descriptor, *, deliver=None, emit=None, answered=None):
    """Read or advance the last successful query under the reader's visibility lock.

    An open reader also hears every change since its own last answer, even if
    another reader has already moved the shared cursor past it."""
    if unsettled(store):
        raise SnapshotStaleWithdrawn("update not verified, run genome-sync to retry")
    state = _read(store)
    if deliver is None:
        return state["checked_at"]
    checked_at = state["checked_at"]
    prior = state["previous"]
    prior_dbs = state.get("databases") if isinstance(state.get("databases"), dict) else {}
    latest = next(reversed(chain))
    require(prior is None or prior in chain, "previous query missing from journal")
    changes = []
    keys = list(chain)
    start = min((keys.index(key) for key in (prior, answered) if key), default=-1)
    for before, after in pairwise(keys[start:]):
        changes.extend(_changes(chain[before], chain[after]))
    _details(store.root, descriptor, changes, prior_dbs)
    files = descriptor["files"]
    current_dbs = {
        name: [
            rec["identity"]["generation"],
            rec["identity"]["plan_sha256"],
            files[f"{rec['local_path']}/v6/{DB}"]["sha256"],
        ]
        for name, rec in descriptor["active_results"].items()
        if f"{rec['local_path']}/v6/{DB}" in files
    }
    warning = notice(mode, checked_at) if mode != "current" else None
    result = deliver({
        "mode": mode,
        "checked_at": checked_at,
        "warning": warning,
        "first_query": prior is None,
        "changes": changes,
    })
    if emit is not None:
        if prior != latest or prior_dbs != current_dbs:
            updated = encode({**state, "previous": latest, "databases": current_dbs})
            with staged_put(store.base / QUERIES, updated) as commit_cursor:
                try:
                    emit(result)
                except OSError as exc:
                    raise DeliveryError("failed to write query output") from exc
                try:
                    commit_cursor()
                except OSError as exc:
                    raise DeliveryError(
                        "query output written, but cursor update failed"
                    ) from exc
        else:
            try:
                emit(result)
            except OSError as exc:
                raise DeliveryError("failed to write query output") from exc
    elif prior != latest or prior_dbs != current_dbs:
        state["previous"] = latest
        state["databases"] = current_dbs
        put(store.base / QUERIES, encode(state))
    if warning is not None:
        print(warning, file=sys.stderr)
    return result
