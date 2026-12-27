"""A donor's negative controls and publication reservations. No positive pointer."""

from __future__ import annotations

import fcntl
import os
from copy import deepcopy

from .storage import (
    BASE,
    COMBINED,
    GUIDE,
    HISTORY,
    REPORT,
    SCHEMA,
    SELECTOR,
    SnapshotStaleWithdrawn,
    children,
    decode,
    digest,
    directory,
    distinct,
    encode,
    exists,
    fields,
    hexdigest,
    instant,
    integer,
    load,
    lock,
    put,
    read,
    regular,
    remote_path,
    remove,
    require,
    segment,
    sha,
    sync,
)

JOURNAL = "withdrawals.journal.jsonl"
PENDING = "withdrawals.pending.json"
SEQUENCE = "sequence.json"
QUERIES = ".queries.json"
INTERACTIVE = ".last-interactive.json"
UPDATES = ".updates.pending.json"
WITHDRAWN = "# Withdrawn results"
SALVAGED_NOTICE = "Plan denied from malformed notice "
IDENTITY = (
    "sample_id authorized_at plan_sha256 completion_sha256 generation manifest_sha256"
)
COUNTERS = (
    "omitted_file_count",
    "omitted_bytes",
    "unavailable_file_count",
    "unavailable_bytes",
)


def assay_id(value):
    remote_path(segment(value))
    require(
        value.casefold() not in {REPORT.split("/")[1], SEQUENCE, QUERIES, INTERACTIVE, UPDATES, COMBINED},
        "reserved assay",
    )
    return value


def eligible(record):
    require(
        record.get("remote_activation_validated") is True
        and record.get("local_materialization_complete") is True
        and all(type(record.get(k)) is int and record[k] == 0 for k in COUNTERS),
        "incomplete materialization",
    )


def identity(obj):
    fields(obj, IDENTITY)
    segment(obj["sample_id"])
    instant(obj["authorized_at"])
    integer(obj["generation"], 1)
    for key in ("plan_sha256", "completion_sha256", "manifest_sha256"):
        hexdigest(obj[key])
    return obj


def message(text):
    require(
        isinstance(text, str) and text.strip() and text.isprintable(),
        "invalid reason or validation",
    )


def notice_plan(item, donor, assay):
    require(
        isinstance(item, dict)
        and item.get("donor_id") == donor
        and item.get("assay_id") == assay_id(assay),
        "withdrawal scope mismatch",
    )
    return hexdigest(item.get("plan_sha256"))


def notice_key(item, donor, assay, sample=None):
    old = notice_plan(item, donor, assay)
    fields(
        item,
        "schema_version donor_id assay_id sample_id plan_sha256 status reason withdrawn_at replacement_plan_sha256",
    )
    require(
        item["schema_version"] == "donor-results-withdrawal/v1", "withdrawal schema"
    )
    require(
        segment(item["sample_id"]) == (sample or item["sample_id"]),
        "withdrawal sample mismatch",
    )
    instant(item["withdrawn_at"])
    # The history digest binds this exact Unicode text.
    reason = item["reason"]
    require(
        isinstance(reason, str)
        and reason.strip()
        and all(ord(c) >= 32 for c in reason),
        "invalid withdrawal reason",
    )
    new = item["replacement_plan_sha256"]
    require(
        (item["status"] == "withdrawn" and new == "")
        or (item["status"] == "superseded" and hexdigest(new) != old),
        "invalid withdrawal status",
    )
    return sha(encode(item, wire=True))


def history(donor, obj=...):
    if obj is ...:
        return {
            "schema_version": "genome-sync-results-withdrawals/v1",
            "donor_id": donor,
            "withdrawals": {},
        }
    fields(obj, "schema_version donor_id withdrawals")
    require(
        obj["schema_version"] == "genome-sync-results-withdrawals/v1"
        and obj["donor_id"] == donor
        and isinstance(obj["withdrawals"], dict),
        "withdrawal history scope",
    )
    for key, item in obj["withdrawals"].items():
        require(key == notice_key(item, donor, item["assay_id"]), "withdrawal digest")
    return obj


def target_name(target):
    name, _, revision = target.rpartition("@")
    require(
        name.strip() and revision.strip() and "@" not in name and target.isprintable(),
        "invalid withdrawal target",
    )
    return name


def ledger(obj):
    fields(obj, "as_of entries corrections")
    instant(obj["as_of"])
    require(
        isinstance(obj["entries"], dict) and isinstance(obj["corrections"], dict),
        "invalid ledger",
    )
    for target, reason in obj["entries"].items():
        target_name(target)
        message(reason)
    for new, edges in obj["corrections"].items():
        require(
            isinstance(edges, dict) and edges and "/" in target_name(new),
            "invalid correction",
        )
        for old, how in edges.items():
            require(
                old in obj["entries"]
                and old != new
                and target_name(old) == target_name(new),
                "invalid correction edge",
            )
            message(how)
    pending = set(obj["corrections"])
    while pending:
        ready = {key for key in pending if pending.isdisjoint(obj["corrections"][key])}
        require(ready, "correction cycle")
        pending -= ready
    return obj


def provisional(stream):
    return set(stream["provisional_reasons"])


def covers(new, old, *, placeholders=()):
    return (
        instant(new["as_of"]) >= instant(old["as_of"])
        and old["entries"].keys() <= new["entries"].keys()
        and all(
            key in placeholders or new["entries"][key] == reason
            for key, reason in old["entries"].items()
        )
        and all(
            edges.items() <= new["corrections"].get(key, {}).items()
            for key, edges in old["corrections"].items()
        )
    )


def stream(sample):
    return {
        "sample_id": segment(sample),
        "minimum_generation": 0,
        "generation_floor": 0,
        "reserved": None,
        "binding_sha256": None,
        "provisional_reasons": [],
        "withdrawals": {
            "as_of": "0001-01-01T00:00:00.000000Z",
            "entries": {},
            "corrections": {},
        },
    }


class PlanWithdrawn(SnapshotStaleWithdrawn):
    """Only the validated notice is suitable for display by the query CLI."""

    def __init__(self, item):
        super().__init__(f"results package {item['status']} for {item['assay_id']} "
                         f"at {item['withdrawn_at']}: {item['reason']}")


def veto(state, assay, plan):
    for item in state["history"]["withdrawals"].values():
        if item["assay_id"] == assay and item["plan_sha256"] == plan:
            raise PlanWithdrawn(item)


def retirements(state):
    """Only a terminal notice for the reserved plan can retire a stream."""
    return [
        item for item in state["history"]["withdrawals"].values()
        if item["status"] == "withdrawn"
        and not item["reason"].startswith(SALVAGED_NOTICE)
        and (reserved := state["streams"][item["assay_id"]]["reserved"])
        and reserved["plan_sha256"] == item["plan_sha256"]
    ]


def active_withdrawals(state, descriptor=None):
    """Retirement notices that still apply to active results, or all when none are active."""
    notices = retirements(state)
    if not notices or descriptor is None:
        return notices
    active = descriptor.get("active_results", {})
    if not active:
        return notices
    return [item for item in notices if item["assay_id"] in active]


def withdrawal_guide(notices):
    lines = [WITHDRAWN, "", "Do not use the withdrawn files. Run genome-sync before answering.", ""]
    lines.extend("    " + str(PlanWithdrawn(item)) for item in notices)
    return ("\n".join(lines) + "\n").encode()


def retired(state):
    return {item["assay_id"] for item in retirements(state)}


def require_current(state, assays):
    for notice in retirements(state):
        if notice["assay_id"] in assays:
            raise PlanWithdrawn(notice)


def admit(state, assay, candidate, chain, binding=None):
    veto(state, assay, candidate["plan_sha256"])
    active = state["streams"][assay]
    identity(candidate)
    require(active["sample_id"] == candidate["sample_id"], "sample mismatch")
    prior = active["reserved"]
    if binding:
        for entry in chain.values():
            previous = entry["streams"].get(assay)
            if (
                previous
                and previous["reserved"]
                and previous["reserved"]["plan_sha256"] == candidate["plan_sha256"]
            ):
                require(previous["binding_sha256"] == binding, "immutable plan binding")
    if candidate["generation"] < active["minimum_generation"]:
        raise SnapshotStaleWithdrawn("below minimum generation")
    if candidate != prior:
        require(
            candidate["generation"] > active["generation_floor"],
            "generation floor or collision",
        )
        for entry in chain.values():
            old = entry["streams"].get(assay, {}).get("reserved")
            if old and old["plan_sha256"] == candidate["plan_sha256"]:
                require(
                    candidate["completion_sha256"] != old["completion_sha256"]
                    and candidate["manifest_sha256"] != old["manifest_sha256"],
                    "repeated completion or manifest",
                )
        require(
            not prior
            or instant(candidate["authorized_at"]) > instant(prior["authorized_at"]),
            "publication rollback",
        )


def sample_bound(state, name):
    """A provisional sample can be corrected only before its first restriction."""
    current = state["streams"][name]
    claims = current["withdrawals"]
    return bool(
        current["reserved"]
        or current["minimum_generation"]
        or claims["entries"]
        or claims["corrections"]
        or any(
            notice["assay_id"] == name
            for notice in state["history"]["withdrawals"].values()
        )
    )


def epoch_floor(state, sample):
    # A retired assay still witnesses the highest accepted epoch for its sample.
    return max(
        (
            stream["withdrawal_epoch"]
            for stream in state["streams"].values()
            if stream["sample_id"] == sample and "withdrawal_epoch" in stream
        ),
        default=None,
    )


def validate(state, donor, chain):
    fields(state, "donor_id previous history streams")
    before = chain[next(reversed(chain))] if chain else None
    require(
        state["donor_id"] == donor
        and state["previous"] == (digest(before) if before else None),
        "journal continuity",
    )
    streams = state["streams"]
    require(isinstance(streams, dict), "invalid streams")
    distinct(streams)
    notices = history(donor, state["history"])["withdrawals"]
    if before:
        require(
            before["history"]["withdrawals"].items() <= notices.items()
            and before["streams"].keys() <= streams.keys(),
            "journal dropped facts",
        )
    for key, item in notices.items():
        name = item["assay_id"]
        require(name in streams, "missing notice stream")
        if before and key not in before["history"]["withdrawals"]:
            old = before["streams"].get(name)
            require(
                not old
                or not sample_bound(before, name)
                or item["sample_id"] == old["sample_id"],
                "withdrawal sample mismatch",
            )
    for name, current in streams.items():
        assay_id(name)
        keys = "sample_id withdrawals minimum_generation generation_floor reserved binding_sha256 provisional_reasons"
        if "withdrawal_epoch" in current:
            keys += " withdrawal_epoch"
            integer(current["withdrawal_epoch"])
            require(current["reserved"], "unreserved withdrawal epoch")
        fields(current, keys)
        old = (before or {}).get("streams", {}).get(name, stream(current["sample_id"]))
        if current["sample_id"] != old["sample_id"]:
            require(
                current["reserved"] is None and not sample_bound(before, name),
                "withdrawal sample mismatch",
            )
        pending = provisional(current)
        confirmed = old["withdrawals"]["entries"].keys() - provisional(old)
        require(
            covers(
                ledger(current["withdrawals"]),
                old["withdrawals"],
                placeholders=provisional(old),
            )
            and current["provisional_reasons"] == sorted(pending)
            and pending <= current["withdrawals"]["entries"].keys() - confirmed
            and integer(current["minimum_generation"]) >= old["minimum_generation"],
            "currency rollback",
        )
        floor, reserved = integer(current["generation_floor"]), current["reserved"]
        require(
            floor == (identity(reserved)["generation"] if reserved is not None else 0),
            "unknown floor",
        )
        if reserved:
            hexdigest(current["binding_sha256"])
        else:
            require(current["binding_sha256"] is None, "unreserved binding")
        if reserved == old["reserved"]:
            require(
                current["binding_sha256"] == old["binding_sha256"], "changed binding"
            )
            require(
                current.get("withdrawal_epoch") == old.get("withdrawal_epoch"),
                "changed withdrawal epoch",
            )
        if reserved != old["reserved"]:
            require(
                reserved
                and reserved["sample_id"] == current["sample_id"]
                and floor > old["generation_floor"],
                "floor regression",
            )
            if before:
                prior_epoch = epoch_floor(before, current["sample_id"])
                if prior_epoch is not None:
                    require(
                        current.get("withdrawal_epoch", -1) >= prior_epoch,
                        "withdrawal epoch rollback",
                    )
                admit(
                    {
                        **state,
                        "streams": {
                            name: {
                                **old,
                                "sample_id": current["sample_id"],
                                "minimum_generation": current["minimum_generation"],
                            }
                        },
                    },
                    name,
                    reserved,
                    chain,
                    current["binding_sha256"],
                )


def projections(root, state):
    donor = state["donor_id"]
    result = {root / HISTORY: state["history"]}
    for name, obj in state["streams"].items():
        base = root / BASE / name
        result[base / "withdrawals.json"] = dict(donor_id=donor, **obj["withdrawals"])
        result[base / "generation.json"] = {
            "donor_id": donor,
            "generation": obj["generation_floor"],
            "minimum_generation": obj["minimum_generation"],
            "reserved": obj["reserved"],
        }
    return result


class Journal:
    def __init__(self, root, donor):
        self.root, self.donor = root, segment(donor)
        self.base = root / BASE
        self.pending = self.base / PENDING
        self.path = self.base / JOURNAL
        self.selector = root / SELECTOR

    def require_journal(self):
        """Only a folder of an older client has a manifest without a journal."""
        prior = load(self.selector) if exists(self.selector) else {}
        old = isinstance(prior, dict) and prior.get("schema") not in (None, SCHEMA)
        require(not old, "An older genome-sync made this folder. Keep this folder and run genome-sync setup "
                f"--dest NEW {self.donor}, where NEW is an empty folder.")
        require(not prior, "missing journal, unknown floor")

    def visibility(self, exclusive=False):
        return lock(
            self.base / ".visibility", fcntl.LOCK_EX if exclusive else fcntl.LOCK_SH
        )

    def writer(self):
        return lock(self.base / ".lock", fcntl.LOCK_EX)

    def record(self, chain, state):
        """Caller holds exclusive visibility. Pending is removed last."""
        previous = next(reversed(chain), None)
        if previous and state == chain[previous]:
            return previous
        state["previous"] = previous
        validate(state, self.donor, chain)
        key = digest(state)
        payload = encode({"ledger": state, "sha256": key})
        # Remove the derived current report before the new floor becomes visible.
        # A damaged local projection must never prevent recording a withdrawal.
        try:
            # The journal still witnesses a release if the selector was lost.
            if (
                previous
                and any(row["reserved"] for row in chain[previous]["streams"].values())
                and exists(self.root / REPORT)
            ):
                remove(self.root / REPORT)
        finally:
            put(self.pending, payload)
        self._append(payload, create=not previous)
        self._project(state)
        chain[key] = deepcopy(state)
        return key

    def _append(self, payload, *, create, truncate=None):
        flags = os.O_WRONLY | os.O_APPEND | (os.O_CREAT | os.O_EXCL if create else 0)
        with regular(self.path, flags) as journal:
            if truncate is not None:
                os.ftruncate(journal.fileno(), truncate)
            journal.write(payload + b"\n")
            journal.flush()
            sync(journal.fileno())
        with directory(self.base) as fd:
            sync(fd)

    def _project(self, state):
        for path, projection in projections(self.root, state).items():
            put(path, encode(projection))
        if notices := retirements(state):
            put(self.root / GUIDE, withdrawal_guide(notices))
        if exists(self.pending):
            remove(self.pending)

    def replay(self, *, repair=False, controls_only=False):
        with regular(self.base / ".lock"):
            pass
        pending = exists(self.pending)
        if pending and not repair:
            raise SnapshotStaleWithdrawn("pending withdrawal")
        present = exists(self.path)
        raw = read(self.path) if present else b""
        lines = raw.split(b"\n")
        tail = lines.pop()
        require(not tail or pending, "torn journal")
        chain = {}

        def accept(line):
            entry = decode(line)
            fields(entry, "ledger sha256")
            state = entry["ledger"]
            require(
                entry["sha256"] == digest(state) and encode(entry) == line,
                "journal checksum",
            )
            validate(state, self.donor, chain)
            chain[entry["sha256"]] = state

        for line in lines:
            accept(line)
        append = False
        if pending:
            payload = read(self.pending)
            if not lines or payload != lines[-1]:
                require(payload.startswith(tail), "torn journal differs from pending")
                try:
                    accept(payload)
                except (ValueError, RuntimeError, TypeError, KeyError) as exc:
                    raise SnapshotStaleWithdrawn(
                        f"invalid pending withdrawal: {exc}"
                    ) from exc
                append = True
            else:
                require(not tail, "unexpected bytes after pending")
        if not chain:
            self.require_journal()
        require(chain, "missing journal, unknown floor")
        state = chain[next(reversed(chain))]
        if not controls_only and exists(self.selector):
            selector = load(self.selector)
            require(selector["donor"] == self.donor, "foreign donor")
            require(selector["schema"] == SCHEMA, "invalid descriptor schema")
            require(selector["journal_sha256"] in chain, "descriptor ahead of journal")
        expected = projections(self.root, state)
        for path, value in expected.items():
            if (repair or controls_only) and not exists(path):
                continue
            observed = load(path)
            if encode(observed) != encode(value):
                require(
                    repair
                    and any(
                        encode(observed)
                        == encode(projections(self.root, old).get(path))
                        for old in chain.values()
                        if path in projections(self.root, old)
                    ),
                    "projection ahead of journal or mismatch",
                )
        if not controls_only:
            self.check_anchors(chain, state)
        if repair:
            if append:
                self._append(
                    payload,
                    create=not present,
                    truncate=len(raw) - len(tail) if tail else None,
                )
            self._project(state)
        return chain

    def check_anchors(self, chain, state):
        """Even unselected receipts can witness loss of a journal suffix."""
        seen = set()
        for path in children(self.base):
            if path.name in (
                ".visibility",
                ".lock",
                JOURNAL,
                PENDING,
                SEQUENCE,
                QUERIES,
                INTERACTIVE,
                UPDATES,
            ) or path.name.startswith(".genome-temp-"):
                continue
            require(path.name in state["streams"], "unknown stream or floor")
            if exists(path / "generations"):
                for gen in children(path / "generations"):
                    hexdigest(gen.name, 32)
                    if exists(gen / "install.json"):
                        receipt = load(gen / "install.json")
                        number = integer(receipt["sequence"], 1)
                        require(
                            number not in seen
                            and number <= integer(load(self.base / SEQUENCE)),
                            "invalid install sequence",
                        )
                        seen.add(number)
                        require(
                            receipt["donor_id"] == self.donor
                            and receipt["journal_sha256"] in chain
                            and path.name
                            in chain[receipt["journal_sha256"]]["streams"],
                            "receipt ahead of journal",
                        )

    def recover(self):
        with self.writer(), self.visibility(True):
            self.replay(repair=True)
