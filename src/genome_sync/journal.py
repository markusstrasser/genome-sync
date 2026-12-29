"""A donor's negative controls and publication reservations. No positive pointer."""

from __future__ import annotations

import fcntl
import os
import re
from collections import defaultdict
from copy import deepcopy
from dataclasses import dataclass

from .storage import (
    BASE,
    GUIDE,
    HISTORY,
    REPORT,
    RESERVED_ASSAY_IDS,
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


LEGACY_KIND_TO_PLATFORM = {
    "SR": "illumina_sr",
    "HIFI": "pacbio_hifi",
}
PLATFORMS = frozenset(LEGACY_KIND_TO_PLATFORM.values())
_SITE_SCOPE_RE = re.compile(r"[A-Za-z0-9_-]+")
_REF_BASES_RE = re.compile(r"[ACGTN]+")
_ALT_BASES_RE = re.compile(r"[ACGT]+")
_GRCH38_CONTIG_LENGTHS = {
    "chr1": 248_956_422,
    "chr2": 242_193_529,
    "chr3": 198_295_559,
    "chr4": 190_214_555,
    "chr5": 181_538_259,
    "chr6": 170_805_979,
    "chr7": 159_345_973,
    "chr8": 145_138_636,
    "chr9": 138_394_717,
    "chr10": 133_797_422,
    "chr11": 135_086_622,
    "chr12": 133_275_309,
    "chr13": 114_364_328,
    "chr14": 107_043_718,
    "chr15": 101_991_189,
    "chr16": 90_338_345,
    "chr17": 83_257_441,
    "chr18": 80_373_285,
    "chr19": 58_617_616,
    "chr20": 64_444_167,
    "chr21": 46_709_983,
    "chr22": 50_818_468,
    "chrX": 156_040_895,
    "chrY": 57_227_415,
    "chrM": 16_569,
}
_CIRCULAR_CONTIGS = frozenset({"chrM"})


@dataclass(frozen=True, slots=True)
class SiteCallTarget:
    """Parsed 0-based `site_call/[<scope>/]<contig>:<pos0>:<ref>:<alt>@<rev>` target."""

    scope: str | None
    contig: str
    pos0: int
    ref: str
    alt: str
    revision: str

    @property
    def site_key(self) -> str:
        return f"{self.contig}:{self.pos0}:{self.ref}:{self.alt}"

    @property
    def head(self) -> str:
        if self.scope is None:
            return f"site_call/{self.site_key}"
        return f"site_call/{self.scope}/{self.site_key}"


def _parse_site_key(key: str) -> tuple[str, int, str, str]:
    parts = key.split(":")
    require(len(parts) == 4 and parts[1].isascii() and parts[1].isdigit(), "invalid site_call withdrawal key")
    contig, pos_text, ref, alt = parts
    require(contig in _GRCH38_CONTIG_LENGTHS, f"invalid site_call contig {contig!r}")
    pos0 = int(pos_text)
    require(pos_text == str(pos0), "noncanonical site_call position")
    limit = _GRCH38_CONTIG_LENGTHS[contig]
    require(0 <= pos0 < limit, "site_call position out of bounds")
    require(
        _REF_BASES_RE.fullmatch(ref) is not None
        and _ALT_BASES_RE.fullmatch(alt) is not None
        and ref != alt,
        "invalid site_call allele bases",
    )
    if contig not in _CIRCULAR_CONTIGS:
        require(pos0 + len(ref) <= limit, "site_call allele exceeds contig length")
    return contig, pos0, ref, alt


def parse_site_call_target(target: str) -> SiteCallTarget:
    """Validate and parse a 0-based `site_call/[<scope>/]<contig>:<pos0>:<ref>:<alt>@<rev>` target."""
    require(type(target) is str and target.count("@") == 1, "invalid site_call target")
    head, _, revision = target.partition("@")
    require(bool(revision) and revision == revision.strip() and head.startswith("site_call/"), "invalid site_call target")
    segments = head.removeprefix("site_call/").split("/")
    require(len(segments) in (1, 2), "invalid site_call withdrawal scope")
    if len(segments) == 1:
        scope, key = None, segments[0]
    else:
        scope, key = segments
        require(
            _SITE_SCOPE_RE.fullmatch(scope) is not None and scope.casefold() not in RESERVED_ASSAY_IDS,
            f"invalid site_call withdrawal scope {scope!r}",
        )
    contig, pos0, ref, alt = _parse_site_key(key)
    return SiteCallTarget(scope, contig, pos0, ref, alt, revision)


def resolve_site_call_scopes(target: str, assays, *, known_assay_ids=None, require_known_scope: bool = True) -> frozenset[str]:
    """Map a `site_call/` withdrawal target to every affected `assay_id` fail-closed.

    - Unscoped (`site_call/<key>@<rev>`) applies to every assay in `assays`.
    - Legacy kind scopes (`SR`, `HIFI`) map fail-closed to every `assay_id` of the
      corresponding platform (`illumina_sr`, `pacbio_hifi`), plus literal `SR`/`HIFI` if present.
    - Explicit `assay_id` scopes apply to that exact `assay_id`; unknown scopes fail closed.
    """
    parsed = parse_site_call_target(target)
    if parsed.scope is None:
        return frozenset(assays.keys())
    if parsed.scope in LEGACY_KIND_TO_PLATFORM:
        target_platform = LEGACY_KIND_TO_PLATFORM[parsed.scope]
        affected = set()
        for aid, binding in assays.items():
            platform = binding.get("platform") if isinstance(binding, dict) else None
            require(type(platform) is str and platform in PLATFORMS, f"unknown assay platform {platform!r}")
            if platform == target_platform:
                affected.add(aid)
        if parsed.scope in assays:
            affected.add(parsed.scope)
        return frozenset(affected)
    if parsed.scope in assays:
        return frozenset({parsed.scope})
    if known_assay_ids is not None and parsed.scope in known_assay_ids:
        return frozenset()
    if require_known_scope:
        require(False, f"unknown site_call withdrawal scope {parsed.scope!r}")
    return frozenset()


def validate_site_call_withdrawals(ledger_obj, assays, *, known_assay_ids=None, require_known_scope: bool = True) -> None:
    """Validate every `site_call/` entry and correction in a withdrawal ledger fail-closed."""
    for target in ledger_obj["entries"]:
        if target.startswith("site_call/"):
            resolve_site_call_scopes(
                target, assays, known_assay_ids=known_assay_ids, require_known_scope=require_known_scope,
            )
    for new_target, edges in ledger_obj["corrections"].items():
        for old_target in edges:
            if new_target.startswith("site_call/") or old_target.startswith("site_call/"):
                parsed_new = parse_site_call_target(new_target)
                parsed_old = parse_site_call_target(old_target)
                require(parsed_new.revision != "*", "correction new_target cannot use wildcard revision")
                require(parsed_new.head == parsed_old.head, "mismatched site_call correction head")
                resolve_site_call_scopes(
                    new_target, assays, known_assay_ids=known_assay_ids, require_known_scope=require_known_scope,
                )


def _target_resolves_withdrawals(candidate: str, targets: set[str], replaced_by_new) -> bool:
    if candidate in targets:
        return False
    resolved = set()
    queue = list(replaced_by_new.get(candidate, ()))
    seen = set(queue)
    while queue:
        current = queue.pop()
        resolved.add(current)
        for earlier in replaced_by_new.get(current, ()):
            if earlier not in seen:
                seen.add(earlier)
                queue.append(earlier)
    return not (targets - resolved)


def _head_is_withdrawn(head: str, targets: set[str], replaced_by_new, revision_id: str | None = None) -> bool:
    if f"{head}@*" in targets:
        return True
    if revision_id is None:
        return not any(_target_resolves_withdrawals(candidate, targets, replaced_by_new) for candidate in replaced_by_new)
    return not _target_resolves_withdrawals(f"{head}@{revision_id}", targets, replaced_by_new)


def assay_site_withdrawals(ledger_obj, assays, *, known_assay_ids=None) -> dict[str, frozenset[str]]:
    """Return active (unreinstated) withdrawn 0-based site keys per `assay_id`, expanding legacy SR/HIFI scopes."""
    validate_site_call_withdrawals(ledger_obj, assays, known_assay_ids=known_assay_ids, require_known_scope=True)
    entries_by_head: dict[str, set[str]] = defaultdict(set)
    parsed_by_head: dict[str, SiteCallTarget] = {}
    for target in ledger_obj["entries"]:
        if target.startswith("site_call/"):
            parsed = parse_site_call_target(target)
            entries_by_head[parsed.head].add(target)
            parsed_by_head[parsed.head] = parsed
    corrections_by_head: dict[str, dict[str, set[str]]] = defaultdict(lambda: defaultdict(set))
    for new_target, edges in ledger_obj["corrections"].items():
        if new_target.startswith("site_call/"):
            head = new_target.partition("@")[0]
            corrections_by_head[head][new_target].update(edges)
    per_assay: dict[str, set[str]] = {aid: set() for aid in assays}
    for head, targets in entries_by_head.items():
        if not _head_is_withdrawn(head, targets, corrections_by_head.get(head, {})):
            continue
        parsed = parsed_by_head[head]
        sample_target = next(iter(targets))
        for aid in resolve_site_call_scopes(sample_target, assays, known_assay_ids=known_assay_ids):
            per_assay[aid].add(parsed.site_key)
    return {aid: frozenset(keys) for aid, keys in sorted(per_assay.items())}


def site_call_withdrawn(ledger_obj, assays, aid: str, site_key: str, revision_id: str | None = None, *, known_assay_ids=None) -> bool:
    """Return True iff `site_key` on `aid` (at optional `revision_id`) is withdrawn under `ledger_obj`."""
    require(aid in assays, f"unknown assay {aid!r}")
    contig, pos0, ref, alt = _parse_site_key(site_key)
    canonical_key = f"{contig}:{pos0}:{ref}:{alt}"
    validate_site_call_withdrawals(ledger_obj, assays, known_assay_ids=known_assay_ids, require_known_scope=True)
    entries_by_head: dict[str, set[str]] = defaultdict(set)
    for target in ledger_obj["entries"]:
        if not target.startswith("site_call/"):
            continue
        parsed = parse_site_call_target(target)
        if parsed.site_key != canonical_key:
            continue
        if aid in resolve_site_call_scopes(target, assays, known_assay_ids=known_assay_ids):
            entries_by_head[parsed.head].add(target)
    if not entries_by_head:
        return False
    corrections_by_head: dict[str, dict[str, set[str]]] = defaultdict(lambda: defaultdict(set))
    for new_target, edges in ledger_obj["corrections"].items():
        head = new_target.partition("@")[0]
        if head in entries_by_head:
            corrections_by_head[head][new_target].update(edges)
    return any(
        _head_is_withdrawn(head, targets, corrections_by_head.get(head, {}), revision_id=revision_id)
        for head, targets in entries_by_head.items()
    )


def row_withdrawn_for_assays(ledger_obj, assays, site_key: str, source_assays, revision_by_assay=None, *, known_assay_ids=None) -> bool:
    """Return True iff ANY contributing assay of a cross-assay row is withdrawn at `site_key`."""
    contributing = tuple(source_assays)
    require(len(contributing) > 0, "empty source_assays")
    for aid in contributing:
        require(aid in assays, f"unknown assay {aid!r}")
    return any(
        site_call_withdrawn(
            ledger_obj,
            assays,
            aid,
            site_key,
            revision_id=revision_by_assay.get(aid) if revision_by_assay is not None else None,
            known_assay_ids=known_assay_ids,
        )
        for aid in contributing
    )


def assay_id(value):
    remote_path(segment(value))
    require(
        value.casefold() not in (RESERVED_ASSAY_IDS | {REPORT.split("/")[1], SEQUENCE, QUERIES, INTERACTIVE, UPDATES}),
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
                    prior is not None and prior["plan_sha256"] == candidate["plan_sha256"],
                    "older plan",
                )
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
