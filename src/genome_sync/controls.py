"""Capture all negative controls before resolving any positive publication."""

from __future__ import annotations

import fcntl
import io
import os
import re
from contextlib import contextmanager
from copy import deepcopy
from datetime import UTC

from . import updates
from .journal import (
    SALVAGED_NOTICE,
    Journal,
    admit,
    assay_id,
    covers,
    eligible,
    history,
    ledger,
    message,
    notice_key,
    notice_plan,
    provisional,
    retirements,
    sample_bound,
    stream,
    target_name,
)
from .storage import (
    BASE,
    GUIDE,
    HISTORY,
    SCHEMA,
    SELECTOR,
    Refused,
    SnapshotStaleWithdrawn,
    alias,
    canonical,
    children,
    decode,
    directory,
    distinct,
    encode,
    exists,
    fields,
    instant,
    integer,
    is_legacy_temp_path,
    is_owned_temp_path,
    load,
    mkdir,
    read,
    regular,
    remote_path,
    remove,
    require,
    segment,
    sha,
    source_path,
    sync,
)

CONTROL = re.compile(r"results/([^/]+)/(_WITHDRAWN\.json|_currency\.json)")
ATOMIC_TEMP = re.compile(r"\.genome-temp-[0-9a-f]{32}")
ERRORS = (
    Refused,
    ValueError,
    KeyError,
    TypeError,
    AttributeError,
    OSError,
    OverflowError,
    RecursionError,
    SystemExit,
)


CONTROL_LIMIT = 16 * 1024 * 1024


@contextmanager
def bootstrap(root):
    """Serialize creation of the journal and its locks."""
    with directory(root) as fd:
        fcntl.flock(fd, fcntl.LOCK_EX)
        require(os.path.samestat(os.fstat(fd), root.lstat()), "destination changed")
        yield


def selector_bytes(root):
    return read(root / SELECTOR) if exists(root / SELECTOR) else b"{}"


def empty_bootstrap(root):
    base = root / BASE
    require(
        all(
            path.name in {".lock", ".visibility"}
            or path.name.startswith(".genome-temp-")
            for path in children(base)
        ),
        "missing journal or lock, unknown floor",
    )
    for name in (".lock", ".visibility"):
        with regular(base / name, os.O_CREAT) as handle:
            sync(handle.fileno())
    with directory(base) as fd:
        sync(fd)


def initialize(root, donor, *, dry):
    """Create the durable withdrawal journal before inspecting remote claims."""
    if dry:
        return
    with bootstrap(root):
        store = Journal(root, donor)
        if not exists(store.path) and not exists(store.pending):
            store.require_journal()
            state = origin(root, donor)
            validate_unselected(root, state, cleanup=True)  # Before the first write.
            mkdir(store.base)
            empty_bootstrap(root)
            with store.visibility(True):
                store.record({}, state)


def validate_local(root, prior, donor, bucket):
    if prior:
        require(
            prior["donor"] == donor and prior["bucket"] == bucket,
            "descriptor scope mismatch",
        )
        require(
            type(prior.get("schema")) is int and prior["schema"] == SCHEMA,
            "invalid descriptor schema",
        )
        require(not prior.get("omitted_files"), "incomplete materialization")
        require(
            type(prior["materialization"]["complete"]) is bool,
            "malformed materialization flag",
        )
    require(not set(str(root)) & set("*?[]{}"), "glob in bound path")
    for name, record in prior.get("active_results", {}).items():
        assay_id(name)
        manifest = record["local_path"] + "/v6/manifest.json"
        require(
            manifest in prior["files"] or manifest in prior["unavailable_files"],
            "active bundle requires native v6 results",
        )
    paths = []
    for group in ("files", "unavailable_files", "retained_files"):
        for name, row in prior.get(group, {}).items():
            paths.append(canonical(name, bound=False))
            rel = name.removeprefix("_retained/")
            if group == "retained_files":
                require(name != rel, "retained file outside attic")
            if name != rel:
                require(
                    group == "retained_files" or row.get("retained") is True,
                    "unexpected attic record",
                )
                require(row.get("original_path") == rel, "attic path mismatch")
            parts = rel.split("/")
            if parts[0] == "results":
                require(
                    re.fullmatch(r"results/[^/]+/[a-f0-9]{32}/.+", rel)
                    and (
                        name != rel
                        or rel.startswith(
                            prior["active_results"][parts[1]]["local_path"] + "/"
                        )
                    ),
                    "protected bundle",
                )
                assay_id(parts[1])
                remote_path("/".join(parts[3:]), suffix=True)
            elif parts[0] == "sources":
                source_path(rel, row["sha256"])
            else:
                remote_path(rel, bound=False)
                require(
                    len(parts) >= 3 and parts[0] == "labs",
                    "protected local path",
                )
                assay_id(parts[1])
    require(len(paths) == len(set(paths)), "overlapping descriptor partitions")
    distinct(paths, bound=False)
    protected = {
        alias(key): key for key in (BASE, HISTORY, SELECTOR, "_retained", GUIDE, "results", "sources", "labs")
    }
    for name in root.iterdir():
        require(
            protected.get(alias(name.name), name.name) == name.name,
            "local control case alias",
        )


def enroll(state, name, sample):
    streams = state["streams"]
    require(
        all(alias(name) != alias(key) or key == name for key in streams),
        "assay case alias",
    )
    obj = streams.setdefault(assay_id(name), stream(sample))
    if obj["sample_id"] != sample:
        require(not sample_bound(state, name), "withdrawal sample mismatch")
        obj["sample_id"] = segment(sample)
    return obj


def origin(root, donor):
    known = (
        history(donor, load(root / HISTORY))
        if exists(root / HISTORY)
        else history(donor)
    )
    state = {"donor_id": donor, "previous": None, "history": known, "streams": {}}
    for notice in known["withdrawals"].values():
        enroll(state, notice["assay_id"], notice["sample_id"])
    return state


def foreign(rel):
    return (f"{rel} was in this folder before genome-sync. Move it away or choose an empty folder. "
            "Nothing was changed.")


def validate_unselected(root, state, *, cleanup=False):
    """Accept only known first-run files and interrupted private transfers."""
    stale_temps = []
    for path in children(root):
        require(
            alias(path.name)
            not in {
                "generation.json",
                "withdrawals.json",
                "generations",
                "current",
                "withdrawals.journal.jsonl",
                "withdrawals.pending.json",
            },
            "detached store with unknown floor",
        )
        if (
            path.name in {BASE, HISTORY}
            or is_owned_temp_path(path)
            or is_legacy_temp_path(path)
        ):
            continue
        if ATOMIC_TEMP.fullmatch(path.name):
            # Interrupted storage.atomic() writes leave 32-hex regular files in root.
            with regular(path):
                pass
            if cleanup:
                stale_temps.append(path)
            continue
        # Before the first selector this client writes a guide only for a withdrawal.
        if path.name == GUIDE and retirements(state):
            continue
        require(path.is_dir() and path.name in {"labs", "sources", "results"}, foreign(path.name))
        for child in children(path):
            require(child.is_dir(), foreign(f"{path.name}/{child.name}"))
            if path.name == "labs":
                assay_id(child.name)
            elif path.name == "sources":
                require(child.name in {"papers", "documents"}, "invalid source directory")
            else:
                candidate = root / BASE / assay_id(child.name) / "candidate.json"
                require(
                    child.name in state["streams"] and exists(candidate)
                    and all(folder.name == load(candidate)["install_id"] for folder in children(child)),
                    "nonempty store with unknown floor",
                )
    for path in stale_temps:
        remove(path)


def remember_entries(current, incoming, errors):
    """A valid target always denies. A salvaged reason is provisional."""
    entries = current["withdrawals"]["entries"]
    pending = provisional(current)
    if isinstance(incoming, dict) and isinstance(incoming.get("entries"), dict):
        for target, reason in incoming["entries"].items():
            try:
                target_name(target)
            except Refused as exc:
                errors.append(str(exc))
                continue
            try:
                message(reason)
            except Refused as exc:
                errors.append(str(exc))
                if target in entries:
                    continue
                pending.add(target)
                reason = " ".join(reason.split()) if isinstance(reason, str) else ""
                if not reason or not reason.isprintable():
                    reason = "withdrawn"
            entries.setdefault(target, reason)
    current["provisional_reasons"] = sorted(pending)


def merge_claims(current, incoming, errors):
    """Corrections and reason upgrades require a complete valid bulletin."""
    remember_entries(current, incoming, errors)
    new = ledger(incoming)
    require(
        covers(new, current["withdrawals"], placeholders=provisional(current)),
        "currency rollback",
    )
    current["withdrawals"] = {
        **new,
        "as_of": instant(new["as_of"])
        .astimezone(UTC)
        .isoformat(timespec="microseconds")
        .replace("+00:00", "Z"),
    }
    current["provisional_reasons"] = []


def apply_control(state, donor, name, kind, obj, errors):
    def remember(target_state, item, key=None, target_errors=errors, expected_sample=None):
        enrolled = target_state["streams"].get(name)
        expected = (
            expected_sample
            if expected_sample is not None
            else (enrolled["sample_id"] if enrolled and sample_bound(target_state, name) else None)
        )
        plan = notice_plan(item, donor, name)
        try:
            actual = notice_key(item, donor, name, expected)
            message(item["reason"])
            require(key is None or actual == key, "withdrawal digest mismatch")
        except ERRORS as exc:
            target_errors.append(str(exc))
            # This evidence can veto a plan, never authorize a replacement
            # or retire a missing assay. The timestamp is a fixed sentinel.
            sample = expected or (enrolled and enrolled["sample_id"])
            if not sample:
                try:
                    sample = segment(item.get("sample_id"))
                except Refused:
                    sample = "unknown"
            item = {
                "schema_version": "donor-results-withdrawal/v1",
                "donor_id": donor,
                "assay_id": name,
                "sample_id": sample,
                "plan_sha256": plan,
                "status": "withdrawn",
                "replacement_plan_sha256": "",
                "withdrawn_at": "1970-01-01T00:00:00Z",
                "reason": SALVAGED_NOTICE + sha(encode(item, wire=True)),
            }
            actual = notice_key(item, donor, name, sample)
        enroll(target_state, name, item["sample_id"])
        target_state["history"]["withdrawals"][actual] = item

    if kind == "_WITHDRAWN.json":
        remember(state, obj)
        return
    require(
        isinstance(obj, dict) and obj.get("donor_id") == donor and obj.get("assay_id") == name,
        "currency scope mismatch",
    )
    negative = deepcopy(state)
    bulletin_errors: list[str] = []
    enrolled = negative["streams"].get(name)
    expected = enrolled["sample_id"] if enrolled and sample_bound(negative, name) else None
    sample = obj.get("sample_id")
    if not expected:
        try:
            expected = segment(sample)
        except Refused:
            pass  # Independently scoped notices still apply.
    try:
        if isinstance(obj.get("notices"), dict):
            for key, item in obj["notices"].items():
                try:
                    remember(negative, item, key, bulletin_errors, expected_sample=expected)
                except ERRORS as exc:
                    bulletin_errors.append(str(exc))
        else:
            bulletin_errors.append("invalid cumulative notices")
        if expected and sample != expected:
            # An inconsistent sample cannot authorize corrections or reassign
            # an enrolled stream. It can still deny exact claims on that stream.
            remember_entries(enroll(negative, name, expected), obj.get("withdrawals"), bulletin_errors)
            raise Refused("currency sample mismatch")
        sample = segment(sample)
        negative_current = enroll(negative, name, sample)
        try:
            minimum = integer(obj["minimum_generation"])
            require(minimum >= negative_current["minimum_generation"], "minimum generation rollback")
            negative_current["minimum_generation"] = minimum
        except ERRORS as exc:
            bulletin_errors.append(str(exc))
        # Always salvage independently valid claim denials into negative evidence.
        remember_entries(negative_current, obj.get("withdrawals"), bulletin_errors)
        # Corrections and reason upgrades require a complete valid bulletin.
        fields(obj, "donor_id assay_id sample_id minimum_generation withdrawals notices")
        if bulletin_errors:
            state.clear()
            state.update(negative)
            return
        validated = deepcopy(negative)
        merge_claims(validated["streams"][name], obj["withdrawals"], bulletin_errors)
        if bulletin_errors:
            state.clear()
            state.update(negative)
            return
        state.clear()
        state.update(validated)
    except BaseException:
        state.clear()
        state.update(negative)
        raise
    finally:
        errors.extend(bulletin_errors)


def snapshot(store, *, capturing=False):
    if exists(store.path) or exists(store.pending):
        recover = capturing and exists(store.pending)
        chain = store.replay(controls_only=capturing and not recover, repair=recover)
        return chain, deepcopy(chain[next(reversed(chain))])
    return {}, origin(store.root, store.donor)


def observe(
    root,
    donor,
    bucket,
    controls,
    fetch,
    *,
    dry,
    results,
    writer_fd=None,
    recapture=False,
):
    """Save withdrawals before fetching another control or waiting for the writer."""
    store = Journal(root, donor)
    standalone, currencies, errors = {}, {}, []
    if dry:
        chain, state = snapshot(store)
    for rel in sorted(controls) if results else ():
        match = CONTROL.fullmatch(rel)
        if not match:
            continue
        name, kind = match.groups()
        try:
            assay_id(name)
            data = fetch(rel)
            obj = decode(data)
            if dry:
                apply_control(state, donor, name, kind, obj, errors)
            else:
                with store.visibility(True):
                    chain, state = snapshot(store, capturing=True)
                    try:
                        apply_control(state, donor, name, kind, obj, errors)
                    finally:
                        store.record(chain, state)
                        updates.captured(store, rel, data)
            (currencies if kind == "_currency.json" else standalone)[name] = obj
        except ERRORS as exc:
            errors.append(f"{rel}: {exc}")

    require(not errors, "withdrawal control error: " + ", ".join(errors))
    if not dry and writer_fd is not None:
        fcntl.flock(writer_fd, fcntl.LOCK_EX)
        require(
            os.path.samestat(os.fstat(writer_fd), (store.base / ".lock").lstat()),
            "writer lock lost",
        )
    if not dry:
        with store.visibility():
            chain, state = snapshot(store)
    prior = decode(selector_bytes(root))
    validate_local(root, prior, donor, bucket)
    if prior:
        require(chain, "missing journal, unknown floor")
        # A lab-only run cannot relocate results.
        require(
            results or prior["location"] == str(root), "store moved, rebind required"
        )
        for record in prior["active_results"].values():
            eligible(record)
    elif not recapture:
        if not dry and writer_fd is not None:
            with store.visibility(True):
                validate_unselected(root, state, cleanup=True)
        else:
            validate_unselected(root, state)
    return standalone, currencies, state, chain, prior


def check_codec(codec):
    require(
        codec == {"codec": "zstd", "level": 1} and type(codec["level"]) is int,
        "results root manifest transport codec must be zstd level 1",
    )


def preflight(state, chain, name, marker, marker_hash, expected, encoded, fetch, signed=None):
    """Bind the exact inner control even for dry runs and differential reuse."""
    try:
        from .activation import binding_pin, claims_for, require_epoch
        from .native import inner
        from .transport import decode_frame
    except ImportError as exc:
        raise Refused(f"native runtime unavailable: {exc}") from exc

    pins = {}
    for key, pin in expected.items():
        rel, size, h = encoded.get(key, (key, *pin))
        if rel.startswith("v6/"):
            pins[rel[3:]] = size, h
    rel = "v6/manifest.json"
    stored = rel if rel in expected else rel + ".zst"
    require("manifest.json" in pins and stored in expected, "missing v6 manifest")
    size, h = pins.pop("manifest.json")
    require(
        max(size, expected[stored][0]) <= CONTROL_LIMIT,
        "inner manifest exceeds control size limit",
    )
    raw = fetch(stored)
    require((len(raw), sha(raw)) == expected[stored], "inner transport SHA-256")
    if stored != rel:
        raw = b"".join(decode_frame(io.BytesIO(raw), size))
    require((len(raw), sha(raw)) == (size, h), "inner logical SHA-256")
    manifest, inventory = inner(raw, state["donor_id"], marker["sample_id"])
    require(inventory == pins, "inner inventory differs from logical objects")
    value = {
        "sample_id": marker["sample_id"],
        "authorized_at": marker["published_at"],
        "plan_sha256": marker["plan_sha256"],
        "completion_sha256": marker_hash,
        "generation": manifest["generation"],
        "manifest_sha256": h,
    }
    pin = binding_pin(manifest, name, value)
    current = state["streams"].get(name)
    if (
        signed
        and current is not None
        and value != current["reserved"]
        and manifest["generation"] <= current["generation_floor"]
    ):
        # Assay-bound manifest proves a stale/colliding generation, not a newer release.
        signed(0)
    admit(state, name, value, chain, pin)
    if claims_for(state, value["sample_id"]) != manifest["withdrawals"]:
        raise SnapshotStaleWithdrawn("withdrawals require a refreshed native delivery")
    require_epoch(state, manifest)
    if signed:
        signed(manifest["generation"], value)
    return value, manifest
