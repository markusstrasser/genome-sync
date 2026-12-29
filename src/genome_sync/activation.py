"""Bind unmodified logical deliveries and publish exactly one donor descriptor."""

from __future__ import annotations

import csv
import fcntl
import io
import os
import re
import shutil
import stat
import sys
import uuid
from copy import deepcopy
from pathlib import Path
from urllib.parse import unquote, urlsplit

from . import updates
from .assets import _COLUMNS as _SOURCES_COLUMNS
from .assets import REPORT_RECORDS, names_release, validate_assets, validate_combined
from .controls import check_codec
from .journal import (
    COUNTERS,
    JOURNAL,
    PENDING,
    SEQUENCE,
    Journal,
    active_withdrawals,
    admit,
    assay_id,
    eligible,
    epoch_floor,
    identity,
    ledger,
    retired,
    veto,
)
from .native import DB, INSTALL, LEASE, inner
from .storage import (
    BASE,
    COMBINED,
    GUIDE,
    HISTORY,
    REPORT,
    SCHEMA,
    SELECTOR,
    Refused,
    SnapshotStaleWithdrawn,
    check,
    children,
    copy,
    decode,
    digest,
    directory,
    distinct,
    encode,
    exists,
    fields,
    hexdigest,
    integer,
    load,
    lock,
    members,
    private_copy,
    put,
    read,
    regular,
    remote_path,
    remove,
    require,
    sha,
    source_path,
    sync,
)
from .transaction import sweep_temp_dirs

MANIFEST = "manifest.json"
RECEIPT = "install.json"
MARKER = "_COMPLETE.json"
OWNED = "owned.json"
BUCKET = "computational-genomics"


def _load_owned(base: Path, name: str) -> set[str]:
    path = base / assay_id(name) / OWNED
    if not exists(path):
        return set()
    raw = load(path)
    require(isinstance(raw, list), "invalid owned install record")
    return {hexdigest(item, 32) for item in raw}


def _save_owned(base: Path, name: str, installs: set[str]) -> None:
    path = base / assay_id(name) / OWNED
    put(path, encode(sorted(hexdigest(item, 32) for item in installs)))


def _record_owned(base: Path, name: str, *installs: str) -> None:
    known = _load_owned(base, name)
    additions = {hexdigest(item, 32) for item in installs}
    if not additions <= known:
        _save_owned(base, name, known | additions)


def target(root, name, record):
    return (
        root
        / BASE
        / assay_id(name)
        / "generations"
        / hexdigest(record["install_id"], 32)
    )


def local(name, install):
    return f"results/{assay_id(name)}/{hexdigest(install, 32)}"


def binding_pin(manifest, name, value):
    selected = {
        mode: item
        for mode, item in manifest["assay_bindings"].items()
        if item["assay_id"] == name
    }
    require(
        len(selected) == 1
        and next(iter(selected.values()))["plan_sha256"] == value["plan_sha256"],
        "assay binding differs from completion",
    )
    return digest(selected)


def claims_for(state, sample):
    # A stream may retire, but its denials still protect this sample.
    dates, entries, corrections = [], {}, {}
    for _, stream in sorted(state["streams"].items()):
        if stream["sample_id"] != sample:
            continue
        claims = stream["withdrawals"]
        dates.append(claims["as_of"])
        for key, reason in claims["entries"].items():
            entries.setdefault(key, reason)
        for key, edges in claims["corrections"].items():
            for old, note in edges.items():
                corrections.setdefault(key, {}).setdefault(old, note)
    require(dates, "missing withdrawal ledger")
    return ledger({"as_of": max(dates), "entries": entries, "corrections": corrections})


def require_epoch(state, manifest):
    epoch = manifest["e_kernel"]["install"]["withdrawal_epoch"]
    floor = epoch_floor(state, manifest["sample_id"])
    if floor is not None and epoch < floor:
        raise SnapshotStaleWithdrawn("withdrawal epoch rollback")
    return epoch


def participants(manifest, active, state):
    require_epoch(state, manifest)
    for mode, item in manifest["assay_bindings"].items():
        name, plan = item["assay_id"], item["plan_sha256"]
        veto(state, name, plan)
        require(name in active, "missing participating assay")
        value = active[name]["identity"]
        require(
            value["plan_sha256"] == plan
            and value["sample_id"] == manifest["sample_id"],
            "participating plan mismatch",
        )
        if state["streams"][name]["reserved"] == value:
            require(
                digest({mode: item}) == state["streams"][name]["binding_sha256"],
                "participating calls mismatch",
            )
        if value["generation"] < state["streams"][name]["minimum_generation"]:
            raise SnapshotStaleWithdrawn("below minimum generation")


def bundle(root, descriptor, name, *, verify=True, referenced=None):
    """Reconstruct both inventories from their exact bytes, including on rebind."""
    record = descriptor["active_results"][name]
    path = record["local_path"]
    require(path == local(name, record["install_id"]), "activation path")
    source = root / path
    candidate = record["identity"]
    marker_bytes = read(source / MARKER, candidate["completion_sha256"])
    marker = decode(marker_bytes)
    outer_bytes = read(
        source / MANIFEST, descriptor["files"][f"{path}/{MANIFEST}"]["sha256"]
    )
    outer = decode(outer_bytes)
    fields(outer, "schema_version donor_id sample_id assay_id objects object_count object_bytes transport_codec")
    fields(marker, "schema_version donor_id sample_id assay_id plan_sha256 destination "
           "object_set_sha256 object_count object_bytes published_at")
    check_codec(outer["transport_codec"])
    donor, sample = descriptor["donor"], candidate["sample_id"]
    require(
        marker["schema_version"] == "donor-results-completion/v5"
        and marker["destination"]
        == {
            "sink": "b2",
            "bucket": descriptor["bucket"],
            "prefix": f"{donor}/results/{name}",
            "representation": "flat",
        }
        and outer["schema_version"] == "donor-root-export-manifest/v5"
        and all(
            (item["sample_id"], item["donor_id"], item["assay_id"])
            == (sample, donor, name)
            for item in (marker, outer)
        ),
        "control scope",
    )
    require(
        candidate["plan_sha256"] == marker["plan_sha256"]
        and candidate["authorized_at"] == marker["published_at"],
        "publication mismatch",
    )
    pins = {
        MANIFEST: (len(outer_bytes), sha(outer_bytes)),
        MARKER: (len(marker_bytes), sha(marker_bytes)),
    }
    stored = [{"path": MANIFEST, "bytes": len(outer_bytes), "sha256": sha(outer_bytes)}]
    total = len(outer_bytes)
    transports = {}
    for raw in outer["objects"]:
        fields(raw, "path bytes sha256" + (
            " encoding logical_path logical_bytes logical_sha256" if "encoding" in raw else ""
        ))
        item_bytes = integer(raw["bytes"])
        item = {
            "path": remote_path(raw["path"], suffix=True),
            "bytes": item_bytes,
            "sha256": hexdigest(raw["sha256"]),
        }
        stored.append(item)
        total += item_bytes
        if "encoding" in raw:
            rel = remote_path(raw["logical_path"], suffix=True)
            require(
                raw["encoding"] == "zstd" and raw["path"] == rel + ".zst",
                "transport path",
            )
            pin = integer(raw["logical_bytes"]), hexdigest(raw["logical_sha256"])
            transports[rel] = item
        else:
            rel, pin = item["path"], (item["bytes"], item["sha256"])
        require(
            rel not in pins and rel not in {"_WITHDRAWN.json", "_currency.json"}, "duplicate or reserved object"
        )
        pins[rel] = pin
    distinct(pins)
    require(
        integer(outer["object_count"]) == len(stored) - 1
        and integer(outer["object_bytes"]) == total - len(outer_bytes)
        and integer(marker["object_count"]) == len(stored)
        and integer(marker["object_bytes"]) == total
        and sha(encode(sorted(stored, key=lambda row: row["path"]), wire=True))
        == marker["object_set_sha256"],
        "marker binding",
    )
    require("v6/manifest.json" in pins, "missing v6 manifest")
    files = descriptor["files"]
    shared = {source_path(k, pins[k][1]) for k in pins if k.startswith("sources/")}
    if referenced is not None:
        referenced.update(shared)
    bundled = pins.keys() - shared
    require(
        {key for key in files if key.startswith(path + "/")}
        == {f"{path}/{key}" for key in bundled},
        "descriptor membership",
    )
    for key in ("unavailable_files", "omitted_files"):
        require(
            not any(item.startswith(path + "/") for item in descriptor[key]),
            "incomplete materialization",
        )
    for rel, (size, h) in pins.items():
        key = rel if rel in shared else f"{path}/{rel}"
        require(key in files, "missing result or shared source")
        row = files[key]
        require(
            integer(row["size"]) == size and row["sha256"] == h, "logical pin mismatch"
        )
        if rel in transports:
            transport = row["transport"]
            stored_item = transports[rel]
            require(
                row["remote_sha1"] is None
                and row["proof"]
                in {
                    "activated_plan_logical_sha256_verified",
                    "activated_plan_zstd_decoded_sha256_verified",
                }
                and transport["encoding"] == "zstd"
                and transport["path"] == (
                    stored_item["path"] if rel in shared else f"results/{name}/{stored_item['path']}"
                )
                and (transport["bytes"], transport["sha256"])
                == (stored_item["bytes"], stored_item["sha256"]),
                "missing zstd proof",
            )
        else:
            require(
                row["proof"] == "activated_plan_sha256_verified"
                and "transport" not in row,
                "unbound file",
            )
        # Freshness checks also bind the report records whose bytes the reader doesn't parse.
        if verify or rel in {"CHANGES.md", "changes.tsv"} or rel.removeprefix(f"{COMBINED}/") in REPORT_RECORDS:
            check(root / key, h, size)
    require(members(source) == bundled, "bundle membership")
    data = read(source / "v6" / MANIFEST, pins["v6/manifest.json"][1])
    manifest, required = inner(data, donor, sample)
    require(
        {
            key[3:]: pin
            for key, pin in pins.items()
            if key.startswith("v6/") and key != "v6/manifest.json"
        }
        == required,
        "inner inventory differs from logical objects",
    )
    validate_assets(source, pins, manifest, verify=verify)
    validate_combined(source, pins, manifest)
    value = identity(
        {
            "sample_id": sample,
            "plan_sha256": marker["plan_sha256"],
            "authorized_at": marker["published_at"],
            "completion_sha256": sha(marker_bytes),
            "generation": manifest["generation"],
            "manifest_sha256": sha(data),
        }
    )
    return value, manifest


def binding(base, claims, data):
    return sha(encode([str(base), claims]) + data)


def receipt_at(folder, record, donor, chain, *, moved=False):
    value = identity(record["identity"])
    raw = read(folder / RECEIPT, hexdigest(record["receipt_sha256"]))
    receipt = decode(raw)
    fields(
        receipt,
        "schema donor_id generation sequence binding root answers_sha256 manifest_sha256 withdrawals journal_sha256",
    )
    require(
        receipt["schema"] == INSTALL
        and raw == encode(receipt)
        and integer(receipt["sequence"], 1)
        <= integer(load(folder.parents[2] / SEQUENCE), 1)
        and isinstance(receipt["root"], str),
        "invalid install receipt",
    )
    uri = urlsplit(receipt["root"])
    original = Path(unquote(uri.path))
    require(
        original.is_absolute()
        and original.as_uri() == receipt["root"]
        and original.parts[-4:] == folder.parts[-4:],
        "invalid receipt URI",
    )
    require(moved or original == folder, "store moved, rebind required")
    require(
        receipt["donor_id"] == donor
        and integer(receipt["generation"], 1) == value["generation"]
        and receipt["manifest_sha256"] == value["manifest_sha256"]
        and hexdigest(receipt["journal_sha256"]) in chain
        and receipt["withdrawals"]
        == claims_for(chain[receipt["journal_sha256"]], value["sample_id"]),
        "uncovered receipt",
    )
    data = read(folder / MANIFEST, value["manifest_sha256"])
    manifest = decode(data)
    require(
        receipt["answers_sha256"] == manifest["answers"]["sha256"]
        and receipt["withdrawals"] == manifest["withdrawals"]
        and receipt["binding"]
        == binding(original.parent.parent, receipt["withdrawals"], data),
        "receipt binding",
    )
    return receipt


def integrity(folder, record, donor, chain, *, spool=None):
    receipt = receipt_at(folder, record, donor, chain)
    value = record["identity"]
    manifest, pins = inner(
        read(folder / MANIFEST, value["manifest_sha256"]), donor, value["sample_id"]
    )
    require(
        manifest["generation"] == value["generation"]
        and members(folder) == set(pins) | {MANIFEST, RECEIPT, LEASE},
        "installed membership",
    )
    check(folder / LEASE, sha(b""), 0)
    for rel, (size, h) in pins.items():
        if spool is not None and rel == DB:
            private_copy(folder / rel, spool / rel, h)
            require((spool / rel).stat().st_size == size, f"size mismatch {rel}")
        else:
            check(folder / rel, h, size)
    return receipt, manifest


def choose_install(root, prior, name, value, state, chain, dry):
    """Reuse verified published bytes, or resume only a private unfinished transfer."""
    active = prior.get("active_results", {}).get(name)
    claims = claims_for(state, value["sample_id"])
    if (
        prior.get("location") == str(root)
        and active
        and active.get("identity") == value
    ):
        try:
            observed, _ = bundle(root, prior, name)
            receipt, _ = integrity(
                target(root, name, active), active, state["donor_id"], chain
            )
            if observed == value and receipt["withdrawals"] == claims:
                return active["install_id"]
        except (Refused, FileNotFoundError):
            # Never repair in place. Select a fresh private destination.
            pass
    path = root / BASE / name / "candidate.json"
    key = digest([value, claims])
    if exists(path):
        candidate = load(path)
        install = hexdigest(candidate["install_id"], 32)
        if not dry:
            # Record any legacy/existing candidate before overwriting candidate.json.
            _record_owned(root / BASE, name, install)
        protected = {
            x["install_id"] for x in prior.get("prior_installs", {}).get(name, ())
        }
        if active:
            protected.add(active.get("install_id"))
        if candidate["key"] != key and not prior and not dry:
            # Until a selector exists this marker is the only ownership
            # record for the partial transfer. Never orphan it on a retry.
            require(
                discard(
                    path.parent / "generations" / install,
                    root / local(name, install),
                ),
                "unfinished candidate still leased",
            )
            _save_owned(root / BASE, name, _load_owned(root / BASE, name) - {install})
        if candidate["key"] == key and install not in protected:
            generation = path.parent / "generations" / install
            transfer = root / local(name, install)
            if not dry and exists(transfer):
                # A copy killed before its rename leaves a file that the exact
                # membership check would refuse on every later attempt.
                for rel in members(transfer):
                    if re.fullmatch(r"\.genome-temp-[0-9a-f]{32}", Path(rel).name):
                        remove(transfer / rel)
            if not exists(generation) or dry:
                return install
            # Keep the verified transfer and rebuild the unpublished generation.
            with Journal(root, state["donor_id"]).visibility(True):
                if discard(generation, None):
                    return install
    install = uuid.uuid4().hex
    require(not exists(root / local(name, install)), "install id collision")
    if not dry:
        _record_owned(root / BASE, name, install)
        put(path, encode({"key": key, "install_id": install}))
    return install


def prepare(root, descriptor, name, chain):
    current = chain[next(reversed(chain))]
    record = descriptor["active_results"][name]
    value, manifest = bundle(root, descriptor, name)
    admit(current, name, value, chain, binding_pin(manifest, name, value))
    require_epoch(current, manifest)
    claims = claims_for(current, value["sample_id"])
    require(value == record["identity"], "candidate changed")
    if claims != manifest["withdrawals"]:
        raise SnapshotStaleWithdrawn("withdrawals require a refreshed native delivery")
    folder = target(root, name, record)
    require(not exists(folder), "install id collision")
    _record_owned(root / BASE, name, record["install_id"])
    source = root / record["local_path"] / "v6"
    put(folder / LEASE, b"", 0o400)
    data = read(source / MANIFEST, value["manifest_sha256"])
    put(folder / MANIFEST, data, 0o400)
    for path, expected in manifest["e_kernel"]["manifest"]["files"].items():
        if path != LEASE:
            copy(source / path, folder / path, expected)
    # Allocate before sealing, under the payload writer mutex. Gaps are safe.
    counter = root / BASE / SEQUENCE
    sequence = 1 + (integer(load(counter)) if exists(counter) else 0)
    put(counter, encode(sequence))
    receipt = {
        "schema": INSTALL,
        "donor_id": descriptor["donor"],
        "generation": value["generation"],
        "sequence": sequence,
        "binding": binding(folder.parent.parent, claims, data),
        "root": folder.as_uri(),
        "answers_sha256": manifest["answers"]["sha256"],
        "manifest_sha256": value["manifest_sha256"],
        "withdrawals": claims,
        "journal_sha256": next(reversed(chain)),
    }
    put(folder / RECEIPT, encode(receipt), 0o400)
    descriptor["active_results"][name] = dict(
        identity=value,
        local_path=record["local_path"],
        install_id=record["install_id"],
        receipt_sha256=digest(receipt),
        remote_activation_validated=True,
        local_materialization_complete=True,
        **dict.fromkeys(COUNTERS, 0),
    )
    integrity(folder, descriptor["active_results"][name], descriptor["donor"], chain)


def check_shared(descriptor, referenced):
    require(
        referenced == {path for path in descriptor["files"] if path.startswith("sources/")},
        "shared sources outside active inventories",
    )


def heads(store, chain, *, moved=False, verify_report=False):
    from .controls import validate_local

    descriptor = load(store.selector)
    validate_local(store.root, descriptor, store.donor, BUCKET)
    state = chain[next(reversed(chain))]
    require(
        descriptor["schema"] == SCHEMA
        and descriptor["tool"] == "download-genome.sh"
        and descriptor["bucket"] == BUCKET
        and descriptor["donor"] == store.donor,
        "descriptor scope",
    )
    require(
        moved or descriptor["location"] == str(store.root),
        "store moved, rebind required",
    )
    anchored = chain[descriptor["journal_sha256"]]
    active = descriptor["active_results"]
    require(descriptor["prior_installs"].keys() == active.keys(), "prior install scope")
    require(
        integer(descriptor["file_count"]) == len(descriptor["files"]),
        "file count mismatch",
    )
    require(
        previous(descriptor, descriptor) == descriptor["prior_installs"],
        "invalid prior manifests",
    )
    tombstones = retired(state)
    referenced = set()
    reserved = {k for k, v in state["streams"].items() if v["reserved"]}
    if active.keys() - tombstones != reserved - tombstones:
        raise SnapshotStaleWithdrawn("missing assay or uncommitted floor")
    for name, record in active.items():
        stream = state["streams"][name]
        if record["identity"] != stream["reserved"]:
            raise SnapshotStaleWithdrawn("uncommitted floor")
        if name in tombstones:
            continue
        eligible(record)
        fields(
            record,
            "identity install_id local_path receipt_sha256 remote_activation_validated "
            "local_materialization_complete " + " ".join(COUNTERS),
        )
        value = identity(record["identity"])
        require(
            record["local_path"] == local(name, record["install_id"]), "activation path"
        )
        veto(state, name, value["plan_sha256"])
        if value["generation"] < stream["minimum_generation"]:
            raise SnapshotStaleWithdrawn("below minimum generation")
        require(value == anchored["streams"][name]["reserved"], "uncommitted floor")
        observed, manifest = bundle(store.root, descriptor, name, verify=False, referenced=referenced)
        participants(manifest, active, state)
        require(
            stream.get("withdrawal_epoch")
            == manifest["e_kernel"]["install"]["withdrawal_epoch"],
            "unbound withdrawal epoch",
        )
        require(
            binding_pin(manifest, name, value) == stream["binding_sha256"],
            "changed assay binding",
        )
        require(observed == value, "unbound descriptor")
        folder = target(store.root, name, record)
        receipt = receipt_at(folder, record, store.donor, chain, moved=moved)
        if receipt["withdrawals"] != claims_for(state, value["sample_id"]):
            raise SnapshotStaleWithdrawn("withdrawn snapshot")
    if active.keys().isdisjoint(tombstones):
        check_shared(descriptor, referenced)
    # While an update is open there is no current report. The next sync also clears one that an interruption left.
    if verify_report and not updates.unsettled(store):
        expected = None
        if descriptor["journal_sha256"] == next(reversed(chain)) and active.keys().isdisjoint(tombstones):
            expected = current_report(store.root, descriptor)
        observed = read(store.root / REPORT) if exists(store.root / REPORT) else None
        require(expected == observed, "current report mismatch")
    return descriptor


def previous(prior, descriptor):
    history = {}
    for name, current in descriptor["active_results"].items():
        old = prior.get("active_results", {}).get(name)
        entries = []
        if old:
            entries = [
                {
                    "install_id": old["install_id"],
                    "manifest_sha256": old["identity"]["manifest_sha256"],
                },
                *prior["prior_installs"][name],
            ]
        seen = {current["identity"]["manifest_sha256"]}
        history[name] = []
        for item in entries:
            fields(item, "install_id manifest_sha256")
            hexdigest(item["install_id"], 32)
            h = hexdigest(item["manifest_sha256"])
            if h not in seen and len(history[name]) < 2:
                history[name].append(item)
                seen.add(h)
    return history


def publish(store, chain, prior, descriptor, *, results=True, work=None):
    state = deepcopy(chain[next(reversed(chain))])
    active = descriptor["active_results"]
    if prior:
        require(
            prior["schema"] == SCHEMA and previous(prior, prior) == prior["prior_installs"],
            "invalid prior manifests",
        )
    if results:
        needed = set(prior.get("active_results", {})) | {
            k for k, v in state["streams"].items() if v["reserved"]
        }
        require(
            needed - retired(state) <= active.keys(),
            "missing previously active assay",
        )
        referenced = set()
        for name, record in active.items():
            eligible(record)
            value, manifest = bundle(store.root, descriptor, name, referenced=referenced)
            require(value == record["identity"], "candidate changed")
            pin = binding_pin(manifest, name, value)
            admit(state, name, value, chain, pin)
            receipt, _ = integrity(
                target(store.root, name, record), record, store.donor, chain
            )
            stream = state["streams"][name]
            require(
                receipt["withdrawals"] == claims_for(state, value["sample_id"]),
                "stale staged ledger",
            )
            stream.update(
                generation_floor=value["generation"],
                reserved=value,
                binding_sha256=pin,
                withdrawal_epoch=require_epoch(state, manifest),
            )
        check_shared(descriptor, referenced)
        for name, record in active.items():
            raw = read(
                target(store.root, name, record) / MANIFEST,
                record["identity"]["manifest_sha256"],
            )
            participants(decode(raw), active, state)
    else:
        require(active == prior.get("active_results", {}), "unselected results changed")
    descriptor.update(schema=SCHEMA, prior_installs=previous(prior, descriptor))
    descriptor["protected_local_paths"] = sorted(
        {BASE + "/", HISTORY, SELECTOR, GUIDE, REPORT, *(f"results/{name}/" for name in active)}
    )
    with store.visibility(True):
        # Only the sync that settles an open update may lead to a report again. A rebind cannot.
        waiting = not (results and work is not None) and updates.unsettled(store)
        report = current_report(store.root, descriptor) if results and not waiting else None
        require(
            store.replay() == chain
            and (load(store.selector) if exists(store.selector) else {}) == prior,
            "local state changed",
        )
        if results and work is not None:
            check = updates.resolved(store, work, active, state)
        descriptor["journal_sha256"] = (
            store.record(chain, state) if results else prior.get("journal_sha256", next(reversed(chain)))
        )
        # A rebind can change paths without changing the journal. Never let
        # the old projection survive the selector swap, even after a crash.
        # An identical one stays, so a full disk cannot take it away.
        same = report is not None and exists(store.root / REPORT) and read(store.root / REPORT) == report
        if results and not same and exists(store.root / REPORT):
            remove(store.root / REPORT)
        put(store.selector, encode(descriptor))
        if results:
            for name in set(active) | set(prior.get("active_results", {})):
                ids = []
                if name in active:
                    ids.append(active[name]["install_id"])
                    ids.extend(
                        item["install_id"]
                        for item in descriptor["prior_installs"].get(name, ())
                    )
                old_active = prior.get("active_results", {}).get(name)
                if old_active and "install_id" in old_active:
                    ids.append(old_active["install_id"])
                ids.extend(
                    item["install_id"]
                    for item in prior.get("prior_installs", {}).get(name, ())
                )
                if ids:
                    _record_owned(store.base, name, *ids)
        if report is not None and not same:
            put(store.root / REPORT, report)
        guides(store.root, descriptor, waiting, state)
        if results and work is not None:
            updates.checked(store, check)


def reopen(store, chain, descriptor):
    """A question settled the check without a new release. Lead to the verified report again."""
    state = chain[next(reversed(chain))]
    if (
        descriptor["journal_sha256"] == next(reversed(chain))
        and (report := current_report(store.root, descriptor)) is not None
    ):
        put(store.root / REPORT, report)
    guides(store.root, descriptor, False, state)


OFFLINE = ("Without a connection you may still use this copy if `genome-sync local verify . ASSAY` passes "
           "(it checks the results alone). "
           "Give the date of the last check and say that newer corrections may exist. "
           "Do not use it after a withdrawal notice, or while an update that genome-sync has already seen is not installed.")

# Copied from COMBINED_SECTIONS in the engine's v6/contracts/combined.py. A test compares the two.
COMBINED_CASES = ("0 withheld, 1 a finding, 2 left open, 3 the assays differ, 4 one assay alone, "
                  "5 another change in each, 6 covered together, 7 both the same, also if neither read it")

_SV_TABLES = frozenset({"caller_sv", "caller_sv_pairs", "caller_sv_genes"})
_EVIDENCE_GUIDE = "docs/reader/EVIDENCE.md"


def _catalog_tables(path):
    from .reader import _connect_readonly

    if not exists(path):
        return set()
    with regular(path):
        pass
    with _connect_readonly(path) as db:
        return {
            name
            for name, in db.execute(
                "SELECT table_name FROM information_schema.tables WHERE table_schema='main'"
            ).fetchall()
        }


def _table_columns(path, table):
    from .reader import _connect_readonly

    if not exists(path):
        return set()
    with regular(path):
        pass
    with _connect_readonly(path) as db:
        return {
            name
            for name, in db.execute(
                "SELECT column_name FROM information_schema.columns "
                "WHERE table_schema = 'main' AND table_name = ?",
                [table],
            ).fetchall()
        }


def _evidence_guide(root, files, base):
    """Return the verified store-relative local_file for docs/reader/EVIDENCE.md from sources.tsv, or None."""
    key = f"{base}/sources.tsv"
    if key not in files:
        return None
    try:
        raw = read(root / key, files[key]["sha256"])
        with io.TextIOWrapper(io.BytesIO(raw), encoding="utf-8", newline="") as stream:
            rows = csv.reader(stream, delimiter="\t", strict=True)
            if next(rows, None) != _SOURCES_COLUMNS:
                return None
            for row in rows:
                if len(row) != len(_SOURCES_COLUMNS) or row[0] != _EVIDENCE_GUIDE:
                    continue
                local_file, row_sha = row[6], row[7]
                if (
                    local_file == "absent"
                    or not local_file.startswith("sources/")
                    or any(ch.isspace() or ch in "()[]<>" for ch in local_file)
                ):
                    continue
                pin = files.get(local_file)
                if not pin or pin.get("sha256") != row_sha:
                    continue
                source_path(local_file, row_sha)
                size = pin.get("size")
                check(root / local_file, row_sha, integer(size) if size is not None else None)
                return local_file
    except (Refused, OSError, csv.Error, UnicodeError):
        return None
    return None


def _guide_claims(state, manifest):
    """Merge manifest withdrawals with current journal withdrawals for guide eligibility."""
    base = manifest["withdrawals"]
    if state is None:
        return base
    sample = manifest["sample_id"]
    if not any(item["sample_id"] == sample for item in state["streams"].values()):
        return base
    live = claims_for(state, sample)
    return {
        "as_of": max(base["as_of"], live["as_of"]),
        "entries": {**base["entries"], **live["entries"]},
        "corrections": {**base["corrections"], **live["corrections"]},
    }


def combined(root, descriptor):
    """The two assays of the one combined report that speaks for the active releases, or None and the reason.

    The short reads have releases of their own. A newer one puts the older combined report out of view. A second assay of
    long reads can bring a report of its own. Then none of them speaks for the folder. Without any report there is no reason."""
    files, active = descriptor["files"], descriptor["active_results"]
    found, why = [], None
    for name, record in active.items():
        key = f"{record['local_path']}/{COMBINED}/{MANIFEST}"
        if key in files:
            why = "The short reads that the report of both assays names are no longer active."
            named = decode(read(root / key, files[key]["sha256"]))["sources"]["SR"]
            found += [
                {"sr": other, "hifi": name}
                for other, held in active.items()
                if names_release(
                    named,
                    lambda path, base=held["local_path"]: files.get(f"{base}/{path}", {}).get("sha256"),
                )
            ]
    if len(found) == 1:
        return found[0], None
    return None, "Several reports of both assays are active, and none of them speaks for the whole folder." if found else why


def combined_section(root, descriptor, both):
    active, files = descriptor["active_results"], descriptor["files"]
    place = f"{active[both['hifi']]['local_path']}/{COMBINED}"
    manifest_hash, report_hash = (files[f"{place}/{name}"]["sha256"] for name in (MANIFEST, "donor_report.txt"))
    values = {mode: active[name]["identity"] for mode, name in both.items()}
    dates = {decode(read(root / active[name]["local_path"] / "v6/manifest.json", values[mode]["manifest_sha256"]))["withdrawals"]["as_of"]
             for mode, name in both.items()}
    return (
        f"Assays covered: {both['hifi']} (HIFI), {both['sr']} (SR)\n"
        f"Sample: {', '.join(sorted({value['sample_id'] for value in values.values()}))} · "
        f"generation {values['hifi']['generation']} (HIFI), {values['sr']['generation']} (SR) · as of {', '.join(sorted(dates))}\n"
        f"Manifest SHA-256: {manifest_hash}\n"
        f"Report SHA-256: {report_hash}\n"
        f"Source: {place}/donor_report.txt\n"
        f"Reports of the single assays: {', '.join(active[name]['local_path'] + '/donor_report.txt' for name in both.values())}\n\n"
    ).encode() + read(root / place / "donor_report.txt", report_hash)


def current_report(root, descriptor):
    """Derive one current view only from verified active publications."""
    sections = {}
    missing = []
    both, why = combined(root, descriptor)
    if both:
        sections[COMBINED] = combined_section(root, descriptor, both)
    for name, record in sorted(descriptor["active_results"].items()):
        if both and name in both.values():
            continue
        path = record["local_path"]
        key = f"{path}/donor_report.txt"
        if key not in descriptor["files"]:
            missing.append(name)
            continue
        value = record["identity"]
        manifest_hash = value["manifest_sha256"]
        report_hash = descriptor["files"][key]["sha256"]
        manifest = decode(read(root / path / "v6/manifest.json", manifest_hash))
        text = read(root / key, report_hash)
        # Same sample or matching prose alone is not evidence of pairing.
        if (manifest_hash, report_hash) in sections:
            continue
        scopes = ", ".join(
            f"{binding['assay_id']} ({mode})" for mode, binding in sorted(manifest["assay_bindings"].items())
        )
        section = (
            f"Assays covered: {scopes}\n"
            f"Sample: {value['sample_id']} · generation {value['generation']} · "
            f"as of {manifest['withdrawals']['as_of']}\n"
            f"Manifest SHA-256: {manifest_hash}\n"
            f"Report SHA-256: {report_hash}\n"
            f"Source: {key}\n\n"
        ).encode() + text
        sections[manifest_hash, report_hash] = section
    if not sections:
        return None
    header = [
        f"Genome report for {descriptor['donor']}",
        "This snapshot covers only the assays and evidence listed in each section.",
        "Run genome-sync sync --only results before citing.",
        "Check that Destination names this store. Reopen results/donor_report.txt here only after “Sync complete.”",
        OFFLINE,
        "`genome-sync local verify . ASSAY` works offline. It checks the installed results alone and cannot see a new withdrawal.",
        "Verification of the files does not establish scientific accuracy.",
    ]
    if len(sections) > 1:
        header.append("Read the sections independently. Installation together does not establish "
                      "sample identity, agreement or a combined conclusion.")
    if missing:
        header.append("No report supplied for: " + ", ".join(missing))
    if why:
        header.append(f"{why} Only reports of single assays follow.")
    return ("\n".join(header) + "\n\n").encode() + b"\n\n".join(sections.values())


def guides(root, descriptor, waiting=False, state=None):
    import duckdb

    from .hifi_lab import assess_lab

    notices = active_withdrawals(state, descriptor) if state is not None else None
    blocked = updates.blocked_guide(root, waiting=waiting, notices=notices)
    if blocked is not None:
        put(root / GUIDE, blocked)
        return
    files = descriptor["files"]
    active = descriptor["active_results"]

    def available(path):
        return path in files and exists(root / path)

    both, _ = combined(root, descriptor)
    index = ["# Reading this genome store", ""]
    if exists(root / REPORT):
        index.append(f"To read the report yourself, open {REPORT}. It is plain text. The rest of this page "
                     "is for an agent that answers questions from this folder.\n")
    modalities = {"SR": [], "HIFI": []}
    hifi_assays = {}
    if active:
        scope = (
            "Each query checks both assays for combined findings and conflicts, signed claims, "
            "unsigned caller results and unsealed evidence."
            if both else "Use an active assay ID from the list below. Each query checks that assay's signed claims, "
            "unsigned caller results and unsealed evidence."
        )
        index.append(f"""The `genome-sync` command that made this folder also answers questions from it.

## Start with a gene, medication or interval

Give `genome-sync query . {COMBINED if both else min(active)}` one SELECT on standard input.
{scope}

    SELECT * FROM gene_dossier('HFE')
    SELECT * FROM medication_dossier('clopidogrel')
    SELECT * FROM coverage_at('chr6', 26092913, 26092913)

Medication names use a case-insensitive literal substring. Try the generic name.
Both input positions are 1-based and inclusive.
Read assay, layer, status, reason, refusal, coverage_state, caveat and trap_warning with the evidence JSON.
Only live value claims from the answers layer give signed values. Catalog and unsealed rows are exploratory.
Where available, `key_positions` summarizes which listed positions have a signed site call in each assay.
Missing, uncovered, refused and withdrawn never mean negative.
Run `SELECT * FROM unavailable_sources()` for the full list of unavailable inputs and reasons.

Include freshness.changes and any freshness.warning with every answer. {OFFLINE}
Stop if the reader withholds it.

## What this folder leaves open for every person

- Gene screens look for small changes in coding and splice regions. They can miss exon or whole-gene deletions, duplications and changes deep in introns.
- Only the listed genes were screened. A mention elsewhere does not mean a gene was screened.
- Family history keeps its weight even when a screen finds nothing.
- Look in the single-assay reports for HLA types, marker gaps and repeat sizes.
""")
    if exists(root / REPORT):
        index.append(f"[Current donor report]({REPORT})")
    elif active:
        index.append("No current report is available. Verify each assay before using its evidence.")
    if not active:
        index.append("No genome results are active in this store.")
    sv_tables = set()
    catalog_inspection_failed = []
    evidence_guides = {}
    for name, record in sorted(active.items()):
        base = record["local_path"]
        if guide_path := _evidence_guide(root, files, base):
            evidence_guides.setdefault(guide_path, []).append(name)
        links = [f"- Active assay `{name}`"]
        has_catalog = available(f"{base}/donor.duckdb")
        if has_catalog:
            try:
                sv_tables |= _catalog_tables(root / base / "donor.duckdb") & _SV_TABLES
            except (duckdb.Error, Refused, OSError):
                catalog_inspection_failed.append(name)
        if available(f"{base}/v6/manifest.json"):
            manifest = decode(read(root / base / "v6/manifest.json", record["identity"]["manifest_sha256"]))
            mode = manifest["primary_assay"]
            if manifest["assay_bindings"][mode]["assay_id"] == name:
                if has_catalog:
                    modalities[mode].append(name)
                if mode == "HIFI":
                    hifi_assays[name] = (manifest, has_catalog)
        for label, suffix in (
            ("Changes", "CHANGES.md"),
            ("Change table", "changes.tsv"),
            ("Manifest", "v6/manifest.json"),
            ("Evidence index", "agent_index.json"),
            ("Claim manifest", "claim_manifest.json"),
            ("Auditor signature", "claim_manifest.sig.json"),
            ("Report items", "report_items.json"),
            ("Sources", "sources.tsv"),
            ("Unsigned catalog", "donor.duckdb"),
        ):
            if available(f"{base}/{suffix}"):
                links.append(f"[{label}]({base}/{suffix})")
        index.append(" · ".join(links))
    if catalog_inspection_failed:
        index.append(
            f"Warning: could not inspect `donor.duckdb` for {', '.join(catalog_inspection_failed)} "
            "(database unreadable or incompatible with this DuckDB version). "
            "Table availability and structural-variant caveats could not be verified; "
            "run `genome-sync local verify . ASSAY` before using the catalog."
        )
    labs = (
        path for path in files
        if path.startswith("labs/") and path.endswith("/lab_manifest.json") and path.count("/") == 2
    )
    lab_assays = []
    for path in sorted(labs):
        name = assay_id(path.split("/")[1])
        if available(path) and available(f"labs/{name}/{MARKER}"):
            lab_assays.append(name)
            index.append(f"- [Lab files for {name}](labs/{name}/)")
    if len(evidence_guides) == 1:
        (guide_path,) = evidence_guides
        guide_ref = f"[EVIDENCE.md]({guide_path}) (listed as `{_EVIDENCE_GUIDE}` in `sources.tsv`)"
    elif evidence_guides:
        parts = [f"[EVIDENCE.md ({', '.join(assays)})]({path})" for path, assays in evidence_guides.items()]
        guide_ref = f"{', '.join(parts[:-1])} and {parts[-1]} (listed as `{_EVIDENCE_GUIDE}` in `sources.tsv`)"
    else:
        guide_ref = f"the `{_EVIDENCE_GUIDE}` entry in `sources.tsv`"
    if lab_assays:
        lab_note = (
            "Each `labs/ASSAY/` folder holds unsigned original reads and laboratory calls listed in `lab_manifest.json`. "
            f"See \"The original reads and the laboratory's calls\" in {guide_ref} for its contents and offline check."
        )
        missing_labs = sorted(set(active) - set(lab_assays))
        if missing_labs:
            lab_note += f" No `labs/` folder is delivered here for: {', '.join(missing_labs)}."
        index.append(lab_note)
    elif evidence_guides:
        index.append(f"See {guide_ref} for the evidence tables, their columns and their limits.")
    provider_candidates = []
    reads_candidates = []
    blocked_hifi_labs = []
    for name, (manifest, has_catalog) in hifi_assays.items():
        assessment = assess_lab(
            root,
            descriptor,
            manifest,
            _guide_claims(state, manifest),
            has_catalog=has_catalog,
            verify_calls=False,
        )
        if assessment.status == "provider":
            provider_candidates.append(name)
        elif assessment.status == "reads":
            reads_candidates.append((name, assessment.reads_rel, assessment.has_ref))
        elif assessment.status in (
            "withdrawal_review",
            "incomplete",
            "invalid",
            "callset_mismatch",
            "missing_catalog",
        ):
            blocked_hifi_labs.append((name, assessment.status))
    if provider_candidates:
        index.append(f"""
## Inspect HiFi lab records

For a small region, pass hifi_windows to PairedReader or to a HiFi catalog Reader.
Use zero-based, half-open GRCh38 windows. This example covers one base.

    from genome_sync.reader import Reader
    with Reader(destination, {provider_candidates[0]!r}, database="donor.duckdb",
                hifi_windows=[("chr19", 53015152, 53015153)]) as lab:
        tracks = lab.query("SELECT track, status, row_count FROM hifi_lab_sources")
        rows = lab.query("SELECT source, fields, trgt_version, trgt_am_limit FROM hifi_lab_records")

Check source and index digests and header in hifi_lab_sources. Each track
lists one row per requested window. A missing overlap or unavailable track
leaves the question open. Lab records are unconfirmed provider observations.
A matching gVCF cannot authenticate the alignment or the specialist calls.
For methylation, methylation_hap1 and methylation_hap2, keep score, type
and coverage together. Haplotype labels alone cannot link separate blocks
or identify a parent.

For repeats, keep FORMAT/AM as raw data. Check trgt_version and trgt_am_limit.
reverse_strand_clipping means the caller can misorder CpG values on reverse reads.
evaluation_only marks a release candidate. unverified_version means the reader
cannot establish the behavior of this build. A null limit means no AM key here.
These warnings concern AM only. VCF MC counts motifs. pair_repeats omits AM.

For provider gene reports, pass hifi_genes=True with or without hifi_windows.

    with Reader(destination, {provider_candidates[0]!r}, database="donor.duckdb", hifi_genes=True) as lab:
        files = lab.query("SELECT track, status, row_count, metadata FROM hifi_gene_sources")
        genes = lab.query("SELECT track, gene, report_source, source, json_pointer, payload "
                          "FROM hifi_gene_records WHERE lower(gene) = lower(?)", ["CYP2D6"])

Check hifi_gene_sources for versions and PharmCAT vcfWarnings. Keep every
provider label, no-call, match and guideline source separate. A record may
contain no usable value. Provider files do not establish medication use,
a treatment recommendation or agreement with the other assay.

For whole provider tables, pass hifi_tables=True with or without windows.

    with Reader(destination, {provider_candidates[0]!r}, database="donor.duckdb", hifi_tables=True) as lab:
        files = lab.query("SELECT track, status, row_count, header FROM hifi_table_sources")
        rows = lab.query("SELECT track, source, source_sha256, record_ordinal, fields "
                         "FROM hifi_table_records WHERE track='trgt_dropouts' ORDER BY record_ordinal LIMIT 5")

Inspect the recorded headers and original coordinates. HiPhase block ends
are inclusive. The headerless copy_number track uses bedGraph. Empty fields,
missing files and InsufficientData leave questions open. Files are unsigned.
""")
    if reads_candidates:
        reads_lines = ["\n## Inspect HiFi reads\n"]
        for name, reads_rel, has_ref in reads_candidates:
            if reads_rel and reads_rel.endswith(".cram"):
                ref_note = (
                    f" (see `labs/{name}/reference.txt` for the pinned GRCh38 FASTA)"
                    if has_ref
                    else " (pass `-T /path/to/GRCh38.fa` for the matching GRCh38 FASTA)"
                )
                reads_lines.append(
                    f"For `{name}`, inspect the delivered HiFi read alignment and index listed in "
                    f"`labs/{name}/lab_manifest.json` directly with `samtools` or `pysam`{ref_note}, "
                    f"for example: `samtools view -T /path/to/GRCh38.fa labs/{name}/{reads_rel} chr19:53015153-53015153`."
                )
            elif reads_rel and reads_rel.endswith(".bam"):
                reads_lines.append(
                    f"For `{name}`, inspect the delivered HiFi read alignment and index listed in "
                    f"`labs/{name}/lab_manifest.json` directly with `samtools` or `pysam`, "
                    f"for example: `samtools view labs/{name}/{reads_rel} chr19:53015153-53015153`."
                )
            else:
                reads_lines.append(
                    f"For `{name}`, inspect the delivered HiFi read alignment and index files listed in "
                    f"`labs/{name}/lab_manifest.json` directly with `samtools` or `pysam`."
                )
        reads_lines.append(
            "Files under `labs/` are unsigned. Run `genome-sync sync --only lab` to check or restore them.\n"
        )
        index.append("\n".join(reads_lines))
    if blocked_hifi_labs:
        blocked_lines = ["\n## HiFi lab files unavailable\n"]
        for name, status in blocked_hifi_labs:
            if status == "withdrawal_review":
                blocked_lines.append(
                    f"Raw HiFi lab files for `{name}` require withdrawal review before use; "
                    f"do not inspect `labs/{name}/` directly."
                )
            elif status == "callset_mismatch":
                blocked_lines.append(
                    f"The HiFi lab folder `labs/{name}/` has a provider callset that does not match the "
                    f"active `{name}` release, and no CRAM/BAM read alignment is delivered there. "
                    "Provider lab queries will refuse it; run `genome-sync sync` to align the results and lab releases."
                )
            elif status == "missing_catalog":
                blocked_lines.append(
                    f"The HiFi lab folder `labs/{name}/` matches the active `{name}` callset, but the "
                    "unsigned catalog `donor.duckdb` is missing from this release (and no CRAM/BAM read alignment "
                    "is delivered). Provider lab queries require `donor.duckdb`."
                )
            else:
                blocked_lines.append(
                    f"The HiFi lab folder `labs/{name}/` is incomplete or could not be verified. "
                    "Run `genome-sync sync --only lab` before inspecting it."
                )
        index.append("\n".join(blocked_lines) + "\n")
    if both:
        combined_db = f"{active[both['hifi']]['local_path']}/{COMBINED}/answers.duckdb"
        combined_inspection_failed = False
        sv_comparison_cols = set()
        if available(combined_db):
            try:
                sv_comparison_cols = _table_columns(root / combined_db, "sv_comparison")
            except (duckdb.Error, Refused, OSError):
                combined_inspection_failed = True
        sv_comparison_note = ""
        if combined_inspection_failed:
            sv_comparison_note = (
                "\nWarning: could not inspect `combined/answers.duckdb` "
                "(database unreadable or incompatible with this DuckDB version). "
                "Verify the release before querying `sv_comparison` or other combined tables.\n"
            )
        elif sv_comparison_cols:
            trap_lead = (
                "Always read its `trap` column before using any row, especially "
                if "trap" in sv_comparison_cols
                else "Treat every row with caution, especially "
            )
            sv_comparison_note = (
                "\n`genome-sync query . combined` can also query `sv_comparison` in `combined/answers.duckdb` "
                "(unsigned paired structural variants; accuracy is unmeasured).\n"
                f"{trap_lead}`> 10 Mb` inversions/duplications (usually L1/mobile-element insertions or mapping errors) "
                "and duplicated sequence where agreement between callers is not confirmation.\n"
            )
        index.append(f"""
## One answer from both assays

The report was made from `{both["sr"]}` (SR) and `{both["hifi"]}` (HIFI). To inspect a combined case
in detail, join its entry in answers to the signed claims. A claim ID is NULL where that assay signed no answer to the
question. That also happens where the assays differ.

    SELECT a.question, a.case_number, a.because,
           a.sr_claim, s.status AS sr_status, s.reason AS sr_reason, s.is_withdrawn AS sr_withdrawn,
           s.payload_json AS sr_answer, s.caveat AS sr_caveat,
           a.hifi_claim, h.status AS hifi_status, h.reason AS hifi_reason, h.is_withdrawn AS hifi_withdrawn,
           h.payload_json AS hifi_answer, h.caveat AS hifi_caveat
    FROM answers a
    LEFT JOIN sr_answers.main.claims s ON s.claim_id = a.sr_claim
    LEFT JOIN hifi_answers.main.claims h ON h.claim_id = a.hifi_claim
    WHERE a.question LIKE '%/CYP2D6'

case_number is {COMBINED_CASES}.
The case is no signed status. In case 7 one signed
answer or both can be refused or missing. So read both statuses, reasons and withdrawn flags. Do not settle
the cases 0, 2, 3 and 5 yourself by choosing one assay. Say why with because. Two assays
that agree are no confirmation. They share a reference genome and a caller and can make the same mistake,
above all in duplicated sequence.

Name the assay in your answer. In Python the table opens as Reader(destination, "{COMBINED}").
`genome-sync local verify . ASSAY` takes one assay ID and checks the results alone. Verify both.
{sv_comparison_note}""")
    elif modalities["SR"] and modalities["HIFI"]:
        names = {key: values[0] if len(values) == 1 else "choose-" + key for key, values in modalities.items()}
        repeats_note = (
            "With hifi_windows and short-read caller_repeats coordinates, query pair_repeats.\n"
            "Check match_status, trgt_filter and trgt_format_status. Even at an exact locus,\n"
            "TRGT motif totals can include interrupted runs and GT order can differ from AL.\n"
            if provider_candidates else ""
        )
        index.append(f"""
## Compare short reads and HiFi

Choose an active SR assay ({', '.join(modalities['SR'])}) and a HiFi assay ({', '.join(modalities['HIFI'])}).
The paired reader requires a fingerprint match between those exact releases.
{repeats_note}A matching sample does not make a result valid on the other assay.

    from genome_sync.reader import PairedReader
    with PairedReader(destination, sr={names["SR"]!r}, hifi={names["HIFI"]!r}) as pair:
        rows = pair.query("SELECT * FROM pair_identity")

Keep the same session for related queries. Each query rechecks the releases.
Use pair_screens for coding and splice coverage, separate screen outcomes
and refusal reasons. Check coverage_reason before reading the base counts.
Use pair_scope_intervals to locate each gap and pair_site_calls to compare
exact allele doses. An unknown dose stays null. Quote sr_caveat and hifi_caveat
with every copy count, and hifi_caveat with every hifi_zygosity. Where a caveat
is set, two agreeing assays do not confirm the count. These comparisons are
unsigned. Keep both signed results separate: complementary base coverage never
closes an open screen or settles a withheld finding. Use a current combined
release (`combined/answers.duckdb`) for the one combined answer across both assays.

Inspect pair_sites for concordant, discordant and missing doses. A callset
match cannot resolve a missing alignment check or override a reported swap.
Use sr_answers.main.claims and hifi_answers.main.claims for signed claims.
The sr and hifi catalogs and temporary hifi_* lookups provide unsigned evidence.
Discover views in information_schema.tables. Check reference_table and status.
A matching reference key does not establish agreement between assays.
If pairing fails, keep the assays separate.
""")

    if not both:
        index.append("\nInstalling assays together does not prove sample identity or merge their results.")
    single = "\nThis example asks one assay by its ID. The table of both assays has no claims." if both else ""
    sv_notes = []
    if "caller_sv" in sv_tables:
        sv_notes.append(
            "The primary caller records in caller_sv have a caller_status separate from result status and reason."
        )
    derived = [
        note for name, note in (
            ("caller_sv_pairs", "Derived matches in caller_sv_pairs"),
            ("caller_sv_genes", "gene overlaps in caller_sv_genes"),
        ) if name in sv_tables
    ]
    if derived:
        sentence = " and ".join(derived)
        sv_notes.append(f"{sentence[0].upper()}{sentence[1:]} provide no independent confirmation.")
    sv_caveat = (" " + " ".join(sv_notes)) if sv_notes else ""
    instructions = f"""\
Links show snapshots. Never cite _retained/ or an older install as current evidence.
Read local_file in sources.tsv relative to this store's root.
Check the latest withdrawal notices before using a snapshot. Check the current assay with genome_sync.reader.Reader(destination, assay).
The default database, answers.duckdb, contains the signed results.
Match each report [claim …] or [gap …] by full claim_id in answers.duckdb
under clinical_findings or uncertain_items, respectively. Cite the assay, full ID
and active manifest SHA-256 from `genome_sync.reader.verify(destination, assay)["manifest_sha256"]`.
Check evidence_kind, evidence_key and scope in the reader.
Quote values only for status = 'value' and is_withdrawn = false, each with its caveat. Give the reason for a gap.

A site_call ID uses a 0-based position (POS0).
VCF POS is 1-based. For the same allele, VCF POS = POS0 + 1.
scope_coverage payload.intervals and catalog start0/end0 are 0-based, half-open [start0, end0).

Use `genome-sync query . ASSAY --catalog` or Reader(destination, assay, database="donor.duckdb") for an available unsigned catalog.
If you open donor.duckdb directly in DuckDB, first run `SET disabled_optimizers='statistics_propagation,common_subplan'`.
Neither catalog rows nor citations override a refusal.{sv_caveat}

Use Reader.query with a single SELECT. Discover relations via information_schema.tables.
In answers.duckdb, start with claims, assessed_scope and uncertain_items.
Independent questions can share one verification pass by using named arrays.

    SELECT ARRAY(SELECT struct_pack(*COLUMNS(*)) FROM (
               SELECT table_name FROM information_schema.tables ORDER BY table_name
           )) AS tables,
           ARRAY(SELECT struct_pack(*COLUMNS(*)) FROM (
               SELECT status, count(*) AS n FROM claims GROUP BY status ORDER BY status
           )) AS counts
{single}
Use struct_pack(*COLUMNS(*)) to keep all fields if a column shadows a table alias.
Give inner columns distinct aliases. DuckDB may rename duplicates. Order and
limit each inner query before packing. The reader refuses oversized results
and releases all rows together only after checking integrity and withdrawals.
Never infer a refused or revoked payload.
Reader.query and PairedReader.query check for updates before each SELECT.
Quote rows.freshness["caveats"] with the values they name. A null claim_id means
you should check claim_id and caveat for each assay before quoting a dose.
Read rows.freshness["changes"] for releases, withdrawals and corrections since
the previous successful query. If rows.freshness["warning"] is present, include
it with every answer, including empty results. It gives the last check time.
"""
    put(root / GUIDE, "\n".join([*index, instructions]).encode())


def discard(folder, bundle_folder):
    try:
        held = (
            lock(folder / LEASE, fcntl.LOCK_EX | fcntl.LOCK_NB)
            if exists(folder / LEASE)
            else None
        )
    except BlockingIOError:
        return False
    try:
        require(held or not exists(folder / RECEIPT), "missing lease")
        if exists(folder):
            # A surviving receipt always requires its lease. Durably unseal
            # first, so a crash at any later unlink leaves resumable staging.
            if exists(folder / RECEIPT):
                remove(folder / RECEIPT)
            with directory(folder) as fd:
                for name in os.listdir(fd):
                    if name == LEASE:
                        continue
                    if stat.S_ISDIR(
                        os.stat(name, dir_fd=fd, follow_symlinks=False).st_mode
                    ):
                        shutil.rmtree(name, dir_fd=fd)
                    else:
                        os.unlink(name, dir_fd=fd)
                if held:
                    os.unlink(LEASE, dir_fd=fd)
            with directory(folder.parent) as fd:
                os.rmdir(folder.name, dir_fd=fd)
                sync(fd)
        if bundle_folder is not None and exists(bundle_folder):
            with directory(bundle_folder.parent) as fd:
                info = os.stat(bundle_folder.name, dir_fd=fd, follow_symlinks=False)
                require(stat.S_ISDIR(info.st_mode), "unsafe bundle directory")
                shutil.rmtree(bundle_folder.name, dir_fd=fd)
                sync(fd)
        return True
    finally:
        if held:
            held.close()


def _valid_legacy_receipt(store, name: str, entry: Path, chain: dict) -> bool:
    """Validate a legacy generation receipt bound to (donor, assay, install_id, journal)."""
    if not re.fullmatch(r"[0-9a-f]{32}", entry.name) or not entry.is_dir():
        return False
    receipt_path = entry / RECEIPT
    manifest_path = entry / MANIFEST
    if not exists(receipt_path) or not exists(manifest_path):
        return False
    try:
        raw = read(receipt_path)
        receipt = decode(raw)
        fields(
            receipt,
            "schema donor_id generation sequence binding root answers_sha256 manifest_sha256 withdrawals journal_sha256",
        )
        require(
            receipt["schema"] == INSTALL
            and raw == encode(receipt)
            and receipt["donor_id"] == store.donor,
            "invalid receipt",
        )
        integer(receipt["generation"], 1)
        seq = integer(receipt["sequence"], 1)
        counter = store.base / SEQUENCE
        require(exists(counter) and seq <= integer(load(counter), 1), "invalid sequence")
        journal_hash = hexdigest(receipt["journal_sha256"])
        require(
            journal_hash in chain and name in chain[journal_hash]["streams"],
            "receipt journal mismatch",
        )
        uri = urlsplit(receipt["root"])
        original = Path(unquote(uri.path))
        require(
            uri.scheme == "file"
            and original.is_absolute()
            and original.as_uri() == receipt["root"]
            and original.parts[-4:] == (BASE, name, "generations", entry.name),
            "receipt path mismatch",
        )
        manifest_sha = hexdigest(receipt["manifest_sha256"])
        answers_sha = hexdigest(receipt["answers_sha256"])
        data = read(manifest_path, manifest_sha)
        manifest = decode(data)
        require(
            isinstance(manifest, dict)
            and manifest.get("donor_id") == store.donor
            and manifest.get("generation") == receipt["generation"]
            and isinstance(manifest.get("answers"), dict)
            and manifest["answers"].get("sha256") == answers_sha
            and manifest.get("withdrawals") == receipt["withdrawals"]
            and receipt["binding"]
            == binding(original.parent.parent, receipt["withdrawals"], data),
            "receipt manifest binding mismatch",
        )
        ledger(receipt["withdrawals"])
    except (Refused, OSError, KeyError, TypeError, ValueError):
        return False
    return True


def garbage(store, descriptor, chain, *, warn_unowned=False):
    """Caller holds both locks. Leased generations and transport stay together."""
    state = chain[next(reversed(chain))]
    busy = []
    unknown = []
    for name in state["streams"]:
        current = descriptor.get("active_results", {}).get(name)
        generations = store.base / name / "generations"
        bundles = store.root / "results" / name
        keep = (
            {
                current["install_id"],
                *(
                    hexdigest(x["install_id"], 32)
                    for x in descriptor["prior_installs"][name]
                ),
            }
            if current and "install_id" in current
            else set()
        )
        tracked = _load_owned(store.base, name)
        owned = set(tracked) | keep
        candidate = store.base / name / "candidate.json"
        if exists(candidate):
            owned.add(hexdigest(load(candidate)["install_id"], 32))
        if exists(generations):
            for entry in children(generations):
                if _valid_legacy_receipt(store, name, entry, chain):
                    owned.add(entry.name)
        entries = {
            p.name
            for base in (generations, bundles)
            if exists(base)
            for p in children(base)
        } - keep
        removed_ids = set()
        for install in sorted(entries):
            if not re.fullmatch(r"[0-9a-f]{32}", install) or install not in owned:
                for label, base in ((f"results/{name}", bundles), (f"{BASE}/{name}/generations", generations)):
                    if exists(base / install):
                        unknown.append(f"{label}/{install}")
                continue
            if install not in tracked:
                # Persist validated ownership before destructive discard so an
                # interruption between generation and bundle removal stays recoverable.
                _record_owned(store.base, name, install)
                tracked.add(install)
            folder = generations / install
            if not discard(folder, bundles / install):
                busy.append(folder)
            else:
                removed_ids.add(install)
        if removed_ids:
            _save_owned(store.base, name, (tracked - removed_ids) | keep)
    if unknown:
        message = f"refusing to delete unowned directory: {', '.join(unknown)}"
        if warn_unowned:
            print(f"genome-sync: warning: {message}", file=sys.stderr)
        else:
            raise Refused(message)
    return busy


def open_store(root):
    root = Path(root).absolute()
    return Journal(root, load(root / SELECTOR)["donor"])


def unselected_store(root):
    if exists(root / SELECTOR):
        return open_store(root)
    source = root / BASE / JOURNAL
    pending = root / BASE / PENDING
    if exists(pending):
        entry = read(pending)
    else:
        with regular(source) as handle:
            entry = handle.readline()
    return Journal(root, decode(entry)["ledger"]["donor_id"])


def recover(root):
    from .controls import bootstrap, empty_bootstrap

    root = Path(root).absolute()
    with bootstrap(root):
        if not any(exists(root / BASE / path) for path in (JOURNAL, PENDING)):
            # No authenticated donor yet. Finish lock creation and let the
            # next authenticated sync write the first journal record.
            empty_bootstrap(root)
            return
        store = unselected_store(root)
    store.recover()


def collect(root, *, prune=False):
    store = unselected_store(Path(root).absolute())
    with store.writer(), store.visibility(True):
        chain = store.replay()
        state = chain[next(reversed(chain))]
        prior = load(store.selector) if exists(store.selector) else {}
        if not prior:
            # Before the first selector only remove explicitly staged IDs.
            busy = []
            for name in state["streams"]:
                candidate = store.base / name / "candidate.json"
                if exists(candidate):
                    install = hexdigest(load(candidate)["install_id"], 32)
                    _record_owned(store.base, name, install)
                    folder = candidate.parent / "generations" / install
                    if not discard(folder, store.root / local(name, install)):
                        busy.append(folder)
                    else:
                        _save_owned(store.base, name, _load_owned(store.base, name) - {install})
            return busy
        descriptor = heads(store, chain)
        busy = garbage(store, descriptor, chain)
        if prune:
            sweep_temp_dirs(store.root, require_rollback_recovery=True)
            for rel in descriptor["retained_files"]:
                require(rel.startswith("_retained/"), "unsafe attic entry")
                if exists(store.root / rel):
                    remove(store.root / rel, prune_to=store.root)
            descriptor["retained_files"] = {}
            descriptor["materialization"].update(
                retained_bytes=0, retained_file_count=0
            )
            put(store.selector, encode(descriptor))
        return busy


def rebind(root):
    store = open_store(root)
    with store.writer():
        chain = store.replay()
        prior = heads(store, chain, moved=True)
        with store.visibility(True):
            sweep_temp_dirs(store.root, require_rollback_recovery=True)
        descriptor = deepcopy(prior)
        descriptor["location"] = str(store.root)
        for name, record in descriptor["active_results"].items():
            value, _ = bundle(store.root, prior, name)
            require(value == record["identity"], "rebind identity")
            old = record["local_path"]
            record["install_id"] = uuid.uuid4().hex
            record["local_path"] = local(name, record["install_id"])
            _record_owned(store.base, name, record["install_id"])
            for key, row in prior["files"].items():
                if key.startswith(old + "/"):
                    new = record["local_path"] + key[len(old) :]
                    copy(store.root / key, store.root / new, row["sha256"])
                    descriptor["files"][new] = descriptor["files"].pop(key)
            prepare(store.root, descriptor, name, chain)
        publish(store, chain, prior, descriptor)
        with store.visibility(True):
            garbage(store, descriptor, chain, warn_unowned=True)
