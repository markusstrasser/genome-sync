"""Verify the signed native install inside a pinned transport manifest."""

from __future__ import annotations

import re
from pathlib import Path

from cryptography.exceptions import InvalidSignature
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PublicKey

from .journal import JOURNAL, ledger
from .storage import (
    GUIDE,
    Refused,
    canonical,
    decode,
    encode,
    fields,
    hexdigest,
    instant,
    integer,
    require,
    sha,
)

DB = "answers.duckdb"
LEASE = ".reader.lock"
INSTALL = "genome-engine/v6-install/1"
ASSETS = {GUIDE, JOURNAL, "shards/claims.parquet", "shards/personal_prs.parquet"}
DOMAIN = b"genome-engine/v6/ekernel-install/3\x00"


def _text(value):
    return isinstance(value, str) and value.strip() and "\0" not in value


def _assays(manifest):
    modes = manifest["assays"]
    require(
        modes in (["SR"], ["HIFI"], ["SR", "HIFI"])
        and manifest["primary_assay"] in modes,
        "invalid assay profile",
    )
    bindings = manifest["assay_bindings"]
    fields(bindings, " ".join(modes))
    for item in bindings.values():
        fields(item, "assay_id plan_sha256 calls_sha256")
        name = item["assay_id"]
        require(
            _text(name)
            and re.fullmatch("[A-Za-z0-9_-]+", name)
            and name.casefold() not in {"generations", "activations"},
            "invalid assay id",
        )
        hexdigest(item["plan_sha256"])
        hexdigest(item["calls_sha256"])
    for key in ("assay_id", "calls_sha256"):
        require(
            len({item[key].casefold() for item in bindings.values()}) == len(modes),
            f"duplicate {key}",
        )


def _journal(withdrawals, record):
    """Reconstruct the compiler's ordered journal, including the signed epoch."""
    claims = ledger(withdrawals)
    date = claims["as_of"]
    require(
        date == instant(date).strftime("%Y-%m-%dT%H:%M:%S.%fZ")
        and record["as_of"] == date,
        "invalid withdrawal timestamp",
    )
    path = record["journal_relative_path"]
    require(_text(path), "invalid journal path")
    canonical(path, bound=False)
    applied = {
        "as_of": date,
        "withdrawal_epoch": integer(record["withdrawal_epoch"]),
        "entries": [
            {"target": key, "reason": value}
            for key, value in sorted(claims["entries"].items())
        ],
        "corrections": [
            {"new_target": new, "replaced_target": old, "validation_note": note}
            for new, targets in sorted(claims["corrections"].items())
            for old, note in sorted(targets.items())
        ],
    }
    require(
        sha(encode(applied, wire=True)) == record["applied_ledger"],
        "unbound withdrawal ledger",
    )
    line = {"journal": applied, "journal_sha256": hexdigest(record["journal_sha256"])}
    return encode(line, wire=True) + b"\n"


def authentic(key, signature, message, reason):
    try:
        Ed25519PublicKey.from_public_bytes(bytes.fromhex(hexdigest(key))).verify(
            bytes.fromhex(hexdigest(signature, 128)), message
        )
    except InvalidSignature as exc:
        raise Refused(reason) from exc


def _signature(kernel):
    # The authenticated remote reservation pins the envelope, including the key.
    proof = kernel["proof"]
    fields(proof, "key_id sha256 signature_hex")
    require(
        _text(proof["key_id"])
        and proof["sha256"] == sha(encode(kernel["install"], wire=True)),
        "unbound install proof",
    )
    message = DOMAIN + encode([proof["key_id"], proof["sha256"]], wire=True)
    authentic(kernel["install_public_key"], proof["signature_hex"], message, "invalid install signature")


def inner(data, donor, sample):
    """Return the manifest and exact logical pins after independent verification."""
    manifest = decode(data)
    fields(
        manifest,
        "schema contract delivery_mode donor_id sample_id generation assays "
        "primary_assay assay_bindings answers withdrawals e_kernel",
    )
    require(data == encode(manifest), "noncanonical manifest")
    require(
        manifest["schema"] == "genome-engine/v6-delivery/1"
        and manifest["contract"] == "m2-pillar1/1"
        and manifest["delivery_mode"] == "v6_native"
        and _text(donor)
        and _text(sample)
        and manifest["donor_id"] == donor
        and manifest["sample_id"] == sample,
        "inner delivery identity",
    )
    _assays(manifest)
    answers = manifest["answers"]
    fields(answers, "sha256 bytes")
    kernel = manifest["e_kernel"]
    fields(kernel, "manifest install proof install_public_key asset_bytes")
    document = kernel["manifest"]
    fields(document, "schema files")
    files, sizes = document["files"], kernel["asset_bytes"]
    require(
        document["schema"] == "v6/manifest/1"
        and isinstance(files, dict)
        and files.keys() == ASSETS | {DB, LEASE}
        and files[LEASE] == sha(b"")
        and isinstance(sizes, dict)
        and sizes.keys() == ASSETS,
        "invalid native inventory",
    )
    pins = {key: (integer(sizes[key], 1), hexdigest(files[key])) for key in ASSETS}
    pins[DB] = integer(answers["bytes"], 1), hexdigest(answers["sha256"])
    record = kernel["install"]
    fields(
        record,
        "schema install_root root donor_id generation withdrawal_epoch manifest_sha256 "
        "answers_sha256 journal_sha256 applied_ledger journal_relative_path as_of "
        "store_digest k_ref_digest rule_release_digest",
    )
    require(_text(record["install_root"]), "missing install root")
    origin = Path(record["install_root"])
    require(
        record["schema"] == "v6/install/3"
        and origin.is_absolute()
        and ".." not in origin.parts
        and record["root"] == origin.as_uri()
        and record["donor_id"] == donor
        and integer(record["generation"], 1) == integer(manifest["generation"], 1)
        and record["manifest_sha256"] == sha(encode(document, wire=True))
        and record["answers_sha256"] == files[DB] == answers["sha256"],
        "unbound native install",
    )
    for key in ("store_digest", "k_ref_digest", "rule_release_digest"):
        hexdigest(record[key])
    line = _journal(manifest["withdrawals"], record)
    require(pins[JOURNAL] == (len(line), sha(line)), "unbound journal")
    _signature(kernel)
    return manifest, pins
