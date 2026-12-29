"""Verify the signed native install (v6-delivery/2, v6/install/5, m2-pillar1/2) and signed-table digests."""

from __future__ import annotations

import hashlib
import re
from datetime import date, datetime

from cryptography.exceptions import InvalidSignature
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PublicKey

from .journal import JOURNAL, PLATFORMS, ledger, validate_site_call_withdrawals
from .storage import (
    DB,
    GUIDE,
    RESERVED_ASSAY_IDS,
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

LEASE = ".reader.lock"
DELIVERY_SCHEMA = "genome-engine/v6-delivery/2"
WIRE_CONTRACT = "m2-pillar1/2"
KERNEL_MANIFEST_SCHEMA = "v6/manifest/2"
KERNEL_INSTALL_SCHEMA = "v6/install/5"
INSTALL = "genome-engine/v6-install/2"
ASSETS = {GUIDE, JOURNAL, "shards/claims.parquet", "shards/personal_prs.parquet"}
DOMAIN = b"genome-engine/v6/ekernel-install/5\x00"

SIGNED_EVIDENCE_TIERS = frozenset({"signed_claim"})
EVIDENCE_TIERS = frozenset({
    "signed_claim",
    "provenance",
    "knowledge_reference",
    "donor_observation",
    "derived_lookup",
    "rule_judgment_unsigned",
    "caller_observation",
    "research_lead",
    "donor_supplied",
})
REQUIRED_SIGNED_TABLES = frozenset({
    "_internal_claims",
    "_internal_metadata",
    "_internal_prs",
    "_internal_withdrawals",
})
_TABLE_NAME_RE = re.compile(r"[A-Za-z_][A-Za-z0-9_]*")
_ASSAY_ID_RE = re.compile(r"[A-Za-z0-9_-]+")


def _text(value):
    return isinstance(value, str) and bool(value.strip()) and "\0" not in value


def _ident(name: str) -> str:
    return '"' + name.replace('"', '""') + '"'


def _normalize_cell(value):
    if isinstance(value, (datetime, date)):
        return value.isoformat()
    return value


def canonical_table_digest(columns, rows) -> tuple[int, str]:
    """Return (row_count, canonical_rows_sha256) matching v6/sync/wire.py byte-for-byte."""
    col_list = list(columns)
    require(
        len(col_list) > 0 and all(_text(name) for name in col_list) and len(set(col_list)) == len(col_list),
        "invalid table columns",
    )
    width = len(col_list)
    encoded_rows: list[bytes] = []
    for row in rows:
        cells = list(row)
        require(len(cells) == width, "table row width mismatch")
        encoded_rows.append(encode([_normalize_cell(cell) for cell in cells], wire=True))
    encoded_rows.sort()
    hasher = hashlib.sha256()
    header = encode(col_list, wire=True)
    hasher.update(f"columns:{len(header)}:".encode("ascii"))
    hasher.update(header)
    hasher.update(b"\n")
    for item in encoded_rows:
        hasher.update(f"{len(item)}:".encode("ascii"))
        hasher.update(item)
        hasher.update(b"\n")
    return len(encoded_rows), hasher.hexdigest()


def validate_signed_tables(entries) -> dict[str, tuple[int, str]]:
    """Validate manifest_signed_tables and return {table_name: (rows, canonical_rows_sha256)}."""
    require(type(entries) is list and len(entries) > 0, "invalid manifest_signed_tables")
    names: list[str] = []
    result: dict[str, tuple[int, str]] = {}
    for entry in entries:
        fields(entry, "table rows canonical_rows_sha256")
        table = entry["table"]
        require(
            _text(table) and _TABLE_NAME_RE.fullmatch(table) is not None,
            "invalid manifest_signed_tables entry",
        )
        rows = integer(entry["rows"], 0)
        digest_hex = hexdigest(entry["canonical_rows_sha256"])
        require(table not in result, f"duplicate signed table {table}")
        names.append(table)
        result[table] = (rows, digest_hex)
    require(names == sorted(names), "unsorted manifest_signed_tables")
    require(REQUIRED_SIGNED_TABLES <= result.keys(), "missing required signed tables")
    return result


def _is_signed_tier(tier) -> bool:
    if type(tier) is not str:
        return False
    folded = tier.strip().casefold()
    return folded == "signed" or folded.startswith("signed_") or tier in SIGNED_EVIDENCE_TIERS


def verify_signed_tables(manifest, db, *, catalog: str | None = None) -> frozenset[str]:
    """Enforce signed-table digests and evidence_tier boundaries on one open genome.duckdb.

    Returns the frozenset of verified signed base table names.
    """
    install = manifest["e_kernel"]["install"]
    expected = validate_signed_tables(install["manifest_signed_tables"])
    signed_names = frozenset(expected)
    unsigned_tiers = EVIDENCE_TIERS - SIGNED_EVIDENCE_TIERS

    if catalog is None:
        base_tables = {
            name
            for name, in db.execute(
                "SELECT table_name FROM information_schema.tables "
                "WHERE table_schema = 'main' AND table_type = 'BASE TABLE'"
            ).fetchall()
        }
        prefix = "main"
    else:
        base_tables = {
            name
            for name, in db.execute(
                "SELECT table_name FROM information_schema.tables "
                "WHERE table_catalog = ? AND table_schema = 'main' AND table_type = 'BASE TABLE'",
                [catalog],
            ).fetchall()
        }
        prefix = f"{catalog}.main"

    require(signed_names <= base_tables, "missing signed table in database")

    for table in sorted(base_tables):
        rel = f"{prefix}.{_ident(table)}"
        if catalog is None:
            cols = [
                name
                for name, in db.execute(
                    "SELECT column_name FROM information_schema.columns "
                    "WHERE table_schema = 'main' AND table_name = ? ORDER BY ordinal_position",
                    [table],
                ).fetchall()
            ]
        else:
            cols = [
                name
                for name, in db.execute(
                    "SELECT column_name FROM information_schema.columns "
                    "WHERE table_catalog = ? AND table_schema = 'main' AND table_name = ? "
                    "ORDER BY ordinal_position",
                    [catalog, table],
                ).fetchall()
            ]
        require("evidence_tier" in cols, f"missing evidence_tier on table {table}")
        tier_idx = cols.index("evidence_tier")
        if table in signed_names:
            rows = db.execute(f"SELECT * FROM {rel}").fetchall()
            observed = canonical_table_digest(cols, rows)
            require(observed == expected[table], f"signed table digest mismatch for {table}")
            tiers = {row[tier_idx] for row in rows}
            if expected[table][0] > 0:
                require(bool(tiers), f"missing evidence_tier on signed table {table}")
            for tier in tiers:
                require(tier in SIGNED_EVIDENCE_TIERS, f"invalid evidence_tier {tier!r} on signed table {table}")
        else:
            tiers = [row[0] for row in db.execute(f"SELECT DISTINCT evidence_tier FROM {rel}").fetchall()]
            for tier in tiers:
                require(not _is_signed_tier(tier), f"unlisted signed table {table}")
                require(tier in unsigned_tiers, f"invalid evidence_tier {tier!r} on unsigned table {table}")
    return signed_names


def _assays(manifest):
    assays = manifest["assays"]
    require(type(assays) is dict and len(assays) > 0, "missing assays")
    seen_ids: set[str] = set()
    seen_calls: set[str] = set()
    seen_alignments: set[str] = set()
    for name, item in assays.items():
        require(
            _text(name)
            and _ASSAY_ID_RE.fullmatch(name) is not None
            and name.casefold() not in RESERVED_ASSAY_IDS,
            "invalid assay id",
        )
        fields(item, "platform plan_sha256 calls_sha256 alignment_sha256")
        require(item["platform"] in PLATFORMS, "invalid assay platform")
        hexdigest(item["plan_sha256"])
        hexdigest(item["calls_sha256"])
        if item["alignment_sha256"] is not None:
            hexdigest(item["alignment_sha256"])
        folded_id = name.casefold()
        require(folded_id not in seen_ids, "duplicate assay_id")
        seen_ids.add(folded_id)
        folded_calls = item["calls_sha256"].casefold()
        require(folded_calls not in seen_calls, "duplicate calls_sha256")
        seen_calls.add(folded_calls)
        if item["alignment_sha256"] is not None:
            folded_align = item["alignment_sha256"].casefold()
            require(folded_align not in seen_alignments, "duplicate alignment_sha256")
            seen_alignments.add(folded_align)


def _journal(withdrawals, record, assays):
    """Reconstruct the compiler's ordered journal, including the signed epoch."""
    claims = ledger(withdrawals)
    validate_site_call_withdrawals(claims, assays, require_known_scope=False)
    date_str = claims["as_of"]
    require(
        date_str == instant(date_str).strftime("%Y-%m-%dT%H:%M:%S.%fZ")
        and record["as_of"] == date_str,
        "invalid withdrawal timestamp",
    )
    path = record["journal_relative_path"]
    require(_text(path), "invalid journal path")
    canonical(path, bound=False)
    applied = {
        "as_of": date_str,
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
        "database withdrawals e_kernel",
    )
    require(data == encode(manifest), "noncanonical manifest")
    require(
        manifest["schema"] == DELIVERY_SCHEMA
        and manifest["contract"] == WIRE_CONTRACT
        and manifest["delivery_mode"] == "v6_native"
        and _text(donor)
        and _text(sample)
        and manifest["donor_id"] == donor
        and manifest["sample_id"] == sample,
        "inner delivery identity",
    )
    _assays(manifest)
    database = manifest["database"]
    fields(database, "file sha256 bytes")
    require(database["file"] == DB, "invalid database file")
    kernel = manifest["e_kernel"]
    fields(kernel, "manifest install proof install_public_key asset_bytes")
    document = kernel["manifest"]
    fields(document, "schema files")
    files, sizes = document["files"], kernel["asset_bytes"]
    require(
        document["schema"] == KERNEL_MANIFEST_SCHEMA
        and isinstance(files, dict)
        and files.keys() == ASSETS | {LEASE}
        and files[LEASE] == sha(b"")
        and isinstance(sizes, dict)
        and sizes.keys() == ASSETS,
        "invalid native inventory",
    )
    pins = {key: (integer(sizes[key], 1), hexdigest(files[key])) for key in ASSETS}
    pins[DB] = integer(database["bytes"], 1), hexdigest(database["sha256"])
    record = kernel["install"]
    fields(
        record,
        "schema install_root_sha256 donor_id generation withdrawal_epoch manifest_sha256 "
        "manifest_signed_tables journal_sha256 applied_ledger journal_relative_path as_of "
        "store_digest k_ref_digest rule_release_digest",
    )
    validate_signed_tables(record["manifest_signed_tables"])
    require(
        record["schema"] == KERNEL_INSTALL_SCHEMA
        and record["donor_id"] == donor
        and integer(record["generation"], 1) == integer(manifest["generation"], 1)
        and record["manifest_sha256"] == sha(encode(document, wire=True)),
        "unbound native install",
    )
    for key in ("install_root_sha256", "store_digest", "k_ref_digest", "rule_release_digest"):
        hexdigest(record[key])
    line = _journal(manifest["withdrawals"], record, manifest["assays"])
    require(pins[JOURNAL] == (len(line), sha(line)), "unbound journal")
    _signature(kernel)
    return manifest, pins
