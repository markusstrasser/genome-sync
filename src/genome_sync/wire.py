"""Canonical zero-dependency `delivery-wire-v1` contract shared byte-identically across genome-engine and genome-sync.

Pure Python stdlib at import time: lazily imports `cryptography` inside Ed25519 helpers,
performs zero filesystem/env I/O, and never imports `duckdb` (DB handles are duck-typed).
"""

from __future__ import annotations

import base64
import binascii
import hashlib
import json
import math
import re
import unicodedata
from collections.abc import Collection, Mapping, Sequence
from datetime import UTC, date, datetime
from decimal import Decimal
from enum import StrEnum
from functools import lru_cache
from types import MappingProxyType
from typing import Any

__all__ = (
    "ACCEPTED_REPORT_ITEMS_SCHEMAS",
    "CAS_PREFIX",
    "COMPRESSIONS",
    "CONTROL_LIMIT",
    "CORE_SIGNED_VIEWS",
    "CURRENT_DOMAIN",
    "CURRENT_SCHEMA",
    "DATABASE",
    "DB",
    "DOMAIN_CURRENT",
    "DOMAIN_MANIFEST",
    "ENVELOPE_SCHEMA",
    "EVIDENCE_TIERS",
    "FAULTY_DUCKDB_OPTIMIZERS",
    "LEGACY_KIND_TO_PLATFORM",
    "MANIFEST_DOMAIN",
    "MANIFEST_SCHEMA",
    "NOTICE_SEVERITIES",
    "PLATFORMS",
    "REPORT",
    "REPORT_ITEMS_SCHEMA",
    "REPORT_ITEMS_V2_SCHEMA",
    "REPORT_ITEMS_V3_SCHEMA",
    "REQUIRED_DELIVERY_FILES",
    "REQUIRED_DISABLED_OPTIMIZERS",
    "REQUIRED_SIGNED_TABLES",
    "REQUIRED_THIN_SUMMARY_SECTIONS",
    "RESERVED_ASSAY_IDS",
    "SIGNED_EVIDENCE_TIERS",
    "START_HERE_MAX_BYTES",
    "THIN_SUMMARY_SECTIONS",
    "VALID_DOMAINS",
    "Platform",
    "Refused",
    "SyncRefused",
    "WireRefused",
    "assays_by_id",
    "canonical_json",
    "canonical_table_digest",
    "check_current_transition",
    "check_manifest_withdrawal_floor",
    "decode_json",
    "ed25519_public_key",
    "ed25519_sign",
    "ed25519_verify",
    "file_remote_path",
    "generation_remote_key",
    "guard_view_sql",
    "has_blocking_withdrawn_notice",
    "has_canonical_guard_cte",
    "integer",
    "is_cas_remote_path",
    "is_valid_ed25519_pubkey",
    "make_signed_view_entry",
    "normalize_view_sql",
    "notice_blocks_generation",
    "open_current",
    "open_manifest",
    "render_active_start_here",
    "require",
    "sha256_hex",
    "sign_current",
    "sign_envelope",
    "sign_manifest",
    "validate_current",
    "validate_current_transition",
    "validate_ed25519_pubkey",
    "validate_manifest",
    "validate_manifest_transition",
    "validate_pubkeys",
    "validate_signed_tables",
    "validate_signed_views",
    "validate_trusted_keys",
    "verify_current",
    "verify_envelope",
    "verify_manifest",
    "verify_optimizer_guard",
    "verify_report_items",
    "verify_signed_database",
    "verify_signed_tables",
    "verify_signed_view_explain_plan",
    "verify_signed_view_plan",
)


class WireRefused(RuntimeError):
    """Fail-closed delivery-wire-v1 contract, signature, or consistency refusal."""


Refused = SyncRefused = WireRefused

ENVELOPE_SCHEMA = "delivery-wire-v1/envelope"
CURRENT_SCHEMA = "delivery-wire-v1/current"
MANIFEST_SCHEMA = "delivery-wire-v1/manifest"
DOMAIN_CURRENT = CURRENT_DOMAIN = "genome-sync/current/v1"
DOMAIN_MANIFEST = MANIFEST_DOMAIN = "genome-sync/manifest/v1"
VALID_DOMAINS: frozenset[str] = frozenset({DOMAIN_CURRENT, DOMAIN_MANIFEST})
REPORT_ITEMS_V2_SCHEMA = "report-items/v2"
REPORT_ITEMS_V3_SCHEMA = "report-items/v3"
REPORT_ITEMS_SCHEMA = REPORT_ITEMS_V3_SCHEMA
ACCEPTED_REPORT_ITEMS_SCHEMAS: frozenset[str] = frozenset({REPORT_ITEMS_V2_SCHEMA, REPORT_ITEMS_V3_SCHEMA})
_THIN_SECTION_ORDER = (
    "header", "withdrawals_and_conflicts", "actionable_confirmations", "key_clinical_findings",
    "medication_alerts", "coverage_and_gaps", "unassessed_and_blind_domains", "provenance_and_query_guide",
)
THIN_SUMMARY_SECTIONS: frozenset[str] = frozenset(_THIN_SECTION_ORDER)
REQUIRED_THIN_SUMMARY_SECTIONS: frozenset[str] = frozenset({
    "header", "coverage_and_gaps", "unassessed_and_blind_domains", "provenance_and_query_guide",
})
START_HERE_MAX_BYTES = 2048
_READ_ALIGNMENT_SUFFIXES = (".cram", ".bam", ".fastq.gz", ".fq.gz", ".fastq", ".fq")
_LAB_SIDECAR_SUFFIXES = (".crai", ".bai", ".csi", ".tbi", ".txt", ".md5", ".sha256")
COMPRESSIONS: frozenset[str] = frozenset({"none", "zstd"})
NOTICE_SEVERITIES: frozenset[str] = frozenset({"info", "warning", "withdrawn"})
DATABASE = DB = "genome.duckdb"
REPORT = "donor_report.txt"
REQUIRED_DELIVERY_FILES: frozenset[str] = frozenset({DATABASE, "report_items.json", REPORT})
RESERVED_ASSAY_IDS: frozenset[str] = frozenset({
    "_retained", "activations", "all", "combined", "current", "generations", "labs", "results", "sources",
})
_RESERVED_ROOTS: frozenset[str] = frozenset({".genome-sync", "generations", "_retained", "labs"})
_GLOB_CHARS: frozenset[str] = frozenset({"*", "?", "[", "]", "{", "}"})
FAULTY_DUCKDB_OPTIMIZERS = "statistics_propagation,common_subplan"
REQUIRED_DISABLED_OPTIMIZERS: frozenset[str] = frozenset({"statistics_propagation", "common_subplan"})
CAS_PREFIX = "sources/cas/"
CONTROL_LIMIT = 4 * 1024 * 1024


class Platform(StrEnum):
    ILLUMINA_SR = "illumina_sr"
    PACBIO_HIFI = "pacbio_hifi"


PLATFORMS: frozenset[str] = frozenset(p.value for p in Platform)
LEGACY_KIND_TO_PLATFORM: Mapping[str, Platform] = MappingProxyType({"SR": Platform.ILLUMINA_SR, "HIFI": Platform.PACBIO_HIFI})
SIGNED_EVIDENCE_TIERS: frozenset[str] = frozenset({"signed_claim"})
EVIDENCE_TIERS: frozenset[str] = frozenset({
    "signed_claim", "provenance", "knowledge_reference", "donor_observation",
    "derived_lookup", "rule_judgment_unsigned", "caller_observation", "research_lead", "donor_supplied",
})
REQUIRED_SIGNED_TABLES: frozenset[str] = frozenset({"_internal_claims", "_internal_metadata", "_internal_prs", "_internal_withdrawals"})
CORE_SIGNED_VIEWS: frozenset[str] = frozenset({
    "claims", "clinical_findings", "personal_prs", "assessed_scope", "uncertain_items", "blind_loci", "withdrawn_claims",
})

_ENVELOPE_FIELDS = frozenset({"envelope_schema", "domain", "key_id", "payload_b64", "sig_hex"})
_CURRENT_FIELDS = frozenset({
    "schema_version", "donor_id", "control_seq", "active_generation", "active_manifest_sha256",
    "manifest_prefix", "minimum_generation", "withdrawn_generations", "notices", "published_at",
})
_MANIFEST_FIELDS = frozenset({
    "schema_version", "donor_id", "generation", "plan_sha256", "assays", "files", "labs",
    "manifest_signed_tables", "manifest_signed_views", "report_items_schema", "report_layout_sha256",
    "changes_sha256", "withdrawal_epoch", "applied_ledger_sha256", "build_provenance",
})
_REPORT_ITEMS_FIELDS = frozenset({"schema_version", "layout_sha256", "assays", "paragraphs"})
_THIN_ITEM_REQUIRED = frozenset({"id", "kind", "status", "text"})
_THIN_ITEM_FIELDS = _THIN_ITEM_REQUIRED | {"assay_id", "claim_id", "gene", "drug_generic", "warning_ids", "source_table"}
_FILE_FIELDS = frozenset({"logical_path", "remote_path", "compression", "compressed_sha256", "compressed_bytes", "sha256", "bytes"})
_LAB_FIELDS = frozenset({
    "assay_id", "local_path", "remote_path", "sha256", "bytes",
    "index_local_path", "index_remote_path", "index_sha256", "index_bytes",
})
_DONOR_ID_RE = re.compile(r"[A-Za-z0-9_][A-Za-z0-9_.-]*")
_KEY_ID_RE = re.compile(r"[A-Za-z0-9][A-Za-z0-9._-]{0,127}")
_ASSAY_ID_RE = re.compile(r"[A-Za-z0-9_-]+")
_TABLE_NAME_RE = re.compile(r"[A-Za-z_][A-Za-z0-9_]*")
_COMMIT_HEX_RE = re.compile(r"[a-f0-9]{7,64}")
_HEX_64_RE = re.compile(r"[0-9a-f]{64}")
_HEX_128_RE = re.compile(r"[0-9a-f]{128}")
_GUARD_ERROR_CALL_RE = re.compile(r'(?:"error"|error)\s*\(')
_CAST_VARCHAR_RE = re.compile(r"(?is)^CAST\s*\((.+)\s+AS\s+(?:(?:VAR)?CHAR(?:\s*\(\d+\))?|TEXT|STRING)\s*\)$")
_COLON_CAST_RE = re.compile(r"(?is)^(.+?)\s*::\s*(?:(?:VAR)?CHAR(?:\s*\(\d+\))?|TEXT|STRING)$")
_SQL_STRING_BODY_RE = re.compile(r"(?:[^']|'')*")

# Curve25519 twisted Edwards constants + all 5 compressed y-coordinates of E[8].
_ED_P = (1 << 255) - 19
_ED_L = _ED25519_L = (1 << 252) + 27742317777372353535851937790883648493
_ED_D = (-121665 * pow(121666, -1, _ED_P)) % _ED_P
_ED_Y8 = int.from_bytes(bytes.fromhex("26e8958fc2b227b045c3f489f2ef98f0d5dfac05d3c63339b13802886d53fc05"), "little")
_TORSION_Y = frozenset((0, 1, _ED_P - 1, _ED_Y8, _ED_P - _ED_Y8))
_Y_MASK = (1 << 255) - 1


# --- Pure primitives: require, canonical JSON, hashing, strict paths & NFD aliases ---

def _require(condition: object, message: str) -> None:
    if not condition:
        raise WireRefused(message)


require = _require


def integer(value: object, minimum: int = 0) -> bool:
    return type(value) is int and value >= minimum


def sha256_hex(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def _canonical_value(obj: object) -> object:
    if obj is None or type(obj) in (int, bool, str):
        return obj
    if type(obj) is float:
        return 0.0 if obj == 0.0 else obj
    if isinstance(obj, Mapping):
        return {k: _canonical_value(v) for k, v in obj.items()}
    if isinstance(obj, (list, tuple)):
        return [_canonical_value(item) for item in obj]
    if isinstance(obj, StrEnum):
        return str(obj.value)
    return obj


def canonical_json(obj: object) -> bytes:
    """Canonical compact UTF-8 JSON with sorted keys, `-0.0 -> 0.0`, no NaN/Infinity."""
    try:
        return json.dumps(_canonical_value(obj), ensure_ascii=False, sort_keys=True, allow_nan=False, separators=(",", ":")).encode("utf-8")
    except (TypeError, ValueError, UnicodeError) as exc:
        raise WireRefused(f"non-canonical JSON value: {exc}") from exc


def decode_json(raw: bytes | str) -> Any:
    """Parse strict JSON rejecting duplicate keys, NaN/Infinity, and lone surrogates."""
    def _unique(items: list[tuple[str, Any]]) -> dict[str, Any]:
        out = dict(items)
        _require(len(items) == len(out), "duplicate JSON key")
        return out

    def _reject(token: str) -> Any:
        raise ValueError(f"nonfinite JSON constant {token!r}")

    try:
        parsed = json.loads(raw, object_pairs_hook=_unique, parse_constant=_reject)
        canonical_json(parsed)
        return parsed
    except WireRefused:
        raise
    except (UnicodeError, ValueError, RecursionError) as exc:
        raise WireRefused("invalid JSON") from exc


def _closed(obj: object, keys: frozenset[str], label: str) -> None:
    _require(isinstance(obj, Mapping) and set(obj) == keys, f"expected fields for {label}")


def _int_min(value: object, minimum: int = 0, label: str = "integer") -> int:
    _require(integer(value, minimum), f"invalid {label}")
    assert type(value) is int
    return value


def _hex64(value: object, label: str = "sha256") -> str:
    _require(type(value) is str and _HEX_64_RE.fullmatch(value) is not None, f"invalid {label}")
    assert isinstance(value, str)
    return value


def _text(value: object) -> bool:
    return type(value) is str and bool(value.strip()) and value == value.strip() and value.isprintable() and "\0" not in value


def _iso_utc(value: object, label: str = "timestamp") -> datetime:
    _require(type(value) is str and _text(value), f"invalid {label}")
    assert isinstance(value, str)
    try:
        dt = datetime.fromisoformat(value)
    except ValueError as exc:
        raise WireRefused(f"invalid {label}") from exc
    _require(dt.utcoffset() is not None, f"naive {label}")
    return dt


def _safe_rel_path(value: object) -> bool:
    if type(value) is not str or not value or "\0" in value or "\\" in value or not value.isprintable():
        return False
    if value.startswith("/") or value.endswith("/") or any(ch in _GLOB_CHARS for ch in value):
        return False
    return all(
        part
        and part not in (".", "..")
        and part == part.strip()
        and not part.casefold().startswith(".genome-")
        and part.casefold() != ".ds_store"
        for part in value.split("/")
    )


def _path_alias(path: str) -> str:
    return unicodedata.normalize("NFD", path).casefold()


def _check_distinct_paths(paths: Sequence[str], label: str) -> None:
    files: set[str] = set()
    dirs: dict[str, str] = {}
    for path in paths:
        parts = path.split("/")
        key = "/".join(_path_alias(part) for part in parts)
        _require(key not in files and key not in dirs, f"duplicate or colliding {label} path: {path!r}")
        for idx in range(1, len(parts)):
            prefix = "/".join(_path_alias(part) for part in parts[:idx])
            raw_prefix = "/".join(parts[:idx])
            _require(prefix not in files, f"file/directory prefix collision in {label}: {path!r}")
            prev = dirs.get(prefix)
            _require(
                prev is None or prev == raw_prefix,
                f"aliasing directory prefix in {label}: {prev!r} vs {raw_prefix!r}",
            )
            dirs[prefix] = raw_prefix
        files.add(key)


# --- Strict RFC 8032 Ed25519 (lazy `cryptography` + canonical/small-order guard) ---

def _check_canonical_point(raw: bytes, label: str) -> None:
    _require(len(raw) == 32, f"invalid {label} length")
    y = int.from_bytes(raw, "little") & _Y_MASK
    _require(y < _ED_P and y not in _TORSION_Y, f"non-canonical or small-order {label}")
    y2 = (y * y) % _ED_P
    sq = ((y2 - 1) * pow((_ED_D * y2 + 1) % _ED_P, _ED_P - 2, _ED_P)) % _ED_P
    _require(pow(sq, (_ED_P - 1) // 2, _ED_P) == 1, f"off-curve {label}")


@lru_cache(maxsize=1)
def _crypto_ed25519() -> tuple[Any, Any, Any]:
    from cryptography.exceptions import InvalidSignature
    from cryptography.hazmat.primitives.asymmetric.ed25519 import (
        Ed25519PrivateKey,
        Ed25519PublicKey,
    )

    return Ed25519PrivateKey, Ed25519PublicKey, InvalidSignature


def ed25519_public_key(seed: bytes) -> bytes:
    _require(type(seed) is bytes and len(seed) == 32, "expected 32-byte Ed25519 seed")
    return _crypto_ed25519()[0].from_private_bytes(seed).public_key().public_bytes_raw()


def ed25519_sign(seed: bytes, message: bytes) -> bytes:
    _require(type(seed) is bytes and len(seed) == 32 and type(message) is bytes, "invalid Ed25519 sign input")
    return _crypto_ed25519()[0].from_private_bytes(seed).sign(message)


def ed25519_verify(public_key: bytes, message: bytes, signature: bytes) -> bool:
    if not (type(public_key) is bytes and type(message) is bytes and type(signature) is bytes):
        return False
    if len(public_key) != 32 or len(signature) != 64 or int.from_bytes(signature[32:], "little") >= _ED_L:
        return False
    try:
        _check_canonical_point(public_key, "Ed25519 public key")
        _check_canonical_point(signature[:32], "signature R")
    except WireRefused:
        return False
    _, pub_cls, inv_sig = _crypto_ed25519()
    try:
        pub_cls.from_public_bytes(public_key).verify(signature, message)
        return True
    except (ValueError, inv_sig):
        return False


@lru_cache(maxsize=1)
def _trivial_pubkeys() -> frozenset[bytes]:
    seeds = [bytes([b]) * 32 for b in range(16)] + [b"\x00" * 31 + bytes([b]) for b in range(1, 16)] + [b"\xff" * 32]
    return frozenset(ed25519_public_key(s) for s in seeds)


def validate_ed25519_pubkey(pubkey: object) -> bytes:
    raw = pubkey if type(pubkey) is bytes else bytes.fromhex(_hex64(pubkey, "Ed25519 public key"))
    _check_canonical_point(raw, "Ed25519 public key")
    _require(raw not in _trivial_pubkeys(), "weak trivial Ed25519 public key rejected")
    return raw


def is_valid_ed25519_pubkey(pubkey: object) -> bool:
    try:
        validate_ed25519_pubkey(pubkey)
        return True
    except WireRefused:
        return False


def validate_pubkeys(pubkeys: object) -> dict[str, bytes]:
    _require(isinstance(pubkeys, Mapping) and len(pubkeys) > 0, "pinned operator keys required")
    assert isinstance(pubkeys, Mapping)
    out: dict[str, bytes] = {}
    for key_id, val in pubkeys.items():
        _require(type(key_id) is str and _KEY_ID_RE.fullmatch(key_id) is not None, "invalid operator key_id")
        out[key_id] = validate_ed25519_pubkey(val)
    return out


validate_trusted_keys = validate_pubkeys


# --- Signed envelope (`delivery-wire-v1/envelope`) ---

def sign_envelope(
    payload: Mapping[str, Any] | bytes, *, domain: str, key_id: str, private_key: Any = None, private_seed: bytes | None = None
) -> bytes:
    _require(domain in VALID_DOMAINS and type(key_id) is str and _KEY_ID_RE.fullmatch(key_id) is not None, "invalid envelope args")
    if isinstance(payload, bytes):
        parsed = decode_json(payload)
        payload_bytes = canonical_json(parsed)
        _require(payload == payload_bytes, "payload bytes must be canonical JSON")
    else:
        payload_bytes = canonical_json(payload)

    key = private_seed if private_seed is not None else private_key
    msg = domain.encode("ascii") + b"\x00" + payload_bytes
    if type(key) is bytes:
        sig = ed25519_sign(key, msg)
    else:
        sign_fn = getattr(key, "sign", None)
        _require(callable(sign_fn), "private_seed or Ed25519PrivateKey required")
        assert callable(sign_fn)
        sig = sign_fn(msg)
    _require(type(sig) is bytes and len(sig) == 64, "invalid Ed25519 signature")
    raw = canonical_json({
        "envelope_schema": ENVELOPE_SCHEMA, "domain": domain, "key_id": key_id,
        "payload_b64": base64.b64encode(payload_bytes).decode("ascii"), "sig_hex": sig.hex(),
    })
    _require(len(raw) <= CONTROL_LIMIT, "signed envelope exceeds size limit")
    return raw


def _verify_envelope_full(
    raw: bytes, *, expected_domain: str, pubkeys: Mapping[str, str | bytes] | None = None,
    trusted_keys: Mapping[str, str | bytes] | None = None, expected_donor_id: str | None = None,
) -> tuple[dict[str, Any], dict[str, Any], bytes, str]:
    _require(expected_domain in VALID_DOMAINS and type(raw) is bytes and 0 < len(raw) <= CONTROL_LIMIT, "invalid envelope")
    env = decode_json(raw)
    _require(raw == canonical_json(env), "noncanonical envelope bytes")
    _closed(env, _ENVELOPE_FIELDS, "envelope")
    _require(env["envelope_schema"] == ENVELOPE_SCHEMA, "unsupported envelope schema")
    _require(env["domain"] == expected_domain, "envelope domain mismatch")
    key_id = env["key_id"]
    trusted = validate_pubkeys(trusted_keys if trusted_keys is not None else pubkeys)
    _require(type(key_id) is str and key_id in trusted, f"unknown signing key_id {key_id!r}")
    sig_hex = env["sig_hex"]
    _require(type(sig_hex) is str and _HEX_128_RE.fullmatch(sig_hex) is not None, "invalid sig_hex")
    sig_bytes = bytes.fromhex(sig_hex)
    _check_canonical_point(sig_bytes[:32], "Ed25519 signature R")
    _require(int.from_bytes(sig_bytes[32:], "little") < _ED_L, "noncanonical Ed25519 signature S")

    b64 = env["payload_b64"]
    _require(type(b64) is str and bool(b64), "invalid base64 payload")
    try:
        payload_bytes = base64.b64decode(b64.encode("ascii"), validate=True)
    except (UnicodeEncodeError, ValueError, binascii.Error) as exc:
        raise WireRefused("invalid base64 payload") from exc
    _require(base64.b64encode(payload_bytes).decode("ascii") == b64 and 0 < len(payload_bytes) <= CONTROL_LIMIT, "noncanonical base64 payload")
    _require(ed25519_verify(trusted[key_id], expected_domain.encode("ascii") + b"\x00" + payload_bytes, sig_bytes), "invalid Ed25519 signature")

    payload = decode_json(payload_bytes)
    _require(payload_bytes == canonical_json(payload), "noncanonical payload bytes")
    validated = (
        validate_current(payload, expected_donor_id=expected_donor_id)
        if expected_domain == DOMAIN_CURRENT
        else validate_manifest(payload, expected_donor_id=expected_donor_id)
    )
    return dict(env), validated, payload_bytes, sha256_hex(raw)


def verify_envelope(
    raw: bytes, *, expected_domain: str, pubkeys: Mapping[str, str | bytes] | None = None,
    trusted_keys: Mapping[str, str | bytes] | None = None, expected_donor_id: str | None = None,
) -> tuple[dict[str, Any], bytes, str]:
    _, validated, payload_bytes, env_sha = _verify_envelope_full(
        raw, expected_domain=expected_domain, pubkeys=pubkeys, trusted_keys=trusted_keys, expected_donor_id=expected_donor_id
    )
    return validated, payload_bytes, env_sha


# --- CURRENT.json (`delivery-wire-v1/current`) & generation-scoped notices (D3/D4) ---

def notice_blocks_generation(notice: Mapping[str, Any], generation: int | None) -> bool:
    """Return True iff `notice` imposes a withdrawal hold on `generation` (D4)."""
    if notice.get("severity") != "withdrawn":
        return False
    target = notice.get("target_generation")
    return target is None or generation is None or (type(target) is int and generation <= target)


def has_blocking_withdrawn_notice(current: Mapping[str, Any], generation: int | None) -> bool:
    return any(notice_blocks_generation(n, generation) for n in current.get("notices", ()))


def validate_current(payload: Mapping[str, Any], *, expected_donor_id: str | None = None) -> dict[str, Any]:
    _closed(payload, _CURRENT_FIELDS, "CURRENT.json")
    _require(payload["schema_version"] == CURRENT_SCHEMA, "unsupported CURRENT schema_version")
    donor_id = payload["donor_id"]
    _require(type(donor_id) is str and _DONOR_ID_RE.fullmatch(donor_id) is not None, "invalid donor_id")
    if expected_donor_id is not None:
        _require(donor_id == expected_donor_id, "CURRENT donor_id mismatch")
    _int_min(payload["control_seq"], 1, "control_seq")
    min_gen = _int_min(payload["minimum_generation"], 0, "minimum_generation")
    _iso_utc(payload["published_at"], "published_at")

    active_gen, active_sha, prefix = payload["active_generation"], payload["active_manifest_sha256"], payload["manifest_prefix"]
    if active_gen is None:
        _require(active_sha is None and prefix is None, "inactive CURRENT must set active_* and manifest_prefix null")
    else:
        _int_min(active_gen, 1, "active_generation")
        _hex64(active_sha, "active_manifest_sha256")
        _require(type(prefix) is str and prefix == f"g{active_gen}-{active_sha[:12]}" and min_gen <= active_gen, "invalid active metadata")

    raw_wd = payload["withdrawn_generations"]
    _require(type(raw_wd) is list, "withdrawn_generations must be a list")
    wd_keys: list[tuple[int, str]] = []
    seen_wd: set[int] = set()
    for e in raw_wd:
        _closed(e, frozenset({"generation", "manifest_sha256", "reason", "withdrawn_at"}), "withdrawn_generation")
        wgen, wsha = _int_min(e["generation"], 1, "withdrawn gen"), _hex64(e["manifest_sha256"], "withdrawn sha")
        _require(_text(e["reason"]) and wgen not in seen_wd, "invalid or duplicate withdrawn_generation")
        _iso_utc(e["withdrawn_at"], "withdrawn_at")
        seen_wd.add(wgen)
        if active_gen is not None:
            _require(wgen != active_gen and wsha != active_sha, "active generation listed in withdrawn_generations")
        wd_keys.append((wgen, wsha))
    _require(wd_keys == sorted(wd_keys), "unsorted withdrawn_generations")

    raw_notices = payload["notices"]
    _require(type(raw_notices) is list, "notices must be a list")
    nids: list[str] = []
    for n in raw_notices:
        _require(isinstance(n, Mapping) and set(n) in ({"notice_id", "severity", "text"}, {"notice_id", "severity", "text", "target_generation"}), "invalid notice fields")
        nid = n["notice_id"]
        _require(_text(nid), "invalid notice_id")
        _require(n["severity"] in NOTICE_SEVERITIES, "invalid notice severity")
        _require(_text(n["text"]), "invalid notice text")
        if "target_generation" in n and n["target_generation"] is not None:
            _int_min(n["target_generation"], 1, "notice target_generation")
        if active_gen is not None:
            _require(not notice_blocks_generation(n, active_gen), f"withdrawn notice {nid!r} blocks active_generation {active_gen}")
        nids.append(nid)
    _require(len(nids) == len(set(nids)) and nids == sorted(nids), "duplicate or unsorted notices")
    return dict(payload)


def sign_current(payload: Mapping[str, Any], *, key_id: str, private_seed: bytes | None = None, private_key: Any = None) -> bytes:
    validated = validate_current(payload)
    return sign_envelope(validated, domain=DOMAIN_CURRENT, key_id=key_id, private_seed=private_seed, private_key=private_key)


def verify_current(
    raw: bytes, *, pubkeys: Mapping[str, str | bytes] | None = None,
    trusted_keys: Mapping[str, str | bytes] | None = None, expected_donor_id: str | None = None,
) -> tuple[dict[str, Any], dict[str, Any], bytes]:
    env, payload, payload_bytes, _ = _verify_envelope_full(
        raw, expected_domain=DOMAIN_CURRENT, pubkeys=pubkeys, trusted_keys=trusted_keys, expected_donor_id=expected_donor_id
    )
    return env, payload, payload_bytes


def open_current(raw: bytes, *, trusted_keys: Mapping[str, str | bytes], expected_donor_id: str | None = None) -> tuple[dict[str, Any], str]:
    payload, _, env_sha = verify_envelope(raw, expected_domain=DOMAIN_CURRENT, trusted_keys=trusted_keys, expected_donor_id=expected_donor_id)
    return payload, env_sha


def check_current_transition(
    current: Mapping[str, Any], raw_current: bytes | None = None, *,
    prior_current: Mapping[str, Any] | None = None, prior_raw: bytes | None = None, floor: Mapping[str, Any] | None = None,
) -> None:
    """Enforce monotonic control_seq, minimum_generation, permanent withdrawals, and generation immutability."""
    curr = validate_current(current)
    donor_id, curr_seq, curr_min = curr["donor_id"], curr["control_seq"], curr["minimum_generation"]
    curr_wd = {e["generation"]: e["manifest_sha256"] for e in curr["withdrawn_generations"]}
    curr_gen, curr_sha = curr["active_generation"], curr["active_manifest_sha256"]

    if prior_current is not None:
        prev = validate_current(prior_current, expected_donor_id=donor_id)
        _require(curr_seq >= prev["control_seq"], f"control_seq rollback: {curr_seq} < {prev['control_seq']}")
        if curr_seq == prev["control_seq"]:
            _require((raw_current == prior_raw) if (prior_raw is not None and raw_current is not None) else (curr == prev), f"conflicting CURRENT.json at control_seq {curr_seq}")
            return
        _require(curr_min >= prev["minimum_generation"], f"minimum_generation rollback: {curr_min} < {prev['minimum_generation']}")
        for e in prev["withdrawn_generations"]:
            _require(curr_wd.get(e["generation"]) == e["manifest_sha256"], f"withdrawn generation {e['generation']} removed or altered")
        if prev["active_generation"] is not None and curr_gen == prev["active_generation"]:
            _require(curr_sha == prev["active_manifest_sha256"], f"generation {curr_gen} rebound to different manifest")

    if floor is not None:
        _require(floor.get("donor_id") == donor_id, "anti-rollback floor donor_id mismatch")
        f_seq, f_min = _int_min(floor.get("highest_control_seq"), 1, "floor seq"), _int_min(floor.get("minimum_generation"), 0, "floor min_gen")
        _require(curr_seq >= f_seq, f"anti-rollback floor violation: control_seq rollback ({curr_seq} < {f_seq})")
        if curr_seq == f_seq and floor.get("last_current_sha256") is not None and raw_current is not None:
            _require(sha256_hex(raw_current) == floor["last_current_sha256"], f"anti-rollback floor conflict at control_seq {curr_seq}")
        _require(curr_min >= f_min, f"anti-rollback floor violation: minimum_generation rollback ({curr_min} < {f_min})")
        for e in floor.get("withdrawn_generations", ()):
            wgen, wsha = e["generation"], e["manifest_sha256"]
            _require(curr_wd.get(wgen) == wsha, f"anti-rollback floor violation: withdrawn generation {wgen} missing")
            if curr_gen is not None:
                _require(curr_gen != wgen and curr_sha != wsha, f"anti-rollback floor violation: withdrawn generation {wgen} resurrected")
        seen = floor.get("seen_generations", {})
        if curr_gen is not None and str(curr_gen) in seen:
            _require(seen[str(curr_gen)] == curr_sha, f"anti-rollback floor violation: generation {curr_gen} rebound")
        for e in curr["withdrawn_generations"]:
            if str(e["generation"]) in seen:
                _require(seen[str(e["generation"])] == e["manifest_sha256"], f"anti-rollback floor violation: generation {e['generation']} rebound")


def validate_current_transition(
    previous_raw: bytes, previous_current: Mapping[str, Any], next_raw: bytes, next_current: Mapping[str, Any],
    *, seen_generations: Mapping[int, str] | None = None,
) -> None:
    prev = validate_current(previous_current)
    bindings: dict[str, str] = {str(_int_min(g, 1, "seen_gen")): _hex64(s, "seen_sha") for g, s in (seen_generations or {}).items()}
    for g, s in [(e["generation"], e["manifest_sha256"]) for e in prev["withdrawn_generations"]] + (
        [(prev["active_generation"], prev["active_manifest_sha256"])] if prev["active_generation"] is not None else []
    ):
        _require(str(g) not in bindings or bindings[str(g)] == s, f"rebound generation {g} to different manifest_sha256")
        bindings[str(g)] = s
    floor = {
        "donor_id": prev["donor_id"], "highest_control_seq": prev["control_seq"], "minimum_generation": prev["minimum_generation"],
        "withdrawn_generations": prev["withdrawn_generations"], "seen_generations": bindings,
    }
    check_current_transition(next_current, next_raw, prior_current=prev, prior_raw=previous_raw, floor=floor)


# --- Signed tables, views, D12 scratch-DB verification, and EXPLAIN confinement ---

def _normalize_cell(value: object) -> object:
    if value is None or type(value) in (bool, int):
        return value
    if type(value) is float:
        _require(math.isfinite(value), "nonfinite float in signed table")
        return 0.0 if value == 0.0 else value
    if isinstance(value, Decimal):
        _require(value.is_finite(), "nonfinite decimal in signed table")
        digits = format(value, "f") if value else "0"
        return digits.rstrip("0").rstrip(".") if "." in digits else digits
    if isinstance(value, (bytes, bytearray, memoryview)):
        return bytes(value).hex()
    if isinstance(value, datetime):
        return value.astimezone(UTC).isoformat() if value.tzinfo is not None else value.isoformat()
    if isinstance(value, date):
        return value.isoformat()
    if isinstance(value, str):
        return unicodedata.normalize("NFC", value)
    if isinstance(value, (list, tuple)):
        return [_normalize_cell(item) for item in value]
    if isinstance(value, Mapping):
        out: dict[str, Any] = {}
        for k, v in value.items():
            _require(type(k) is str, "non-string dict key in signed table")
            out[unicodedata.normalize("NFC", k)] = _normalize_cell(v)
        return out
    raise WireRefused(f"unsupported cell type {type(value).__name__} in signed table")


def canonical_table_digest(columns: Sequence[str], rows: Sequence[Sequence[Any]]) -> tuple[int, str]:
    col_list = [unicodedata.normalize("NFC", name) if type(name) is str else name for name in columns]
    _require(
        len(col_list) > 0 and all(_text(name) for name in col_list) and len(set(col_list)) == len(col_list),
        "invalid signed table columns",
    )
    width = len(col_list)
    encoded_rows: list[bytes] = []
    for row in rows:
        cells = list(row)
        _require(len(cells) == width, "signed table row width mismatch")
        encoded_rows.append(canonical_json([_normalize_cell(val) for val in cells]))
    encoded_rows.sort()
    h = hashlib.sha256()
    header = canonical_json(col_list)
    h.update(f"columns:{len(header)}:".encode("ascii"))
    h.update(header)
    h.update(b"\n")
    for line in encoded_rows:
        h.update(f"{len(line)}:".encode("ascii"))
        h.update(line)
        h.update(b"\n")
    return len(encoded_rows), h.hexdigest()


def normalize_view_sql(sql: str) -> str:
    _require(type(sql) is str and bool(sql.strip()), "invalid view SQL")
    return " ".join(sql.split()).rstrip(";").strip()


def has_canonical_guard_cte(sql: str) -> bool:
    low = normalize_view_sql(sql).casefold()
    return (
        "with _guard as materialized" in low and "current_setting('disabled_optimizers')" in low
        and "statistics_propagation" in low and "common_subplan" in low
        and "cross join _guard" in low
        and _GUARD_ERROR_CALL_RE.search(low) is not None
    )


def guard_view_sql(view_name: str, body_sql: str, *, error_message: str | None = None) -> str:
    _require(type(view_name) is str and _TABLE_NAME_RE.fullmatch(view_name) is not None and type(body_sql) is str and bool(body_sql.strip()), "invalid view args")
    msg = (error_message or (
        "REFUSED: Run SET disabled_optimizers='statistics_propagation,common_subplan'; "
        "before querying genome.duckdb (prevents silent wrong rows in DuckDB #29456/#30706)."
    )).replace("'", "''")
    body = body_sql.strip()
    return (
        f"CREATE VIEW {view_name} AS WITH _guard AS MATERIALIZED ("
        "SELECT CASE WHEN (list_contains(string_split(current_setting('disabled_optimizers'), ','), 'statistics_propagation') "
        "AND list_contains(string_split(current_setting('disabled_optimizers'), ','), 'common_subplan')"
        f") THEN 1 ELSE error('{msg}') END AS _ok){'' if body.startswith(',') else ' '}{body}"
    )


def make_signed_view_entry(view_name: str, create_view_sql: str) -> dict[str, str]:
    _require(type(view_name) is str and _TABLE_NAME_RE.fullmatch(view_name) is not None, f"invalid view name {view_name!r}")
    norm = normalize_view_sql(create_view_sql)
    _require(has_canonical_guard_cte(norm), f"signed view {view_name} missing canonical _guard CTE")
    return {"view": view_name, "normalized_sql": norm, "normalized_sql_sha256": sha256_hex(norm.encode("utf-8"))}


def validate_signed_tables(entries: object) -> dict[str, tuple[str, int, str]]:
    _require(type(entries) is list and len(entries) > 0, "manifest_signed_tables must be a non-empty list")
    assert isinstance(entries, list)
    result, names, seen = {}, [], set()
    for e in entries:
        _closed(e, frozenset({"table", "evidence_tier", "row_count", "canonical_rows_sha256"}), "manifest_signed_tables")
        tbl = e["table"]
        _require(type(tbl) is str and _TABLE_NAME_RE.fullmatch(tbl) is not None and tbl.casefold() not in seen, f"invalid signed table {tbl!r}")
        seen.add(tbl.casefold())
        _require(e["evidence_tier"] in SIGNED_EVIDENCE_TIERS, f"invalid signed table evidence_tier {e['evidence_tier']!r}")
        result[tbl] = (e["evidence_tier"], _int_min(e["row_count"], 0, "row_count"), _hex64(e["canonical_rows_sha256"], "canonical_rows_sha256"))
        names.append(tbl)
    _require(names == sorted(names) and REQUIRED_SIGNED_TABLES <= set(result), "unsorted or incomplete manifest_signed_tables")
    return result


def validate_signed_views(entries: object) -> dict[str, tuple[str, str]]:
    _require(type(entries) is list and len(entries) > 0, "manifest_signed_views must be a non-empty list")
    assert isinstance(entries, list)
    result, names, seen = {}, [], set()
    for e in entries:
        _closed(e, frozenset({"view", "normalized_sql", "normalized_sql_sha256"}), "manifest_signed_views")
        vname = e["view"]
        _require(type(vname) is str and _TABLE_NAME_RE.fullmatch(vname) is not None and vname.casefold() not in seen, f"invalid signed view {vname!r}")
        seen.add(vname.casefold())
        nsql = e["normalized_sql"]
        _require(type(nsql) is str and nsql == normalize_view_sql(nsql) and has_canonical_guard_cte(nsql), f"invalid signed view SQL for {vname}")
        nsha = _hex64(e["normalized_sql_sha256"], "normalized_sql_sha256")
        _require(sha256_hex(nsql.encode("utf-8")) == nsha, f"normalized_sql_sha256 mismatch for view {vname}")
        result[vname] = (nsql, nsha)
        names.append(vname)
    _require(names == sorted(names), "unsorted manifest_signed_views")
    return result


def _is_signed_tier(tier: object) -> bool:
    return type(tier) is str and (tier in SIGNED_EVIDENCE_TIERS or tier.casefold().startswith("signed"))


def _unwrap_default_literal(expr: str) -> str | None:
    cur = expr.strip()
    while cur:
        if cur[0] == "(" and cur[-1] == ")":
            depth, in_str, balanced, idx = 0, False, True, 0
            while idx < len(cur):
                ch = cur[idx]
                if in_str:
                    if ch == "'" and idx + 1 < len(cur) and cur[idx + 1] == "'":
                        idx += 2
                        continue
                    in_str = ch != "'"
                elif ch == "'":
                    in_str = True
                elif ch in "()":
                    depth += 1 if ch == "(" else -1
                    if depth == 0 and idx < len(cur) - 1:
                        balanced = False
                        break
                idx += 1
            if balanced and depth == 0:
                cur = cur[1:-1].strip()
                continue
        m = _CAST_VARCHAR_RE.fullmatch(cur) or _COLON_CAST_RE.fullmatch(cur)
        if m:
            cur = m.group(1).strip()
            continue
        break
    if cur.casefold() == "null":
        return None
    if len(cur) >= 2 and cur[0] == "'" and cur[-1] == "'" and _SQL_STRING_BODY_RE.fullmatch(cur[1:-1]):
        return cur[1:-1].replace("''", "'")
    raise WireRefused(f"unsupported non-literal evidence_tier default {expr!r}")


def _ident(name: str) -> str:
    return '"' + name.replace('"', '""') + '"'


def _parse_main_table_ref(table_ref: str, target_catalog: str, view_name: str) -> str:
    def _unq(s: str) -> str:
        return s[1:-1].replace('""', '"') if len(s) >= 2 and s[0] == '"' and s[-1] == '"' else s

    if "." not in table_ref:
        return _unq(table_ref)
    qcat = _ident(target_catalog)
    for prefix in (f"{target_catalog}.main.", f"{qcat}.main.", f'{target_catalog}."main".', f'{qcat}."main".'):
        if table_ref.startswith(prefix):
            return _unq(table_ref.removeprefix(prefix))
    raise WireRefused(f"non-main table scan {table_ref!r} in signed view {view_name}")


def _verify_guard_definition_branch(node: Mapping[str, Any], view_name: str) -> None:
    cur, saw_proj = node, False
    while True:
        name, children, extra = cur.get("name"), cur.get("children") or [], cur.get("extra_info") or {}
        if name == "PROJECTION":
            _require(len(children) == 1 and extra.get("Projections") in ("_ok", ["_ok"]), f"unverified _guard CTE in view {view_name}")
            saw_proj, cur = True, children[0]
            continue
        if name == "DUMMY_SCAN":
            _require(saw_proj and not children and extra == {}, f"unverified _guard CTE leaf in view {view_name}")
            return
        raise WireRefused(f"disallowed node {name!r} inside _guard CTE of view {view_name}")


def verify_signed_view_plan(
    view_name: str, explain_plan: Sequence[Mapping[str, Any]], signed_names: Collection[str],
    *, target_catalog: str, require_guard: bool = True,
) -> None:
    """Prove every row branch of a signed view's EXPLAIN (FORMAT JSON) plan derives ONLY from verified signed base tables."""
    _require(isinstance(explain_plan, Sequence) and len(explain_plan) > 0, f"empty EXPLAIN plan for {view_name}")
    signed_set, table_scans, guard_scans = frozenset(signed_names), 0, 0

    def walk(node: Mapping[str, Any], guard_ctes: frozenset[str], verified_ctes: frozenset[str]) -> bool:
        nonlocal table_scans, guard_scans
        _require(isinstance(node, Mapping), f"malformed EXPLAIN node for {view_name}")
        name, children, extra = node.get("name"), node.get("children") or [], node.get("extra_info") or {}
        if name == "CTE":
            _require(len(children) == 2 and isinstance(extra.get("Table Index"), str) and bool(extra["Table Index"]), f"malformed CTE in {view_name}")
            cte_idx = str(extra["Table Index"])
            if extra.get("CTE Name") == "_guard":
                _verify_guard_definition_branch(children[0], view_name)
                return walk(children[1], guard_ctes | {cte_idx}, verified_ctes)
            _require(walk(children[0], guard_ctes, verified_ctes), f"ungrounded CTE {extra.get('CTE Name')!r} in signed view {view_name}")
            return walk(children[1], guard_ctes, verified_ctes | {cte_idx})
        if not children:
            if name == "CTE_SCAN":
                cte_idx = extra.get("CTE Index")
                if isinstance(cte_idx, str) and cte_idx in guard_ctes:
                    guard_scans += 1
                    return False
                if isinstance(cte_idx, str) and cte_idx in verified_ctes:
                    return True
                raise WireRefused(f"unverified CTE_SCAN in signed view {view_name}")
            if name in {"SEQ_SCAN", "INDEX_SCAN"}:
                _require("Function" not in extra and isinstance(extra.get("Table"), str), f"disallowed scan leaf in signed view {view_name}")
                tbl = _parse_main_table_ref(extra["Table"], target_catalog, view_name)
                _require(tbl in signed_set, f"unsigned table scan {tbl!r} in signed view {view_name}")
                table_scans += 1
                return True
            raise WireRefused(f"disallowed leaf {name!r} in signed view {view_name}")
        if name in {"UNION", "UNION_ALL", "EXCEPT", "INTERSECT"}:
            _require(len(children) >= 2 and all(walk(c, guard_ctes, verified_ctes) for c in children), f"ungrounded {name} branch in signed view {view_name}")
            return True
        if name == "CROSS_PRODUCT":
            _require(len(children) == 2, f"malformed CROSS_PRODUCT in {view_name}")
            left, right = walk(children[0], guard_ctes, verified_ctes), walk(children[1], guard_ctes, verified_ctes)
            return left or right
        if isinstance(name, str) and ("JOIN" in name or "Join Type" in extra):
            _require(len(children) == 2, f"malformed {name} in {view_name}")
            left, right = walk(children[0], guard_ctes, verified_ctes), walk(children[1], guard_ctes, verified_ctes)
            if name == "POSITIONAL_JOIN":
                _require(left and right, f"ungrounded side of POSITIONAL_JOIN in signed view {view_name}")
                return True
            jtype = str(extra.get("Join Type", "")).upper()
            if jtype == "INNER":
                return left or right
            if jtype in {"LEFT", "SEMI", "ANTI", "SINGLE"}:
                _require(left, f"ungrounded {jtype} JOIN outer side in signed view {view_name}")
                return True
            if jtype in {"RIGHT", "RIGHT_SEMI", "RIGHT_ANTI"}:
                _require(right, f"ungrounded {jtype} JOIN outer side in signed view {view_name}")
                return True
            if jtype in {"FULL", "MARK", "OUTER"}:
                _require(left and right, f"ungrounded {jtype} JOIN in signed view {view_name}")
                return True
            raise WireRefused(f"unsupported join type {jtype!r} in signed view {view_name}")
        _require(len(children) == 1, f"unexpected multi-child operator {name!r} in signed view {view_name}")
        return walk(children[0], guard_ctes, verified_ctes)

    for root in explain_plan:
        _require(walk(root, frozenset(), frozenset()), f"ungrounded root in signed view {view_name}")
    _require(table_scans >= 1, f"signed view {view_name} does not scan any signed base table")
    if require_guard:
        _require(guard_scans >= 1, f"signed view {view_name} does not enforce _guard CTE")


def verify_signed_view_explain_plan(
    explain_plan: Sequence[Mapping[str, Any]], *, view_name: str, signed_names: Collection[str], target_catalog: str, require_guard: bool = True
) -> None:
    verify_signed_view_plan(view_name, explain_plan, signed_names, target_catalog=target_catalog, require_guard=require_guard)


def _verify_signed_view_plan(db: Any, target_catalog: str, prefix: str, view_name: str, signed_names: Collection[str]) -> None:
    rows = db.execute(f"EXPLAIN (FORMAT JSON) SELECT * FROM {prefix}.{_ident(view_name)}").fetchall()
    _require(bool(rows), f"empty EXPLAIN output for signed view {view_name}")
    verify_signed_view_plan(view_name, json.loads(rows[0][1]), signed_names, target_catalog=target_catalog)


def verify_optimizer_guard(db: Any) -> frozenset[str]:
    rows = db.execute("SELECT current_setting('disabled_optimizers')").fetchall()
    row = rows[0] if rows else None
    opts = frozenset(part.strip() for part in str(row[0] if row else "").split(",") if part.strip())
    _require(REQUIRED_DISABLED_OPTIMIZERS <= opts, "DuckDB optimizer guard not active")
    return opts


def verify_signed_tables(
    manifest: Mapping[str, Any], observed_digests: Mapping[str, tuple[int, str]], observed_tiers: Mapping[str, Collection[object]]
) -> None:
    expected = validate_signed_tables(manifest["manifest_signed_tables"])
    unsigned_tiers = EVIDENCE_TIERS - SIGNED_EVIDENCE_TIERS
    for table, (exp_tier, exp_count, exp_sha) in expected.items():
        _require(table in observed_digests and table in observed_tiers, f"missing signed table {table}")
        _require(observed_digests[table] == (exp_count, exp_sha), f"signed table digest mismatch for {table}")
        if exp_count > 0:
            _require(set(observed_tiers[table]) == {exp_tier}, f"invalid evidence_tier on signed table {table}")
    for table, tiers in observed_tiers.items():
        if table not in expected:
            for tier in tiers:
                _require(not _is_signed_tier(tier), f"unlisted signed table {table}")
                _require(tier in unsigned_tiers, f"invalid evidence_tier {tier!r} on unsigned table {table}")


def _single_create_view_ddl(sql: str, view_name: str) -> None:
    _require(sql.casefold().startswith("create view "), f"signed view {view_name} DDL must start with CREATE VIEW")
    in_str, idx = False, 0
    while idx < len(sql):
        ch = sql[idx]
        if in_str:
            if ch == "'" and idx + 1 < len(sql) and sql[idx + 1] == "'":
                idx += 2
                continue
            in_str = ch != "'"
        elif ch == "'":
            in_str = True
        elif ch == ";":
            raise WireRefused(f"multi-statement semicolon in signed view {view_name} DDL")
        idx += 1


def _scratch_print_views(
    db: Any, scratch_db: Any, target_catalog: str, signed_names: frozenset[str], expected_views: Mapping[str, tuple[str, str]]
) -> dict[str, str]:
    """D12: recreate empty signed table schemas + pinned CREATE VIEWs on caller-supplied scratch DB."""
    _require(scratch_db is not None, "signed view DDL mismatch and no scratch_db provided for cross-version verification")
    verify_optimizer_guard(scratch_db)
    scat = str(scratch_db.execute("SELECT current_database()").fetchall()[0][0])
    existing = scratch_db.execute(
        "SELECT table_name FROM duckdb_tables() WHERE database_name = ? AND schema_name = 'main' AND NOT internal "
        "UNION ALL SELECT view_name FROM duckdb_views() WHERE database_name = ? AND schema_name = 'main' AND NOT internal",
        [scat, scat],
    ).fetchall()
    _require(not existing, "scratch_db main schema must be empty")

    for tbl in sorted(signed_names):
        cols = db.execute(
            "SELECT column_name, data_type FROM duckdb_columns() WHERE database_name = ? AND schema_name = 'main' AND table_name = ? ORDER BY column_index",
            [target_catalog, tbl],
        ).fetchall()
        _require(bool(cols), f"empty column list for signed table {tbl}")
        scratch_db.execute(f"CREATE TABLE main.{_ident(tbl)} ({', '.join(f'{_ident(n)} {t}' for n, t in cols)})")

    remaining = {}
    for vname, (sql, _) in expected_views.items():
        _single_create_view_ddl(sql, vname)
        remaining[vname] = sql
    last_error: str | None = None
    for _ in range(len(remaining) + 1):
        if not remaining:
            break
        progressed = False
        for vname in sorted(remaining):
            try:
                scratch_db.execute(remaining[vname])
                remaining.pop(vname)
                progressed = True
            except Exception as exc:  # noqa: BLE001 — retry after dependency views are created
                last_error = f"{vname}: {exc}"
        if not progressed:
            break
    _require(not remaining, f"signed view DDL failed scratch compilation ({last_error}): {sorted(remaining)}")
    return {
        name: normalize_view_sql(sql)
        for name, sql in scratch_db.execute(
            "SELECT view_name, sql FROM duckdb_views() WHERE database_name = ? AND schema_name = 'main' AND NOT internal", [scat]
        ).fetchall()
    }


def verify_signed_database(
    manifest: Mapping[str, Any], db: Any, *, catalog: str | None = None,
    require_all_core_views: bool = True, scratch_db: Any = None,
) -> tuple[frozenset[str], frozenset[str]]:
    """Full live DuckDB verification: optimizer guard, flat `main`, signed tables, `_assay_roster`, D12 views & EXPLAIN."""
    validated = validate_manifest(manifest)
    expected_tables = validate_signed_tables(validated["manifest_signed_tables"])
    expected_views = validate_signed_views(validated["manifest_signed_views"])
    signed_names = frozenset(expected_tables)

    verify_optimizer_guard(db)
    target_catalog = str(catalog if catalog is not None else db.execute("SELECT current_database()").fetchall()[0][0])
    schemas = {r[0] for r in db.execute("SELECT schema_name FROM duckdb_schemas() WHERE database_name = ?", [target_catalog]).fetchall()}
    _require(schemas == {"main"}, f"unexpected schema in genome.duckdb: {sorted(schemas - {'main'})}")

    base_tables = {r[0] for r in db.execute("SELECT table_name FROM duckdb_tables() WHERE database_name = ? AND schema_name = 'main' AND NOT internal", [target_catalog]).fetchall()}
    views_sql = {r[0]: r[1] for r in db.execute("SELECT view_name, sql FROM duckdb_views() WHERE database_name = ? AND schema_name = 'main' AND NOT internal", [target_catalog]).fetchall()}
    _require(signed_names.isdisjoint(views_sql), "signed base table replaced by view")
    _require(signed_names <= base_tables, "missing signed table in genome.duckdb")

    col_map: dict[str, list[tuple[str, Any]]] = {}
    for tbl, cname, cdef in db.execute(
        "SELECT table_name, column_name, column_default FROM duckdb_columns() WHERE database_name = ? AND schema_name = 'main' ORDER BY table_name, column_index",
        [target_catalog],
    ).fetchall():
        if tbl in base_tables:
            col_map.setdefault(tbl, []).append((cname, cdef))

    prefix = f"{_ident(target_catalog)}.main"
    unsigned_tiers = EVIDENCE_TIERS - SIGNED_EVIDENCE_TIERS
    observed_digests: dict[str, tuple[int, str]] = {}
    observed_tiers: dict[str, set[object]] = {}
    for tbl in sorted(base_tables):
        col_rows = col_map.get(tbl, [])
        cols = [r[0] for r in col_rows]
        _require("evidence_tier" in cols, f"table {tbl} missing evidence_tier column")
        default_expr = next(r[1] for r in col_rows if r[0] == "evidence_tier")
        if isinstance(default_expr, str) and default_expr.strip():
            default_tier = _unwrap_default_literal(default_expr)
            if default_tier is not None:
                if tbl in expected_tables:
                    _require(default_tier == expected_tables[tbl][0], f"signed table {tbl} wrong evidence_tier default")
                else:
                    _require(not _is_signed_tier(default_tier), f"unlisted signed table default on {tbl}")
                    _require(default_tier in unsigned_tiers, f"invalid evidence_tier default on {tbl}")
        observed_tiers[tbl] = {r[0] for r in db.execute(f"SELECT DISTINCT evidence_tier FROM {prefix}.{_ident(tbl)}").fetchall()}
        if tbl in signed_names:
            observed_digests[tbl] = canonical_table_digest(cols, db.execute(f"SELECT * FROM {prefix}.{_ident(tbl)}").fetchall())
    verify_signed_tables(validated, observed_digests, observed_tiers)

    _require("_assay_roster" not in {v.casefold() for v in views_sql}, "DB _assay_roster cannot be a view")
    roster_tables = [t for t in base_tables if t.casefold() == "_assay_roster"]
    _require(not roster_tables or roster_tables == ["_assay_roster"], f"noncanonical _assay_roster table name: {roster_tables!r}")
    if require_all_core_views:
        _require("_assay_roster" in base_tables, "missing required _assay_roster table in genome.duckdb")
    if "_assay_roster" in base_tables:
        roster_cols = {c for c, _ in col_map.get("_assay_roster", ())}
        _require({"assay_id", "platform", "calls_sha256"} <= roster_cols, "DB _assay_roster missing required columns")
        raw_roster = db.execute(f'SELECT assay_id, platform, calls_sha256 FROM {prefix}."_assay_roster"').fetchall()
        db_assays: list[tuple[str, str, str]] = []
        for row in raw_roster:
            _require(
                len(row) == 3 and type(row[0]) is str and type(row[1]) is str and type(row[2]) is str,
                "invalid non-string or NULL value in DB _assay_roster",
            )
            db_assays.append((row[0], row[1], row[2]))
        db_assays.sort()
        exp_assays = sorted((a["assay_id"], a["platform"], a["calls_sha256"]) for a in validated["assays"])
        _require(db_assays == exp_assays, "DB _assay_roster does not match manifest assays pins")

    expected_views_folded = {v.casefold() for v in expected_views}
    if require_all_core_views:
        _require(CORE_SIGNED_VIEWS <= expected_views_folded, f"manifest_signed_views missing required core views: {sorted(CORE_SIGNED_VIEWS - expected_views_folded)}")
    missing_core = {v for v in views_sql if v.casefold() in CORE_SIGNED_VIEWS and v.casefold() not in expected_views_folded}
    if missing_core:
        raise WireRefused(f"unlisted core signed view: {min(missing_core)}")

    scratch_sql: dict[str, str] | None = None
    for vname, (exp_sql, exp_sha) in sorted(expected_views.items()):
        _require(vname in views_sql, f"missing signed view {vname}")
        actual_norm = normalize_view_sql(views_sql[vname])
        if actual_norm != exp_sql or sha256_hex(actual_norm.encode("utf-8")) != exp_sha:
            if scratch_sql is None:
                scratch_sql = _scratch_print_views(db, scratch_db, target_catalog, signed_names, expected_views)
            _require(actual_norm == scratch_sql.get(vname), f"signed view DDL mismatch for {vname}")
        _require(has_canonical_guard_cte(actual_norm), f"signed view {vname} missing canonical _guard CTE")
        _verify_signed_view_plan(db, target_catalog, prefix, vname, signed_names)
    return signed_names, frozenset(expected_views)


# --- manifest.json (`delivery-wire-v1/manifest`) & report_items.json (D2) ---

def _check_lab_pin(
    aid: str, lpath: object, rpath: object, fsha: object, nbytes: object,
    lab_shas: set[str], lab_locals: list[str], lab_remotes: list[str],
) -> None:
    _require(_safe_rel_path(lpath) and _safe_rel_path(rpath), "unsafe lab path")
    assert isinstance(lpath, str) and isinstance(rpath, str)
    digest = _hex64(fsha, "lab sha256")
    _int_min(nbytes, 1, "lab bytes")
    parts = lpath.split("/")
    _require(len(parts) == 3 and parts[0] == "labs" and parts[1] == aid and rpath == f"labs/{digest[:16]}/{parts[2]}", "invalid lab path")
    _require(digest not in lab_shas, "duplicate lab sha256")
    lab_shas.add(digest)
    lab_locals.append(lpath)
    lab_remotes.append(rpath)


def validate_manifest(
    payload: Mapping[str, Any],
    *,
    expected_donor_id: str | None = None,
    expected_generation: int | None = None,
) -> dict[str, Any]:
    _closed(payload, _MANIFEST_FIELDS, "manifest.json")
    _require(payload["schema_version"] == MANIFEST_SCHEMA, "unsupported manifest schema_version")
    donor_id = payload["donor_id"]
    _require(type(donor_id) is str and _DONOR_ID_RE.fullmatch(donor_id) is not None, "invalid donor_id")
    if expected_donor_id is not None:
        _require(donor_id == expected_donor_id, "manifest donor_id mismatch")
    gen = _int_min(payload["generation"], 1, "generation")
    if expected_generation is not None:
        _require(gen == expected_generation, "manifest generation mismatch")
    _hex64(payload["plan_sha256"], "plan_sha256")
    schema = payload["report_items_schema"]
    _require(isinstance(schema, str) and schema in ACCEPTED_REPORT_ITEMS_SCHEMAS, "unsupported report_items_schema")
    _hex64(payload["report_layout_sha256"], "report_layout_sha256")
    _int_min(payload["withdrawal_epoch"], 0, "withdrawal_epoch")
    _hex64(payload["applied_ledger_sha256"], "applied_ledger_sha256")

    prov = payload["build_provenance"]
    _closed(prov, frozenset({"engine_commit", "k_ref_sha256"}), "build_provenance")
    _require(type(prov["engine_commit"]) is str and _COMMIT_HEX_RE.fullmatch(prov["engine_commit"]) is not None, "invalid engine_commit")
    _hex64(prov["k_ref_sha256"], "k_ref_sha256")

    raw_assays = payload["assays"]
    _require(type(raw_assays) is list and len(raw_assays) > 0, "assays must be non-empty")
    assay_ids, seen_assays, seen_calls = [], set(), set()
    for a in raw_assays:
        _closed(a, frozenset({"assay_id", "platform", "calls_sha256"}), "assay")
        aid = a["assay_id"]
        _require(
            type(aid) is str and _ASSAY_ID_RE.fullmatch(aid) is not None
            and aid.casefold() not in RESERVED_ASSAY_IDS and aid.casefold() not in seen_assays,
            f"invalid or duplicate assay_id {aid!r}",
        )
        seen_assays.add(aid.casefold())
        _require(a["platform"] in PLATFORMS, f"unsupported platform {a['platform']!r}")
        csha = _hex64(a["calls_sha256"], "calls_sha256")
        _require(csha not in seen_calls, f"duplicate calls_sha256 {csha!r}")
        seen_calls.add(csha)
        assay_ids.append(aid)
    _require(assay_ids == sorted(assay_ids), "unsorted assays")
    valid_assays = set(assay_ids)

    raw_files = payload["files"]
    _require(type(raw_files) is list and len(raw_files) > 0, "files must be non-empty")
    logical_paths, remote_paths, file_shas = [], [], {}
    cas_pins = {}
    for entry in raw_files:
        _closed(entry, _FILE_FIELDS, "file entry")
        lpath, rpath, comp = entry["logical_path"], entry["remote_path"], entry["compression"]
        _require(_safe_rel_path(lpath) and _safe_rel_path(rpath), "unsafe file path")
        _require(lpath.split("/", 1)[0].casefold() not in _RESERVED_ROOTS and rpath.split("/", 1)[0].casefold() not in _RESERVED_ROOTS, "reserved file path")
        _require(comp in COMPRESSIONS, f"unsupported compression {comp!r}")
        csha, lsha = _hex64(entry["compressed_sha256"], "compressed_sha256"), _hex64(entry["sha256"], "sha256")
        cbytes, lbytes = _int_min(entry["compressed_bytes"], 1, "compressed_bytes"), _int_min(entry["bytes"], 1, "bytes")
        _require(not lpath.casefold().startswith(CAS_PREFIX), "reserved CAS logical_path")
        if comp == "none":
            _require(csha == lsha and cbytes == lbytes, "file compression pin mismatch")
        suffix = ".zst" if comp == "zstd" else ""
        if is_cas_remote_path(rpath):
            _require(lpath.startswith("sources/"), "CAS requires sources/ logical_path")
            _require(lpath.rsplit("/", 1)[-1].casefold() != "survey.md", "survey.md must be generation-scoped")
            _require(rpath == f"{CAS_PREFIX}{csha}{suffix}", "file compression pin mismatch")
            pin = (comp, csha, cbytes, lsha, lbytes)
            _require(cas_pins.setdefault(rpath, pin) == pin, "conflicting CAS pins")
        else:
            _require(rpath == lpath + suffix, "file compression pin mismatch")
            remote_paths.append(rpath)
        logical_paths.append(lpath)
        file_shas[lpath] = lsha
    _require(logical_paths == sorted(logical_paths) and REQUIRED_DELIVERY_FILES <= set(logical_paths), "unsorted or incomplete files")
    _check_distinct_paths(logical_paths, "logical_path")
    _check_distinct_paths(remote_paths, "remote_path")

    changes_sha = payload["changes_sha256"]
    if changes_sha is None:
        _require("changes.json" not in file_shas, "changes.json listed while changes_sha256 is null")
    else:
        _require(file_shas.get("changes.json") == _hex64(changes_sha, "changes_sha256"), "changes_sha256 mismatch")

    raw_labs = payload["labs"]
    _require(type(raw_labs) is list, "labs must be a list")
    lab_locals, lab_remotes, lab_shas, lab_sort_keys = [], [], set(), []
    for lab in raw_labs:
        _closed(lab, _LAB_FIELDS, "lab entry")
        aid = lab["assay_id"]
        _require(aid in valid_assays, f"lab references unknown assay_id {aid!r}")
        _check_lab_pin(aid, lab["local_path"], lab["remote_path"], lab["sha256"], lab["bytes"], lab_shas, lab_locals, lab_remotes)
        idx = (lab["index_local_path"], lab["index_remote_path"], lab["index_sha256"], lab["index_bytes"])
        if any(v is not None for v in idx):
            _check_lab_pin(aid, idx[0], idx[1], idx[2], idx[3], lab_shas, lab_locals, lab_remotes)
        lab_sort_keys.append((aid, lab["local_path"]))
    _require(lab_sort_keys == sorted(lab_sort_keys), "unsorted labs")
    _check_distinct_paths(lab_locals, "lab local_path")
    _check_distinct_paths(lab_remotes, "lab remote_path")

    signed_tables = validate_signed_tables(payload["manifest_signed_tables"])
    signed_views = validate_signed_views(payload["manifest_signed_views"])
    _require({k.casefold() for k in signed_tables}.isdisjoint({k.casefold() for k in signed_views}), "signed view collides with signed table")
    return dict(payload)


def sign_manifest(payload: Mapping[str, Any], *, key_id: str, private_seed: bytes | None = None, private_key: Any = None) -> bytes:
    validated = validate_manifest(payload)
    return sign_envelope(validated, domain=DOMAIN_MANIFEST, key_id=key_id, private_seed=private_seed, private_key=private_key)


def verify_manifest(
    raw: bytes, *, pubkeys: Mapping[str, str | bytes] | None = None, trusted_keys: Mapping[str, str | bytes] | None = None,
    expected_donor_id: str | None = None, expected_generation: int | None = None, expected_manifest_sha256: str | None = None,
) -> tuple[dict[str, Any], dict[str, Any], bytes]:
    env, payload, payload_bytes, env_sha = _verify_envelope_full(
        raw, expected_domain=DOMAIN_MANIFEST, pubkeys=pubkeys, trusted_keys=trusted_keys, expected_donor_id=expected_donor_id
    )
    if expected_manifest_sha256 is not None:
        _require(_hex64(expected_manifest_sha256, "expected_manifest_sha256") == env_sha, "manifest envelope sha256 mismatch")
    if expected_generation is not None:
        _require(payload["generation"] == expected_generation, "manifest generation mismatch")
    return env, payload, payload_bytes


def open_manifest(
    raw: bytes, *, trusted_keys: Mapping[str, str | bytes],
    expected_donor_id: str | None = None, expected_manifest_sha256: str | None = None, expected_generation: int | None = None,
) -> tuple[dict[str, Any], str]:
    _, payload, _, env_sha = _verify_envelope_full(
        raw, expected_domain=DOMAIN_MANIFEST, trusted_keys=trusted_keys, expected_donor_id=expected_donor_id
    )
    if expected_manifest_sha256 is not None:
        _require(_hex64(expected_manifest_sha256, "expected_manifest_sha256") == env_sha, "manifest envelope sha256 mismatch")
    if expected_generation is not None:
        _require(payload["generation"] == expected_generation, "manifest generation mismatch")
    return payload, env_sha


def check_manifest_withdrawal_floor(manifest: Mapping[str, Any], floor: Mapping[str, Any] | None) -> None:
    if floor is None or floor.get("highest_withdrawal_epoch") is None:
        return
    prev_epoch = _int_min(floor["highest_withdrawal_epoch"], 0, "floor highest_withdrawal_epoch")
    m_epoch = _int_min(manifest.get("withdrawal_epoch"), 0, "manifest withdrawal_epoch")
    m_ledger = _hex64(manifest.get("applied_ledger_sha256"), "manifest applied_ledger_sha256")
    _require(m_epoch >= prev_epoch, f"anti-rollback floor violation: withdrawal_epoch rollback ({m_epoch} < {prev_epoch})")
    prev_ledger = floor.get("highest_withdrawal_ledger_sha256")
    if m_epoch == prev_epoch and prev_ledger is not None:
        _require(m_ledger == prev_ledger, f"anti-rollback floor violation: applied_ledger_sha256 mismatch at withdrawal_epoch {m_epoch}")


def validate_manifest_transition(previous_manifest: Mapping[str, Any], next_manifest: Mapping[str, Any]) -> None:
    prev = validate_manifest(previous_manifest)
    curr = validate_manifest(next_manifest, expected_donor_id=prev["donor_id"])
    _require(curr["generation"] >= prev["generation"], f"manifest generation rollback: {curr['generation']} < {prev['generation']}")
    if curr["generation"] == prev["generation"]:
        _require(curr == prev, f"manifest conflict at generation {curr['generation']}")
        return
    check_manifest_withdrawal_floor(
        curr, {"highest_withdrawal_epoch": prev["withdrawal_epoch"], "highest_withdrawal_ledger_sha256": prev["applied_ledger_sha256"]}
    )


def assays_by_id(manifest: Mapping[str, Any]) -> dict[str, dict[str, str]]:
    return {item["assay_id"]: dict(item) for item in validate_manifest(manifest)["assays"]}


def is_cas_remote_path(remote_path: object) -> bool:
    return type(remote_path) is str and remote_path.startswith(CAS_PREFIX)


def generation_remote_key(donor_id: str, manifest_prefix: str, file_entry: Mapping[str, Any]) -> str:
    _require(_text(donor_id) and "/" not in donor_id and donor_id not in (".", ".."), "unsafe donor_id")
    return f"{donor_id}/{file_remote_path(manifest_prefix, file_entry)}"


def file_remote_path(manifest_prefix: str, file_entry: Mapping[str, Any]) -> str:
    """Resolve a validated file entry within the donor prefix."""
    _require(_safe_rel_path(manifest_prefix) and "/" not in manifest_prefix, "unsafe manifest_prefix")
    rpath = file_entry.get("remote_path")
    _require(_safe_rel_path(rpath), "unsafe remote_path")
    assert isinstance(rpath, str)
    return rpath if is_cas_remote_path(rpath) else f"{manifest_prefix}/{rpath}"


def _nested_dicts(value: Any):
    stack = [value]
    while stack:
        node = stack.pop()
        if isinstance(node, dict):
            yield node
            stack.extend(node.values())
        elif isinstance(node, list):
            stack.extend(node)


def _verify_thin_summary(paragraphs: list[dict[str, Any]]) -> None:
    sections = [p["section"] for p in paragraphs]
    present = set(sections)
    _require(present <= THIN_SUMMARY_SECTIONS, "unknown thin summary section")
    _require(REQUIRED_THIN_SUMMARY_SECTIONS <= present, "missing required thin summary section")
    _require(sections == [s for s in _THIN_SECTION_ORDER if s in present], "duplicate or unordered thin summary sections")
    for paragraph in paragraphs:
        for item in paragraph["items"]:
            _require(
                isinstance(item, dict) and _THIN_ITEM_REQUIRED <= item.keys() <= _THIN_ITEM_FIELDS,
                "invalid thin summary item fields",
            )
            for key, value in item.items():
                if key == "warning_ids":
                    _require(isinstance(value, list) and all(map(_text, value)), "invalid thin summary warning_ids")
                else:
                    _require(_text(value), f"invalid thin summary {key}")


def verify_report_items(
    raw: bytes, *, expected_assays: Sequence[str] | set[str], expected_layout_sha256: str,
    expected_schema: str = REPORT_ITEMS_SCHEMA,
) -> dict[str, Any]:
    """Verify canonical report bytes against the schema, layout and assays pinned by the manifest."""
    _require(isinstance(expected_schema, str) and expected_schema in ACCEPTED_REPORT_ITEMS_SCHEMAS, "unsupported report_items_schema")
    _require(type(raw) is bytes and len(raw) > 0, "invalid report_items bytes")
    doc = decode_json(raw)
    _require(raw == canonical_json(doc), "noncanonical report_items.json bytes")
    _closed(doc, _REPORT_ITEMS_FIELDS, "report_items.json")
    _require(doc["schema_version"] == expected_schema, "report_items schema mismatch")
    _require(doc["layout_sha256"] == _hex64(expected_layout_sha256, "layout_sha256"), "report_items layout_sha256 mismatch")
    _require(doc["assays"] == sorted(expected_assays) and len(doc["assays"]) > 0, "report_items assays mismatch")
    paragraphs = doc["paragraphs"]
    _require(
        isinstance(paragraphs, list) and len(paragraphs) > 0 and all(
            isinstance(p, dict) and set(p) == {"section", "items"}
            and isinstance(p["section"], str) and bool(p["section"])
            and isinstance(p["items"], list) and len(p["items"]) > 0
            for p in paragraphs
        ),
        "invalid or empty report_items paragraphs",
    )
    _require(not any(item.get("kind") == "legacy" for item in _nested_dicts(paragraphs)), "legacy report items forbidden")
    if expected_schema == REPORT_ITEMS_V3_SCHEMA:
        _require(all(map(_text, doc["assays"])), "invalid thin summary assays")
        _verify_thin_summary(paragraphs)
    return doc


def _reads_hints(lab_paths: Sequence[str]) -> list[str]:
    """`- Reads:` lines from most to least detailed. Each states how many read files it leaves out."""
    paths = sorted(lab_paths)
    reads = [p for p in paths if p.lower().endswith(_READ_ALIGNMENT_SUFFIXES)]
    non_sidecars = [p for p in paths if not p.lower().endswith(_LAB_SIDECAR_SUFFIXES)]
    paths = reads or non_sidecars or paths
    # One file of every assay comes before the second file of any assay.
    seen: dict[str, int] = {}
    ranked = []
    for path in paths:
        folder = path.rpartition("/")[0]
        seen[folder] = seen.get(folder, 0) + 1
        ranked.append((seen[folder], path))
    ranked.sort()
    hints = []
    for shown in range(min(4, len(ranked)), 0, -1):
        left = len(ranked) - shown
        more = f" (+{left} more in labs/)" if left else ""
        hints.append(f"- Reads: {', '.join(path for _, path in ranked[:shown])}{more}\n")
    if ranked and reads:
        hints.append(f"- Reads: {len(ranked)} in labs/\n")
    elif ranked and non_sidecars:
        hints.append(f"- Lab files: {len(ranked)} in labs/\n")
    return hints


def render_active_start_here(
    *, db_rel: str, report_name: str, items_rel: str, evidence_guide: str,
    assays: Sequence[str], lab_paths: Sequence[str], notices: Sequence[Mapping[str, Any]] = (),
    report_items_schema: str = REPORT_ITEMS_SCHEMA,
) -> str:
    """Render the active folder guide. Only notice previews and example paths may give way to the rules."""
    _require(
        isinstance(report_items_schema, str) and report_items_schema in ACCEPTED_REPORT_ITEMS_SCHEMAS,
        "unsupported report_items_schema",
    )
    for path in (db_rel, report_name, items_rel, evidence_guide, *assays, *lab_paths):
        _require(_text(path), "invalid START_HERE.md path or assay")
    query_header = (
        f"\n## Query `{db_rel}`\n\n"
        "Send one SELECT on stdin to `genome-sync query .` (offline — checks local withdrawals). Sync for updates.\n\n"
        f"For direct DuckDB access, open read-only and run `SET disabled_optimizers='{FAULTY_DUCKDB_OPTIMIZERS}';` first.\n\n"
    )
    if report_items_schema == REPORT_ITEMS_V3_SCHEMA:
        intro = (
            "# Genome folder (GRCh38)\n\n"
            f"Precedence: `{DATABASE}` is the sole authoritative scientific store. "
            f"`{report_name}` is a thin deterministic summary derived from it. "
            f"If anything seems incomplete, query `{DATABASE}`.\n\n"
            f"[{evidence_guide}]({evidence_guide}) · `{items_rel}`\n"
        )
        rules = (
            query_header
            + "```sql\n"
            "SELECT * FROM gene_dossier('HFE');\n"
            "SELECT * FROM medication_dossier('clopidogrel');\n"
            "SELECT * FROM coverage_at('chr6', 26092913, 26092913);\n"
            "SELECT * FROM findings ORDER BY priority_rank LIMIT 50;\n"
            "SELECT * FROM domain_assessment_state;\n"
            "SELECT * FROM capability_status;\n"
            "SELECT * FROM blind_loci;\n"
            "SELECT * FROM unavailable_sources;\n"
            "SELECT * FROM key_positions;\n"
            "```\n\n"
            "1. Use `SELECT *` on front-door views. Mandatory warnings appear in `status`/`result_summary` "
            "and `caveat`/`trap_warning`. Filter on `claim_status = 'value'` (`status = 'value'` on signed "
            "`claims`). Never drop `[WARNING: ...]` rows.\n"
            "2. Only `evidence_tier = 'signed_claim'`, `claim_status = 'value'`, `is_withdrawn = false` "
            "is signed. Unsigned leads never override refused or withdrawn claims.\n"
            "3. Check `domain_assessment_state`. `not_assessed`, `refused`, `uncovered`, `withdrawn`, `missing`, "
            "`NULL`, or 0 rows is NEVER negative. `assessed_negative` requires complete coverage.\n"
            "4. Never pick a winner on `assays_differ`. Assay agreement != clinical confirmation. "
            "Actionable positives need clinical lab confirmation.\n"
            "5. Screens check coding/splice targets only. Family history keeps its weight.\n"
            "6. `labs/<assay>/` is unsigned. `survey.md` is self-reported.\n"
        )
    else:
        intro = (
            "# Genome folder (GRCh38)\n\n"
            f"Precedence: If `{report_name}` prose disagrees with a live row's `status`, `is_withdrawn`, "
            f"`caveat`, or `trap_warning` in `{DATABASE}`, follow the database row and flag the conflict.\n\n"
            f"[{evidence_guide}]({evidence_guide}) · `{items_rel}`\n"
        )
        rules = (
            query_header
            + "```sql\n"
            "SELECT * FROM gene_dossier('HFE');\n"
            "SELECT * FROM medication_dossier('clopidogrel');\n"
            "SELECT * FROM coverage_at('chr6', 26092913, 26092913);\n"
            "SELECT * FROM findings ORDER BY priority_rank LIMIT 50;\n"
            "SELECT * FROM key_positions WHERE gene = 'CYP2C19';\n"
            "SELECT * FROM unavailable_sources;\n"
            "```\n\n"
            "1. Read every row field: `evidence_tier`, `status`, `reason`, `callable_status`, "
            "`caveat`, `trap_warning`, `assay_agreement`.\n"
            "2. Only `evidence_tier = 'signed_claim'`, `status = 'value'`, `is_withdrawn = false` "
            "is signed. Unsigned rows never override refused or withdrawn claims.\n"
            "3. `refused`, `uncovered`, `withdrawn`, `missing`, `NULL`, or 0 rows is NEVER negative.\n"
            "4. Never pick a winner on `assays_differ`. Assay agreement != clinical confirmation. "
            "Actionable positives need clinical lab confirmation.\n"
            "5. Screens check coding/splice targets only (miss >=50 bp SVs, deep introns, paralogs, "
            "unscreened genes). Family history keeps its weight.\n"
            "6. Quote freshness warnings. `labs/<assay>/` is unsigned. `survey.md` is self-reported.\n"
        )
    names = sorted(assays)
    more = f" (+{len(names) - 4} more)" if len(names) > 4 else ""
    roster = f"- Assays: {', '.join(names[:4])}{more}\n" if names else ""
    # Prefer keeping roster + reads, then roster alone, with 60-char notices before dropping hints.
    reads_hints = _reads_hints(lab_paths)
    tiers: list[tuple[list[str], tuple[tuple[int, int], ...]]] = []
    if reads_hints:
        tiers.append(([roster + reads for reads in reads_hints], ((3, 120), (2, 90), (2, 60))))
    if roster:
        tiers.append(([roster], ((3, 120), (2, 90), (2, 60))))
    tiers.append(([""], ((3, 120), (2, 90), (2, 60), (1, 60), (0, 0))))
    ordered = sorted(notices, key=lambda n: n["severity"] != "warning")

    def _notice_block(count: int, limit: int) -> str:
        lines = []
        for notice in ordered[:count]:
            body = " ".join(notice["text"].split())
            preview = body if len(body) <= limit else body[:limit - 3] + "..."
            # A notice about an older release must not read as if it applied to the active one.
            target = notice.get("target_generation")
            scope = f" gen {target}" if type(target) is int else ""
            lines.append(f"- [{notice['severity']}{scope}] {preview}")
        if len(ordered) > count:
            lines.append(f"- (+{len(ordered) - count} more in `.genome-sync/CURRENT.json`)")
        return "\n## Notices\n" + "\n".join(lines) + "\n" if lines else ""

    for hint_tier, budgets in tiers:
        for count, limit in budgets:
            preview_block = _notice_block(count, limit)
            for hints in hint_tier:
                guide = intro + hints + preview_block + rules
                if len(guide.encode("utf-8")) <= START_HERE_MAX_BYTES:
                    return guide
    raise WireRefused(f"START_HERE.md exceeded its {START_HERE_MAX_BYTES}-byte budget")
