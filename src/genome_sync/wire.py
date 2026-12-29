"""Public zero-engine-dependency `delivery-wire-v1` contract and verification."""

from __future__ import annotations

import base64
import binascii
import hashlib
import json
import math
import os
import re
import unicodedata
from datetime import UTC, date, datetime
from decimal import Decimal
from pathlib import Path
from typing import Any

from cryptography.exceptions import InvalidSignature
from cryptography.hazmat.primitives.asymmetric.ed25519 import (
    Ed25519PrivateKey,
    Ed25519PublicKey,
)
from cryptography.hazmat.primitives.serialization import Encoding, PublicFormat

from .changes import CHANGES_FILE, decode_changes, matches_interval, validate_changes
from .storage import (
    DB,
    REPORT,
    RESERVED_ASSAY_IDS,
    Refused,
    alias,
    canonical,
    decode,
    distinct,
    encode,
    fields,
    hexdigest,
    instant,
    integer,
    regular,
    require,
    sha,
)

__all__ = [
    "CHANGES_FILE",
    "COMPRESSIONS",
    "CONTROL_LIMIT",
    "CORE_SIGNED_VIEWS",
    "CURRENT_DOMAIN",
    "CURRENT_SCHEMA",
    "ENVELOPE_SCHEMA",
    "EVIDENCE_TIERS",
    "MANIFEST_DOMAIN",
    "MANIFEST_SCHEMA",
    "NOTICE_SEVERITIES",
    "PINNED_OPERATOR_KEYS",
    "PLATFORMS",
    "REPORT_ITEMS_SCHEMA",
    "REQUIRED_DISABLED_OPTIMIZERS",
    "REQUIRED_SIGNED_TABLES",
    "SIGNED_EVIDENCE_TIERS",
    "canonical_table_digest",
    "check_current_transition",
    "check_manifest_withdrawal_floor",
    "decode_changes",
    "matches_interval",
    "normalize_view_sql",
    "resolve_pubkeys",
    "sign_envelope",
    "validate_changes",
    "validate_current",
    "validate_ed25519_pubkey",
    "validate_manifest",
    "validate_pubkeys",
    "verify_current",
    "verify_envelope",
    "verify_manifest",
    "verify_optimizer_guard",
    "verify_report_items",
    "verify_signed_database",
    "verify_signed_view_explain_plan",
]

ENVELOPE_SCHEMA = "delivery-wire-v1/envelope"
CURRENT_SCHEMA = "delivery-wire-v1/current"
MANIFEST_SCHEMA = "delivery-wire-v1/manifest"
CURRENT_DOMAIN = "genome-sync/current/v1"
MANIFEST_DOMAIN = "genome-sync/manifest/v1"
REPORT_ITEMS_SCHEMA = "report-items/v2"
CONTROL_LIMIT = 4 * 1024 * 1024

PLATFORMS = frozenset({"illumina_sr", "pacbio_hifi"})
COMPRESSIONS = frozenset({"none", "zstd"})
NOTICE_SEVERITIES = frozenset({"info", "warning", "withdrawn"})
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
CORE_SIGNED_VIEWS = frozenset({
    "claims",
    "clinical_findings",
    "personal_prs",
    "assessed_scope",
    "uncertain_items",
    "blind_loci",
    "withdrawn_claims",
})
REQUIRED_DISABLED_OPTIMIZERS = frozenset({"statistics_propagation", "common_subplan"})

# Production operator Ed25519 public keys are injected on release tags only.
# Source checkouts fail closed unless explicit pubkeys, GENOME_SYNC_OPERATOR_KEYS,
# or enrolled operator-keys.json are supplied (never ship publicly known test seeds!).
PINNED_OPERATOR_KEYS: dict[str, str] = {}
OPERATOR_KEYS_ENV = "GENOME_SYNC_OPERATOR_KEYS"
OPERATOR_KEYS_FILE = "operator-keys.json"

_TRIVIAL_PUBKEYS: frozenset[bytes] = frozenset(
    Ed25519PrivateKey.from_private_bytes(seed)
    .public_key()
    .public_bytes(Encoding.Raw, PublicFormat.Raw)
    for seed in (
        *(bytes([b] * 32) for b in range(16)),
        *(bytes([0] * 31 + [b]) for b in range(1, 16)),
        bytes([0xFF] * 32),
    )
)

_ED25519_P = (1 << 255) - 19
_ED25519_L = (1 << 252) + 27742317777372353535851937790883648493
_ED25519_D = (-121665 * pow(121666, -1, _ED25519_P)) % _ED25519_P
# All 8 canonical low-order points (orders 1, 2, 4, 8) on Edwards25519.
_SMALL_ORDER_POINTS = frozenset({
    bytes.fromhex("0100000000000000000000000000000000000000000000000000000000000000"),
    bytes.fromhex("ecffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff7f"),
    bytes.fromhex("0000000000000000000000000000000000000000000000000000000000000000"),
    bytes.fromhex("0000000000000000000000000000000000000000000000000000000000000080"),
    bytes.fromhex("c7176a703d4dd84fba3c0b760d10670f2a2053fa2c39ccc64ec7fd7792ac037a"),
    bytes.fromhex("c7176a703d4dd84fba3c0b760d10670f2a2053fa2c39ccc64ec7fd7792ac03fa"),
    bytes.fromhex("26e8958fc2b227b045c3f489f2ef98f0d5dfac05d3c63339b13802886d53fc05"),
    bytes.fromhex("26e8958fc2b227b045c3f489f2ef98f0d5dfac05d3c63339b13802886d53fc85"),
})

_DONOR_ID_RE = re.compile(r"[A-Za-z0-9_][A-Za-z0-9_.-]*")
_KEY_ID_RE = re.compile(r"[A-Za-z0-9][A-Za-z0-9._-]{0,127}")
_TABLE_NAME_RE = re.compile(r"[A-Za-z_][A-Za-z0-9_]*")
_ASSAY_ID_RE = re.compile(r"[A-Za-z0-9_-]+")
_COMMIT_RE = re.compile(r"[0-9a-f]{7,64}")
_GUARD_PREFIX_RE = re.compile(r"\bAS\s+WITH\s+_guard\s+AS\s+MATERIALIZED\s*\(", re.IGNORECASE)
_CROSS_JOIN_GUARD_RE = re.compile(r"\bCROSS\s+JOIN\s+_guard\b", re.IGNORECASE)


def _text(value: object) -> bool:
    return type(value) is str and bool(value.strip()) and "\0" not in value


def _ident(name: str) -> str:
    return '"' + name.replace('"', '""') + '"'


def _check_canonical_ed25519_point(raw: bytes, label: str) -> None:
    """Reject non-canonical, off-curve, and small-order Edwards25519 points."""
    require(type(raw) is bytes and len(raw) == 32, f"invalid {label} length")
    require(raw not in _SMALL_ORDER_POINTS, f"small-order {label} rejected")
    y = int.from_bytes(raw, "little") & ((1 << 255) - 1)
    x_sign = raw[31] >> 7
    require(y < _ED25519_P, f"noncanonical {label} rejected")
    u = (y * y - 1) % _ED25519_P
    v = (_ED25519_D * y * y + 1) % _ED25519_P
    require(v != 0, f"invalid {label}")
    x2 = (u * pow(v, -1, _ED25519_P)) % _ED25519_P
    if x2 == 0:
        require(x_sign == 0, f"noncanonical {label} rejected")
    else:
        require(pow(x2, (_ED25519_P - 1) // 2, _ED25519_P) == 1, f"off-curve {label} rejected")


def validate_ed25519_pubkey(pubkey_hex: object) -> bytes:
    """Validate a 64-hex canonical prime-order Ed25519 public key and return raw bytes."""
    raw = bytes.fromhex(hexdigest(pubkey_hex, 64))
    _check_canonical_ed25519_point(raw, "Ed25519 public key")
    require(raw not in _TRIVIAL_PUBKEYS, "weak trivial Ed25519 public key rejected")
    try:
        Ed25519PublicKey.from_public_bytes(raw)
    except ValueError as exc:
        raise Refused("invalid Ed25519 public key") from exc
    return raw


def validate_pubkeys(pubkeys: object) -> dict[str, bytes]:
    """Validate a pinned {key_id: pubkey_hex} trust root mapping."""
    require(isinstance(pubkeys, dict) and len(pubkeys) > 0, "pinned operator keys required")
    assert isinstance(pubkeys, dict)
    validated: dict[str, bytes] = {}
    for key_id, key_hex in pubkeys.items():
        require(
            type(key_id) is str and _KEY_ID_RE.fullmatch(key_id) is not None,
            "invalid operator key_id",
        )
        validated[key_id] = validate_ed25519_pubkey(key_hex)
    return validated


def _enrolled_pubkeys_path() -> Path | None:
    base = os.environ.get("XDG_CONFIG_HOME")
    if base:
        cfg_root = Path(base)
    elif home := os.environ.get("HOME"):
        cfg_root = Path(home) / ".config"
    else:
        return None
    if not cfg_root.is_absolute():
        return None
    return cfg_root / "genome-sync" / OPERATOR_KEYS_FILE


def _load_enrolled_pubkeys() -> dict[str, str] | None:
    path = _enrolled_pubkeys_path()
    if path is None:
        return None
    try:
        with regular(path) as stream:
            st = os.fstat(stream.fileno())
            require(st.st_mode & 0o077 == 0, "operator-keys.json must be private (chmod 600)")
            raw = stream.read(CONTROL_LIMIT + 1)
    except FileNotFoundError:
        return None
    require(0 < len(raw) <= CONTROL_LIMIT, "invalid operator-keys.json size")
    parsed = decode(raw)
    validate_pubkeys(parsed)
    return dict(parsed)


def resolve_pubkeys(pubkeys: dict[str, str] | None = None) -> dict[str, str]:
    """Return pinned operator pubkeys (explicit > env override > release wheel pins > enrolled file)."""
    if pubkeys is not None:
        validate_pubkeys(pubkeys)
        return dict(pubkeys)
    override = os.environ.get(OPERATOR_KEYS_ENV)
    if override:
        parsed = decode(override)
        validate_pubkeys(parsed)
        return dict(parsed)
    if PINNED_OPERATOR_KEYS:
        validate_pubkeys(PINNED_OPERATOR_KEYS)
        return dict(PINNED_OPERATOR_KEYS)
    enrolled = _load_enrolled_pubkeys()
    if enrolled is not None:
        return enrolled
    raise Refused(
        "no pinned operator keys configured; pass pubkeys, set GENOME_SYNC_OPERATOR_KEYS, "
        "or enroll with a pinned invitation"
    )


def sign_envelope(
    payload: dict[str, Any] | bytes,
    *,
    domain: str,
    key_id: str,
    private_key: Ed25519PrivateKey | bytes,
) -> bytes:
    """Sign a delivery-wire-v1 envelope over `domain + NUL + raw_payload_bytes`."""
    require(domain in {CURRENT_DOMAIN, MANIFEST_DOMAIN}, "unsupported envelope domain")
    require(
        type(key_id) is str and _KEY_ID_RE.fullmatch(key_id) is not None,
        "invalid envelope key_id",
    )
    if isinstance(private_key, bytes):
        require(len(private_key) == 32, "invalid Ed25519 private key")
        signer = Ed25519PrivateKey.from_private_bytes(private_key)
    else:
        signer = private_key
    payload_bytes = encode(payload, wire=True) if isinstance(payload, dict) else payload
    require(type(payload_bytes) is bytes and len(payload_bytes) > 0, "empty envelope payload")
    payload_b64 = base64.b64encode(payload_bytes).decode("ascii")
    message = domain.encode("ascii") + b"\x00" + payload_bytes
    sig_hex = signer.sign(message).hex()
    envelope = {
        "envelope_schema": ENVELOPE_SCHEMA,
        "domain": domain,
        "key_id": key_id,
        "payload_b64": payload_b64,
        "sig_hex": sig_hex,
    }
    return encode(envelope, wire=True)


def verify_envelope(
    raw: bytes,
    *,
    expected_domain: str,
    pubkeys: dict[str, str] | None = None,
) -> tuple[dict[str, Any], bytes, dict[str, Any]]:
    """Verify a delivery-wire-v1 signed envelope against pinned operator pubkeys."""
    require(type(raw) is bytes and 0 < len(raw) <= CONTROL_LIMIT, "invalid envelope size")
    require(expected_domain in {CURRENT_DOMAIN, MANIFEST_DOMAIN}, "unsupported envelope domain")
    trusted = validate_pubkeys(resolve_pubkeys(pubkeys))

    envelope = decode(raw)
    fields(envelope, "envelope_schema domain key_id payload_b64 sig_hex")
    require(envelope["envelope_schema"] == ENVELOPE_SCHEMA, "unsupported envelope schema")
    require(envelope["domain"] == expected_domain, "envelope domain mismatch")
    key_id = envelope["key_id"]
    require(type(key_id) is str and key_id in trusted, f"unknown signing key_id {key_id!r}")

    payload_b64 = envelope["payload_b64"]
    require(type(payload_b64) is str and bool(payload_b64), "invalid payload_b64")
    try:
        payload_bytes = base64.b64decode(payload_b64.encode("ascii"), validate=True)
    except (UnicodeEncodeError, binascii.Error, ValueError) as exc:
        raise Refused("invalid base64 payload") from exc
    require(
        base64.b64encode(payload_bytes).decode("ascii") == payload_b64,
        "noncanonical base64 payload",
    )
    require(0 < len(payload_bytes) <= CONTROL_LIMIT, "invalid envelope payload size")

    sig_bytes = bytes.fromhex(hexdigest(envelope["sig_hex"], 128))
    _check_canonical_ed25519_point(sig_bytes[:32], "Ed25519 signature R")
    s_scalar = int.from_bytes(sig_bytes[32:], "little")
    require(s_scalar < _ED25519_L, "noncanonical Ed25519 signature S")

    message = expected_domain.encode("ascii") + b"\x00" + payload_bytes
    try:
        Ed25519PublicKey.from_public_bytes(trusted[key_id]).verify(sig_bytes, message)
    except InvalidSignature as exc:
        raise Refused("invalid envelope signature") from exc

    payload = decode(payload_bytes)
    require(isinstance(payload, dict), "envelope payload must be an object")
    return envelope, payload_bytes, payload


def _validate_donor_id(donor_id: object) -> str:
    require(
        type(donor_id) is str and _DONOR_ID_RE.fullmatch(donor_id) is not None,
        "invalid donor_id",
    )
    assert isinstance(donor_id, str)
    return donor_id


def validate_current(payload: dict[str, Any], *, expected_donor_id: str | None = None) -> dict[str, Any]:
    """Validate a `delivery-wire-v1/current` payload fail-closed."""
    fields(
        payload,
        "schema_version donor_id control_seq active_generation active_manifest_sha256 "
        "manifest_prefix minimum_generation withdrawn_generations notices published_at",
    )
    require(payload["schema_version"] == CURRENT_SCHEMA, "unsupported CURRENT schema")
    donor_id = _validate_donor_id(payload["donor_id"])
    if expected_donor_id is not None:
        require(donor_id == expected_donor_id, "CURRENT donor_id mismatch")
    integer(payload["control_seq"], 1)
    min_gen = integer(payload["minimum_generation"], 0)
    instant(payload["published_at"])

    withdrawn = payload["withdrawn_generations"]
    require(type(withdrawn) is list, "invalid withdrawn_generations")
    withdrawn_by_gen: dict[int, str] = {}
    withdrawn_keys: list[tuple[int, str]] = []
    for entry in withdrawn:
        fields(entry, "generation manifest_sha256 reason withdrawn_at")
        gen = integer(entry["generation"], 1)
        digest_hex = hexdigest(entry["manifest_sha256"])
        require(_text(entry["reason"]), "invalid withdrawn_generations reason")
        instant(entry["withdrawn_at"])
        if gen in withdrawn_by_gen:
            require(
                withdrawn_by_gen[gen] == digest_hex,
                f"conflicting withdrawn manifest for generation {gen}",
            )
            raise Refused(f"duplicate withdrawn generation {gen}")
        withdrawn_by_gen[gen] = digest_hex
        withdrawn_keys.append((gen, digest_hex))
    require(withdrawn_keys == sorted(withdrawn_keys), "unsorted withdrawn_generations")

    notices = payload["notices"]
    require(type(notices) is list, "invalid notices")
    seen_notices: set[str] = set()
    notice_ids: list[str] = []
    for notice in notices:
        fields(notice, "notice_id severity text")
        nid = notice["notice_id"]
        require(_text(nid) and nid not in seen_notices, "invalid or duplicate notice_id")
        require(
            type(notice["severity"]) is str and notice["severity"] in NOTICE_SEVERITIES,
            "invalid notice severity",
        )
        require(_text(notice["text"]), "invalid notice text")
        seen_notices.add(nid)
        notice_ids.append(nid)
    require(notice_ids == sorted(notice_ids), "unsorted notices")

    active_gen = payload["active_generation"]
    active_sha = payload["active_manifest_sha256"]
    prefix = payload["manifest_prefix"]
    if active_gen is None:
        require(
            active_sha is None and prefix is None,
            "inactive CURRENT must have null manifest binding",
        )
    else:
        integer(active_gen, 1)
        hexdigest(active_sha)
        expected_prefix = f"g{active_gen}-{active_sha[:12]}"
        require(prefix == expected_prefix, "manifest_prefix mismatch")
        require(active_gen >= min_gen, "active_generation below minimum_generation")
        require(
            active_gen not in withdrawn_by_gen,
            "active_generation is withdrawn",
        )

    return payload


def verify_current(
    raw: bytes,
    *,
    pubkeys: dict[str, str] | None = None,
    expected_donor_id: str | None = None,
) -> tuple[dict[str, Any], dict[str, Any], bytes]:
    """Verify signed `CURRENT.json` bytes; return (envelope, payload, raw_payload_bytes)."""
    envelope, payload_bytes, payload = verify_envelope(
        raw, expected_domain=CURRENT_DOMAIN, pubkeys=pubkeys
    )
    validate_current(payload, expected_donor_id=expected_donor_id)
    return envelope, payload, payload_bytes


def check_current_transition(
    new_current: dict[str, Any],
    new_raw: bytes,
    *,
    prior_current: dict[str, Any] | None = None,
    prior_raw: bytes | None = None,
    floor: dict[str, Any] | None = None,
) -> None:
    """Enforce monotonic control_seq, conflict detection, non-decreasing withdrawals, and permanent gen binding."""
    validate_current(new_current)
    new_donor = new_current["donor_id"]
    new_seq = new_current["control_seq"]
    new_sha = sha(new_raw)

    new_withdrawn = {
        (entry["generation"], entry["manifest_sha256"])
        for entry in new_current["withdrawn_generations"]
    }
    seen_bindings: dict[int, str] = {}

    def record_binding(gen: int, digest_hex: str) -> None:
        existing = seen_bindings.get(gen)
        require(
            existing is None or existing == digest_hex,
            f"generation {gen} rebound to different manifest",
        )
        seen_bindings[gen] = digest_hex

    if floor is not None:
        require(floor.get("donor_id") == new_donor, "anti-rollback floor donor mismatch")
        floor_seq = integer(floor["highest_control_seq"], 1)
        floor_sha = hexdigest(floor["highest_control_sha256"])
        floor_min_gen = integer(floor["minimum_generation"], 0)
        require(new_seq >= floor_seq, "anti-rollback floor violation: control_seq rollback")
        if new_seq == floor_seq:
            require(
                new_sha == floor_sha,
                "control_seq conflict against anti-rollback floor",
            )
        require(
            new_current["minimum_generation"] >= floor_min_gen,
            "anti-rollback floor violation: minimum_generation rollback",
        )
        for entry in floor.get("withdrawn_generations", []):
            pair = (integer(entry["generation"], 0), hexdigest(entry["manifest_sha256"]))
            require(
                pair in new_withdrawn,
                f"anti-rollback floor violation: withdrawn generation {pair[0]} removed",
            )
            record_binding(*pair)
        for gen_str, digest_hex in floor.get("seen_generations", {}).items():
            record_binding(int(gen_str), hexdigest(digest_hex))

    if prior_current is not None:
        validate_current(prior_current, expected_donor_id=new_donor)
        prior_seq = prior_current["control_seq"]
        require(new_seq >= prior_seq, "control_seq rollback")
        if new_seq == prior_seq:
            if prior_raw is not None:
                require(new_raw == prior_raw, "control_seq conflict: differing bytes at same sequence")
            else:
                require(
                    new_current == prior_current,
                    "control_seq conflict: differing payload at same sequence",
                )
        require(
            new_current["minimum_generation"] >= prior_current["minimum_generation"],
            "minimum_generation rollback",
        )
        for entry in prior_current["withdrawn_generations"]:
            pair = (entry["generation"], entry["manifest_sha256"])
            require(
                pair in new_withdrawn,
                f"withdrawn generation {pair[0]} cannot be resurrected",
            )
            record_binding(*pair)
        if prior_current["active_generation"] is not None:
            record_binding(
                prior_current["active_generation"],
                prior_current["active_manifest_sha256"],
            )

    for entry in new_current["withdrawn_generations"]:
        record_binding(entry["generation"], entry["manifest_sha256"])
    if new_current["active_generation"] is not None:
        active_gen = new_current["active_generation"]
        active_sha = new_current["active_manifest_sha256"]
        record_binding(active_gen, active_sha)
        if floor is not None:
            floor_wd_gens = {entry["generation"] for entry in floor.get("withdrawn_generations", [])}
            require(
                active_gen not in floor_wd_gens,
                f"anti-rollback floor violation: withdrawn generation {active_gen} resurrected",
            )


def _safe_rel_path(path: object, *, allow_nested: bool = True) -> str:
    value = canonical(path, bound=True, selected=True)
    parts = value.split("/")
    if not allow_nested:
        require(len(parts) == 1, f"nested path forbidden: {value}")
    for part in parts:
        folded = alias(part)
        require(
            not folded.startswith(".genome-") and folded != ".ds_store",
            f"reserved path segment in {value}",
        )
    return value


def check_manifest_withdrawal_floor(
    manifest: dict[str, Any],
    floor: dict[str, Any] | None = None,
) -> None:
    """Enforce monotonic withdrawal_epoch and immutable applied_ledger_sha256 at equal epoch."""
    if floor is None:
        return
    floor_epoch = floor.get("highest_withdrawal_epoch")
    if floor_epoch is None:
        return
    integer(floor_epoch, 0)
    epoch = integer(manifest["withdrawal_epoch"], 0)
    require(
        epoch >= floor_epoch,
        f"withdrawal_epoch rollback: manifest {epoch} < floor {floor_epoch}",
    )
    floor_ledger = floor.get("highest_withdrawal_ledger_sha256")
    if epoch == floor_epoch and floor_ledger is not None:
        require(
            manifest["applied_ledger_sha256"] == hexdigest(floor_ledger),
            f"applied_ledger_sha256 mismatch at withdrawal_epoch {epoch}",
        )


def normalize_view_sql(sql: str) -> str:
    """Canonical single-line view DDL normalization matching v6/sync/wire.py."""
    require(type(sql) is str and bool(sql.strip()) and "\0" not in sql, "invalid view SQL")
    return re.sub(r"\s+", " ", sql.strip()).rstrip(";").strip()


def _validate_guard_sql(normalized_sql: str, view_name: str) -> None:
    require(
        _GUARD_PREFIX_RE.search(normalized_sql) is not None,
        f"signed view {view_name} missing materialized _guard CTE",
    )
    require(
        "current_setting('disabled_optimizers')" in normalized_sql
        and "'statistics_propagation'" in normalized_sql
        and "'common_subplan'" in normalized_sql
        and _CROSS_JOIN_GUARD_RE.search(normalized_sql) is not None,
        f"signed view {view_name} missing canonical optimizer guard",
    )


def validate_manifest(
    payload: dict[str, Any],
    *,
    expected_donor_id: str | None = None,
    expected_generation: int | None = None,
) -> dict[str, Any]:
    """Validate a `delivery-wire-v1/manifest` payload fail-closed."""
    fields(
        payload,
        "schema_version donor_id generation plan_sha256 assays files labs "
        "manifest_signed_tables manifest_signed_views report_items_schema "
        "report_layout_sha256 changes_sha256 withdrawal_epoch "
        "applied_ledger_sha256 build_provenance",
    )
    require(payload["schema_version"] == MANIFEST_SCHEMA, "unsupported manifest schema")
    donor_id = _validate_donor_id(payload["donor_id"])
    if expected_donor_id is not None:
        require(donor_id == expected_donor_id, "manifest donor_id mismatch")
    gen = integer(payload["generation"], 1)
    if expected_generation is not None:
        require(gen == expected_generation, "manifest generation mismatch")
    hexdigest(payload["plan_sha256"])

    # Assays
    assays = payload["assays"]
    require(type(assays) is list and len(assays) > 0, "manifest missing assays")
    assay_ids_list: list[str] = []
    assay_ids: set[str] = set()
    folded_ids: set[str] = set()
    seen_calls: set[str] = set()
    for item in assays:
        fields(item, "assay_id platform calls_sha256")
        aid = item["assay_id"]
        require(
            _text(aid)
            and _ASSAY_ID_RE.fullmatch(aid) is not None
            and aid.casefold() not in RESERVED_ASSAY_IDS,
            f"invalid assay_id {aid!r}",
        )
        require(
            type(item["platform"]) is str and item["platform"] in PLATFORMS,
            f"invalid platform {item['platform']!r}",
        )
        calls = hexdigest(item["calls_sha256"])
        require(aid.casefold() not in folded_ids, f"duplicate assay_id {aid}")
        require(calls not in seen_calls, "duplicate calls_sha256")
        assay_ids_list.append(aid)
        assay_ids.add(aid)
        folded_ids.add(aid.casefold())
        seen_calls.add(calls)
    require(assay_ids_list == sorted(assay_ids_list), "unsorted assays")

    # Files (remote_path is relative to CURRENT.json["manifest_prefix"])
    files = payload["files"]
    require(type(files) is list and len(files) > 0, "manifest missing files")
    logical_paths: list[str] = []
    remote_paths: list[str] = []
    seen_logical_folded: set[str] = set()
    seen_remote_folded: set[str] = set()
    files_by_logical: dict[str, dict[str, Any]] = {}
    for entry in files:
        fields(
            entry,
            "logical_path remote_path compression compressed_sha256 "
            "compressed_bytes sha256 bytes",
        )
        logical = _safe_rel_path(entry["logical_path"], allow_nested=True)
        remote = _safe_rel_path(entry["remote_path"], allow_nested=True)
        first = alias(logical.split("/", 1)[0])
        remote_first = alias(remote.split("/", 1)[0])
        require(
            first not in {alias(".genome-sync"), alias("generations"), alias("_retained"), alias("labs")}
            and remote_first not in {alias(".genome-sync"), alias("generations"), alias("_retained"), alias("labs")},
            f"illegal file logical_path {logical}",
        )
        comp = entry["compression"]
        require(type(comp) is str and comp in COMPRESSIONS, f"invalid compression {comp!r}")
        comp_sha = hexdigest(entry["compressed_sha256"])
        comp_bytes = integer(entry["compressed_bytes"], 1)
        plain_sha = hexdigest(entry["sha256"])
        plain_bytes = integer(entry["bytes"], 1)
        if comp == "none":
            require(
                remote == logical and comp_sha == plain_sha and comp_bytes == plain_bytes,
                f"uncompressed file digest/size/path mismatch for {logical}",
            )
        else:
            require(
                remote == logical + ".zst",
                f"zstd remote_path must be logical_path + '.zst': {remote}",
            )
        folded_logical = alias(logical)
        folded_remote = alias(remote)
        require(folded_logical not in seen_logical_folded, f"duplicate file logical_path {logical}")
        require(folded_remote not in seen_remote_folded, f"duplicate file remote_path {remote}")
        seen_logical_folded.add(folded_logical)
        seen_remote_folded.add(folded_remote)
        logical_paths.append(logical)
        remote_paths.append(remote)
        files_by_logical[logical] = entry
    require(logical_paths == sorted(logical_paths), "unsorted files")
    distinct(logical_paths)
    distinct(remote_paths)
    for required_file in (DB, "report_items.json", REPORT):
        require(required_file in files_by_logical, f"manifest missing required file {required_file}")

    # changes_sha256 binding
    changes_sha = payload["changes_sha256"]
    if changes_sha is None:
        require(CHANGES_FILE not in files_by_logical, "changes.json listed without changes_sha256")
    else:
        hexdigest(changes_sha)
        require(
            CHANGES_FILE in files_by_logical and files_by_logical[CHANGES_FILE]["sha256"] == changes_sha,
            "changes_sha256 does not match files entry",
        )

    # Labs
    labs = payload["labs"]
    require(type(labs) is list, "invalid manifest labs")
    lab_sort_keys: list[tuple[str, str]] = []
    lab_local_paths: list[str] = []
    lab_remote_paths: list[str] = []
    seen_lab_local: set[str] = set()
    seen_lab_remote: set[str] = set()
    seen_lab_sha: set[str] = set()
    for entry in labs:
        fields(
            entry,
            "assay_id local_path remote_path sha256 bytes "
            "index_local_path index_remote_path index_sha256 index_bytes",
        )
        aid = entry["assay_id"]
        require(aid in assay_ids, f"lab references unknown assay_id {aid!r}")
        local_p = _safe_rel_path(entry["local_path"])
        remote_p = _safe_rel_path(entry["remote_path"])
        lab_sha = hexdigest(entry["sha256"])
        integer(entry["bytes"], 1)
        lparts = local_p.split("/")
        require(len(lparts) == 3 and lparts[0] == "labs" and lparts[1] == aid, f"lab local_path invalid: {local_p}")
        require(
            remote_p == f"labs/{lab_sha[:16]}/{lparts[2]}",
            f"lab remote_path must be content-addressed labs/<sha16>/<filename>: {remote_p}",
        )
        folded_local = alias(local_p)
        folded_remote = alias(remote_p)
        require(folded_local not in seen_lab_local, f"duplicate lab local_path {local_p}")
        require(folded_remote not in seen_lab_remote, f"duplicate lab remote_path {remote_p}")
        require(lab_sha not in seen_lab_sha, f"duplicate lab sha256 {lab_sha}")
        seen_lab_local.add(folded_local)
        seen_lab_remote.add(folded_remote)
        seen_lab_sha.add(lab_sha)
        lab_local_paths.append(local_p)
        lab_remote_paths.append(remote_p)

        idx_fields = (
            entry["index_local_path"],
            entry["index_remote_path"],
            entry["index_sha256"],
            entry["index_bytes"],
        )
        if any(v is not None for v in idx_fields):
            require(all(v is not None for v in idx_fields), "partial lab index metadata")
            idx_local = _safe_rel_path(entry["index_local_path"])
            idx_remote = _safe_rel_path(entry["index_remote_path"])
            idx_sha = hexdigest(entry["index_sha256"])
            integer(entry["index_bytes"], 1)
            ilparts = idx_local.split("/")
            require(
                len(ilparts) == 3 and ilparts[0] == "labs" and ilparts[1] == aid,
                f"lab index local_path invalid: {idx_local}",
            )
            require(
                idx_remote == f"labs/{idx_sha[:16]}/{ilparts[2]}",
                f"lab index remote_path not content-addressed: {idx_remote}",
            )
            folded_idx_local = alias(idx_local)
            folded_idx_remote = alias(idx_remote)
            require(folded_idx_local not in seen_lab_local, f"colliding lab index local_path {idx_local}")
            require(folded_idx_remote not in seen_lab_remote, f"colliding lab index remote_path {idx_remote}")
            require(idx_sha not in seen_lab_sha, f"colliding lab index sha256 {idx_sha}")
            seen_lab_local.add(folded_idx_local)
            seen_lab_remote.add(folded_idx_remote)
            seen_lab_sha.add(idx_sha)
            lab_local_paths.append(idx_local)
            lab_remote_paths.append(idx_remote)
        lab_sort_keys.append((aid, local_p))
    require(lab_sort_keys == sorted(lab_sort_keys), "unsorted labs")
    distinct(lab_local_paths)
    distinct(lab_remote_paths)

    # manifest_signed_tables
    signed_tables = payload["manifest_signed_tables"]
    require(type(signed_tables) is list and len(signed_tables) > 0, "invalid manifest_signed_tables")
    table_names: list[str] = []
    seen_tables: set[str] = set()
    seen_tables_folded: set[str] = set()
    for entry in signed_tables:
        fields(entry, "table evidence_tier row_count canonical_rows_sha256")
        table = entry["table"]
        require(
            _text(table) and _TABLE_NAME_RE.fullmatch(table) is not None,
            f"invalid signed table name {table!r}",
        )
        require(
            type(entry["evidence_tier"]) is str and entry["evidence_tier"] in SIGNED_EVIDENCE_TIERS,
            f"invalid signed table evidence_tier {entry['evidence_tier']!r}",
        )
        integer(entry["row_count"], 0)
        hexdigest(entry["canonical_rows_sha256"])
        require(table.casefold() not in seen_tables_folded, f"duplicate signed table {table}")
        seen_tables.add(table)
        seen_tables_folded.add(table.casefold())
        table_names.append(table)
    require(table_names == sorted(table_names), "unsorted manifest_signed_tables")
    require(REQUIRED_SIGNED_TABLES <= seen_tables, "missing required signed tables")

    # manifest_signed_views
    signed_views = payload["manifest_signed_views"]
    require(type(signed_views) is list, "invalid manifest_signed_views")
    view_names: list[str] = []
    seen_views_folded: set[str] = set()
    for entry in signed_views:
        fields(entry, "view normalized_sql normalized_sql_sha256")
        view = entry["view"]
        require(
            _text(view) and _TABLE_NAME_RE.fullmatch(view) is not None,
            f"invalid signed view name {view!r}",
        )
        require(view.casefold() not in seen_tables_folded, f"signed view {view} collides with signed base table")
        norm_sql = entry["normalized_sql"]
        require(_text(norm_sql) and normalize_view_sql(norm_sql) == norm_sql, f"non-normalized SQL for {view}")
        sql_sha = hexdigest(entry["normalized_sql_sha256"])
        require(
            sha(norm_sql.encode("utf-8")) == sql_sha,
            f"normalized_sql_sha256 mismatch for {view}",
        )
        _validate_guard_sql(norm_sql, view)
        require(view.casefold() not in seen_views_folded, f"duplicate signed view {view}")
        seen_views_folded.add(view.casefold())
        view_names.append(view)
    require(view_names == sorted(view_names), "unsorted manifest_signed_views")

    # Remaining fields
    require(payload["report_items_schema"] == REPORT_ITEMS_SCHEMA, "unsupported report_items_schema")
    hexdigest(payload["report_layout_sha256"])
    integer(payload["withdrawal_epoch"], 0)
    hexdigest(payload["applied_ledger_sha256"])
    prov = payload["build_provenance"]
    fields(prov, "engine_commit k_ref_sha256")
    require(
        type(prov["engine_commit"]) is str and _COMMIT_RE.fullmatch(prov["engine_commit"]) is not None,
        "invalid build_provenance.engine_commit",
    )
    hexdigest(prov["k_ref_sha256"])
    return payload


def verify_manifest(
    raw: bytes,
    *,
    pubkeys: dict[str, str] | None = None,
    expected_donor_id: str | None = None,
    expected_generation: int | None = None,
    expected_manifest_sha256: str | None = None,
) -> tuple[dict[str, Any], dict[str, Any], bytes]:
    """Verify signed `manifest.json` bytes; return (envelope, payload, raw_payload_bytes)."""
    if expected_manifest_sha256 is not None:
        hexdigest(expected_manifest_sha256)
        require(sha(raw) == expected_manifest_sha256, "manifest SHA-256 mismatch")
    envelope, payload_bytes, payload = verify_envelope(
        raw, expected_domain=MANIFEST_DOMAIN, pubkeys=pubkeys
    )
    validate_manifest(
        payload,
        expected_donor_id=expected_donor_id,
        expected_generation=expected_generation,
    )
    return envelope, payload, payload_bytes


def _normalize_cell(value: Any) -> Any:
    t = type(value)
    if value is None or t is int or t is bool:
        return value
    if isinstance(value, str):
        return unicodedata.normalize("NFC", value)
    if isinstance(value, float):
        require(math.isfinite(value), "nonfinite float in signed table")
        return 0.0 if value == 0.0 else value
    if isinstance(value, Decimal):
        require(value.is_finite(), "nonfinite decimal in signed table")
        digits = format(value, "f") if value else "0"
        return digits.rstrip("0").rstrip(".") if "." in digits else digits
    if isinstance(value, (bytes, bytearray, memoryview)):
        return bytes(value).hex()
    if isinstance(value, datetime):
        return value.astimezone(UTC).isoformat() if value.tzinfo is not None else value.isoformat()
    if isinstance(value, date):
        return value.isoformat()
    if isinstance(value, (list, tuple)):
        return [_normalize_cell(item) for item in value]
    if isinstance(value, dict):
        out: dict[str, Any] = {}
        for k, v in value.items():
            require(type(k) is str, "non-string dict key in signed table")
            out[unicodedata.normalize("NFC", k)] = _normalize_cell(v)
        return out
    raise Refused(f"unsupported cell type {t.__name__} in signed table")


def canonical_table_digest(columns, rows) -> tuple[int, str]:
    """Return (row_count, canonical_rows_sha256) matching v6/sync/wire.py byte-for-byte."""
    col_list = [unicodedata.normalize("NFC", name) if type(name) is str else name for name in columns]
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


_CAST_VARCHAR_RE = re.compile(
    r"^CAST\s*\((.+)\s+AS\s+(?:(?:VAR)?CHAR(?:\s*\(\d+\))?|TEXT|STRING)\s*\)$",
    re.IGNORECASE | re.DOTALL,
)
_COLON_CAST_RE = re.compile(
    r"^(.+?)\s*::\s*(?:(?:VAR)?CHAR(?:\s*\(\d+\))?|TEXT|STRING)$",
    re.IGNORECASE | re.DOTALL,
)
_SQL_STRING_BODY_RE = re.compile(r"(?:[^']|'')*")


def _unwrap_default_literal(expr: str) -> str | None:
    """Unwrap balanced parens and VARCHAR/TEXT casts from a DuckDB column_default expression."""
    cur = expr.strip()
    for _ in range(16):
        if len(cur) >= 2 and cur[0] == "(" and cur[-1] == ")":
            depth = 0
            balanced = True
            in_quote = False
            for idx, ch in enumerate(cur):
                if ch == "'":
                    in_quote = not in_quote
                elif not in_quote:
                    if ch == "(":
                        depth += 1
                    elif ch == ")":
                        depth -= 1
                        if depth == 0 and idx < len(cur) - 1:
                            balanced = False
                            break
            if balanced and depth == 0:
                cur = cur[1:-1].strip()
                continue
        matched = _CAST_VARCHAR_RE.fullmatch(cur) or _COLON_CAST_RE.fullmatch(cur)
        if matched:
            cur = matched.group(1).strip()
            continue
        break
    if cur.casefold() == "null":
        return None
    if len(cur) >= 2 and cur[0] == "'" and cur[-1] == "'":
        body = cur[1:-1]
        if _SQL_STRING_BODY_RE.fullmatch(body):
            return body.replace("''", "'")
    raise Refused(f"unsupported non-literal evidence_tier default {expr!r}")


def _is_signed_tier(tier: object) -> bool:
    if type(tier) is not str:
        return False
    folded = tier.strip().casefold()
    return folded == "signed" or folded.startswith("signed_") or tier in SIGNED_EVIDENCE_TIERS


def verify_optimizer_guard(db) -> None:
    """Assert DuckDB disabled_optimizers includes both required bug guards."""
    disabled = db.execute("SELECT current_setting('disabled_optimizers')").fetchone()[0]
    active = {part.strip() for part in str(disabled).split(",") if part.strip()}
    require(REQUIRED_DISABLED_OPTIMIZERS <= active, "missing DuckDB optimizer guard")


def _walk_nodes(root: dict[str, Any]):
    stack = [root]
    while stack:
        node = stack.pop()
        if not isinstance(node, dict):
            continue
        yield node
        stack.extend(node.get("children") or [])


def _strip_catalog_table_ref(table_ref: str, target_catalog: str, view_name: str) -> str:
    """Resolve DuckDB EXPLAIN `Table` reference (plain or quoted catalog/table) inside `target_catalog.main`."""
    prefixes = (
        f"{target_catalog}.main.",
        f"{_ident(target_catalog)}.main.",
        f'{target_catalog}."main".',
        f'{_ident(target_catalog)}."main".',
    )
    if "." not in table_ref:
        tbl = table_ref
    else:
        matched = next((p for p in prefixes if table_ref.startswith(p)), None)
        require(
            matched is not None,
            f"unverified signed view {view_name}: cross-schema scan {table_ref!r}",
        )
        assert matched is not None
        tbl = table_ref.removeprefix(matched)
    if len(tbl) >= 2 and tbl[0] == '"' and tbl[-1] == '"':
        tbl = tbl[1:-1].replace('""', '"')
    return tbl


def _verify_guard_definition_branch(node: dict[str, Any], view_name: str) -> None:
    """Prove the `_guard` CTE definition is strictly a PROJECTION chain ending in a literal DUMMY_SCAN."""
    cur: Any = node
    saw_projection = False
    while True:
        require(isinstance(cur, dict), f"malformed _guard CTE for {view_name}")
        name = cur.get("name")
        extra = cur.get("extra_info") or {}
        children = cur.get("children") or []
        require("Function" not in extra, f"disallowed table function inside _guard CTE of {view_name}")
        if name == "PROJECTION":
            require(len(children) == 1, f"malformed PROJECTION inside _guard CTE of {view_name}")
            saw_projection = True
            cur = children[0]
            continue
        if name == "DUMMY_SCAN":
            require(
                saw_projection and len(children) == 0 and extra == {},
                f"unverified _guard CTE leaf in view {view_name}",
            )
            return
        raise Refused(f"unexpected operator {name!r} inside _guard CTE of {view_name}")


def verify_signed_view_explain_plan(
    plan: list[dict[str, Any]],
    *,
    target_catalog: str,
    view_name: str,
    signed_names: frozenset[str],
) -> None:
    """Structurally prove a signed view's EXPLAIN JSON plan uses `_guard` CTEs and derives rows ONLY from signed tables.

    Aligned with `genome-engine/v6/sync/wire.py:verify_signed_view_plan`:
    - Allows helper materialized CTEs iff their definition is grounded in verified signed base tables.
    - Allows `_guard` CTE to be scanned one or more times (`guard_scans > 0`, e.g., UNION ALL branches).
    - Rejects ungrounded sides of POSITIONAL_JOIN, FULL/OUTER, LEFT/SEMI/ANTI/MARK/SINGLE, and RIGHT joins.
    """
    require(isinstance(plan, list) and len(plan) > 0, f"unverified signed view {view_name}")
    guard_scans = 0
    table_scans = 0

    def walk(
        node: dict[str, Any],
        guard_ctes: frozenset[str],
        verified_ctes: frozenset[str],
    ) -> bool:
        """Return True iff every output row of this subtree is derived from a verified signed base table."""
        nonlocal guard_scans, table_scans
        require(isinstance(node, dict), f"unverified signed view {view_name}")
        name = node.get("name")
        extra = node.get("extra_info") or {}
        children = node.get("children") or []

        if name == "CTE":
            require(
                len(children) == 2 and extra.get("Table Index") is not None,
                f"unverified signed view {view_name}: malformed CTE",
            )
            cte_name = extra.get("CTE Name")
            tid = str(extra["Table Index"])
            require(bool(tid), f"unverified signed view {view_name}: empty CTE Table Index")
            if cte_name == "_guard":
                _verify_guard_definition_branch(children[0], view_name)
                return walk(children[1], guard_ctes | {tid}, verified_ctes)
            cte_grounded = walk(children[0], guard_ctes, verified_ctes)
            require(cte_grounded, f"unverified signed view {view_name}: ungrounded CTE {cte_name!r}")
            return walk(children[1], guard_ctes, verified_ctes | {tid})

        if name == "DUMMY_SCAN":
            raise Refused(f"unverified signed view {view_name}: literal DUMMY_SCAN outside _guard")

        if not children:
            if name == "CTE_SCAN":
                tid = str(extra.get("CTE Index"))
                if tid in guard_ctes:
                    guard_scans += 1
                    return False  # `_guard` is NEVER an independent row source!
                if tid in verified_ctes:
                    return True
                raise Refused(f"unverified signed view {view_name}: unexpected CTE_SCAN")
            require(
                name in {"SEQ_SCAN", "INDEX_SCAN"}
                and "Function" not in extra
                and isinstance(extra.get("Table"), str),
                f"unverified signed view {view_name}: disallowed leaf {name!r}",
            )
            tbl = _strip_catalog_table_ref(extra["Table"], target_catalog, view_name)
            require(
                tbl in signed_names,
                f"unverified signed view {view_name}: scans unsigned table {tbl!r}",
            )
            table_scans += 1
            return True

        require(
            "Function" not in extra,
            f"unverified signed view {view_name}: disallowed table function",
        )

        if name in {"UNION", "UNION_ALL", "EXCEPT", "INTERSECT"}:
            require(len(children) >= 2, f"unverified signed view {view_name}: malformed {name}")
            results = [walk(child, guard_ctes, verified_ctes) for child in children]
            require(all(results), f"unverified signed view {view_name}: set-op branch without signed table scan")
            return True

        if name == "CROSS_PRODUCT":
            require(len(children) == 2, f"unverified signed view {view_name}: malformed CROSS_PRODUCT")
            left = walk(children[0], guard_ctes, verified_ctes)
            right = walk(children[1], guard_ctes, verified_ctes)
            return left or right

        if isinstance(name, str) and ("JOIN" in name or "Join Type" in extra):
            require(len(children) == 2, f"unverified signed view {view_name}: malformed join")
            left = walk(children[0], guard_ctes, verified_ctes)
            right = walk(children[1], guard_ctes, verified_ctes)
            if name == "POSITIONAL_JOIN":
                require(left and right, f"unverified signed view {view_name}: ungrounded side of POSITIONAL_JOIN")
                return True
            join_type = str(extra.get("Join Type", "")).upper()
            if join_type == "INNER":
                return left or right
            if join_type in {"LEFT", "SEMI", "ANTI", "MARK", "SINGLE"}:
                require(left, f"unverified signed view {view_name}: ungrounded left side of {join_type} JOIN")
                return True
            if join_type in {"RIGHT", "RIGHT_SEMI", "RIGHT_ANTI"}:
                require(right, f"unverified signed view {view_name}: ungrounded right side of {join_type} JOIN")
                return True
            if join_type in {"FULL", "OUTER"}:
                require(left and right, f"unverified signed view {view_name}: FULL JOIN with non-table side")
                return True
            raise Refused(f"unverified signed view {view_name}: unsupported join type {join_type!r}")

        if len(children) == 1:
            return walk(children[0], guard_ctes, verified_ctes)
        results = [walk(child, guard_ctes, verified_ctes) for child in children]
        require(all(results), f"unverified signed view {view_name}: ungrounded branch in {name!r}")
        return True

    all_grounded = all(walk(root_node, frozenset(), frozenset()) for root_node in plan)
    require(all_grounded, f"signed view {view_name} output is not grounded in signed base tables")
    require(table_scans >= 1, f"signed view {view_name} scans no signed base table")
    require(guard_scans >= 1, f"signed view {view_name} missing _guard CTE in plan")


def _verify_signed_view_plan(
    db,
    target_catalog: str,
    prefix: str,
    view_name: str,
    signed_names: frozenset[str],
) -> None:
    """Structurally prove a signed view has a valid `_guard` CTE and scans ONLY signed base tables."""
    rows = db.execute(f"EXPLAIN (FORMAT JSON) SELECT * FROM {prefix}.{_ident(view_name)}").fetchall()
    require(bool(rows), f"unverified signed view {view_name}")
    plan = json.loads(rows[0][1])
    verify_signed_view_explain_plan(
        plan,
        target_catalog=target_catalog,
        view_name=view_name,
        signed_names=signed_names,
    )


def verify_signed_database(manifest: dict[str, Any], db, *, catalog: str | None = None) -> tuple[frozenset[str], frozenset[str]]:
    """Verify flat `main` schema, optimizer guard, `manifest_signed_tables`, and `manifest_signed_views`."""
    validate_manifest(manifest)
    verify_optimizer_guard(db)

    expected_tables = {
        entry["table"]: (entry["evidence_tier"], entry["row_count"], entry["canonical_rows_sha256"])
        for entry in manifest["manifest_signed_tables"]
    }
    expected_views = {
        entry["view"]: (entry["normalized_sql"], entry["normalized_sql_sha256"])
        for entry in manifest["manifest_signed_views"]
    }
    signed_names = frozenset(expected_tables)
    unsigned_tiers = EVIDENCE_TIERS - SIGNED_EVIDENCE_TIERS

    target_catalog = catalog if catalog is not None else db.execute("SELECT current_database()").fetchone()[0]
    prefix = "main" if catalog is None else f"{_ident(catalog)}.main"

    schemas = {
        name
        for name, in db.execute(
            "SELECT schema_name FROM duckdb_schemas() WHERE database_name = ?",
            [target_catalog],
        ).fetchall()
    }
    extra_schemas = sorted(schemas - {"main"})
    if extra_schemas:
        raise Refused(f"unexpected schema in database: {extra_schemas[0]}")

    relation_rows = db.execute(
        "SELECT table_name, table_type FROM information_schema.tables "
        "WHERE table_catalog = ? AND table_schema = 'main'",
        [target_catalog],
    ).fetchall()
    base_tables = {name for name, kind in relation_rows if kind == "BASE TABLE"}
    views = {name for name, kind in relation_rows if kind == "VIEW"}

    # Every signed table must be a BASE TABLE (never replaced by a VIEW or missing).
    require(signed_names <= base_tables, "missing signed table in database")
    require(not (signed_names & views), "signed table replaced by view")

    cols_by_table: dict[str, list[str]] = {}
    for tbl, col in db.execute(
        "SELECT table_name, column_name FROM information_schema.columns "
        "WHERE table_catalog = ? AND table_schema = 'main' ORDER BY table_name, ordinal_position",
        [target_catalog],
    ).fetchall():
        cols_by_table.setdefault(tbl, []).append(col)

    tier_defaults = {
        tbl: default_expr
        for tbl, default_expr in db.execute(
            "SELECT table_name, column_default FROM duckdb_columns() "
            "WHERE database_name = ? AND schema_name = 'main' AND column_name = 'evidence_tier'",
            [target_catalog],
        ).fetchall()
    }

    for table in sorted(base_tables):
        rel = f"{prefix}.{_ident(table)}"
        cols = cols_by_table.get(table, [])
        require("evidence_tier" in cols, f"missing evidence_tier on table {table}")
        tier_idx = cols.index("evidence_tier")
        default_expr = tier_defaults.get(table)
        if isinstance(default_expr, str) and default_expr.strip():
            default_tier = _unwrap_default_literal(default_expr)
            if default_tier is not None:
                if table in expected_tables:
                    require(
                        default_tier == expected_tables[table][0],
                        f"signed table {table} has wrong evidence_tier default {default_tier!r}",
                    )
                else:
                    require(not _is_signed_tier(default_tier), f"unlisted signed table default on {table}")
                    require(
                        default_tier in unsigned_tiers,
                        f"invalid evidence_tier default {default_tier!r} on unsigned table {table}",
                    )
        if table in expected_tables:
            exp_tier, exp_count, exp_sha = expected_tables[table]
            rows = db.execute(f"SELECT * FROM {rel}").fetchall()
            obs_count, obs_sha = canonical_table_digest(cols, rows)
            require(
                (obs_count, obs_sha) == (exp_count, exp_sha),
                f"signed table digest mismatch for {table}",
            )
            tiers = {row[tier_idx] for row in rows}
            if exp_count > 0:
                require(tiers == {exp_tier}, f"invalid evidence_tier on signed table {table}")
        else:
            tiers = [row[0] for row in db.execute(f"SELECT DISTINCT evidence_tier FROM {rel}").fetchall()]
            for tier in tiers:
                require(not _is_signed_tier(tier), f"unlisted signed table {table}")
                require(tier in unsigned_tiers, f"invalid evidence_tier {tier!r} on unsigned table {table}")

    # Verify every declared signed view AND ensure no core signed view (case-insensitive) is omitted.
    expected_views_folded = {v.casefold() for v in expected_views}
    missing_core = {
        v for v in views if v.casefold() in CORE_SIGNED_VIEWS and v.casefold() not in expected_views_folded
    }
    if missing_core:
        raise Refused(f"unlisted core signed view: {min(missing_core)}")

    db_view_sql = {
        name: sql
        for name, sql in db.execute(
            "SELECT view_name, sql FROM duckdb_views() "
            "WHERE database_name = ? AND schema_name = 'main' AND NOT internal",
            [target_catalog],
        ).fetchall()
    }
    for view_name, (exp_sql, exp_sql_sha) in sorted(expected_views.items()):
        require(view_name in views and view_name in db_view_sql, f"missing signed view {view_name}")
        actual_norm = normalize_view_sql(db_view_sql[view_name])
        require(
            actual_norm == exp_sql and sha(actual_norm.encode("utf-8")) == exp_sql_sha,
            f"signed view DDL mismatch for {view_name}",
        )
        _validate_guard_sql(actual_norm, view_name)
        _verify_signed_view_plan(db, target_catalog, prefix, view_name, signed_names)

    return signed_names, frozenset(expected_views)


def _nested_dicts(value):
    stack = [value]
    while stack:
        node = stack.pop()
        if isinstance(node, dict):
            yield node
            stack.extend(node.values())
        elif isinstance(node, list):
            stack.extend(node)


def verify_report_items(
    raw: bytes,
    *,
    expected_assays: list[str] | set[str],
    expected_layout_sha256: str,
) -> dict[str, Any]:
    """Verify canonical `report_items.json` (`report-items/v2`, zero `legacy` items)."""
    require(type(raw) is bytes and len(raw) > 0, "invalid report_items bytes")
    doc = decode(raw)
    require(raw == encode(doc, wire=True), "noncanonical report_items.json bytes")
    require(isinstance(doc, dict), "report_items must be an object")
    require(doc.get("schema_version") == REPORT_ITEMS_SCHEMA, "unsupported report_items schema")
    require(
        doc.get("layout_sha256") == hexdigest(expected_layout_sha256),
        "report_items layout_sha256 mismatch",
    )
    require(doc.get("assays") == sorted(expected_assays), "report_items assays mismatch")
    paragraphs = doc.get("paragraphs")
    require(
        isinstance(paragraphs, list)
        and all(
            isinstance(p, dict) and isinstance(p.get("section"), str) and isinstance(p.get("items"), list)
            for p in paragraphs
        ),
        "invalid report_items paragraphs",
    )
    require(
        not any(item.get("kind") == "legacy" for item in _nested_dicts(paragraphs)),
        "legacy report items forbidden",
    )
    return doc
