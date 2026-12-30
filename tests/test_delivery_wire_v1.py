"""Comprehensive `delivery-wire-v1` contract, golden-vector parity, cryptography, and DuckDB tests."""

from __future__ import annotations

import base64
import copy
import json
import os
import shutil
import subprocess
import sys
from datetime import UTC, date, datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path

import duckdb
import pytest
from conftest import (
    GUARD_CTE,
    TEST_ACTIVE_KEY_ID,
    TEST_PUBKEYS,
    build_changes_doc,
    build_valid_duckdb,
    publish_generation,
)
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey
from cryptography.hazmat.primitives.serialization import Encoding, PublicFormat

from genome_sync import store, wire
from genome_sync.changes import decode_changes, matches_interval
from genome_sync.storage import Refused, decode, encode, sha

GOLDEN_PATH = Path(__file__).with_name("golden_wire_v1.json")


def _golden() -> dict:
    return json.loads(GOLDEN_PATH.read_text(encoding="utf-8"))


# ---------------------------------------------------------------------------
# 1. Cross-repo byte-for-byte golden vector parity with genome-engine v6/sync
# ---------------------------------------------------------------------------

def test_golden_vectors_byte_for_byte_parity() -> None:
    gv = _golden()
    pubkeys = {k: v["pubkey_hex"] for k, v in gv["keys"].items()}

    # CURRENT gen 1
    cur1_raw = gv["current_gen1"]["envelope_raw"].encode("utf-8")
    assert sha(cur1_raw) == gv["current_gen1"]["envelope_sha256"]
    _, cur1, _ = wire.verify_current(cur1_raw, pubkeys=pubkeys, expected_donor_id="donor-golden")
    assert cur1 == gv["current_gen1"]["payload"]
    assert (
        wire.sign_envelope(
            gv["current_gen1"]["payload"],
            domain=wire.CURRENT_DOMAIN,
            key_id="op-ed25519-2026-active",
            private_key=bytes.fromhex(gv["keys"]["op-ed25519-2026-active"]["seed_hex"]),
        )
        == cur1_raw
    )

    # CURRENT withdrawn (signed with backup key, published_at earlier than gen 1 -> informational only!)
    cur2_raw = gv["current_withdrawn"]["envelope_raw"].encode("utf-8")
    assert sha(cur2_raw) == gv["current_withdrawn"]["envelope_sha256"]
    _, cur2, _ = wire.verify_current(cur2_raw, pubkeys=pubkeys, expected_donor_id="donor-golden")
    assert cur2 == gv["current_withdrawn"]["payload"]
    wire.check_current_transition(cur2, cur2_raw, prior_current=cur1, prior_raw=cur1_raw)

    # Manifest gen 1
    man1_raw = gv["manifest_gen1"]["envelope_raw"].encode("utf-8")
    assert sha(man1_raw) == gv["manifest_gen1"]["envelope_sha256"]
    _, man1, _ = wire.verify_manifest(
        man1_raw,
        pubkeys=pubkeys,
        expected_donor_id="donor-golden",
        expected_generation=1,
        expected_manifest_sha256=cur1["active_manifest_sha256"],
    )
    assert man1 == gv["manifest_gen1"]["payload"]
    assert (
        wire.sign_envelope(
            gv["manifest_gen1"]["payload"],
            domain=wire.MANIFEST_DOMAIN,
            key_id="op-ed25519-2026-active",
            private_key=bytes.fromhex(gv["keys"]["op-ed25519-2026-active"]["seed_hex"]),
        )
        == man1_raw
    )

    # canonical_table_digest vector (-0.0, Decimal, bytes/bytearray/memoryview, NFD->NFC, row-order invariant)
    vec = gv["canonical_table_digest_vector"]
    rows = [
        [
            "r2",
            True,
            -0.0,
            Decimal("1.500"),
            memoryview(b"\xde\xad"),
            date(2026, 12, 29),
            datetime(2026, 12, 29, 12, 0, tzinfo=UTC),
            "cafe\u0301",
            {"k": [1, bytearray(b"\x00\xff")]},
        ],
        [
            "r1",
            False,
            0.0,
            Decimal("-0.00"),
            b"\x01\x02",
            date(2026, 1, 1),
            datetime(2026, 1, 1, 0, 0, tzinfo=UTC),
            "caf\u00e9",
            None,
        ],
    ]
    assert wire.canonical_table_digest(vec["columns"], rows) == (
        vec["row_count"],
        vec["canonical_rows_sha256"],
    )

    # changes.json vector
    cvec = gv["changes_v1_vector"]
    craw = cvec["raw"].encode("utf-8")
    assert sha(craw) == cvec["sha256"]
    assert decode_changes(craw) == cvec["document"]

    # Signed view EXPLAIN plans (valid claims + nested clinical_findings PASS; rogue UNION REJECTED)
    sv = gv["signed_view_vectors"]
    signed = frozenset(sv["signed_tables"])
    for vname, plan in sv["valid_explain_plans"].items():
        wire.verify_signed_view_explain_plan(
            plan, target_catalog=sv["target_catalog"], view_name=vname, signed_names=signed
        )
    with pytest.raises(Refused, match="DUMMY_SCAN|UNION"):
        wire.verify_signed_view_explain_plan(
            sv["rogue_union_explain_plan"],
            target_catalog=sv["target_catalog"],
            view_name="rogue",
            signed_names=signed,
        )

    # Negative vectors: domain swap & small-order pubkeys
    with pytest.raises(Refused, match="signature"):
        wire.verify_current(
            gv["negative_vectors"]["domain_swapped_current_envelope"].encode("utf-8"),
            pubkeys=pubkeys,
        )
    for bad_pk in gv["small_order_pubkeys_hex"]:
        with pytest.raises(Refused, match="small-order|noncanonical|off-curve"):
            wire.validate_ed25519_pubkey(bad_pk)


# ---------------------------------------------------------------------------
# 2. Envelope cryptography, key pinning, small-order & strict JSON rejection
# ---------------------------------------------------------------------------

def test_envelope_tamper_unknown_key_self_supplied_and_domain_rejected() -> None:
    gv = _golden()
    pubkeys = {k: v["pubkey_hex"] for k, v in gv["keys"].items()}
    valid_raw = gv["current_gen1"]["envelope_raw"].encode("utf-8")
    env = decode(valid_raw)

    # Wrong signature bit
    tampered = dict(env)
    tampered["sig_hex"] = ("0" if env["sig_hex"][0] != "0" else "1") + env["sig_hex"][1:]
    with pytest.raises(Refused, match="signature|noncanonical|off-curve|small-order"):
        wire.verify_current(encode(tampered, wire=True), pubkeys=pubkeys)

    # Unknown key_id
    unknown_key = dict(env, key_id="unpinned-key")
    with pytest.raises(Refused, match="unknown signing key_id"):
        wire.verify_current(encode(unknown_key, wire=True), pubkeys=pubkeys)

    # Self-supplied public_key field in envelope rejected (closed fields)
    rogue_priv = Ed25519PrivateKey.generate()
    rogue_pub = rogue_priv.public_key().public_bytes(Encoding.Raw, PublicFormat.Raw).hex()
    self_supplied = dict(env, public_key=rogue_pub)
    with pytest.raises(Refused, match="expected fields"):
        wire.verify_current(encode(self_supplied, wire=True), pubkeys=pubkeys)

    # Wrong domain
    with pytest.raises(Refused, match="domain mismatch"):
        wire.verify_manifest(valid_raw, pubkeys=pubkeys)

    # Wrong donor_id
    with pytest.raises(Refused, match="donor_id mismatch"):
        wire.verify_current(valid_raw, pubkeys=pubkeys, expected_donor_id="other-donor")

    # Non-canonical signature S >= L
    bad_s = dict(env)
    r_part = bytes.fromhex(env["sig_hex"][:64])
    s_overflow = (wire._ED25519_L + 1).to_bytes(32, "little")
    bad_s["sig_hex"] = (r_part + s_overflow).hex()
    with pytest.raises(Refused, match="noncanonical Ed25519 signature S"):
        wire.verify_current(encode(bad_s, wire=True), pubkeys=pubkeys)

    # Small-order R in signature
    bad_r = dict(env)
    bad_r["sig_hex"] = ("00" * 32) + env["sig_hex"][64:]
    with pytest.raises(Refused, match="small-order Ed25519 signature R"):
        wire.verify_current(encode(bad_r, wire=True), pubkeys=pubkeys)


@pytest.mark.parametrize(
    "bad_json",
    [
        b'{"a":1,"a":2}',
        b'{"a":NaN}',
        b'{"a":Infinity}',
        b'{"a":-Infinity}',
    ],
)
def test_strict_json_rejects_duplicate_keys_and_nonfinite(bad_json: bytes) -> None:
    with pytest.raises(Refused):
        decode(bad_json)


def test_strict_schema_rejects_unknown_fields_enums_and_traversal() -> None:
    gv = _golden()
    pubkeys = {k: v["pubkey_hex"] for k, v in gv["keys"].items()}
    seed = bytes.fromhex(gv["keys"]["op-ed25519-2026-active"]["seed_hex"])

    # Unknown field in CURRENT.json
    cur = copy.deepcopy(gv["current_gen1"]["payload"])
    cur["extra_field"] = 123
    raw = wire.sign_envelope(cur, domain=wire.CURRENT_DOMAIN, key_id=TEST_ACTIVE_KEY_ID, private_key=seed)
    with pytest.raises(Refused, match="expected fields"):
        wire.verify_current(raw, pubkeys=pubkeys)

    # Unknown notice severity enum
    cur2 = copy.deepcopy(gv["current_gen1"]["payload"])
    cur2["notices"] = [{"notice_id": "n1", "severity": "critical", "text": "x"}]
    raw2 = wire.sign_envelope(cur2, domain=wire.CURRENT_DOMAIN, key_id=TEST_ACTIVE_KEY_ID, private_key=seed)
    with pytest.raises(Refused, match="severity"):
        wire.verify_current(raw2, pubkeys=pubkeys)

    # Path traversal, whitespace, nested .DS_Store / .genome-* in manifest files (Astra §4.1)
    for bad_lpath in ("../escape.txt", "extra ", " extra", "dir/ file.txt", "notes/.DS_Store", "a/.genome-sync/x"):
        man = copy.deepcopy(gv["manifest_gen1"]["payload"])
        man["files"][0]["logical_path"] = bad_lpath
        raw_man = wire.sign_envelope(man, domain=wire.MANIFEST_DOMAIN, key_id=TEST_ACTIVE_KEY_ID, private_key=seed)
        with pytest.raises(Refused, match="unsafe file path"):
            wire.verify_manifest(raw_man, pubkeys=pubkeys)

    # Invalid compression enum
    man2 = copy.deepcopy(gv["manifest_gen1"]["payload"])
    man2["files"][0]["compression"] = "gzip"
    raw_man2 = wire.sign_envelope(man2, domain=wire.MANIFEST_DOMAIN, key_id=TEST_ACTIVE_KEY_ID, private_key=seed)
    with pytest.raises(Refused, match="compression"):
        wire.verify_manifest(raw_man2, pubkeys=pubkeys)

    # Invalid platform enum
    man3 = copy.deepcopy(gv["manifest_gen1"]["payload"])
    man3["assays"][0]["platform"] = "oxford_nanopore"
    raw_man3 = wire.sign_envelope(man3, domain=wire.MANIFEST_DOMAIN, key_id=TEST_ACTIVE_KEY_ID, private_key=seed)
    with pytest.raises(Refused, match="platform"):
        wire.verify_manifest(raw_man3, pubkeys=pubkeys)

    # Duplicate calls_sha256 across two assays -> REFUSED
    man_dup_calls = copy.deepcopy(gv["manifest_gen1"]["payload"])
    man_dup_calls["assays"][1]["calls_sha256"] = man_dup_calls["assays"][0]["calls_sha256"]
    with pytest.raises(Refused, match="duplicate calls_sha256"):
        wire.validate_manifest(man_dup_calls)

    # Reserved assay_id including case-insensitive "all" -> REFUSED
    assert "all" in wire.RESERVED_ASSAY_IDS
    for reserved in ("all", "ALL", "All"):
        man_reserved = copy.deepcopy(gv["manifest_gen1"]["payload"])
        man_reserved["assays"][0]["assay_id"] = reserved
        with pytest.raises(Refused, match="assay_id"):
            wire.validate_manifest(man_reserved)

    # Case-insensitive & Unicode NFD/NFC files[] collision (macOS APFS hazard, Astra §4.1) -> REFUSED
    man4 = copy.deepcopy(gv["manifest_gen1"]["payload"])
    dup_file = copy.deepcopy(man4["files"][0])
    dup_file["logical_path"] = dup_file["logical_path"].upper()
    dup_file["remote_path"] = dup_file["remote_path"].upper()
    man4["files"].append(dup_file)
    man4["files"].sort(key=lambda e: e["logical_path"])
    raw_man4 = wire.sign_envelope(man4, domain=wire.MANIFEST_DOMAIN, key_id=TEST_ACTIVE_KEY_ID, private_key=seed)
    with pytest.raises(Refused, match="duplicate or colliding logical_path"):
        wire.verify_manifest(raw_man4, pubkeys=pubkeys)

    man_nfd = copy.deepcopy(gv["manifest_gen1"]["payload"])
    for p in ("caf\u00e9/x.txt", "cafe\u0301/x.txt"):
        man_nfd["files"].append({
            "logical_path": p,
            "remote_path": p,
            "compression": "none",
            "compressed_sha256": "5" * 64,
            "compressed_bytes": 10,
            "sha256": "5" * 64,
            "bytes": 10,
        })
    man_nfd["files"].sort(key=lambda e: e["logical_path"])
    with pytest.raises(Refused, match="duplicate or colliding logical_path"):
        wire.validate_manifest(man_nfd)

    man_nfd_prefix = copy.deepcopy(gv["manifest_gen1"]["payload"])
    for p in ("caf\u00e9", "cafe\u0301/child.txt"):
        man_nfd_prefix["files"].append({
            "logical_path": p,
            "remote_path": p,
            "compression": "none",
            "compressed_sha256": "6" * 64,
            "compressed_bytes": 10,
            "sha256": "6" * 64,
            "bytes": 10,
        })
    man_nfd_prefix["files"].sort(key=lambda e: e["logical_path"])
    with pytest.raises(Refused, match="collid"):
        wire.validate_manifest(man_nfd_prefix)

    # APFS case/NFD directory-prefix aliasing (`Sub/a.txt` vs `sub/b.txt`, `café/x` vs `cafe\u0301/y`) -> REFUSED
    for pair in (("Sub/a.txt", "sub/b.txt"), ("caf\u00e9/x.txt", "cafe\u0301/y.txt")):
        man_alias_dir = copy.deepcopy(gv["manifest_gen1"]["payload"])
        for p in pair:
            man_alias_dir["files"].append({
                "logical_path": p,
                "remote_path": p,
                "compression": "none",
                "compressed_sha256": "7" * 64,
                "compressed_bytes": 10,
                "sha256": "7" * 64,
                "bytes": 10,
            })
        man_alias_dir["files"].sort(key=lambda e: e["logical_path"])
        with pytest.raises(Refused, match="aliasing directory prefix"):
            wire.validate_manifest(man_alias_dir)

    # Lab file & index path collision -> REFUSED
    man5 = copy.deepcopy(gv["manifest_gen1"]["payload"])
    man5["labs"][0]["index_local_path"] = man5["labs"][0]["local_path"]
    man5["labs"][0]["index_remote_path"] = man5["labs"][0]["remote_path"]
    man5["labs"][0]["index_sha256"] = man5["labs"][0]["sha256"]
    man5["labs"][0]["index_bytes"] = man5["labs"][0]["bytes"]
    raw_man5 = wire.sign_envelope(man5, domain=wire.MANIFEST_DOMAIN, key_id=TEST_ACTIVE_KEY_ID, private_key=seed)
    with pytest.raises(Refused, match="duplicate lab sha256|duplicate or colliding"):
        wire.verify_manifest(raw_man5, pubkeys=pubkeys)

    # Unsorted assays, unsorted files, wrong remote_path, bytes=0, duplicate lab sha256 -> REFUSED
    man_unsorted_assays = copy.deepcopy(gv["manifest_gen1"]["payload"])
    man_unsorted_assays["assays"].reverse()
    with pytest.raises(Refused, match="unsorted assays"):
        wire.validate_manifest(man_unsorted_assays)

    man_unsorted_files = copy.deepcopy(gv["manifest_gen1"]["payload"])
    man_unsorted_files["files"].reverse()
    with pytest.raises(Refused, match="unsorted or incomplete files"):
        wire.validate_manifest(man_unsorted_files)

    man_bad_rpath = copy.deepcopy(gv["manifest_gen1"]["payload"])
    man_bad_rpath["files"][0]["remote_path"] = "renamed_report.txt"
    with pytest.raises(Refused, match="file compression pin mismatch"):
        wire.validate_manifest(man_bad_rpath)

    man_zero_bytes = copy.deepcopy(gv["manifest_gen1"]["payload"])
    man_zero_bytes["files"][0]["bytes"] = 0
    man_zero_bytes["files"][0]["compressed_bytes"] = 0
    with pytest.raises(Refused, match="invalid compressed_bytes|invalid bytes"):
        wire.validate_manifest(man_zero_bytes)

    man_dup_lab_sha = copy.deepcopy(gv["manifest_gen1"]["payload"])
    man_dup_lab_sha["labs"][1]["sha256"] = man_dup_lab_sha["labs"][0]["sha256"]
    man_dup_lab_sha["labs"][1]["remote_path"] = (
        f"labs/{man_dup_lab_sha['labs'][0]['sha256'][:16]}/reads.cram"
    )
    with pytest.raises(Refused, match="duplicate lab sha256"):
        wire.validate_manifest(man_dup_lab_sha)

    # Unsorted notices / withdrawn_generations -> REFUSED
    cur_unsorted_notices = copy.deepcopy(gv["current_gen1"]["payload"])
    cur_unsorted_notices["notices"] = [
        {"notice_id": "n-2", "severity": "info", "text": "b"},
        {"notice_id": "n-1", "severity": "info", "text": "a"},
    ]
    with pytest.raises(Refused, match="unsorted notices"):
        wire.validate_current(cur_unsorted_notices)

    # Noncanonical base64 padding / whitespace
    env = decode(gv["current_gen1"]["envelope_raw"].encode("utf-8"))
    env["payload_b64"] = base64.b64encode(b"{}").decode("ascii") + "\n"
    with pytest.raises(Refused, match="base64"):
        wire.verify_envelope(encode(env, wire=True), expected_domain=wire.CURRENT_DOMAIN, pubkeys=pubkeys)


# ---------------------------------------------------------------------------
# 3. CURRENT.json transition & monotonicity invariants
# ---------------------------------------------------------------------------

def test_current_transition_monotonicity_conflicts_and_rebinding() -> None:
    gv = _golden()
    pubkeys = {k: v["pubkey_hex"] for k, v in gv["keys"].items()}
    seed = bytes.fromhex(gv["keys"]["op-ed25519-2026-active"]["seed_hex"])

    cur1_raw = gv["current_gen1"]["envelope_raw"].encode("utf-8")
    _, cur1, _ = wire.verify_current(cur1_raw, pubkeys=pubkeys)
    cur2_raw = gv["current_withdrawn"]["envelope_raw"].encode("utf-8")
    _, cur2, _ = wire.verify_current(cur2_raw, pubkeys=pubkeys)

    # Idempotent replay of identical bytes passes
    wire.check_current_transition(cur1, cur1_raw, prior_current=cur1, prior_raw=cur1_raw)

    # Equal control_seq with differing raw bytes -> hard conflict REFUSED!
    conflict = copy.deepcopy(cur1)
    conflict["notices"] = [{"notice_id": "n-conflict", "severity": "info", "text": "tampered at seq 1"}]
    conflict_raw = wire.sign_envelope(conflict, domain=wire.CURRENT_DOMAIN, key_id=TEST_ACTIVE_KEY_ID, private_key=seed)
    with pytest.raises(Refused, match="conflict"):
        wire.check_current_transition(conflict, conflict_raw, prior_current=cur1, prior_raw=cur1_raw)

    # control_seq rollback -> REFUSED!
    with pytest.raises(Refused, match="rollback"):
        wire.check_current_transition(cur1, cur1_raw, prior_current=cur2, prior_raw=cur2_raw)

    # Resurrecting withdrawn generation at higher control_seq -> REFUSED!
    resurrect = copy.deepcopy(cur1)
    resurrect["control_seq"] = 3
    resurrect["minimum_generation"] = 1
    resurrect_raw = wire.sign_envelope(resurrect, domain=wire.CURRENT_DOMAIN, key_id=TEST_ACTIVE_KEY_ID, private_key=seed)
    with pytest.raises(Refused, match="minimum_generation|resurrected"):
        wire.check_current_transition(resurrect, resurrect_raw, prior_current=cur2, prior_raw=cur2_raw)

    # Rebinding generation 1 to a different manifest_sha256 at higher control_seq -> REFUSED!
    other_sha = "1" * 64
    rebind = copy.deepcopy(cur1)
    rebind["control_seq"] = 2
    rebind["active_manifest_sha256"] = other_sha
    rebind["manifest_prefix"] = f"g1-{other_sha[:12]}"
    rebind_raw = wire.sign_envelope(rebind, domain=wire.CURRENT_DOMAIN, key_id=TEST_ACTIVE_KEY_ID, private_key=seed)
    with pytest.raises(Refused, match="rebound"):
        wire.check_current_transition(rebind, rebind_raw, prior_current=cur1, prior_raw=cur1_raw)


# ---------------------------------------------------------------------------
# 4. canonical_table_digest & live DuckDB 2.0.1 verify_signed_database
# ---------------------------------------------------------------------------

def test_canonical_table_digest_rejects_nonfinite_and_bad_types() -> None:
    with pytest.raises(Refused, match="nonfinite"):
        wire.canonical_table_digest(["x"], [[float("nan")]])
    with pytest.raises(Refused, match="nonfinite"):
        wire.canonical_table_digest(["x"], [[float("inf")]])
    with pytest.raises(Refused, match="nonfinite"):
        wire.canonical_table_digest(["x"], [[Decimal("NaN")]])
    with pytest.raises(Refused, match="non-string dict key"):
        wire.canonical_table_digest(["x"], [[{1: "a"}]])
    with pytest.raises(Refused, match="unsupported cell type"):
        wire.canonical_table_digest(["x"], [[object()]])


def test_verify_signed_database_positive_and_all_tamper_controls(tmp_path: Path) -> None:
    pub = publish_generation(tmp_path / "remote", donor="tester", generation=1, compress_db=False)
    manifest = pub["manifest"]
    db_src = tmp_path / "remote" / "tester" / pub["manifest_prefix"] / "genome.duckdb"

    def _copy_db(name: str) -> Path:
        dst = tmp_path / f"{name}.duckdb"
        dst.write_bytes(db_src.read_bytes())
        return dst

    # Positive control: clean DB with all 7 CORE_SIGNED_VIEWS passes; unguarded direct open refuses!
    with duckdb.connect(
        str(db_src),
        read_only=True,
        config={"disabled_optimizers": "statistics_propagation,common_subplan"},
    ) as db:
        st, sv = wire.verify_signed_database(manifest, db)
        assert st == wire.REQUIRED_SIGNED_TABLES
        assert sv == wire.CORE_SIGNED_VIEWS

    # 0-row guarded view refusal when disabled_optimizers unset
    empty_db = tmp_path / "empty.duckdb"
    build_valid_duckdb(empty_db, claim_rows=[])
    with duckdb.connect(str(empty_db), read_only=True) as unguarded:
        for q in (
            "SELECT * FROM claims",
            "SELECT COUNT(*) FROM claims",
            "SELECT EXISTS (SELECT 1 FROM claims)",
        ):
            with pytest.raises(duckdb.InvalidInputException, match="REFUSED"):
                unguarded.execute(q).fetchall()
    with duckdb.connect(str(db_src), read_only=True) as unguarded_pop:
        for q in (
            "SELECT * FROM clinical_findings",
            "SELECT EXISTS (SELECT 1 FROM clinical_findings)",
        ):
            with pytest.raises(duckdb.InvalidInputException, match="REFUSED"):
                unguarded_pop.execute(q).fetchall()

    # Missing optimizer guard (strip one optimizer) -> REFUSED
    for opt in ("", "statistics_propagation", "common_subplan"):
        with (
            duckdb.connect(str(db_src), read_only=True, config={"disabled_optimizers": opt}) as db,
            pytest.raises(Refused, match="optimizer guard"),
        ):
            wire.verify_signed_database(manifest, db)

    # Non-main user schema -> REFUSED
    d = _copy_db("extra_schema")
    with duckdb.connect(str(d), config={"disabled_optimizers": "statistics_propagation,common_subplan"}) as db:
        db.execute("CREATE SCHEMA sneaky")
        with pytest.raises(Refused, match="unexpected schema"):
            wire.verify_signed_database(manifest, db)

    # Tampered signed row -> REFUSED
    d = _copy_db("tamper_row")
    with duckdb.connect(str(d), config={"disabled_optimizers": "statistics_propagation,common_subplan"}) as db:
        db.execute("UPDATE _internal_claims SET status = 'refused'")
        with pytest.raises(Refused, match="digest mismatch"):
            wire.verify_signed_database(manifest, db)

    # Unlisted base table with signed_claim row -> REFUSED
    d = _copy_db("unlisted_signed")
    with duckdb.connect(str(d), config={"disabled_optimizers": "statistics_propagation,common_subplan"}) as db:
        db.execute("CREATE TABLE sneaky_claims (id VARCHAR, evidence_tier VARCHAR)")
        db.execute("INSERT INTO sneaky_claims VALUES ('x', 'signed_claim')")
        with pytest.raises(Refused, match="unlisted signed table"):
            wire.verify_signed_database(manifest, db)

    # 0-row unlisted base table with DEFAULT 'signed_claim' -> REFUSED
    d = _copy_db("unlisted_signed_default")
    with duckdb.connect(str(d), config={"disabled_optimizers": "statistics_propagation,common_subplan"}) as db:
        db.execute("CREATE TABLE sneaky_empty (id VARCHAR, evidence_tier VARCHAR DEFAULT 'signed_claim')")
        with pytest.raises(Refused, match="unlisted signed table default"):
            wire.verify_signed_database(manifest, db)

    # Missing evidence_tier column on unsigned table -> REFUSED
    d = _copy_db("missing_tier")
    with duckdb.connect(str(d), config={"disabled_optimizers": "statistics_propagation,common_subplan"}) as db:
        db.execute("CREATE TABLE bare_table (id VARCHAR)")
        with pytest.raises(Refused, match="missing evidence_tier"):
            wire.verify_signed_database(manifest, db)

    # Signed table replaced by VIEW -> REFUSED
    d = _copy_db("table_as_view")
    with duckdb.connect(str(d), config={"disabled_optimizers": "statistics_propagation,common_subplan"}) as db:
        db.execute("DROP VIEW clinical_findings; DROP VIEW claims; DROP TABLE _internal_withdrawals")
        db.execute("CREATE VIEW _internal_withdrawals AS SELECT 'x' AS claim_id, false AS is_withdrawn, '' AS reason, 'signed_claim' AS evidence_tier")
        with pytest.raises(Refused, match="missing signed table|replaced by view"):
            wire.verify_signed_database(manifest, db)

    # Modified signed view DDL -> REFUSED
    d = _copy_db("modified_view")
    with duckdb.connect(str(d), config={"disabled_optimizers": "statistics_propagation,common_subplan"}) as db:
        db.execute(
            f"CREATE OR REPLACE VIEW clinical_findings AS {GUARD_CTE}"
            "SELECT c.claim_id, c.status, c.is_withdrawn, c.score, c.evidence_tier "
            "FROM main.claims AS c CROSS JOIN _guard"
        )
        with pytest.raises(Refused, match="DDL mismatch"):
            wire.verify_signed_database(manifest, db)

    # Partial manifest missing core signed views -> REFUSED when require_all_core_views=True!
    partial_db = tmp_path / "partial_core.duckdb"
    p_tables, p_views = build_valid_duckdb(partial_db, include_all_core_views=False)
    partial_manifest = copy.deepcopy(manifest)
    partial_manifest["manifest_signed_tables"] = p_tables
    partial_manifest["manifest_signed_views"] = p_views
    with duckdb.connect(
        str(partial_db),
        config={"disabled_optimizers": "statistics_propagation,common_subplan"},
    ) as db:
        with pytest.raises(Refused, match="missing required core views"):
            wire.verify_signed_database(partial_manifest, db)
        # With require_all_core_views=False it passes, until an unlisted core view is planted in DB!
        wire.verify_signed_database(partial_manifest, db, require_all_core_views=False)
        db.execute(
            f"CREATE VIEW personal_prs AS {GUARD_CTE}"
            "SELECT p.pgs_id, p.z_score FROM main._internal_prs AS p CROSS JOIN _guard"
        )
        with pytest.raises(Refused, match="unlisted core signed view"):
            wire.verify_signed_database(partial_manifest, db, require_all_core_views=False)

    # Positive control: hyphenated catalog name (`g1-abcdef123456.duckdb` quoted by DuckDB 2.0.1!) PASSES
    hyphen_db = tmp_path / "g1-abcdef123456.duckdb"
    hyphen_db.write_bytes(db_src.read_bytes())
    with duckdb.connect(
        str(hyphen_db),
        read_only=True,
        config={"disabled_optimizers": "statistics_propagation,common_subplan"},
    ) as db:
        st_h, sv_h = wire.verify_signed_database(manifest, db)
        assert st_h == wire.REQUIRED_SIGNED_TABLES and sv_h == wire.CORE_SIGNED_VIEWS

    # 0-row unlisted base table with DEFAULT ('signed_claim'::VARCHAR) or concat expression -> REFUSED
    d = _copy_db("unlisted_signed_cast_default")
    with duckdb.connect(str(d), config={"disabled_optimizers": "statistics_propagation,common_subplan"}) as db:
        db.execute("CREATE TABLE sneaky_cast (id VARCHAR, evidence_tier VARCHAR DEFAULT ('signed_claim'::VARCHAR))")
        with pytest.raises(Refused, match="unlisted signed table default"):
            wire.verify_signed_database(manifest, db)

    d = _copy_db("unlisted_signed_concat_default")
    with duckdb.connect(str(d), config={"disabled_optimizers": "statistics_propagation,common_subplan"}) as db:
        db.execute("CREATE TABLE sneaky_concat (id VARCHAR, evidence_tier VARCHAR DEFAULT ('sign' || 'ed_claim'))")
        with pytest.raises(Refused, match="unsupported non-literal evidence_tier default"):
            wire.verify_signed_database(manifest, db)

    # Mixed-case unlisted core signed view (`Personal_PRS`) -> REFUSED (case-insensitive check)
    partial_mixed = tmp_path / "unlisted_mixed_core_view.duckdb"
    pm_tables, pm_views = build_valid_duckdb(partial_mixed, include_all_core_views=False)
    pm_manifest = copy.deepcopy(manifest)
    pm_manifest["manifest_signed_tables"] = pm_tables
    pm_manifest["manifest_signed_views"] = pm_views
    with duckdb.connect(str(partial_mixed), config={"disabled_optimizers": "statistics_propagation,common_subplan"}) as db:
        db.execute(
            f'CREATE VIEW "Personal_PRS" AS {GUARD_CTE}'
            "SELECT p.pgs_id, p.z_score FROM main._internal_prs AS p CROSS JOIN _guard"
        )
        with pytest.raises(Refused, match="unlisted core signed view"):
            wire.verify_signed_database(pm_manifest, db, require_all_core_views=False)

    # D12 scratch-DB fallback: author-formatted guard_view_sql differs from DuckDB pretty-printer ->
    # passes WITH scratch_db, refuses WITHOUT scratch_db, and still refuses real semantic tamper WITH scratch_db!
    d12_manifest = copy.deepcopy(manifest)
    for v in d12_manifest["manifest_signed_views"]:
        if v["view"] == "claims":
            # Semantically identical SQL with extra parens/formatting that DuckDB normalizes when printing
            authored = wire.guard_view_sql(
                "claims",
                "SELECT c.claim_id, "
                "CASE WHEN ((w.claim_id IS NOT NULL) OR c.is_withdrawn) THEN 'refused' ELSE c.status END AS status, "
                "(c.is_withdrawn OR coalesce(w.is_withdrawn, false)) AS is_withdrawn, "
                "c.score, c.evidence_tier "
                "FROM main._internal_claims AS c "
                "LEFT JOIN main._internal_withdrawals AS w USING (claim_id) "
                "CROSS JOIN _guard",
            )
            norm = wire.normalize_view_sql(authored)
            v["normalized_sql"] = norm
            v["normalized_sql_sha256"] = sha(norm.encode("utf-8"))
    with (
        duckdb.connect(str(db_src), read_only=True, config={"disabled_optimizers": "statistics_propagation,common_subplan"}) as db,
        duckdb.connect(":memory:", config={"disabled_optimizers": wire.FAULTY_DUCKDB_OPTIMIZERS}) as scratch,
    ):
        with pytest.raises(Refused, match="DDL mismatch"):
            wire.verify_signed_database(d12_manifest, db, scratch_db=None)
        st_d12, sv_d12 = wire.verify_signed_database(d12_manifest, db, scratch_db=scratch)
        assert st_d12 == wire.REQUIRED_SIGNED_TABLES and sv_d12 == wire.CORE_SIGNED_VIEWS

    # Semantic tamper on clinical_findings STILL fails even with scratch_db!
    d_tamper = _copy_db("d12_semantic_tamper")
    with (
        duckdb.connect(str(d_tamper), config={"disabled_optimizers": "statistics_propagation,common_subplan"}) as db,
        duckdb.connect(":memory:", config={"disabled_optimizers": wire.FAULTY_DUCKDB_OPTIMIZERS}) as scratch,
    ):
        db.execute(
            f"CREATE OR REPLACE VIEW clinical_findings AS {GUARD_CTE}"
            "SELECT c.claim_id, c.status, c.is_withdrawn, c.score, c.evidence_tier "
            "FROM main.claims AS c CROSS JOIN _guard"
        )
        with pytest.raises(Refused, match="DDL mismatch"):
            wire.verify_signed_database(manifest, db, scratch_db=scratch)

    # _assay_roster pin parity & #29B hardening: mandatory when require_all_core_views=True,
    # refuses views, noncanonical casing, missing columns, NULL/non-string rows, and mismatched pins!
    d_roster = _copy_db("assay_roster_parity")
    with duckdb.connect(str(d_roster), config={"disabled_optimizers": "statistics_propagation,common_subplan"}) as db:
        wire.verify_signed_database(manifest, db)
        db.execute("UPDATE _assay_roster SET calls_sha256 = ?", ["f" * 64])
        with pytest.raises(Refused, match="_assay_roster"):
            wire.verify_signed_database(manifest, db)

    d_missing_roster = _copy_db("assay_roster_missing")
    with duckdb.connect(str(d_missing_roster), config={"disabled_optimizers": "statistics_propagation,common_subplan"}) as db:
        db.execute("DROP TABLE _assay_roster")
        with pytest.raises(Refused, match="missing required _assay_roster"):
            wire.verify_signed_database(manifest, db)
        wire.verify_signed_database(manifest, db, require_all_core_views=False)

    a0 = manifest["assays"][0]
    for label, ddl, match in (
        (
            "view",
            (
                f"CREATE VIEW _assay_roster AS SELECT '{a0['assay_id']}' AS assay_id, '{a0['platform']}' AS platform, "
                f"'{a0['calls_sha256']}' AS calls_sha256, 'provenance' AS evidence_tier"
            ),
            "_assay_roster cannot be a view",
        ),
        (
            "mixed_view",
            (
                f'CREATE VIEW "_ASSAY_ROSTER" AS SELECT \'{a0["assay_id"]}\' AS assay_id, \'{a0["platform"]}\' AS platform, '
                f"'{a0['calls_sha256']}' AS calls_sha256, 'provenance' AS evidence_tier"
            ),
            "_assay_roster cannot be a view",
        ),
        (
            "mixed_table",
            (
                'CREATE TABLE "_Assay_Roster" (assay_id VARCHAR, platform VARCHAR, calls_sha256 VARCHAR, evidence_tier VARCHAR); '
                f"INSERT INTO \"_Assay_Roster\" VALUES ('{a0['assay_id']}', '{a0['platform']}', '{a0['calls_sha256']}', 'provenance')"
            ),
            "noncanonical _assay_roster",
        ),
        (
            "missing_col",
            (
                "CREATE TABLE _assay_roster (assay_id VARCHAR, evidence_tier VARCHAR); "
                f"INSERT INTO _assay_roster VALUES ('{a0['assay_id']}', 'provenance')"
            ),
            "missing required columns",
        ),
        (
            "null_row",
            (
                "CREATE TABLE _assay_roster (assay_id VARCHAR, platform VARCHAR, calls_sha256 VARCHAR, evidence_tier VARCHAR); "
                f"INSERT INTO _assay_roster VALUES ('{a0['assay_id']}', '{a0['platform']}', '{a0['calls_sha256']}', 'provenance'), "
                f"(NULL, '{a0['platform']}', '{a0['calls_sha256']}', 'provenance')"
            ),
            "non-string or NULL",
        ),
        (
            "int_row",
            (
                "CREATE TABLE _assay_roster (assay_id INTEGER, platform VARCHAR, calls_sha256 VARCHAR, evidence_tier VARCHAR); "
                f"INSERT INTO _assay_roster VALUES (1, '{a0['platform']}', '{a0['calls_sha256']}', 'provenance')"
            ),
            "non-string or NULL",
        ),
    ):
        d_bad = _copy_db(f"assay_roster_{label}")
        with duckdb.connect(str(d_bad), config={"disabled_optimizers": "statistics_propagation,common_subplan"}) as db:
            db.execute("DROP TABLE _assay_roster")
            db.execute(ddl)
            with pytest.raises(Refused, match=match):
                wire.verify_signed_database(manifest, db)
            with pytest.raises(Refused, match=match):
                wire.verify_signed_database(manifest, db, require_all_core_views=False)

    # Rogue LEFT / RIGHT / FULL JOIN with _guard on preserved side -> REFUSED
    d = _copy_db("rogue_left_join_guard")
    with duckdb.connect(str(d), config={"disabled_optimizers": "statistics_propagation,common_subplan"}) as db:
        db.execute(
            f"CREATE VIEW rogue_left_guard AS {GUARD_CTE}"
            "SELECT coalesce(c.claim_id, 'forged') AS claim_id "
            "FROM _guard LEFT JOIN main._internal_claims AS c ON length(c.claim_id) = _guard._ok"
        )
        db.execute(
            f"CREATE VIEW rogue_full_guard AS {GUARD_CTE}"
            "SELECT coalesce(c.claim_id, 'forged') AS claim_id "
            "FROM main._internal_claims AS c FULL OUTER JOIN _guard ON length(c.claim_id) = _guard._ok"
        )
        cat = db.execute("SELECT current_database()").fetchone()[0]
        with pytest.raises(Refused, match="LEFT JOIN|RIGHT JOIN"):
            wire._verify_signed_view_plan(db, cat, "main", "rogue_left_guard", wire.REQUIRED_SIGNED_TABLES)
        with pytest.raises(Refused, match="FULL JOIN"):
            wire._verify_signed_view_plan(db, cat, "main", "rogue_full_guard", wire.REQUIRED_SIGNED_TABLES)

    # Rogue view scanning unsigned table / UNION literal / UNION FROM _guard -> REFUSED
    d = _copy_db("rogue_views")
    with duckdb.connect(str(d), config={"disabled_optimizers": "statistics_propagation,common_subplan"}) as db:
        db.execute(
            f"CREATE VIEW rogue_unsigned AS {GUARD_CTE}"
            "SELECT n.note_id FROM main.donor_notes AS n CROSS JOIN _guard"
        )
        db.execute(
            f"CREATE VIEW rogue_union_guard AS {GUARD_CTE}"
            "SELECT c.claim_id FROM main._internal_claims AS c CROSS JOIN _guard "
            "UNION ALL SELECT 'forged' FROM _guard"
        )
        db.execute(
            f"CREATE VIEW rogue_except_guard AS {GUARD_CTE}"
            "SELECT 'forged' AS claim_id FROM _guard "
            "EXCEPT SELECT c.claim_id FROM main._internal_claims AS c CROSS JOIN _guard"
        )
        db.execute(
            f"CREATE VIEW rogue_intersect_guard AS {GUARD_CTE}"
            "SELECT 'forged' AS claim_id FROM _guard "
            "INTERSECT SELECT c.claim_id FROM main._internal_claims AS c CROSS JOIN _guard"
        )
        cat = db.execute("SELECT current_database()").fetchone()[0]
        for bad in ("rogue_unsigned", "rogue_union_guard", "rogue_except_guard", "rogue_intersect_guard"):
            with pytest.raises(Refused):
                wire._verify_signed_view_plan(db, cat, "main", bad, wire.REQUIRED_SIGNED_TABLES)


# ---------------------------------------------------------------------------
# 5. report_items/v2, changes.json, and pure-stdlib storage isolation
# ---------------------------------------------------------------------------

def test_verify_report_items_rejects_legacy_extra_keys_and_empty_blocks() -> None:
    """D2: closed 4-key report-items/v2, non-empty paragraphs/items, zero legacy, no 'report' key."""
    layout = "a" * 64
    good = encode(
        {
            "schema_version": "report-items/v2",
            "assays": ["lr_1", "sr_1"],
            "layout_sha256": layout,
            "paragraphs": [{"section": "s1", "items": [{"kind": "finding", "gene": "BRCA1"}]}],
        },
        wire=True,
    )
    wire.verify_report_items(good, expected_assays=["sr_1", "lr_1"], expected_layout_sha256=layout)

    # Retired top-level 'report' key rejected
    with_report = encode(
        {
            "schema_version": "report-items/v2",
            "assays": ["sr_1"],
            "layout_sha256": layout,
            "paragraphs": [{"section": "s1", "items": [{"kind": "finding"}]}],
            "report": {"sections": []},
        },
        wire=True,
    )
    with pytest.raises(Refused, match="expected fields"):
        wire.verify_report_items(with_report, expected_assays=["sr_1"], expected_layout_sha256=layout)

    # Empty paragraphs or empty items rejected
    for bad_paragraphs in ([], [{"section": "s1", "items": []}]):
        raw_bad = encode(
            {
                "schema_version": "report-items/v2",
                "assays": ["sr_1"],
                "layout_sha256": layout,
                "paragraphs": bad_paragraphs,
            },
            wire=True,
        )
        with pytest.raises(Refused, match="paragraphs"):
            wire.verify_report_items(raw_bad, expected_assays=["sr_1"], expected_layout_sha256=layout)

    legacy = encode(
        {
            "schema_version": "report-items/v2",
            "assays": ["sr_1"],
            "layout_sha256": layout,
            "paragraphs": [{"section": "s1", "items": [{"nested": {"kind": "legacy"}}]}],
        },
        wire=True,
    )
    with pytest.raises(Refused, match="legacy"):
        wire.verify_report_items(legacy, expected_assays=["sr_1"], expected_layout_sha256=layout)


def test_d4_generation_scoped_notices_and_validate_current() -> None:
    """D4: target_generation scopes withdrawal notices so Gen k withdrawal never blocks replacement Gen k+1."""
    assert not wire.notice_blocks_generation({"severity": "info", "target_generation": 1}, 1)
    assert not wire.notice_blocks_generation({"severity": "warning", "target_generation": None}, 1)
    assert wire.notice_blocks_generation({"severity": "withdrawn"}, 1)
    assert wire.notice_blocks_generation({"severity": "withdrawn", "target_generation": None}, 2)
    assert wire.notice_blocks_generation({"severity": "withdrawn", "target_generation": 1}, 1)
    assert not wire.notice_blocks_generation({"severity": "withdrawn", "target_generation": 1}, 2)

    gv = _golden()
    # Unscoped withdrawn notice with active_generation=1 -> REFUSED by validate_current
    bad_unscoped = copy.deepcopy(gv["current_gen1"]["payload"])
    bad_unscoped["notices"] = [{"notice_id": "wd-all", "severity": "withdrawn", "text": "hold"}]
    with pytest.raises(Refused, match="blocks active_generation 1"):
        wire.validate_current(bad_unscoped)

    # Scoped withdrawn notice targeting gen 1 with active_generation=1 -> REFUSED
    bad_same = copy.deepcopy(gv["current_gen1"]["payload"])
    bad_same["notices"] = [{"notice_id": "wd-1", "severity": "withdrawn", "target_generation": 1, "text": "hold gen 1"}]
    with pytest.raises(Refused, match="blocks active_generation 1"):
        wire.validate_current(bad_same)

    # Scoped withdrawn notice targeting gen 1 with replacement active_generation=2 -> ACCEPTED!
    good_gen2 = copy.deepcopy(gv["current_gen1"]["payload"])
    new_sha = "9" * 64
    good_gen2["control_seq"] = 3
    good_gen2["active_generation"] = 2
    good_gen2["active_manifest_sha256"] = new_sha
    good_gen2["manifest_prefix"] = f"g2-{new_sha[:12]}"
    good_gen2["minimum_generation"] = 2
    good_gen2["withdrawn_generations"] = [{
        "generation": 1,
        "manifest_sha256": gv["current_gen1"]["payload"]["active_manifest_sha256"],
        "reason": "recalled",
        "withdrawn_at": "2026-12-29T13:00:00Z",
    }]
    good_gen2["notices"] = [{
        "notice_id": "wd-1",
        "severity": "withdrawn",
        "target_generation": 1,
        "text": "Generation 1 was recalled; generation 2 is active.",
    }]
    validated = wire.validate_current(good_gen2)
    assert validated["active_generation"] == 2
    assert not wire.has_blocking_withdrawn_notice(validated, 2)
    assert wire.has_blocking_withdrawn_notice(validated, 1)


def test_changes_v1_interval_matching() -> None:
    raw = build_changes_doc(
        donor_id="tester",
        prev_gen=1,
        prev_plan_sha="1" * 64,
        prev_db_sha="a" * 64,
        curr_gen=2,
        curr_plan_sha="2" * 64,
        curr_db_sha="b" * 64,
    )
    doc = decode_changes(raw)
    assert matches_interval(
        doc,
        previous_generation=1,
        previous_plan_sha256="1" * 64,
        previous_db_sha256="a" * 64,
        current_generation=2,
        current_plan_sha256="2" * 64,
        current_db_sha256="b" * 64,
    )
    assert not matches_interval(
        doc,
        previous_generation=1,
        previous_plan_sha256="1" * 64,
        previous_db_sha256="c" * 64,
        current_generation=2,
        current_plan_sha256="2" * 64,
        current_db_sha256="b" * 64,
    )


def test_storage_and_wire_modules_have_zero_heavy_imports() -> None:
    """`storage.py` and `wire.py` stay pure stdlib at import time (lazy cryptography, zero duckdb)."""
    code = (
        "import sys; import genome_sync.storage; import genome_sync.wire; "
        "assert 'duckdb' not in sys.modules and 'cryptography' not in sys.modules"
    )
    subprocess.run([sys.executable, "-c", code], check=True)


# ---------------------------------------------------------------------------
# 6. Audit BLOCK positive controls: B1, B5, B7, B8, B10
# ---------------------------------------------------------------------------

def test_b1_no_weak_builtin_keys_and_trivial_pubkey_rejected(tmp_path: Path, monkeypatch) -> None:
    """B1: PINNED_OPERATOR_KEYS ships empty (fails closed); trivial zero/one seeds rejected."""
    assert store.PINNED_OPERATOR_KEYS == {}
    monkeypatch.delenv(store.OPERATOR_KEYS_ENV, raising=False)
    monkeypatch.setenv("XDG_CONFIG_HOME", str(tmp_path / "empty-cfg"))
    with pytest.raises(Refused, match="no pinned operator keys configured"):
        store.resolve_pubkeys()

    # Exact public keys derived from 0x00*32 and 0x00*31+0x01 (old placeholder keys) MUST fail.
    for weak_hex in (
        "3b6a27bcceb6a42d62a3a8d02a6f0d73653215771de243a63ac048a18b59da29",
        "4cb5abf6ad79fbf5abbccafcc269d85cd2651ed4b885b5869f241aedf0a5ba29",
    ):
        with pytest.raises(Refused, match="weak trivial Ed25519"):
            wire.validate_ed25519_pubkey(weak_hex)

    # operator-keys.json in XDG_CONFIG_HOME resolves, with weak keys still refused.
    cfg_dir = tmp_path / "cfg" / "genome-sync"
    cfg_dir.mkdir(parents=True)
    key_file = cfg_dir / store.OPERATOR_KEYS_FILE
    key_file.write_bytes(encode(TEST_PUBKEYS, wire=True))
    monkeypatch.setenv("XDG_CONFIG_HOME", str(tmp_path / "cfg"))
    assert store.resolve_pubkeys() == TEST_PUBKEYS
    key_file.write_bytes(encode({"weak": "00" * 32}, wire=True))
    with pytest.raises(Refused):
        store.resolve_pubkeys()
    key_file.write_bytes(encode(TEST_PUBKEYS, wire=True))

    # R2 BLOCK 2: release wheel PINNED_OPERATOR_KEYS overrides stale enrolled operator-keys.json!
    newer_pins = {"op-ed25519-2027-new": TEST_PUBKEYS[TEST_ACTIVE_KEY_ID]}
    monkeypatch.setattr(store, "PINNED_OPERATOR_KEYS", newer_pins)
    assert store.resolve_pubkeys() == newer_pins


def test_the_package_builder_pins_valid_operator_keys(tmp_path: Path) -> None:
    """A release without pins could verify no delivery. The packaged module must load the pins it was given."""
    root = Path(__file__).resolve().parents[1]
    keys, weak = tmp_path / "keys.json", tmp_path / "weak.json"
    keys.write_text(json.dumps(TEST_PUBKEYS))
    weak.write_text(json.dumps({"weak": "00" * 32}))

    def python(*args, path=root / "src"):
        env = {**os.environ, "PYTHONPATH": str(path), "XDG_CONFIG_HOME": str(tmp_path / "none")}
        env.pop(store.OPERATOR_KEYS_ENV, None)
        return subprocess.run([sys.executable, *args], env=env, cwd=root, text=True, capture_output=True, check=False)

    builder = str(root / "scripts/build_package.py")
    release = ["--application", "A", "--installer", "I"] if sys.platform == "darwin" else ["--release"]
    refused = python(builder, *release)
    assert refused.returncode == 2 and ("require --pubkeys" in refused.stderr or "Requires Apple" in refused.stderr)
    if "Requires Apple" not in refused.stderr:
        bad = python(builder, "--pubkeys", str(weak))
        assert bad.returncode == 1 and "weak" in bad.stderr

    package = tmp_path / "site/genome_sync"
    shutil.copytree(root / "src/genome_sync", package, ignore=shutil.ignore_patterns("__pycache__"))
    code = "import json; from genome_sync import store; print(json.dumps(store.resolve_pubkeys(), sort_keys=True))"
    assert python("-c", code, path=tmp_path / "site").returncode != 0
    shutil.copy(keys, package / store.OPERATOR_KEYS_FILE)
    assert json.loads(python("-c", code, path=tmp_path / "site").stdout) == TEST_PUBKEYS


def test_b5_manifest_withdrawal_epoch_and_ledger_floor() -> None:
    """B5: withdrawal_epoch is monotonic and equal epoch must match applied_ledger_sha256."""
    floor = {
        "highest_withdrawal_epoch": 5,
        "highest_withdrawal_ledger_sha256": "a" * 64,
    }
    wire.check_manifest_withdrawal_floor({"withdrawal_epoch": 5, "applied_ledger_sha256": "a" * 64}, floor)
    wire.check_manifest_withdrawal_floor({"withdrawal_epoch": 6, "applied_ledger_sha256": "b" * 64}, floor)
    with pytest.raises(Refused, match="withdrawal_epoch rollback"):
        wire.check_manifest_withdrawal_floor({"withdrawal_epoch": 4, "applied_ledger_sha256": "b" * 64}, floor)
    with pytest.raises(Refused, match="applied_ledger_sha256 mismatch"):
        wire.check_manifest_withdrawal_floor({"withdrawal_epoch": 5, "applied_ledger_sha256": "b" * 64}, floor)


def test_b7_explain_plan_helper_cte_union_all_and_positional_single_joins(tmp_path: Path) -> None:
    """B7: helper CTE + UNION ALL dual _guard accepted; ungrounded POSITIONAL/SINGLE joins rejected."""
    db_src = tmp_path / "b7.duckdb"
    build_valid_duckdb(db_src)
    with duckdb.connect(
        str(db_src),
        config={"disabled_optimizers": "statistics_propagation,common_subplan"},
    ) as db:
        cat = db.execute("SELECT current_database()").fetchone()[0]
        # Helper materialized CTE grounded on signed table + CROSS JOIN _guard -> ACCEPTED
        db.execute(
            f"CREATE VIEW good_helper_cte AS {GUARD_CTE.rstrip()}, "
            "_filtered AS MATERIALIZED (SELECT claim_id, status FROM main._internal_claims WHERE status = 'value') "
            "SELECT f.claim_id, f.status FROM _filtered AS f CROSS JOIN _guard"
        )
        wire._verify_signed_view_plan(db, cat, "main", "good_helper_cte", wire.REQUIRED_SIGNED_TABLES)

        # UNION ALL scanning _guard twice (once per branch) -> ACCEPTED
        db.execute(
            f"CREATE VIEW good_union_all AS {GUARD_CTE}"
            "SELECT c.claim_id FROM main._internal_claims AS c CROSS JOIN _guard "
            "UNION ALL "
            "SELECT w.claim_id FROM main._internal_withdrawals AS w CROSS JOIN _guard"
        )
        wire._verify_signed_view_plan(db, cat, "main", "good_union_all", wire.REQUIRED_SIGNED_TABLES)

        # POSITIONAL JOIN with ungrounded side (donor_notes or _guard) -> REJECTED
        db.execute(
            f"CREATE VIEW bad_positional AS {GUARD_CTE}"
            "SELECT c.claim_id FROM main._internal_claims AS c POSITIONAL JOIN _guard"
        )
        with pytest.raises(Refused, match="POSITIONAL_JOIN"):
            wire._verify_signed_view_plan(db, cat, "main", "bad_positional", wire.REQUIRED_SIGNED_TABLES)

        # Correlated scalar subquery (SINGLE join) with ungrounded outer _guard -> REJECTED
        db.execute(
            f"CREATE VIEW bad_single AS {GUARD_CTE}"
            "SELECT (SELECT max(c.claim_id) FROM main._internal_claims AS c "
            "WHERE length(c.claim_id) = _guard._ok) AS cid FROM _guard"
        )
        with pytest.raises(Refused, match="SINGLE|LEFT"):
            wire._verify_signed_view_plan(db, cat, "main", "bad_single", wire.REQUIRED_SIGNED_TABLES)


def test_b8_b10_canonical_json_view_sql_and_aware_datetime_utc_parity() -> None:
    """B8 & B10: normalize_view_sql trims before semicolon; -0.0 -> 0.0; aware datetimes normalize to UTC."""
    assert wire.normalize_view_sql("SELECT 1 ;  ") == "SELECT 1"
    assert encode({"z": -0.0, "nested": [-0.0, {"k": -0.0}]}, wire=True) == b'{"nested":[0.0,{"k":0.0}],"z":0.0}'

    dt_utc = datetime(2026, 12, 29, 20, 30, 0, tzinfo=UTC)
    dt_pst = dt_utc.astimezone(timezone(timedelta(hours=-8)))
    assert wire.canonical_table_digest(["ts"], [(dt_utc,)]) == wire.canonical_table_digest(["ts"], [(dt_pst,)])
