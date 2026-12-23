"""Exercise the donor's paired projections against independently assembled claims."""

import json

import duckdb
import pytest

from genome_sync.joint_evidence import install_joint_views
from genome_sync.joint_replay import replay


def claim(db, arm, key, kind, payload, *, reason=None, inputs=(), blockers=(), withdrawn=False, caveat=None):
    db.execute(f"""
        INSERT INTO {arm}_answers.main.claims VALUES (?, ?, 1, ?, ?, ?, ?, ?, ?, ?, ?, ?)
    """, [key, kind, 'refused' if reason else 'value', reason, withdrawn, inputs, blockers,
          'source', arm + '/' + key, json.dumps(payload), caveat])


def scope(db, arm, parts, counts, *, gene="A", assay=None, **kwargs):
    key = f"scope_coverage/{gene}|cds_splice|{arm.upper()}"
    payload = dict(assay=assay or arm.upper(), intervals=parts, counts=counts)
    claim(db, arm, key, "scope_coverage", payload, **kwargs)
    return key


@pytest.fixture
def pair():
    with duckdb.connect(config={"threads": 1}) as db:
        for arm in ("sr", "hifi"):
            db.execute(f"""
                ATTACH ':memory:' AS {arm}_answers;
                CREATE TABLE {arm}_answers.main.claims (
                    claim_id VARCHAR PRIMARY KEY, rule_class VARCHAR, rule_version BIGINT,
                    status VARCHAR, reason VARCHAR, is_withdrawn BOOLEAN,
                    inputs VARCHAR[], refused_by VARCHAR[], evidence_kind VARCHAR, evidence_key VARCHAR,
                    payload_json VARCHAR, caveat VARCHAR
                )
            """)
        db.execute("""
            CREATE TEMP TABLE pair_identity AS SELECT 'same_donor' AS verdict;
            SET enable_external_access=false;
            SET lock_configuration=true
        """)
        yield db


def test_joint_coverage_preserves_independent_screen_limits_and_sources(pair):
    sr = scope(pair, "sr", [["chr1", 0, 3, "callable"], ["chr1", 3, 5, "uncovered"]], [5, 3, 0, 2])
    hf = scope(pair, "hifi", [["chr1", 0, 1, "blind"], ["chr1", 1, 5, "callable"]], [5, 4, 1, 0])
    claim(pair, "sr", "scope_coverage/A|cds_splice|ANY", "scope_coverage",
          dict(assay="SR", intervals=[["chr1", 0, 5, "blind"]], counts=[5, 0, 5, 0]))
    screen = "acmg/sf.all_plp/A"
    call = "site_call/chr1:2:T:C"
    missing = "annotation_missing/chr1:3:T:C"
    claim(pair, "sr", screen, "acmg.sf.all_plp", {"result": "not_met_where_checked"}, inputs=[sr, call])
    # Even a stale payload must never override a refusal.
    claim(pair, "hifi", screen, "acmg.sf.all_plp", {"result": "met"},
          reason="qualification_unresolved", blockers=[missing])
    install_joint_views(pair)
    assert pair.execute("""
        SELECT layer, gene, target, both_callable, sr_only, hifi_only, neither_callable,
               sr_blind, hifi_blind, coverage_reason, sr_scope_id, hifi_scope_id,
               sr_claim_id, sr_status, sr_result, sr_inputs, sr_evidence_kind, sr_evidence_key,
               hifi_claim_id, hifi_status, hifi_result, hifi_reason, hifi_refused_by
        FROM pair_screens
    """).fetchall() == [
        ("unsealed", "A", 5, 2, 1, 2, 0, 0, 1, None, sr, hf, screen, "value",
         "not_met_where_checked", [sr, call], "source", "sr/" + screen, screen,
         "refused", None, "qualification_unresolved", [missing])
    ]
    assert pair.execute("""
        SELECT start0, end0, sr_state, hifi_state FROM pair_scope_intervals ORDER BY start0
    """).fetchall() == [
        (0, 1, "callable", "blind"), (1, 3, "callable", "callable"), (3, 5, "uncovered", "callable")
    ]


def test_splice_gaps_and_overlapping_genes_are_independent(pair):
    for arm in ("sr", "hifi"):
        scope(pair, arm, [["chr1", 3, 4, "blind"], ["chr1", 6, 8, "uncovered"]], [3, 0, 1, 2])
        scope(pair, arm, [["chr1", 2, 7, "callable"]], [5, 5, 0, 0], gene="B")
    install_joint_views(pair)
    assert pair.execute("""
        SELECT gene, target, both_callable, neither_callable, sr_blind, hifi_blind
        FROM pair_screens ORDER BY gene
    """).fetchall() == [("A", 3, 0, 3, 1, 1), ("B", 5, 5, 0, 0, 0)]


@pytest.mark.parametrize("parts,counts,assay", [
    ([["chr1", 1, 6, "callable"]], [5, 5, 0, 0], "HIFI"),
    ([["chr2", 0, 5, "callable"]], [5, 5, 0, 0], "HIFI"),
    # A duplicate base and a missing base cancel out under a bare length check.
    ([["chr1", 0, 3, "callable"], ["chr1", 2, 4, "callable"]], [5, 5, 0, 0], "HIFI"),
    ([["chr1", 0, 5, "blind"]], [5, 5, 0, 0], "HIFI"),
    ([["chr1", 0, 5, "callable"]], [5, 5, 0, 0], "SR"),
    ([], [0, 0, 0, 0], "HIFI"),
])
def test_no_partial_join_of_different_or_invalid_targets(pair, parts, counts, assay):
    scope(pair, "sr", [["chr1", 0, 5, "callable"]], [5, 5, 0, 0])
    scope(pair, "hifi", parts, counts, assay=assay)
    install_joint_views(pair)
    assert pair.execute("FROM pair_scope_intervals").fetchall() == []
    assert pair.execute("SELECT target, sr_only, coverage_reason FROM pair_screens").fetchall() == [
        (None, None, "invalid_or_different_targets")
    ]


def test_scope_refusal_withdrawal_or_missing_keeps_the_gap_visible(pair):
    for gene in ("A", "B", "C"):
        scope(pair, "sr", [["chr1", 0, 5, "callable"]], [5, 5, 0, 0], gene=gene)
    scope(pair, "hifi", [["chr1", 0, 5, "callable"]], [5, 5, 0, 0], withdrawn=True)
    scope(pair, "hifi", [], [0, 0, 0, 0], gene="B", reason="absent_contig")
    claim(pair, "hifi", "acmg/sf.all_plp/A", "acmg.sf.all_plp", {"result": "met"}, withdrawn=True)
    install_joint_views(pair)
    assert pair.execute("FROM pair_scope_intervals").fetchall() == []
    assert pair.execute("""
        SELECT gene, target, hifi_result, hifi_scope_reason, coverage_reason FROM pair_screens ORDER BY gene
    """).fetchall() == [
        ("A", None, None, None, "withdrawn_scope"),
        ("B", None, None, "absent_contig", "unavailable_scope"),
        ("C", None, None, None, "missing_scope"),
    ]


def test_only_exact_live_alleles_have_comparable_doses(pair):
    key = "site_call/chr1:0:A:"
    for suffix, sr, hf in [("G", 1, 2), ("C", 0, 0), ("T", 2, None), ("AT", None, 1)]:
        if sr is not None:
            claim(pair, "sr", key + suffix, "site_call", sr)
        if hf is not None:
            claim(pair, "hifi", key + suffix, "site_call", hf)
    for arm in ("sr", "hifi"):
        claim(pair, arm, "site_call/chr1:5:C:G", "site_call", 1, withdrawn=arm == "sr")
        claim(pair, arm, "site_call/chr1:7:TG:T", "site_call", 1,
              reason="low_or_missing_gq" if arm == "hifi" else None)
    install_joint_views(pair)
    assert pair.execute("""
        SELECT allele_key, sr_copies, hifi_copies, dosage_disagrees FROM pair_site_calls ORDER BY allele_key
    """).fetchall() == [
        ("chr1:1:A:AT", None, 1, None),
        ("chr1:1:A:C", 0, 0, False),
        ("chr1:1:A:G", 1, 2, True),
        ("chr1:1:A:T", 2, None, None),
        ("chr1:6:C:G", None, 1, None),
        ("chr1:8:TG:T", 1, None, None),
    ]
    assert pair.execute("""
        SELECT layer, sr_claim_id, hifi_evidence_key, start0 FROM pair_site_calls WHERE dosage_disagrees
    """).fetchall() == [("unsealed", key + "G", "hifi/" + key + "G", 0)]


def test_agreeing_assays_keep_each_copy_count_warning(pair):
    key, warning = "site_call/chr17:21298878:C:A", "Copy count not settled."
    for arm in ("sr", "hifi"):
        claim(pair, arm, key, "site_call", 1, caveat=warning if arm == "hifi" else None)
    install_joint_views(pair)
    assert pair.execute("""
        SELECT sr_copies, sr_caveat, hifi_copies, hifi_caveat, dosage_disagrees FROM pair_site_calls
    """).fetchall() == [(1, None, 1, warning, False)]


@pytest.mark.parametrize("verdict", ["same_donor", "uncovered"])
def test_insufficient_identity_suppresses_all_three_projections(pair, verdict):
    for arm in ("sr", "hifi"):
        scope(pair, arm, [["chr1", 0, 5, "callable"]], [5, 5, 0, 0])
        claim(pair, arm, "site_call/chr1:0:A:G", "site_call", 1)
    views = ("pair_scope_intervals", "pair_screens", "pair_site_calls")
    pair.execute("UPDATE pair_identity SET verdict=?", [verdict])
    install_joint_views(pair)
    for view in views:
        assert bool(pair.execute(f"FROM {view}").fetchall()) is (verdict == "same_donor")


def complementary(db, arm, defect=None):
    mode = arm.upper()
    tables = ["k_cds_models", "k_screen_roster", "k_clinvar", "k_clinvar_reference", "k_clinvar_conditions"]
    if defect != "unbound":
        tables.append("k_allele_annotations")
    if defect == "missing_pin":
        tables.remove("k_screen_roster")
    catalog = {"table_checksums": [
        dict(relative_path=f"k/{table}.parquet",
             sha256="a" * 64 if defect == table or table == "k_allele_annotations" and arm == "hifi" else "b" * 64)
        for table in tables
    ]}
    release = {"rules": [
        dict(rule_id=rule, rule_class=rule.replace("/", "."), rule_version=1,
             rule_digest="e" * 64 if defect == rule else "c" * 64)
        for rule in ("acmg/sf.all_plp", "scope_coverage", "site_call")
    ]}
    ledger = dict(entries=[{"target": "old"}] if defect == "ledger" else [], corrections=[])
    db.execute(f"""
        CREATE TABLE {arm}_answers.main._internal_metadata AS
        SELECT ? AS rule_release, ? AS k_ref_release, ? AS journal
    """, [json.dumps(entry) for entry in (release, catalog, ledger)])
    db.execute(f"ALTER TABLE {arm}_answers.main.claims ADD COLUMN evidence_basis VARCHAR")
    chrom = "chrX" if defect == "sex" else "chr1"
    if arm == "sr":
        parts, counts = [[chrom, 1, 5, "callable"], [chrom, 5, 6, "blind"]], [5, 4, 1, 0]
    else:
        end = 6 if defect != "gap" else 5
        parts = [[chrom, 1, 2, "uncovered"], [chrom, 2, end, "callable"]]
        if defect == "gap":
            parts.append([chrom, 5, 6, "uncovered"])
        counts = [5, end - 2, 0, 7 - end]
    scope_id = f"scope_coverage/A|cds_splice|{mode}"
    site_id = f"site_call/{chrom}:3:G:A"
    screen = dict(result="not_met_where_checked", sex_karyotype=dict(resolved_binary_karyotype=None))
    if defect != "no_proof":
        screen["coverage_witness"] = {"witness": "e" * 64, "malformed": "z" * 64}.get(defect, "f" * 64)
    inputs = ([] if defect == "scope" else [scope_id]) + ([] if defect == "parent" else [site_id])
    for key, kind, value, evidence, basis, withdrawn, links in (
        (scope_id, "scope_coverage", dict(assay=mode, intervals=parts, counts=counts, complete=False),
         "native_observations", "derived", False, []),
        (site_id, "site_call", 2 if defect == "dose" else 1, "native_observations",
         "evidence_backed_unmeasured", defect == "withdrawn_parent", []),
        ("acmg/sf.all_plp/A", "acmg.sf.all_plp", screen, "acmg_snapshot",
         "measured" if defect == "plan" else "evidence_backed_unmeasured", defect == "withdrawn", inputs),
    ):
        if defect == "missing" and kind == "site_call":
            continue
        db.execute(f"""
            INSERT INTO {arm}_answers.main.claims VALUES (?, ?, 1, 'value', NULL, ?, ?, [], ?, ?, ?, NULL, ?)
        """, [key, kind, withdrawn, links, evidence, arm + "/" + key, json.dumps(value), basis])


@pytest.mark.parametrize("defect,reason", [
    (None, None),
    ("no_proof", "missing_coverage_witness"),
    ("malformed", "missing_coverage_witness"),
    ("witness", "different_witnesses"),
    ("gap", "incomplete_union"),
    ("withdrawn", "withdrawn_screen"),
    ("ledger", "withdrawal_history"),
    ("withdrawn_parent", "missing_or_invalid_input"),
    ("scope", "missing_or_invalid_input"),
    ("missing", "missing_or_invalid_input"),
    ("parent", "different_parent_doses"),
    ("dose", "different_parent_doses"),
    ("plan", "incompatible_evidence_basis"),
    ("unbound", "unbound_knowledge"),
    ("missing_pin", "incomplete_knowledge"),
    ("k_clinvar", "different_knowledge"),
    ("k_cds_models", "different_knowledge"),
    ("acmg/sf.all_plp", "different_rules"),
    ("scope_coverage", "different_rules"),
    ("site_call", "different_rules"),
    ("sex", "unresolved_ploidy"),
])
def test_only_coverage_can_be_completed(pair, defect, reason):
    complementary(pair, "sr", defect if defect in ("sex", "no_proof") else None)
    complementary(pair, "hifi", defect)
    install_joint_views(pair)
    result = "not_met" if reason is None else None
    assert pair.execute("""
        SELECT layer, joint_accuracy, sr_result, hifi_result, joint_result, joint_reason FROM pair_screens
    """).fetchall() == [("unsealed", "unmeasured", "not_met_where_checked",
                         None if defect == "withdrawn" else "not_met_where_checked", result, reason)]


@pytest.mark.parametrize("defect,reason", [("gap", "incomplete_union"), ("witness", "different_witnesses")])
def test_replay_uses_the_source_intervals_and_witness_even_if_sql_misses_a_gap(pair, defect, reason):
    complementary(pair, "sr")
    complementary(pair, "hifi", defect)
    install_joint_views(pair)
    pair.execute("""
        UPDATE pair_screens SET joint_reason=NULL, neither_callable=0, hifi_coverage_witness=sr_coverage_witness
    """)
    replay(pair)
    assert pair.execute("SELECT joint_result, joint_reason FROM pair_screens").fetchall() == [(None, reason)]
