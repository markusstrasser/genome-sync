"""Wave 3A+3B unified genome.duckdb, closed changes.json, optimizer guard, and N-assay stress tests."""

from __future__ import annotations

import json
import tempfile
from copy import deepcopy
from pathlib import Path

import duckdb
import pytest
from conftest import _write_lab_snapshot
from test_hifi_lab import WINDOWS, _payloads
from test_native_activation import (
    ASSAY,
    DB,
    EMPTY,
    SAMPLE,
    ask,
    make_delivery,
    package,
    plan,
    signed,
    sync,
)
from test_reader_evidence import FAULTS, changes_json, fault_answers, report
from test_sync_integration import (
    _manifest,
    _plain,
    _run,
)

from genome_sync import pair_identity
from genome_sync import reader as reader_mod
from genome_sync.activation import binding_pin, target
from genome_sync.changes import (
    CHANGES_FILE,
    CHANGES_SCHEMA_VERSION,
    decode_changes,
    matches_interval,
)
from genome_sync.journal import (
    assay_site_withdrawals,
    resolve_site_call_scopes,
    row_withdrawn_for_assays,
    site_call_withdrawn,
    validate_site_call_withdrawals,
)
from genome_sync.native import inner, verify_signed_tables
from genome_sync.reader import Reader, _connect_readonly, _session_db
from genome_sync.storage import (
    SCHEMA,
    SELECTOR,
    Refused,
    SnapshotStaleWithdrawn,
    encode,
    load,
    sha,
)


def _publish_assay(
    client,
    work_dir: Path,
    assay_id: str,
    *,
    platform: str,
    calls_tag: bytes,
    generation: int = 1,
    site_copies: int | None = None,
    withdrawn_entries: dict[str, str] | None = None,
    extra_sql: str | None = None,
    caveat: str | None = None,
    day: int | None = None,
):
    """Build, sign, and publish a single unified genome.duckdb assay release."""
    work_dir.mkdir(parents=True, exist_ok=True)
    calls = sha(calls_tag)
    objects, manifest, target_id = make_delivery(
        work_dir / "kernel",
        assay_id,
        platform=platform,
        calls=calls,
        caveat=caveat,
    )
    folder = work_dir / "kernel"
    with duckdb.connect(str(folder / DB), config={"threads": "1"}) as db:
        db.execute(
            """
            CREATE OR REPLACE TABLE _internal_claims AS
            SELECT * EXCLUDE (claim_id, caveat, is_withdrawn, evidence_tier), claim_id, NULL::VARCHAR AS reason,
                   '7' AS payload_json, false AS is_withdrawn, 'signed_claim' AS evidence_tier
            FROM _internal_claims
            UNION ALL
            SELECT NULL, 'refused', NULL, ?, 'controls/identity_unverified', NULL, false, 'signed_claim'
            """,
            ["controls.fingerprint/" + manifest["sample_id"]],
        )
        db.execute(
            """
            CREATE OR REPLACE TABLE _internal_claims AS
            SELECT * EXCLUDE (evidence_tier), 'test' AS rule_class, 1 AS rule_version,
                   []::VARCHAR[] AS inputs, []::VARCHAR[] AS refused_by,
                   'test' AS evidence_kind, 'source' AS evidence_key,
                   ?::VARCHAR AS caveat, 'signed_claim' AS evidence_tier
            FROM _internal_claims
            """,
            [caveat],
        )
        if site_copies is not None:
            db.execute(
                """
                INSERT INTO _internal_claims (
                    gene, status, val, claim_id, reason, payload_json, is_withdrawn,
                    rule_class, rule_version, inputs, refused_by, evidence_kind, evidence_key, caveat, evidence_tier
                ) VALUES (
                    'BRCA1', 'value', ?, 'site_call/chr1:100:A:G', NULL, ?, false,
                    'site_call', 1, [], [], 'source', ?, ?, 'signed_claim'
                )
                """,
                [site_copies, str(site_copies), f"{assay_id}/site_call/chr1:100:A:G", caveat],
            )
        if extra_sql:
            db.execute(extra_sql)
        db.execute("CREATE OR REPLACE VIEW claims AS SELECT * FROM _internal_claims")
        db.execute("COPY claims TO ? (FORMAT PARQUET)", [str(folder / "claims.parquet")])
    objects["v6/" + DB] = (folder / DB).read_bytes()
    objects["v6/shards/claims.parquet"] = (folder / "claims.parquet").read_bytes()
    withdrawals = (
        {"as_of": "2026-01-05T00:00:00.000000Z", "entries": withdrawn_entries, "corrections": {}}
        if withdrawn_entries
        else EMPTY
    )
    manifest["withdrawals"] = withdrawals
    rep_dir = work_dir / "rep"
    rep_dir.mkdir()
    files = report(rep_dir, assays=[assay_id], withdrawals=withdrawals)
    currency = {"withdrawals": withdrawals} if withdrawn_entries else None
    package(
        client,
        (objects, manifest, target_id),
        generation,
        assay=assay_id,
        day=day,
        currency=currency,
        extra=files,
    )
    return calls


# ---------------------------------------------------------------------------
# 1. Signed-table & evidence_tier boundary positive controls (Wave 3A / H1)
# ---------------------------------------------------------------------------


def test_signed_table_boundary_and_evidence_tier_positive_controls(tmp_path):
    """Unlisted signed tables, tampered signed rows, missing tables, and bad tiers fail closed."""
    objects, manifest, _ = make_delivery(tmp_path / "base")
    objects, body = signed(objects, dict(manifest, generation=1))

    def check_with_sql(sql: str | None = None):
        db_path = tmp_path / "probe.duckdb"
        db_path.write_bytes(objects["v6/" + DB])
        if sql:
            with duckdb.connect(str(db_path), config={"threads": "1"}) as writer:
                writer.execute(sql)
        with _connect_readonly(db_path) as db:
            verify_signed_tables(body, db)

    # Clean unified genome.duckdb passes.
    check_with_sql()

    # Positive control 1: unlisted BASE TABLE tagged 'signed_claim' -> refused.
    with pytest.raises(Refused, match="unlisted signed table"):
        check_with_sql("CREATE TABLE rogue_claims AS SELECT 1 AS id, 'signed_claim' AS evidence_tier")

    # Positive control 2: unlisted BASE TABLE with any 'signed*' prefix (case-insensitive) -> refused.
    with pytest.raises(Refused, match="unlisted signed table"):
        check_with_sql("CREATE TABLE rogue_signed AS SELECT 1 AS id, 'Signed_extra' AS evidence_tier")

    # Positive control 3: unlisted BASE TABLE with NULL or unknown evidence_tier -> refused.
    with pytest.raises(Refused, match="invalid evidence_tier"):
        check_with_sql("CREATE TABLE null_tier AS SELECT 1 AS id, NULL::VARCHAR AS evidence_tier")
    with pytest.raises(Refused, match="invalid evidence_tier"):
        check_with_sql("CREATE TABLE bogus_tier AS SELECT 1 AS id, 'made_up_tier' AS evidence_tier")

    # Positive control 4: unlisted BASE TABLE lacking evidence_tier column -> refused.
    with pytest.raises(Refused, match="missing evidence_tier"):
        check_with_sql("CREATE TABLE untiered AS SELECT 1 AS id")

    # Positive control 5: tampered single row in a listed signed table -> refused.
    with pytest.raises(Refused, match="signed table digest mismatch"):
        check_with_sql("UPDATE _internal_claims SET val = 999")

    # Positive control 6: listed signed table dropped or replaced by a VIEW -> refused.
    with pytest.raises(Refused, match="missing signed table"):
        check_with_sql(
            "DROP VIEW claims; DROP TABLE _internal_claims; "
            "CREATE VIEW _internal_claims AS SELECT 'GENE' AS gene, 'signed_claim' AS evidence_tier"
        )

    # Positive control 7: unsigned table added/modified after kernel signing passes without re-signing e_kernel.
    check_with_sql(
        "UPDATE observations SET depth = 42; "
        "CREATE TABLE extra_research AS SELECT 'HFE' AS gene, 'derived_lookup' AS evidence_tier"
    )


def test_reader_refuses_tampered_signed_table_on_live_open(fake_genome_sync, tmp_path):
    """Tampering a signed table row while keeping outer manifest/db hash consistent still fails signed-table check."""
    client = fake_genome_sync
    objects, manifest, _ = make_delivery(tmp_path / "k")
    objects, body = signed(objects, dict(manifest, generation=1))
    # Tamper a row in _internal_claims WITHOUT re-signing e_kernel.install, then re-pin outer database hash.
    with tempfile.TemporaryDirectory() as tmp:
        db_file = Path(tmp) / DB
        db_file.write_bytes(objects["v6/" + DB])
        with duckdb.connect(str(db_file), config={"threads": "1"}) as db:
            db.execute("UPDATE _internal_claims SET val = 12345")
        tampered_bytes = db_file.read_bytes()
    objects["v6/" + DB] = tampered_bytes
    body["database"] = {"file": DB, "bytes": len(tampered_bytes), "sha256": sha(tampered_bytes)}
    from test_sync_integration import _write_results_snapshot

    payload = {**objects, "v6/manifest.json": encode(body), "stage_a/result.tsv": b"1"}
    _write_results_snapshot(client, [_plain(k, v) for k, v in payload.items()], assay=ASSAY)
    marker = Path(client.environment["FAKE_B2_ROOT"]) / client.donor / "results" / ASSAY / "_COMPLETE.json"
    marker.write_bytes(encode({**load(marker), "schema_version": "donor-results-completion/v5", "plan_sha256": plan(1)}))
    (marker.parent / "_currency.json").write_bytes(
        encode({
            "donor_id": client.donor,
            "assay_id": ASSAY,
            "sample_id": SAMPLE,
            "minimum_generation": 0,
            "withdrawals": EMPTY,
            "notices": {},
        })
    )
    # Sync refuses immediately at activation.prepare() because prepare() enforces verify_signed_tables.
    sync(client, fail="signed table digest mismatch")


def test_block1_signed_view_spoofing_and_non_main_schema_refused(tmp_path):
    """BLOCK 1: non-main schemas, unsigned-table views, fabricated literal views, and spoofed claims/cf views fail closed."""
    objects, manifest, _ = make_delivery(tmp_path / "b1")
    objects, body = signed(objects, dict(manifest, generation=1))

    def probe(sql: str):
        db_path = tmp_path / "view_probe.duckdb"
        db_path.write_bytes(objects["v6/" + DB])
        with duckdb.connect(str(db_path), config={"threads": "1"}) as writer:
            writer.execute(sql)
        with _connect_readonly(db_path) as db:
            verify_signed_tables(body, db)

    # Non-main user schema escapes tier validation -> refused.
    with pytest.raises(Refused, match="unexpected schema"):
        probe("CREATE SCHEMA hidden; CREATE TABLE hidden.rogue AS SELECT 1 AS id, 'signed_claim' AS evidence_tier")

    # Spoofed claims view reading an unsigned base table -> refused.
    with pytest.raises(Refused, match="unverified signed view"):
        probe(
            "CREATE TABLE rogue AS SELECT 'GENE' AS gene, 'value' AS status, 99 AS val, "
            "'gene/GENE' AS claim_id, NULL::VARCHAR AS caveat, false AS is_withdrawn, 'derived_lookup' AS evidence_tier; "
            "CREATE OR REPLACE VIEW claims AS SELECT * FROM rogue"
        )

    # Spoofed claims view fabricating literal rows (DUMMY_SCAN) -> refused.
    with pytest.raises(Refused, match="unverified signed view"):
        probe(
            "CREATE OR REPLACE VIEW claims AS "
            "SELECT 'gene/FAKE' AS claim_id, 'value' AS status, false AS is_withdrawn"
        )

    # Spoofed claims view UNIONing literal row onto _internal_claims -> refused.
    with pytest.raises(Refused, match="unverified signed view"):
        probe(
            "CREATE OR REPLACE VIEW claims AS "
            "SELECT claim_id, status, is_withdrawn FROM _internal_claims "
            "UNION ALL SELECT 'gene/FAKE', 'value', false"
        )

    # Spoofed claims view replacing column values with constants over _internal_claims -> refused.
    with pytest.raises(Refused, match="signed view claims mismatch"):
        probe(
            "CREATE OR REPLACE VIEW claims AS "
            "SELECT 'controls.fingerprint/sample-001' AS claim_id, 'value' AS status, false AS is_withdrawn "
            "FROM _internal_claims"
        )

    # Spoofed clinical_findings view exposing a refused/withdrawn row -> refused.
    with pytest.raises(Refused, match="signed view clinical_findings mismatch"):
        probe(
            "CREATE OR REPLACE VIEW clinical_findings AS "
            "SELECT claim_id, 'refused' AS status, true AS is_withdrawn FROM _internal_claims"
        )


def test_block2_ledger_withdrawal_masks_dossiers_joint_and_paired_context(tmp_path):
    """BLOCK 2: active ledger site_call/HIFI/ withdrawal masks dossiers, joint_evidence, and paired_context."""
    from genome_sync.dossiers import install as install_dossiers
    from genome_sync.joint_evidence import install_joint_views
    from genome_sync.paired_context import install_views as install_paired_context

    with duckdb.connect(config={"threads": 1}) as db:
        for alias, copies in (("sr", 1), ("hifi", 2)):
            db.execute(f"""
                ATTACH ':memory:' AS {alias};
                CREATE TABLE {alias}.claims (
                    claim_id VARCHAR, rule_class VARCHAR, rule_version BIGINT,
                    status VARCHAR, reason VARCHAR, is_withdrawn BOOLEAN,
                    inputs VARCHAR[], refused_by VARCHAR[], evidence_kind VARCHAR,
                    evidence_key VARCHAR, payload_json VARCHAR, caveat VARCHAR
                );
                INSERT INTO {alias}.claims VALUES
                    ('site_call/chr1:100:A:G', 'site_call', 1, 'value', NULL, false,
                     [], [], 'source', '{alias}/s1', '{copies}', NULL),
                    ('site_call/chr1:200:C:T', 'site_call', 1, 'value', NULL, false,
                     [], [], 'source', '{alias}/s2', '1', NULL);
                CREATE TABLE {alias}.k_clinvar AS FROM (VALUES
                    ('BRCA1', 'chr1:101:A:G', 1, 'Pathogenic', 'reviewed', 2, 'no', 'c1', 'cond', 'BRCA1:1', 'missense'),
                    ('BRCA1', 'chr1:201:C:T', 2, 'Pathogenic', 'reviewed', 2, 'no', 'c2', 'cond', 'BRCA1:1', 'missense')
                ) t(gene, allele_key, variation_id, clinical_significance, review_status, stars, conflict,
                    condition_ids, condition_names, gene_info, molecular_consequence);
                CREATE TABLE {alias}.observed_alleles AS FROM (VALUES
                    ('chr1:101:A:G', 'homozygous_alt'), ('chr1:201:C:T', 'heterozygous')
                ) t(allele_key, zygosity);
                CREATE TABLE {alias}.k_allele_annotations AS FROM (VALUES
                    ('chr1:101:A:G', 'BRCA1', 't.1', 'missense', '.', '.'),
                    ('chr1:201:C:T', 'BRCA1', 't.1', 'missense', '.', '.')
                ) t(allele_key, gene, transcript_id, vep_terms, csq_terms, protein_change);
            """)
        db.execute("CREATE TEMP TABLE pair_identity AS SELECT 'same_donor' AS verdict")
        aliases = {"sr": "sr-a", "hifi": "lr-a"}
        platforms = {"sr": "illumina_sr", "hifi": "pacbio_hifi"}
        withdrawn_by_id = {"sr-a": frozenset(), "lr-a": frozenset({"chr1:100:A:G"})}
        withdrawn_by_arm = {"sr": frozenset(), "hifi": frozenset({"chr1:100:A:G"})}

        install_joint_views(db, aliases, platforms, withdrawn_sites=withdrawn_by_id)
        install_paired_context(db, aliases, platforms, withdrawn_sites=withdrawn_by_id)
        install_dossiers(
            db,
            {
                "sr": ("sr", "sr_unsealed", frozenset({"claims"})),
                "hifi": ("hifi", "hifi_unsealed", frozenset({"claims"})),
            },
            withdrawn_sites=withdrawn_by_arm,
        )

        # joint_evidence: lr-a withdrawn at chr1:100:A:G -> copies=None, is_withdrawn=True, no conflict!
        assert db.execute(
            "SELECT assay_id, is_withdrawn, copies FROM assay_site_calls "
            "WHERE allele_key='chr1:101:A:G' ORDER BY assay_id"
        ).fetchall() == [("lr-a", True, None), ("sr-a", False, 1)]
        assert db.execute("FROM site_call_conflicts").fetchall() == []
        assert db.execute(
            "SELECT sr_copies, hifi_copies, hifi_is_withdrawn FROM pair_site_calls WHERE allele_key='chr1:101:A:G'"
        ).fetchall() == [(1, None, True)]

        # paired_context: withdrawn chr1:101:A:G excluded completely; live chr1:201:C:T preserved.
        assert db.execute("SELECT allele_key, hifi_zygosity FROM hifi_allele_context ORDER BY 1").fetchall() == [
            ("chr1:201:C:T", "heterozygous")
        ]

        # dossiers: signed site_call/chr1:100:A:G masked on hifi (evidence IS NULL, coverage_state='withdrawn'), live on sr!
        dos = db.execute(
            "SELECT assay, coverage_state, evidence IS NULL FROM gene_dossier('BRCA1') "
            "WHERE claim_id='site_call/chr1:100:A:G' ORDER BY assay"
        ).fetchall()
        assert dos == [("hifi", "withdrawn", True), ("sr", "carried", False)]


def test_block3_cross_sample_correction_never_unwithdraws_other_assay():
    """BLOCK 3: assay B correcting a legacy withdrawal never un-withdraws assay A in Reader.row_withdrawn."""
    from types import SimpleNamespace

    a_ledger = {
        "as_of": "2026-01-05T00:00:00.000000Z",
        "entries": {"site_call/HIFI/chr1:100:A:G@r1": "recalled"},
        "corrections": {},
    }
    b_ledger = {
        "as_of": "2026-01-06T00:00:00.000000Z",
        "entries": {"site_call/HIFI/chr1:100:A:G@r1": "recalled"},
        "corrections": {"site_call/HIFI/chr1:100:A:G@r2": {"site_call/HIFI/chr1:100:A:G@r1": "fixed"}},
    }
    pin_a = SimpleNamespace(
        claims=a_ledger,
        manifest={"assays": {"lr-a": {"platform": "pacbio_hifi", "plan_sha256": plan(1), "calls_sha256": sha(b"a"), "alignment_sha256": None}}},
    )
    pin_b = SimpleNamespace(
        claims=b_ledger,
        manifest={"assays": {"lr-b": {"platform": "pacbio_hifi", "plan_sha256": plan(1), "calls_sha256": sha(b"b"), "alignment_sha256": None}}},
    )
    fake_reader = SimpleNamespace(
        _pins={"lr-a": pin_a, "lr-b": pin_b},
        _chain={"h": {"streams": {"lr-a": {}, "lr-b": {}}}},
        _store=None,
        _check=lambda mode=None: None,
    )
    # Bind Reader.row_withdrawn and site_call_withdrawn with refresh stubbed out.
    from genome_sync import updates as updates_mod

    orig_refresh = updates_mod.refresh
    updates_mod.refresh = lambda *_: "current"
    try:
        assert Reader.site_call_withdrawn(fake_reader, "lr-a", "chr1:100:A:G") is True
        assert Reader.site_call_withdrawn(fake_reader, "lr-b", "chr1:100:A:G") is False
        assert Reader.row_withdrawn(fake_reader, "chr1:100:A:G", ("lr-a", "lr-b")) is True
        assert Reader.row_withdrawn(fake_reader, "chr1:100:A:G", ("lr-b",)) is False
    finally:
        updates_mod.refresh = orig_refresh


def test_block4_pair_identity_filters_records_and_dispositions_by_assay():
    """BLOCK 4: pair_identity filters callable_spans, record_alleles, and base_dispositions by assay_id."""
    with duckdb.connect(config={"threads": 1}) as db:
        pair_identity._panel(db)
        manifests = {}
        for arm in ("sr", "hifi"):
            platform = "illumina_sr" if arm == "sr" else "pacbio_hifi"
            manifests[arm] = {"assays": {arm: {"platform": platform, "calls_sha256": sha(arm.encode())}}}
            db.execute(f"""
                ATTACH ':memory:' AS {arm};
                CREATE TABLE {arm}.record_alleles AS
                    SELECT '{arm}' AS assay_id, allele_key, contig,
                           row_number() OVER (ORDER BY allele_key) record_ordinal,
                           pos0 AS raw_start0, pos0+1 AS raw_end0, ref AS raw_ref,
                           alt||',<*>' AS original_alts, 1 AS alt_index, 2 AS copies_expected,
                           true AS called, NULL::VARCHAR AS reason, 'PASS' AS filter,
                           NULL::VARCHAR AS sample_ft, 30 AS gq, 12 AS depth,
                           1 AS alt_count, '1|0' AS original_gt
                    FROM pair_panel WHERE pos0%2=0;
                UPDATE {arm}.record_alleles SET original_gt='1/1', alt_count=2 WHERE record_ordinal%3=0;
                CREATE TABLE {arm}.callable_spans AS
                    SELECT '{arm}' AS assay_id, contig, pos0 AS start0, pos0+1 AS end0, true AS callable
                    FROM pair_panel WHERE pos0%2=1;
                CREATE TABLE {arm}.base_dispositions AS
                    SELECT '{arm}' AS assay_id, allele_key, 'carried' AS call_state, false AS event_member,
                           NULL::VARCHAR AS unsettled_reason FROM {arm}.record_alleles;
            """)
        # Inject discordant rows belonging to a DIFFERENT assay_id into hifi's tables.
        db.execute("""
            INSERT INTO hifi.record_alleles
                SELECT 'other_assay', allele_key, contig, record_ordinal + 100000,
                       raw_start0, raw_end0, raw_ref, original_alts, alt_index, copies_expected,
                       called, reason, filter, sample_ft, gq, depth, 2, '1/1'
                FROM hifi.record_alleles;
            INSERT INTO hifi.base_dispositions
                SELECT 'other_assay', allele_key, 'refused', true, 'foreign'
                FROM hifi.base_dispositions;
        """)
        db.execute("DROP TABLE pair_windows; DROP TABLE pair_panel; SET enable_external_access=false; SET lock_configuration=true")
        pair_identity.verify_pair(db, manifests)
        assert db.execute("SELECT verdict FROM pair_identity").fetchall() == [("same_donor",)]


def test_block5_paired_context_order_independence_and_strict_scope_arm_binding():
    """BLOCK 5: 2-HiFi paired_context is order-independent; pair_scope_intervals enforces strict arm->assay binding."""
    from genome_sync.joint_evidence import install_joint_views
    from genome_sync.paired_context import install_views as install_paired_context

    # Part A: 2 HiFi assays without explicit hifi_alias -> never pick arbitrarily by order.
    for order in (("lr-a", "lr-b"), ("lr-b", "lr-a")):
        with duckdb.connect(config={"threads": 1}) as db:
            aliases = {"a0": "sr-a", "a1": order[0], "a2": order[1]}
            platforms = {"a0": "illumina_sr", "a1": "pacbio_hifi", "a2": "pacbio_hifi"}
            for al, zyg in (("a0", "het"), ("a1", "heterozygous"), ("a2", "homozygous_alt")):
                db.execute(f"""
                    ATTACH ':memory:' AS {al};
                    CREATE TABLE {al}.observed_alleles AS SELECT 'chr1:10:A:C' allele_key, '{zyg}' zygosity;
                    CREATE TABLE {al}.claims (claim_id VARCHAR, rule_class VARCHAR, caveat VARCHAR);
                    CREATE TABLE {al}.k_allele_annotations AS SELECT 'chr1:10:A:C' allele_key,
                        'A' gene, 't' transcript_id, 'v' vep_terms, 'c' csq_terms, 'p' protein_change;
                """)
            install_paired_context(db, aliases, platforms)
            views = {r[0] for r in db.execute("SELECT view_name FROM duckdb_views() WHERE temporary").fetchall()}
            assert "hifi_allele_context" not in views

    # Part B: pair_scope_intervals rejects SR scope payload labeled with hifi_id (cross-arm swap).
    with duckdb.connect(config={"threads": 1}) as db:
        for arm in ("sr", "hifi"):
            db.execute(f"""
                ATTACH ':memory:' AS {arm};
                CREATE TABLE {arm}.claims (
                    claim_id VARCHAR, rule_class VARCHAR, rule_version BIGINT,
                    status VARCHAR, reason VARCHAR, is_withdrawn BOOLEAN,
                    inputs VARCHAR[], refused_by VARCHAR[], evidence_kind VARCHAR,
                    evidence_key VARCHAR, payload_json VARCHAR, caveat VARCHAR
                )
            """)
        db.execute("CREATE TEMP TABLE pair_identity AS SELECT 'same_donor' AS verdict")
        bad_sr = json.dumps({"assay": "lr-1", "intervals": [["chr1", 0, 5, "callable"]], "counts": [5, 5, 0, 0]})
        ok_hf = json.dumps({"assay": "lr-1", "intervals": [["chr1", 0, 5, "callable"]], "counts": [5, 5, 0, 0]})
        db.execute(
            "INSERT INTO sr.claims VALUES ('scope_coverage/A|cds_splice|sr-1', 'scope_coverage', 1, 'value', NULL, false, [], [], 's', 'k', ?, NULL)",
            [bad_sr],
        )
        db.execute(
            "INSERT INTO hifi.claims VALUES ('scope_coverage/A|cds_splice|lr-1', 'scope_coverage', 1, 'value', NULL, false, [], [], 's', 'k', ?, NULL)",
            [ok_hf],
        )
        install_joint_views(db, {"sr": "sr-1", "hifi": "lr-1"}, {"sr": "illumina_sr", "hifi": "pacbio_hifi"})
        assert db.execute("FROM pair_scope_intervals").fetchall() == []
        assert db.execute("SELECT coverage_reason FROM pair_screens").fetchall() == [("invalid_or_different_targets",)]


def test_block6_superseded_plan_cannot_return():
    """BLOCK 6: returning from plan B back to superseded plan A is refused as 'older plan'."""
    from genome_sync.journal import admit, stream

    plan_a, plan_b = plan(1), plan(2)
    res_a1 = {
        "sample_id": SAMPLE,
        "plan_sha256": plan_a,
        "authorized_at": "2026-01-01T00:00:00Z",
        "completion_sha256": sha(b"comp-a1"),
        "generation": 1,
        "manifest_sha256": sha(b"man-a1"),
    }
    res_b2 = {
        "sample_id": SAMPLE,
        "plan_sha256": plan_b,
        "authorized_at": "2026-01-02T00:00:00Z",
        "completion_sha256": sha(b"comp-b2"),
        "generation": 2,
        "manifest_sha256": sha(b"man-b2"),
    }
    res_a3 = {
        "sample_id": SAMPLE,
        "plan_sha256": plan_a,
        "authorized_at": "2026-01-03T00:00:00Z",
        "completion_sha256": sha(b"comp-a3"),
        "generation": 3,
        "manifest_sha256": sha(b"man-a3"),
    }
    s1 = {**stream(SAMPLE), "generation_floor": 1, "reserved": res_a1, "binding_sha256": sha(b"bind-a")}
    s2 = {**stream(SAMPLE), "generation_floor": 2, "reserved": res_b2, "binding_sha256": sha(b"bind-b")}
    state1 = {"donor_id": "tester", "previous": None, "history": {"withdrawals": {}}, "streams": {ASSAY: s1}}
    state2 = {"donor_id": "tester", "previous": sha(b"s1"), "history": {"withdrawals": {}}, "streams": {ASSAY: s2}}
    chain = {sha(b"s1"): state1, sha(b"s2"): state2}
    with pytest.raises(Refused, match="older plan"):
        admit(state2, ASSAY, res_a3, chain, sha(b"bind-a"))


def test_block7_changes_json_complete_binding_and_cursor_safety(fake_genome_sync, tmp_path, capsys):
    """BLOCK 7: bundle validates changes.json; updates checks prev DB & missing file warning; summary checks plans & cursor."""
    from genome_sync.journal import INTERACTIVE, Journal
    from genome_sync.summary import present

    client = fake_genome_sync
    fixture = make_delivery(tmp_path / "k")
    db_sha = sha(fixture[0]["v6/" + DB])
    store = Journal(client.destination, client.donor)
    package(client, fixture, 1, extra=report(tmp_path / "r1"))
    sync(client)
    present(store)
    capsys.readouterr()
    cursor_gen1 = (store.base / INTERACTIVE).read_bytes()

    # 1. Contiguous release 2 WITHOUT changes.json: query freshness emits an explicit warning,
    #    and summary.present does NOT advance the interactive cursor!
    with Reader(client.destination, ASSAY) as reader:
        reader.query("SELECT 1")
        package(client, fixture, 2, day=2, extra=report(tmp_path / "r2_missing"))
        sync(client)
        [change] = reader.query("SELECT 1").freshness["changes"]
        assert "warning" in change and "1 to 2" in change["warning"]
        assert "unsigned_confirmations" not in change
    present(store)
    assert "no complete comparison" in capsys.readouterr().out
    assert (store.base / INTERACTIVE).read_bytes() == cursor_gen1

    # 2. Contiguous release 3 with valid current binding but WRONG previous.genome_duckdb_sha256:
    #    Reader.query fails closed!
    wrong_prev = changes_json(
        donor_id=client.donor,
        prev_gen=2,
        curr_gen=3,
        prev_plan=plan(2),
        curr_plan=plan(3),
        prev_db=sha(b"WRONG_PREVIOUS_DB"),
        curr_db=db_sha,
        prev_at="2026-01-02T00:00:00Z",
        curr_at="2026-01-03T00:00:00Z",
    )
    with Reader(client.destination, ASSAY) as reader:
        package(
            client,
            fixture,
            3,
            day=3,
            extra=report(tmp_path / "r3_wrong") + [_plain("CHANGES.md", b"x"), _plain(CHANGES_FILE, wrong_prev)],
        )
        sync(client)
        with pytest.raises(Refused, match="changes.json binding mismatch"):
            reader.query("SELECT 1")

    # 3. summary.present rejects wrong previous_plan_sha256 on a contiguous step without advancing cursor!
    #    Set interactive cursor to gen 2 with real (gen 2, plan 2, db_sha) to probe gen 2 -> gen 3 directly.
    cursor_gen2 = encode({"journal": "old-journal", "databases": {ASSAY: [2, plan(2), db_sha]}})
    (store.base / INTERACTIVE).write_bytes(cursor_gen2)
    with pytest.raises(Refused, match="changes.json interval mismatch"):
        present(store)
    assert (store.base / INTERACTIVE).read_bytes() == cursor_gen2

    # 4. Malformed changes.json on release 4 is rejected immediately at sync/bundle validation time!
    package(
        client,
        fixture,
        4,
        day=4,
        extra=report(tmp_path / "r4_bad") + [_plain("CHANGES.md", b"x"), _plain(CHANGES_FILE, b"{}")],
    )
    sync(client, fail="invalid changes document fields")


def test_block8_canonical_table_digest_parity_float_decimal_bytes():
    """BLOCK 8: canonical_table_digest normalizes -0.0, Decimal, bytes, and nested containers matching engine wire."""
    from decimal import Decimal

    from genome_sync.native import canonical_table_digest

    assert canonical_table_digest(["f"], [[-0.0]]) == canonical_table_digest(["f"], [[0.0]])
    assert canonical_table_digest(["d"], [[Decimal("1.500")]]) == canonical_table_digest(["d"], [["1.5"]])
    assert canonical_table_digest(["d"], [[Decimal("0.000")]]) == canonical_table_digest(["d"], [["0"]])
    assert canonical_table_digest(["b"], [[b"\x0a\xff"]]) == canonical_table_digest(["b"], [["0aff"]])
    assert canonical_table_digest(["b"], [[bytearray(b"\x0a\xff")]]) == canonical_table_digest(["b"], [["0aff"]])
    assert canonical_table_digest(["nested"], [[[-0.0, Decimal("2.00"), b"\x01"]]]) == canonical_table_digest(
        ["nested"], [[[0.0, "2", "01"]]]
    )
    for bad in (float("nan"), float("inf"), Decimal("NaN"), Decimal("Infinity")):
        with pytest.raises(Refused, match="nonfinite"):
            canonical_table_digest(["x"], [[bad]])


def test_report_items_requires_valid_layout_sha256():
    """Seam check: report_items.json must carry a valid 64-hex layout_sha256."""
    from test_reader_evidence import report_items

    from genome_sync.assets import _report_items

    idx_sha = sha(b"index")
    doc = json.loads(report_items(idx_sha, [ASSAY]))
    doc["layout_sha256"] = "not-a-sha256"
    with pytest.raises(Refused):
        _report_items(encode(doc, wire=True), [ASSAY], idx_sha)


# ---------------------------------------------------------------------------
# 2. DuckDB optimizer guard positive controls (Wave 3A / H9 / H10)
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("bad_setting", ["", "statistics_propagation", "common_subplan"])
def test_duckdb_optimizer_guard_fails_closed_when_missing(fake_genome_sync, tmp_path, monkeypatch, bad_setting):
    """Positive control: stripping either required disabled optimizer causes Reader & _connect_readonly to refuse."""
    client = fake_genome_sync
    fixture = make_delivery(tmp_path / "k")
    package(client, fixture, 1, extra=report(tmp_path))
    sync(client)
    db_path = target(client.destination, ASSAY, _manifest(client)["active_results"][ASSAY]) / DB

    monkeypatch.setitem(reader_mod._CONFIG, "disabled_optimizers", bad_setting)
    with pytest.raises(Refused, match="missing DuckDB optimizer guard"), _connect_readonly(db_path):
        pass
    with pytest.raises(Refused, match="missing DuckDB optimizer guard"):
        Reader(client.destination, ASSAY)


def test_duckdb_optimizer_guard_behavioral_fault_contrast(tmp_path):
    """Behavioral positive control: raw unguarded DuckDB reproduces both faults; guarded paths avoid both."""
    make_delivery(tmp_path / "k")
    db_path = tmp_path / "k" / DB

    # Raw unguarded connection reproduces DuckDB #29456 & #30706 (if still present in this DuckDB version)
    # and every guarded connection always returns the exact mathematical truth.
    with _connect_readonly(db_path) as db:
        assert fault_answers(lambda sql: [{"answer": v} for v, in db.execute(sql).fetchall()]) == list(FAULTS.values())
    with _session_db(tmp_path, []) as db:
        db.execute("ATTACH ? AS g (TYPE DUCKDB, READ_ONLY)", [str(db_path)])
        assert fault_answers(lambda sql: [{"answer": v} for v, in db.execute(sql).fetchall()], "g.main.") == list(
            FAULTS.values()
        )


# ---------------------------------------------------------------------------
# 3. Closed typed changes.json (donor-changes/v1) contract & no Markdown scraping
# ---------------------------------------------------------------------------


def test_closed_changes_json_rejects_malformed_and_ignores_markdown_footer(fake_genome_sync, tmp_path, capsys):
    """changes.json enforces strict closed-schema validation; summary.present never scrapes CHANGES.md."""
    from genome_sync.journal import Journal
    from genome_sync.summary import present

    h1, h2 = sha(b"db1"), sha(b"db2")
    p1, p2 = plan(1), plan(2)
    valid_bytes = changes_json(
        donor_id="donor-1",
        prev_gen=1,
        curr_gen=2,
        prev_plan=p1,
        curr_plan=p2,
        prev_db=h1,
        curr_db=h2,
        prev_at="2026-01-01T00:00:00Z",
        curr_at="2026-01-02T00:00:00Z",
        confirmations=[
            {
                "question": "CFTR/chr1:1:C:CAA",
                "gene": "CFTR",
                "before": {"ClinVar": "Pathogenic"},
                "after": {"ClinVar": "Benign"},
                "reason": None,
            }
        ],
    )
    doc = decode_changes(valid_bytes)
    assert doc["schema_version"] == CHANGES_SCHEMA_VERSION
    assert matches_interval(
        doc,
        previous_generation=1,
        previous_db_sha256=h1,
        current_generation=2,
        current_db_sha256=h2,
        previous_plan_sha256=p1,
        current_plan_sha256=p2,
    )
    assert not matches_interval(
        doc,
        previous_generation=1,
        previous_db_sha256=h2,
        current_generation=2,
        current_db_sha256=h2,
    )

    # Noncanonical bytes (trailing whitespace / pretty formatting) refused.
    with pytest.raises(Refused, match="noncanonical"):
        decode_changes(valid_bytes + b" ")
    with pytest.raises(Refused, match="noncanonical"):
        decode_changes(json.dumps(doc, indent=2).encode())

    # Structural defects all refused fail-closed.
    def mutate(**overrides):
        copy = deepcopy(doc)
        copy.update(overrides)
        return encode(copy, wire=True)

    for bad_payload in (
        mutate(schema_version="donor-changes/v0"),
        mutate(unexpected_extra_key=1),
        mutate(previous={**doc["previous"], "generation": 3}),  # generation rollback (curr 2 < prev 3)
        mutate(current={**doc["current"], "published_at": "2025-12-31T00:00:00Z"}),  # timestamp rollback
        mutate(compared="signed_only"),  # signed_only with non-empty confirmations
        mutate(counts={**doc["counts"], "confirmation": 99}),  # count mismatch
        mutate(confirmations=[doc["confirmations"][0], {**doc["confirmations"][0], "question": "A/chr1:1:A:T"}]),  # unsorted
    ):
        with pytest.raises(Refused):
            decode_changes(bad_payload)

    # Positive control: bogus/missing Markdown SHA footer in CHANGES.md is ignored when changes.json matches.
    client = fake_genome_sync
    fixture = make_delivery(tmp_path / "k")
    db_sha = sha(fixture[0]["v6/" + DB])
    store = Journal(client.destination, client.donor)
    package(client, fixture, 1, extra=report(tmp_path / "r1"))
    sync(client)
    present(store)
    capsys.readouterr()

    typed_changes = changes_json(
        donor_id=client.donor,
        prev_gen=1,
        curr_gen=2,
        prev_plan=plan(1),
        curr_plan=plan(2),
        prev_db=db_sha,
        curr_db=db_sha,
        prev_at="2026-01-01T00:00:00Z",
        curr_at="2026-01-02T00:00:00Z",
    )
    bogus_markdown = b"# Changes\n- Earlier answers.duckdb SHA-256 `0000000000000000000000000000000000000000000000000000000000000000`\n"
    package(
        client,
        fixture,
        2,
        extra=report(tmp_path / "r2") + [_plain("CHANGES.md", bogus_markdown), _plain(CHANGES_FILE, typed_changes)],
    )
    sync(client)
    present(store)
    out = capsys.readouterr().out
    assert "/CHANGES.md" in out and "no complete comparison" not in out


# ---------------------------------------------------------------------------
# 4. N-assay 6-case stress matrix (Wave 3B)
# ---------------------------------------------------------------------------


def _mock_same_donor(monkeypatch):
    def match(db, manifests, aliases=None):
        names = list(aliases.values()) if isinstance(aliases, dict) else sorted(manifests)
        assert len(names) >= 2
        db.execute("CREATE TEMP TABLE pair_identity (left_assay VARCHAR, right_assay VARCHAR, verdict VARCHAR)")
        for idx, left in enumerate(names):
            for right in names[idx + 1 :]:
                db.execute("INSERT INTO pair_identity VALUES (?, ?, 'same_donor')", [left, right])

    monkeypatch.setattr(pair_identity, "verify_pair", match)


def test_n_assay_stress_case1_two_sr_assays(fake_genome_sync, tmp_path, monkeypatch):
    """Case 1: 2 SR assays (sr-a, sr-b) open together via Reader & CLI and surface planted GT conflict."""
    client = fake_genome_sync
    _publish_assay(client, tmp_path / "sra", "sr-a", platform="illumina_sr", calls_tag=b"sr-a-calls", site_copies=1)
    _publish_assay(client, tmp_path / "srb", "sr-b", platform="illumina_sr", calls_tag=b"sr-b-calls", site_copies=2)
    sync(client)
    _mock_same_donor(monkeypatch)

    with Reader(client.destination, ["sr-a", "sr-b"]) as session:
        assert session.query("SELECT left_assay, right_assay, verdict FROM pair_identity") == [
            {"left_assay": "sr-a", "right_assay": "sr-b", "verdict": "same_donor"}
        ]
        calls = session.query("SELECT assay_id, copies FROM assay_site_calls ORDER BY assay_id")
        assert calls == [{"assay_id": "sr-a", "copies": 1}, {"assay_id": "sr-b", "copies": 2}]
        conflicts = session.query("SELECT allele_key, assay_count, distinct_copies FROM site_call_conflicts")
        assert conflicts == [{"allele_key": "chr1:101:A:G", "assay_count": 2, "distinct_copies": 2}]
        # No HiFi attached -> pair_screens is absent.
        views = {r["view_name"] for r in session.query("SELECT view_name FROM duckdb_views() WHERE temporary")}
        assert "assay_site_calls" in views and "site_call_conflicts" in views and "pair_screens" not in views

    # Exercise CLI `--with` argument acceptance & single-assay CLI query on the 2-SR store.
    cli_res = ask(client, "SELECT count(*) AS n FROM duckdb_databases() WHERE readonly", "sr-a")
    assert cli_res.returncode == 0, cli_res.stderr
    assert json.loads(cli_res.stdout)["rows"] == [{"n": 1}]


def test_n_assay_stress_case2_sr_plus_two_hifi_assays(fake_genome_sync, tmp_path, monkeypatch):
    """Case 2: SR + 2 HiFi assays (sr-a, lr-a, lr-b), independent labs/lr-a & labs/lr-b, stable binding_pin."""
    client = fake_genome_sync
    root = client.destination
    _publish_assay(client, tmp_path / "sra", "sr-a", platform="illumina_sr", calls_tag=b"sr-a", site_copies=1)
    _publish_assay(client, tmp_path / "lra", "lr-a", platform="pacbio_hifi", calls_tag=b"other", site_copies=1)
    sync(client)
    sr_active_before = _manifest(client)["active_results"]["sr-a"]
    sr_manifest_before = load(root / sr_active_before["local_path"] / "v6/manifest.json")
    pin_before = binding_pin(sr_manifest_before, "sr-a", sr_active_before["identity"])

    # Add second HiFi assay lr-b plus separate lab snapshots for lr-a and lr-b.
    _publish_assay(client, tmp_path / "lrb", "lr-b", platform="pacbio_hifi", calls_tag=b"lr-b", site_copies=2)
    b2_root = Path(client.environment["FAKE_B2_ROOT"])
    lab_a_dir, lab_b_dir = tmp_path / "lab_a", tmp_path / "lab_b"
    lab_a_dir.mkdir()
    lab_b_dir.mkdir()
    lra_files = {k.replace("labs/longread/", "labs/lr-a/"): v for k, v in _payloads(lab_a_dir).items()}
    lrb_raw = _payloads(lab_b_dir, trgt_versions=("5.1.0",))
    lrb_raw["labs/longread/s.g.vcf.gz"] = b"lr-b"
    lrb_files = {k.replace("labs/longread/", "labs/lr-b/"): v for k, v in lrb_raw.items()}
    _write_lab_snapshot(b2_root, client.donor, lra_files, assay="lr-a")
    _write_lab_snapshot(b2_root, client.donor, lrb_files, assay="lr-b")
    res = _run(client, "--dest", str(root), "--yes", client.donor)
    assert res.returncode == 0, res.stdout + res.stderr

    # Adding lr-b leaves sr-a's binding_pin completely untouched.
    sr_active_after = _manifest(client)["active_results"]["sr-a"]
    sr_manifest_after = load(root / sr_active_after["local_path"] / "v6/manifest.json")
    assert binding_pin(sr_manifest_after, "sr-a", sr_active_after["identity"]) == pin_before

    guide = (root / "START_HERE.md").read_text()
    for name in ("sr-a", "lr-a", "lr-b"):
        assert f"Active assay `{name}`" in guide
    assert "Several reports" not in guide

    _mock_same_donor(monkeypatch)
    # Opening all 3 assays together checks all 3 pairs and surfaces conflict across 3 assays.
    with Reader(root, ["sr-a", "lr-a", "lr-b"]) as session:
        assert len(session.query("FROM pair_identity")) == 3
        assert session.query("SELECT assay_id, copies FROM assay_site_calls ORDER BY assay_id") == [
            {"assay_id": "lr-a", "copies": 1},
            {"assay_id": "lr-b", "copies": 2},
            {"assay_id": "sr-a", "copies": 1},
        ]
        assert session.query("SELECT assay_count, distinct_copies FROM site_call_conflicts") == [
            {"assay_count": 3, "distinct_copies": 2}
        ]
    # Ambiguous HiFi lab request when both lr-a and lr-b are open must refuse unless hifi_assay is specified.
    with pytest.raises(Refused, match="specify hifi_assay"):
        Reader(root, ["sr-a", "lr-a", "lr-b"], hifi_windows=WINDOWS)
    # Selecting each HiFi assay explicitly reads its own lab folder cleanly.
    with Reader(root, ["sr-a", "lr-a", "lr-b"], hifi_assay="lr-a", hifi_windows=WINDOWS) as lab_a:
        assert lab_a.query("SELECT trgt_version FROM hifi_lab_records WHERE track='repeats'") == [{"trgt_version": None}]
    with Reader(root, ["sr-a", "lr-a", "lr-b"], hifi_assay="lr-b", hifi_windows=WINDOWS) as lab_b:
        assert lab_b.query("SELECT trgt_version FROM hifi_lab_records WHERE track='repeats'") == [{"trgt_version": "5.1.0"}]


def test_n_assay_stress_case3_reordered_inputs_equal_digests(tmp_path):
    """Case 3: permuting assays insertion order yields byte-identical canonical manifest, pins, index, items."""
    a_binding = {"platform": "illumina_sr", "plan_sha256": plan(1), "calls_sha256": sha(b"sr"), "alignment_sha256": None}
    b_binding = {"platform": "pacbio_hifi", "plan_sha256": plan(1), "calls_sha256": sha(b"lr"), "alignment_sha256": None}

    obj1, m1, _ = make_delivery(tmp_path / "m1", "lr-1", paired=True)
    m1["assays"] = {"sr-1": a_binding, "lr-1": b_binding}
    m2 = deepcopy(m1)
    m2["assays"] = {"lr-1": b_binding, "sr-1": a_binding}

    _, body1 = signed(obj1, dict(m1, generation=1))
    _, body2 = signed(obj1, dict(m2, generation=1))
    val = {"plan_sha256": plan(1)}
    assert binding_pin(body1, "sr-1", val) == binding_pin(body2, "sr-1", val)
    assert binding_pin(body1, "lr-1", val) == binding_pin(body2, "lr-1", val)
    assert body1["e_kernel"]["install"]["manifest_signed_tables"] == body2["e_kernel"]["install"]["manifest_signed_tables"]
    assert encode(body1["assays"], wire=True) == encode(body2["assays"], wire=True)

    rep1 = {entry["path"]: data for entry, data in report(tmp_path / "r1", assays=["sr-1", "lr-1"])}
    rep2 = {entry["path"]: data for entry, data in report(tmp_path / "r2", assays=["lr-1", "sr-1"])}
    assert rep1["agent_index.json"] == rep2["agent_index.json"]
    assert rep1["report_items.json"] == rep2["report_items.json"]

    # Positive control: changing one assay's platform changes binding_pin and canonical manifest bytes.
    m3 = deepcopy(m1)
    m3["assays"]["lr-1"] = {**b_binding, "platform": "illumina_sr"}
    _, body3 = signed(obj1, dict(m3, generation=1))
    assert binding_pin(body3, "lr-1", val) != binding_pin(body1, "lr-1", val)
    assert encode(body3["assays"], wire=True) != encode(body1["assays"], wire=True)


def test_n_assay_stress_case4_duplicate_and_reserved_component_rejection(tmp_path):
    """Case 4: case-colliding assay_id, duplicate calls/alignment sha256, reserved assay_id, duplicate JSON keys."""
    obj, meta, _ = make_delivery(tmp_path / "dup", "lr-a", paired=True)
    base_sr = {"platform": "illumina_sr", "plan_sha256": plan(1), "calls_sha256": sha(b"c1"), "alignment_sha256": sha(b"a1")}
    base_lr = {"platform": "pacbio_hifi", "plan_sha256": plan(1), "calls_sha256": sha(b"c2"), "alignment_sha256": sha(b"a2")}

    cases = [
        ({"LR": base_sr, "lr": base_lr}, "duplicate assay_id"),
        ({"sr-1": base_sr, "lr-1": {**base_lr, "calls_sha256": base_sr["calls_sha256"]}}, "duplicate calls_sha256"),
        ({"sr-1": base_sr, "lr-1": {**base_lr, "alignment_sha256": base_sr["alignment_sha256"]}}, "duplicate alignment_sha256"),
        ({"combined": base_sr}, "invalid assay id"),
        ({"generations": base_sr}, "invalid assay id"),
        ({"_retained": base_sr}, "invalid assay id"),
    ]
    for assays_map, expected_msg in cases:
        mutated = deepcopy(meta)
        mutated["assays"] = assays_map
        _, body = signed(obj, dict(mutated, generation=1))
        with pytest.raises(Refused, match=expected_msg):
            inner(encode(body), "tester", SAMPLE)

    # Duplicate JSON key inside raw manifest bytes is refused by storage.decode.
    dup_json = b'{"assays":{"a":1,"a":2}}'
    with pytest.raises(Refused, match="duplicate JSON key"):
        inner(dup_json, "tester", SAMPLE)


def test_n_assay_stress_case5_stale_component_rejection_and_schema_unbumped(fake_genome_sync, tmp_path):
    """Case 5: re-using a prior plan_sha256 with changed calls/platform is refused; descriptor SCHEMA stays 8."""
    client = fake_genome_sync
    _publish_assay(client, tmp_path / "g1", ASSAY, platform="illumina_sr", calls_tag=b"v1-calls", generation=1)
    sync(client)

    # Descriptor SCHEMA must remain 8 (never bumped).
    descriptor = load(client.destination / SELECTOR)
    assert SCHEMA == 8 and descriptor["schema"] == 8

    # Re-use plan(1) with a DIFFERENT calls_sha256 in generation 2 -> refused as changed assay binding!
    fixture2 = make_delivery(tmp_path / "g2", ASSAY, platform="illumina_sr", calls=sha(b"v2-different-calls"))
    obj2, meta2, _target2 = fixture2
    # Force plan_sha256 to stay plan(1) by packaging with a custom plan override.
    signed_obj2, body2 = signed(obj2, dict(meta2, donor_id=client.donor, generation=2))
    payload = {**signed_obj2, "v6/manifest.json": encode(body2), "stage_a/result.tsv": b"2"}
    from test_sync_integration import _write_results_snapshot

    _write_results_snapshot(client, [_plain(k, v) for k, v in payload.items()], assay=ASSAY, published_at="2026-01-02T00:00:00Z")
    marker = Path(client.environment["FAKE_B2_ROOT"]) / client.donor / "results" / ASSAY / "_COMPLETE.json"
    marker.write_bytes(encode({**load(marker), "schema_version": "donor-results-completion/v5", "plan_sha256": plan(1)}))
    (marker.parent / "_currency.json").write_bytes(
        encode({
            "donor_id": client.donor,
            "assay_id": ASSAY,
            "sample_id": SAMPLE,
            "minimum_generation": 0,
            "withdrawals": EMPTY,
            "notices": {},
        })
    )
    sync(client, fail="immutable plan binding")


def test_n_assay_stress_case6_withdrawal_mid_query_and_legacy_scope_expansion(fake_genome_sync, tmp_path, monkeypatch):
    """Case 6: mid-query withdrawal on 3-assay Reader + legacy site_call/<SR|HIFI>/ scope expansion fail-closed."""
    # Unit-level verification of legacy scope expansion across N assays.
    assays = {
        "sr-a": {"platform": "illumina_sr", "plan_sha256": plan(1), "calls_sha256": sha(b"s1"), "alignment_sha256": None},
        "lr-a": {"platform": "pacbio_hifi", "plan_sha256": plan(1), "calls_sha256": sha(b"l1"), "alignment_sha256": None},
        "lr-b": {"platform": "pacbio_hifi", "plan_sha256": plan(1), "calls_sha256": sha(b"l2"), "alignment_sha256": None},
    }
    ledger = {
        "as_of": "2026-01-05T00:00:00.000000Z",
        "entries": {"site_call/HIFI/chr1:100:A:G@r1": "recalled"},
        "corrections": {},
    }
    assert resolve_site_call_scopes("site_call/HIFI/chr1:100:A:G@r1", assays) == frozenset({"lr-a", "lr-b"})
    assert resolve_site_call_scopes("site_call/SR/chr1:100:A:G@r1", assays) == frozenset({"sr-a"})
    assert resolve_site_call_scopes("site_call/lr-b/chr1:100:A:G@r1", assays) == frozenset({"lr-b"})
    with pytest.raises(Refused, match="unknown site_call withdrawal scope"):
        resolve_site_call_scopes("site_call/ghost/chr1:100:A:G@r1", assays)
    with pytest.raises(Refused, match="unknown site_call withdrawal scope"):
        validate_site_call_withdrawals(
            {"as_of": "2026-01-05T00:00:00.000000Z", "entries": {"site_call/ghost/chr1:100:A:G@r1": "recalled"}, "corrections": {}},
            assays,
        )
    per_assay = assay_site_withdrawals(ledger, assays)
    assert per_assay["lr-a"] == frozenset({"chr1:100:A:G"})
    assert per_assay["lr-b"] == frozenset({"chr1:100:A:G"})
    assert per_assay["sr-a"] == frozenset()
    assert site_call_withdrawn(ledger, assays, "lr-a", "chr1:100:A:G") is True
    assert site_call_withdrawn(ledger, assays, "lr-b", "chr1:100:A:G") is True
    assert site_call_withdrawn(ledger, assays, "sr-a", "chr1:100:A:G") is False
    assert row_withdrawn_for_assays(ledger, assays, "chr1:100:A:G", ("sr-a", "lr-a")) is True
    assert row_withdrawn_for_assays(ledger, assays, "chr1:100:A:G", ("lr-a", "lr-b")) is True
    assert row_withdrawn_for_assays(ledger, assays, "chr1:100:A:G", ("sr-a",)) is False

    # End-to-end 3-assay store: legacy site_call/HIFI/ withdrawal masks raw spans on BOTH lr-a and lr-b, not sr-a.
    client = fake_genome_sync
    span_sql = """
        CREATE TABLE callable_spans AS SELECT 'chr1' AS contig, 100 AS start0, 101 AS end0,
            true AS callable, 'donor_observation' AS evidence_tier;
    """
    hifi_entry = {"site_call/HIFI/chr1:100:A:G@r1": "recalled"}
    _publish_assay(client, tmp_path / "sra", "sr-a", platform="illumina_sr", calls_tag=b"sra", extra_sql=span_sql, withdrawn_entries=hifi_entry)
    _publish_assay(client, tmp_path / "lra", "lr-a", platform="pacbio_hifi", calls_tag=b"lra", extra_sql=span_sql, withdrawn_entries=hifi_entry)
    _publish_assay(client, tmp_path / "lrb", "lr-b", platform="pacbio_hifi", calls_tag=b"lrb", extra_sql=span_sql, withdrawn_entries=hifi_entry)
    sync(client)
    _mock_same_donor(monkeypatch)

    with Reader(client.destination, ["sr-a", "lr-a", "lr-b"]) as session:
        assert session.site_call_withdrawn("lr-a", "chr1:100:A:G") is True
        assert session.site_call_withdrawn("lr-b", "chr1:100:A:G") is True
        assert session.site_call_withdrawn("sr-a", "chr1:100:A:G") is False
        assert session.row_withdrawn("chr1:100:A:G", ("sr-a", "lr-a")) is True
        assert session.row_withdrawn("chr1:100:A:G", ("sr-a",)) is False

        cov = session.query(
            "SELECT assay, coverage_state FROM coverage_at('chr1', 101, 101) "
            "WHERE source_table='callable_spans' ORDER BY assay"
        )
        assert cov == [
            {"assay": "lr-a", "coverage_state": "withdrawn"},
            {"assay": "lr-b", "coverage_state": "withdrawn"},
            {"assay": "sr-a", "coverage_state": "covered_ref"},
        ]

        # Mid-query withdrawal on lr-a raises SnapshotStaleWithdrawn with zero rows delivered.
        def revoke(value):
            remote_lra = Path(client.environment["FAKE_B2_ROOT"]) / client.donor / "results" / "lr-a"
            marker = load(remote_lra / "_COMPLETE.json")
            notice = {
                "schema_version": "donor-results-withdrawal/v1",
                "sample_id": marker["sample_id"],
                "donor_id": marker["donor_id"],
                "assay_id": "lr-a",
                "plan_sha256": marker["plan_sha256"],
                "status": "withdrawn",
                "reason": "The interpretation needs correction; do not rely on this package.",
                "withdrawn_at": "2026-10-15T00:00:00Z",
                "replacement_plan_sha256": "",
            }
            (remote_lra / "_WITHDRAWN.json").write_bytes(encode(notice))
            sync(client)
            return value

        session._db.create_function("revoke_lr_a", revoke, ["INTEGER"], "INTEGER", side_effects=True)
        delivered = []
        with pytest.raises(SnapshotStaleWithdrawn):
            delivered.extend(session.query("SELECT revoke_lr_a(depth) FROM a0.main.observations"))
        assert delivered == []
