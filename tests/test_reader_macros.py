"""The live reader keeps every source pinned, including optional evidence."""

import json
import os
from contextlib import ExitStack

import duckdb
import pytest
import test_combined_report as combined
from test_native_activation import ASSAY, make_delivery, package, sync
from test_paired_reader import LR
from test_reader_evidence import report
from test_sync_integration import _manifest, _plain, _write_results_withdrawal

from genome_sync.activation import open_store
from genome_sync.dossiers import install, load_unsealed
from genome_sync.reader import (
    CATALOG,
    DB,
    DonorView,
    PairedReader,
    QueryRefused,
    Reader,
    _Pin,
)
from genome_sync.storage import Refused, SnapshotStaleWithdrawn, encode, load, sha

seed, client = combined.seed, combined.client


def damage(path):
    data, stamp = path.read_bytes(), path.stat().st_mtime_ns
    path.chmod(0o600)
    path.write_bytes(data[:-1] + bytes([data[-1] ^ 1]))
    os.utime(path, ns=(stamp, stamp))


def test_pin_rechecks_first_file_after_copying_second(client, tmp_path):
    store = open_store(client.destination)
    descriptor, chain = load(store.selector), store.replay()
    with ExitStack() as resources:
        pin = _Pin(store.root, descriptor, LR, resources)
        pin.copy(store, descriptor, CATALOG, tmp_path / "first")
        pin.copy(store, descriptor, f"combined/{DB}", tmp_path / "second")
        pin.check_files(store, chain)
        damage(store.root / pin.record["local_path"] / CATALOG)
        with pytest.raises(Refused, match="SHA-256"):
            pin.check_files(store, chain)


def test_combined_and_paired_have_all_five_files(client, monkeypatch):
    from genome_sync import pair_identity

    sql = """
        SELECT c.case_number, s.depth AS sr_depth, h.depth AS hifi_depth, a.status, b.caveat
        FROM combined.main.answers c
        JOIN sr_answers.main.claims a ON a.claim_id=c.sr_claim
        JOIN hifi_answers.main.claims b ON b.claim_id=c.hifi_claim,
        sr.main.observations s, hifi.main.observations h
    """
    root = client.destination
    before = files(root)
    with DonorView(root, "combined") as both:
        answer = both.query(sql)
        assert answer == [{"case_number": 7, "sr_depth": 12, "hifi_depth": 21,
                           "status": "value", "caveat": combined.CAVEAT}]
        assert set(answer.freshness["answers_sha256"]) == {ASSAY, LR, "combined"}
        assert both.query("SELECT count(*) AS n FROM duckdb_databases() WHERE readonly") == [{"n": 5}]
        matches = both.query("FROM gene_dossier('GENE')")
        assert {r["source_db"] for r in matches} == {"sr_answers", "hifi_answers", "combined"}
        assert [r["hifi_caveat"] for r in matches if r["hifi_caveat"]] == [combined.CAVEAT]
        assert both.query("SELECT evidence FROM gene_dossier('GENE')").freshness["caveats"][-1]["claim_id"] is None

    def match(db, manifests):
        assert set(manifests) == {"sr", "hifi"}
        db.execute("CREATE TEMP TABLE pair_identity AS SELECT 'same_donor' AS verdict")

    monkeypatch.setattr(pair_identity, "verify_pair", match)
    with PairedReader(root, sr=ASSAY, hifi=LR) as pair:
        assert pair.query(sql) == answer
        assert pair.query("FROM pair_identity") == [{"verdict": "same_donor"}]
        assert pair.query("FROM gene_dossier('CYP2D6') WHERE layer='combined'")[0]["source_table"] == "answers"
    assert before == files(root)


def files(root):
    return {p: (p.stat().st_ino, p.stat().st_mtime_ns, sha(p.read_bytes()))
            for p in root.rglob("*") if p.suffix in (".duckdb", ".parquet", ".wal")}


def test_combined_discards_rows_after_first_catalog_changes_during_sql(client):
    root = client.destination
    path = root / _manifest(client)["active_results"][LR]["local_path"] / CATALOG
    with Reader(root, "combined") as view:
        def tamper(n):
            damage(path)
            return n

        view._db.create_function("tamper", tamper, ["BIGINT"], "BIGINT", side_effects=True)
        delivered = []
        with pytest.raises(Refused, match="SHA-256"):
            delivered.extend(view.query("SELECT tamper(count(*)) FROM gene_dossier('GENE')"))
        assert not delivered


@pytest.mark.parametrize("replace", [False, True])
def test_same_bytes_changed_identity_or_mtime(client, tmp_path, replace):
    root = client.destination
    with DonorView(root, "combined") as view:
        path = root / _manifest(client)["active_results"][LR]["local_path"] / CATALOG
        stamp = path.stat().st_mtime_ns
        if replace:
            other = tmp_path / "new"
            other.write_bytes(path.read_bytes())
            os.utime(other, ns=(stamp, stamp))
            other.replace(path)
        else:
            os.utime(path, ns=(stamp, stamp + 1_000_000_000))
        with pytest.raises(Refused, match="snapshot file changed"):
            view.query("SELECT 1")


def test_macro_withdrawal_during_select(client):
    with DonorView(client.destination, "combined") as view:
        def withdraw(n):
            _write_results_withdrawal(client)
            sync(client)
            return n

        view._db.create_function("withdraw_now", withdraw, ["BIGINT"], "BIGINT", side_effects=True)
        with pytest.raises(SnapshotStaleWithdrawn):
            view.query("SELECT withdraw_now(count(*)) FROM gene_dossier('GENE')")


def test_answers_only_legacy_folder(fake_genome_sync, tmp_path):
    package(fake_genome_sync, make_delivery(tmp_path / "kernel"), 1)
    sync(fake_genome_sync)
    with DonorView(fake_genome_sync.destination, ASSAY) as view:
        row, = view.query("FROM gene_dossier(?)", [" gene "])
        assert row["source_table"] == "claims" and json.loads(row["evidence"])["val"] == 7
        for query in ("gene_dossier('ABSENT')", "medication_dossier('unknown')", "coverage_at('chr1',1,2)"):
            row, = view.query("FROM " + query)
            assert row["status"] == "missing" and row["evidence"] is None


@pytest.fixture(scope="module")
def release(tmp_path_factory):
    """Sign claims after adding native claim shapes. Bind the optional report separately."""
    from conftest import make_fake_genome_sync

    root = tmp_path_factory.mktemp("dossier")
    client = make_fake_genome_sync(root)
    folder = root / "kernel"
    objects, manifest, target = make_delivery(folder)
    with duckdb.connect(str(folder / DB)) as db:
        db.execute("""
            CREATE OR REPLACE TABLE claims AS FROM (VALUES
                ('scope_coverage/HFE|cds_splice|SR', 'value', NULL, false, NULL,
                 '{"intervals":[["chr6",90,92,"blind"],["chr6",92,94,"uncovered"]]}', [], []),
                ('controls.marker/CUR:opaque', 'refused', 'unassessed_base', false, NULL, NULL, [], []),
                ('acmg/sf.all_plp/HFE', 'uncovered', 'no_model', false, 'Limited scope.', NULL, [], []),
                ('acmg/carrier/digest/condition', 'refused', 'phase_open', false, NULL, NULL, [], []),
                ('site_call/chr6:101:A:G', 'refused', 'low_depth', false, NULL, NULL, [], []),
                ('site_call/chr6:102:A:G', 'refused', 'uncorrected_revision', true, NULL, NULL, [], []),
                ('site_call/chr6:103:A:G', 'value', NULL, false, 'Unsettled copies.', '0', [], []),
                ('pgx_polypharmacy/clopidogrel', 'refused', 'dependency_refused', false, NULL, NULL,
                    ['pgx_diplotype/CYP2C19'], ['pgx_private_lof/CYP2C19']),
                ('pgx_polypharmacy/other', 'value', NULL, false, NULL, '{}',
                    ['pgx_diplotype/CYP2C19','pgx_diplotype/CYP2B6'], []),
                ('pgx_diplotype/CYP2C19', 'value', NULL, false, 'Panel only.', '{"alleles":["*1","*2"]}', [], []),
                ('pgx_private_lof/CYP2C19', 'refused', 'class_unmeasured', false, NULL, NULL, [], []),
                ('pgx_diplotype/CYP2B6', 'value', NULL, false, NULL, '{}', [], [])
            ) t(claim_id, status, reason, is_withdrawn, caveat, payload_json, inputs, refused_by);
            CREATE TABLE _internal_claims AS SELECT 'acmg/carrier/digest/condition' claim_id,
                '{"identity":{"transcript":{"accession":"ENST1","version":2}}}' record_json
        """)
        db.execute("COPY claims TO ? (FORMAT PARQUET)", [str(root / "claims.parquet")])
    objects["v6/" + DB] = (folder / DB).read_bytes()
    objects["v6/shards/claims.parquet"] = (root / "claims.parquet").read_bytes()
    assets = {entry["path"]: data for entry, data in report(root)}
    with duckdb.connect(str(root / CATALOG)) as db:
        db.execute("""
            CREATE TABLE carrier_answers AS FROM (VALUES
                ('HFE','listing'),('HFE','listing'),('HFE','coverage_gap'),('HFE','method_limit'),
                ('HFE2','other')) t(gene,row_kind);
            CREATE TABLE marker_judgments AS SELECT 'CUR:opaque' entry_id, 'HFE' gene, ['gap'] AS limits;
            CREATE TABLE k_cds_models AS SELECT 'HFE' gene, 'ENST1.2' transcript_id;
            CREATE TABLE callable_spans AS FROM (VALUES
                ('chr6',99,100,true),('chr6',100,101,false),('chr6',104,105,true)) t(contig,start0,end0,callable);
            CREATE TABLE read_depth AS SELECT 'chr6' contig, 99 start0, 104 end0, 20 fragments;
            CREATE TABLE caller_repeats AS SELECT 'FXS_FMR1' locus_id, 'chr6' contig, 99 start0,
                100 end0, 'failed' refusal;
            CREATE TABLE caller_paralogs AS SELECT 'smn1' region, ['SMN1','SMN2'] genes,
                'chr6:99-100,chr7:300-400' span, 0 region_depth, 'failed_for_coverage' refusal;
            CREATE TABLE k_clinvar AS FROM (VALUES ('chr6:103:A:G','HFE:1'),
                ('chr19:41:AT:A','LDLR:1|LDLR-AS1:2')) t(allele_key,gene_info);
            CREATE TABLE record_alleles AS SELECT 'chr6:103:A:G' allele_key, '0/1' original_gt, 32 depth;
            CREATE TABLE coverage_gaps AS SELECT 'chr6' contig, 102 start0, 103 end0, 'HFE' gene,
                'uncovered' status, [{'original_gt':'0/1'}] AS variants;
            CREATE TABLE caller_sawfish AS SELECT 'chr19:41:AT:A' clinvar_key, 'DEL' svtype;
            CREATE TABLE medication_genetic_evidence AS SELECT 'Clopidogrel' medicine,
                'CYP2C19' required_gene, 'conflict' genetic_status, 'conflicting_methods' blocker_reason,
                'check both' limitations, 1.5 activity_score, 'uncertain' recommendation;
            CREATE TABLE k_gtex_eqtl AS SELECT 'HFE' gene_name;
            CREATE VIEW gtex_eqtl AS SELECT gene_name FROM k_gtex_eqtl;
            CREATE TABLE caller_starphase_pgx AS SELECT 'CYP2C19' gene, ['*2/*2'] allele_pairs,
                2 compared_changes, NULL::INTEGER places, 'unverified' caveat;
        """)
        db.execute("""
            COPY (SELECT 'HFE' gene_symbol, 'chr6' contig, 100 pos, 'refused' status, 'low' reason,
                'research limit' trap, 'unsealed' layer) TO ? (FORMAT PARQUET)
        """, [str(root / "research.parquet")])
    assets[CATALOG] = (root / CATALOG).read_bytes()
    assets["unsealed/manifest.json"] = b"{}"
    assets["unsealed/research.parquet"] = (root / "research.parquet").read_bytes()
    index = json.loads(assets["agent_index.json"])
    index["context"]["unavailable"] = {"caller_hla": {"status": "not_computed", "reason": "pack_not_delivered"}}
    index["tables"]["research"] = {"sha256": sha(assets["unsealed/research.parquet"])}
    for key in (CATALOG, "unsealed/manifest.json"):
        index["files"][key] = sha(assets[key])
    assets["agent_index.json"] = encode(index)
    digest = sha(assets["agent_index.json"])
    assets["donor_report.txt"] = f"Evidence index · agent_index.json · unsigned · SHA-256 {digest}\n".encode()
    package(client, (objects, manifest, target), 1, extra=[_plain(k, v) for k, v in assets.items()])
    sync(client)
    return client


def test_single_all_sources_readonly(release):
    root = release.destination
    before = files(root)
    for database in (DB, CATALOG):
        with DonorView(root, ASSAY, database=database) as view:
            assert view.query("""
                SELECT a.status, d.depth, u.trap FROM answers.main.claims a, donor.main.observations d,
                    memory.unsealed.research u WHERE a.claim_id='controls.marker/CUR:opaque'
            """) == [{"status": "refused", "depth": 12, "trap": "research limit"}]
            assert view.query("SELECT count(*) AS n FROM duckdb_databases() WHERE readonly") == [{"n": 2}]
            assert view.query("SELECT current_setting('enable_external_access') AS ext") == [{"ext": False}]
            for sql in ("INSERT INTO donor.main.observations VALUES (1)", "DROP TABLE memory.unsealed.research",
                        "DROP MACRO gene_dossier", "FROM read_parquet('x.parquet')", "SELECT 1; SELECT 2"):
                with pytest.raises(QueryRefused):
                    view.query(sql)
            rows = view.query("FROM gene_dossier('hFe')")
            inventory, = [r for r in rows if r["layer"] == "inventory"]
            assert json.loads(inventory["evidence"])["caller_hla"]["reason"] == "pack_not_delivered"
            assert any(r["source_table"] == "gtex_eqtl" for r in rows)
            assert sorted(json.loads(r["evidence"])["row_kind"] for r in rows if r["source_table"] == "carrier_answers") == [
                "coverage_gap", "listing", "listing", "method_limit"]
            assert any(r["claim_id"] == "controls.marker/CUR:opaque" and r["reason"] == "unassessed_base" for r in rows)
            assert any(r["caveat"] == "Limited scope." and r["status"] == "uncovered" for r in rows)
            assert any(r["claim_id"] == "acmg/carrier/digest/condition" and r["reason"] == "phase_open" for r in rows)
            assert not any(r["source_table"] == "_internal_claims" for r in rows)
            assert any(r["layer"] == "unsealed" and r["trap_warning"] == "research limit" for r in rows)
            assert "0/1" not in str(rows)
            assert view.query("FROM donor.main.record_alleles")[0]["original_gt"] == "0/1"
            assert any(r["source_table"] == "caller_sawfish" for r in view.query("FROM gene_dossier('LDLR')"))
            assert any("2+0" in (r["trap_warning"] or "") for r in view.query("FROM gene_dossier('SMN2')"))
    assert files(root) == before


def test_medication_follows_refused_dependencies_without_other_drugs(release):
    with DonorView(release.destination, ASSAY) as view:
        rows = view.query("FROM medication_dossier(?)", [" PiDoG "])
        assert {r["claim_id"] for r in rows if r["claim_id"]} == {
            "pgx_diplotype/CYP2C19", "pgx_polypharmacy/clopidogrel", "pgx_private_lof/CYP2C19"}
        assert any(r["reason"] == "dependency_refused" for r in rows)
        assert any(r["reason"] == "class_unmeasured" for r in rows)
        assert any(r["caveat"] == "Panel only." for r in rows)
        pgx, = [r for r in rows if r["source_table"] == "caller_starphase_pgx"]
        assert json.loads(pgx["evidence"])["allele_pairs"] == ["*2/*2"]
        assert "identity unverified" in pgx["trap_warning"] and "not counted" in pgx["trap_warning"]
        med, = [r for r in rows if r["source_table"] == "medication_genetic_evidence"]
        assert med["status"] == "conflict" and json.loads(med["evidence"])["activity_score"] == 1.5
        assert med["reason"] == "conflicting_methods" and med["trap_warning"] == "check both"
        assert view.query("FROM medication_dossier('%') WHERE layer='reader'")[0]["status"] == "missing"


def test_coverage_boundaries_gaps_and_withdrawal(release):
    with DonorView(release.destination, ASSAY) as view:
        rows = view.query("FROM coverage_at(?,?,?) WHERE layer<>'inventory'", ["chr6", 100, 104])
        assert {r["source_table"] for r in rows} >= {"caller_paralogs", "caller_repeats", "read_depth", "research"}
        states = {(r["start0"], r["coverage_state"]) for r in rows}
        assert {(99, "covered_ref"), (100, "uncovered"), (101, "refused"),
                (102, "withdrawn"), (103, "covered_ref")} <= states
        assert all(r["start0"] < 104 and r["end0"] > 99 for r in rows)
        assert "0/1" not in str(rows)
        assert any(r["source_table"] == "coverage_gaps" and r["evidence"] is None for r in rows)
        assert any("Withdrawn" in (r["trap_warning"] or "") for r in rows)
        assert not any(r["source_table"] == "caller_repeats" for r in view.query("FROM coverage_at('chr6',101,101)"))
        assert any(r["source_table"] == "caller_paralogs" and r["refusal"] == "failed_for_coverage"
                   for r in view.query("FROM coverage_at('chr7',301,301)"))
        gaps = view.query("FROM coverage_at('chr6',91,99) WHERE layer<>'inventory' ORDER BY start0")
        assert [(r["coverage_state"], r["start0"], r["end0"]) for r in gaps] == [
            ("blind", 90, 92), ("uncovered", 92, 94), ("missing", 94, 99)]
        for start, end in [(0, 1), (2, 1), (None, 1), (1, 1.5)]:
            with pytest.raises(QueryRefused):
                view.query("FROM coverage_at('chr6', ?, ?)", [start, end])


def test_unsealed_is_rechecked(release, fake_genome_sync):
    import shutil

    from genome_sync.activation import rebind

    root = fake_genome_sync.destination
    shutil.copytree(release.destination, root)
    rebind(root)
    with DonorView(root, ASSAY) as view:
        damage(next(root.rglob("research.parquet")))
        with pytest.raises(Refused, match="SHA-256"):
            view.query("FROM gene_dossier('HFE')")


def test_dual_macros_follow_sv_keys_and_show_both_sides_of_a_conflict():
    with duckdb.connect() as db:
        sources = {}
        for arm in ("sr", "hifi"):
            sources[arm] = (arm + "_answers", arm, arm + "_unsealed")
            db.execute(f"""
                ATTACH ':memory:' AS {arm};
                ATTACH ':memory:' AS {arm}_answers;
                CREATE SCHEMA memory.{arm}_unsealed;
                CREATE TABLE memory.{arm}_unsealed.regulatory AS SELECT 'LDLR' gene, '{arm} trap' trap;
                CREATE TABLE {arm}_answers.claims AS FROM (VALUES
                    ('pgx_diplotype/CYP2C19', 'value', '{arm} panel', []),
                    ('pgx_polypharmacy/clopidogrel', 'refused', NULL, ['pgx_diplotype/CYP2C19'])
                ) t(claim_id, status, caveat, refused_by);
            """)
        db.execute("""
            ATTACH ':memory:' AS combined;
            CREATE TABLE combined.answers AS SELECT 'pgx_diplotype/CYP2C19' question, 3 case_number;
            CREATE TABLE hifi.k_clinvar AS SELECT 'chr19:10:AT:A' allele_key, 'LDLR:1|LDLR-AS1:2' gene_info;
            CREATE TABLE hifi.caller_sawfish AS SELECT 'chr19:10:AT:A' clinvar_key, 'del' evidence_key;
            CREATE TABLE sr.caller_sv_genes AS SELECT 'LDLR' gene, 'sr-del' sv_evidence_key;
            CREATE TABLE sr.caller_sv_pairs AS SELECT 'sr-del' delly_evidence_key;
            CREATE TABLE combined.sv_comparison AS SELECT 'del' lr_key, ['sr-del'] sr_keys,
                'no independent confirmation' trap;
            SET enable_external_access=false;
            SET lock_configuration=true;
        """)
        install(db, sources)
        assert db.execute("""
            SELECT source_table, count(*) FROM gene_dossier('LDLR') GROUP BY 1 ORDER BY 1
        """).fetchall() == [("caller_sawfish", 1), ("caller_sv_genes", 1), ("caller_sv_pairs", 1),
                           ("k_clinvar", 1), ("regulatory", 2), ("sv_comparison", 1)]
        assert db.execute("""
            SELECT assay, sr_caveat, hifi_caveat, trap_warning FROM medication_dossier('clopidogrel')
            WHERE source_table='answers' OR caveat IS NOT NULL ORDER BY assay
        """).fetchall() == [("combined", None, None, "Assays differ. Do not choose a winner."),
                           ("hifi", None, "hifi panel", "hifi panel"), ("sr", "sr panel", None, "sr panel")]


def test_unsealed_rejects_other_journal(tmp_path):
    with duckdb.connect() as db:
        path = tmp_path / "table.parquet"
        db.execute("COPY (SELECT 'old' journal_sha256) TO ? (FORMAT PARQUET)", [str(path)])
        manifest = {"sample_id": "sample", "e_kernel": {"install": {"journal_sha256": "new", "withdrawal_epoch": 1}}}
        with pytest.raises(Refused, match="unsealed provenance mismatch"):
            load_unsealed(db, "unsealed", {"evidence": path}, manifest)
