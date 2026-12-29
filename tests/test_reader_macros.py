"""The live reader keeps every source pinned, including optional evidence."""

import io
import json
import os
from contextlib import ExitStack

import duckdb
import pytest
from conftest import clone, clone_file, make_fake_genome_sync, once
from test_native_activation import ASSAY, ask, make_delivery, package, sync
from test_paired_reader import LR, publish
from test_reader_evidence import bind_report, report
from test_sync_integration import _manifest, _plain, _write_results_withdrawal

from genome_sync.activation import open_store, target
from genome_sync.dossiers import install, load_unsealed
from genome_sync.reader import (
    DB,
    DonorView,
    PairedReader,
    QueryRefused,
    Reader,
    _Pin,
    _session_db,
)
from genome_sync.storage import Refused, SnapshotStaleWithdrawn, encode, load, sha

CAVEAT = "Copy count not settled."


@pytest.fixture(scope="module")
def seed(seed_root):
    def build(root):
        client = make_fake_genome_sync(root)
        publish(client, root / "sr", ASSAY)
        publish(client, root / "lr", LR, caveat=CAVEAT)
        sync(client)

    return once(seed_root, "reader_macros", build)


@pytest.fixture
def client(seed, fake_genome_sync):
    return clone(seed, fake_genome_sync, "results")


def damage(path):
    data, stamp = path.read_bytes(), path.stat().st_mtime_ns
    path.chmod(0o600)
    path.write_bytes(data[:-1] + bytes([data[-1] ^ 1]))
    os.utime(path, ns=(stamp, stamp))


@pytest.mark.parametrize("sql", [
    "SELECT refusal, '/private/secret' FROM claims",
    "SELECT * FROM private_missing_table",
    "SELECT 'private value' FROM (",
])
def test_cli_sanitizes_invalid_sql(client, sql):
    result = ask(client, sql, ASSAY)
    assert result.returncode == 1 and not result.stdout
    assert result.stderr.endswith("genome-sync: invalid SQL (syntax, table, or column error). No local data was disclosed.\n")
    assert "private" not in result.stderr and "query withheld" not in result.stderr


@pytest.mark.parametrize("sql", [
    "SELECT CAST('/private/secret' AS INTEGER)",
    "SELECT 2147483647 + 1",
    "FROM coverage_at('chr6',0,1)",
    "FROM coverage_at('chr6',2,1)",
])
def test_cli_sanitizes_invalid_sql_values(client, sql):
    result = ask(client, sql, ASSAY)
    assert result.returncode == 1 and not result.stdout
    assert result.stderr == "genome-sync: invalid SQL (value or range error). No local data was disclosed.\n"


@pytest.mark.parametrize("name", [DB, "claim_manifest.json", "claim_manifest.sig.json", "report_items.json"])
def test_cli_withholds_damaged_snapshot_even_for_invalid_sql(client, name):
    active = _manifest(client)["active_results"][ASSAY]
    folder = target(client.destination, ASSAY, active) if name == DB else client.destination / active["local_path"]
    damage(folder / name)
    with pytest.raises(Refused, match="SHA-256"):
        Reader(client.destination, ASSAY)
    result = ask(client, "SELECT refusal FROM claims", ASSAY)
    assert result.returncode == 1 and not result.stdout
    assert "query withheld. Check sync and local verification" in result.stderr
    assert "invalid SQL" not in result.stderr and "internal reader error" not in result.stderr
    assert str(client.destination) not in result.stderr


@pytest.mark.parametrize("stage", ["install", "select", "select_and_damage"])
def test_cli_macro_error_preserves_pin_failure_priority(client, monkeypatch, capsys, stage):
    from genome_sync import cli, dossiers

    def broken(*args, **kwargs):
        if stage == "select_and_damage":
            active = _manifest(client)["active_results"][ASSAY]
            damage(target(client.destination, ASSAY, active) / DB)
        raise duckdb.InternalException("private path and result")

    if stage == "install":
        monkeypatch.setattr(dossiers, "install", broken)
    else:
        monkeypatch.setattr(Reader, "_select", broken)
    monkeypatch.setattr("sys.stdin", io.StringIO("FROM gene_dossier('GENE')"))
    with pytest.raises(SystemExit) as stopped:
        cli._query([str(client.destination), ASSAY])
    out, err = capsys.readouterr()
    assert stopped.value.code == 1 and not out and "private" not in err
    assert "query withheld" in err
    assert ("internal reader error" in err) == (stage != "select_and_damage")
    assert ("Check sync" in err) == (stage == "select_and_damage")


def test_pin_rechecks_first_file_after_copying_second(client, tmp_path):
    store = open_store(client.destination)
    descriptor, chain = load(store.selector), store.replay()
    with ExitStack() as resources:
        pin = _Pin(store.root, descriptor, LR, resources)
        pin.copy(store, descriptor, "donor_report.txt", tmp_path / "first")
        pin.copy(store, descriptor, "agent_index.json", tmp_path / "second")
        pin.check_files(store, chain)
        damage(store.root / pin.record["local_path"] / "donor_report.txt")
        with pytest.raises(Refused, match="SHA-256"):
            pin.check_files(store, chain)


def test_single_and_paired_have_unified_databases(client, monkeypatch):
    from genome_sync import pair_identity

    sql = """
        SELECT s.depth AS sr_depth, h.depth AS hifi_depth, a.status, b.caveat
        FROM sr.main.claims a
        JOIN hifi.main.claims b ON a.claim_id=b.claim_id,
        sr.main.observations s, hifi.main.observations h
        WHERE a.gene='GENE'
    """
    root = client.destination
    before = files(root)
    with DonorView(root, ASSAY) as single:
        assert set(single.query("SELECT 1").freshness["database_sha256"]) == {ASSAY}
        assert single.query("SELECT count(*) AS n FROM duckdb_databases() WHERE readonly") == [{"n": 1}]
        assert single.query("SELECT depth FROM observations") == [{"depth": 12}]

    def match(db, manifests, aliases=None):
        assert set(manifests) == {"sr", "hifi"}
        db.execute("CREATE TEMP TABLE pair_identity AS SELECT 'same_donor' AS verdict")

    monkeypatch.setattr(pair_identity, "verify_pair", match)
    with PairedReader(root, sr=ASSAY, hifi=LR) as pair:
        answer = pair.query(sql)
        assert answer == [{"sr_depth": 12, "hifi_depth": 21, "status": "value", "caveat": CAVEAT}]
        assert set(answer.freshness["database_sha256"]) == {ASSAY, LR}
        assert pair.query("SELECT count(*) AS n FROM duckdb_databases() WHERE readonly") == [{"n": 2}]
        assert pair.query("FROM pair_identity") == [{"verdict": "same_donor"}]
        matches = pair.query("FROM gene_dossier('GENE')")
        assert {r["source_db"] for r in matches} == {"sr", "hifi"}
        assert [r["hifi_caveat"] for r in matches if r["hifi_caveat"]] == [CAVEAT]
        assert pair.query("SELECT evidence FROM gene_dossier('GENE')").freshness["caveats"][-1]["claim_id"] is None
    assert before == files(root)


def files(root):
    return {p: (p.stat().st_ino, p.stat().st_mtime_ns, sha(p.read_bytes()))
            for p in root.rglob("*") if p.suffix in (".duckdb", ".parquet", ".wal")}


def test_paired_discards_rows_after_database_changes_during_sql(client, monkeypatch):
    from genome_sync import pair_identity

    monkeypatch.setattr(
        pair_identity,
        "verify_pair",
        lambda db, manifests, aliases=None: db.execute(
            "CREATE TEMP TABLE pair_identity AS SELECT 'same_donor' AS verdict"
        ),
    )
    root = client.destination
    path = target(root, LR, _manifest(client)["active_results"][LR]) / DB
    with PairedReader(root, sr=ASSAY, hifi=LR) as view:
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
    with DonorView(root, LR) as view:
        path = target(root, LR, _manifest(client)["active_results"][LR]) / DB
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
    with DonorView(client.destination, ASSAY) as view:
        def withdraw(n):
            _write_results_withdrawal(client)
            sync(client)
            return n

        view._db.create_function("withdraw_now", withdraw, ["BIGINT"], "BIGINT", side_effects=True)
        with pytest.raises(SnapshotStaleWithdrawn):
            view.query("SELECT withdraw_now(count(*)) FROM gene_dossier('GENE')")


def test_database_without_report_sidecars(fake_genome_sync, tmp_path):
    package(fake_genome_sync, make_delivery(tmp_path / "kernel"), 1)
    sync(fake_genome_sync)
    with DonorView(fake_genome_sync.destination, ASSAY) as view:
        row, = view.query("FROM gene_dossier(?) WHERE layer='answers'", [" gene "])
        assert row["source_table"] == "claims" and json.loads(row["evidence"])["val"] == 7
        for query in ("gene_dossier('ABSENT')", "medication_dossier('unknown')", "coverage_at('chr1',1,2)"):
            row, = view.query(f"FROM {query} WHERE status='missing'")
            assert row["status"] == "missing" and row["evidence"] is None


def _build_release(root):
    """Sign claims after adding native claim shapes. Bind the optional report separately."""
    client = make_fake_genome_sync(root)
    folder = root / "kernel"
    objects, manifest, target = make_delivery(folder)
    with duckdb.connect(str(folder / DB)) as db:
        db.execute("""
            CREATE OR REPLACE TABLE _internal_claims AS
            SELECT claim_id, status, reason, is_withdrawn, caveat, payload_json, inputs, refused_by,
                   IF(claim_id='acmg/carrier/digest/condition',
                      '{"identity":{"transcript":{"accession":"ENST1","version":2}}}', NULL) AS record_json,
                   'signed_claim' AS evidence_tier
            FROM (VALUES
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
                ('pgx_phenotype/CYP2C19', 'value', NULL, false, NULL, '{"phenotype":"Poor Metabolizer"}', [], []),
                ('pgx_polypharmacy/abacavir', 'uncovered', NULL, false, NULL, NULL, ['pgx_diplotype/HLA-B'], []),
                ('cpic_hla/HLA-B', 'value', NULL, false, NULL,
                    '{"answers":[{"drugs":["abacavir"],"result":"*57:01 positive"}]}', [], []),
                ('pgx_polypharmacy/codeine', 'refused', 'dependency_refused', false, NULL, NULL,
                    [], ['pgx_diplotype/CYP2D6']),
                ('pgx_phenotype/CYP2D6', 'value', NULL, false, NULL, '{"phenotype":"Poor Metabolizer"}', [], []),
                ('resolution_fiber/CYP2D6', 'value', NULL, false, NULL,
                    '{"possible_interpretations":[{"diplotype":"*4/*5"},{"diplotype":"*3/*6"}]}', [], []),
                ('pgx_polypharmacy/gentamicin', 'refused', 'dependency_refused', false, NULL, NULL,
                    ['pgx_diplotype/MT-RNR1'], []),
                ('pgx_mito/MT-RNR1', 'value', NULL, false, NULL, '{"m.1555A>G":"carried"}', [], []),
                ('acmg/PP3/digest', 'value', NULL, false, NULL, '{"gene":"CYP2C19"}', [], []),
                ('pgx_private_lof/CYP2C19', 'refused', 'class_unmeasured', false, NULL, NULL, [], []),
                ('pgx_diplotype/CYP2B6', 'value', NULL, false, NULL, '{}', [], [])
            ) t(claim_id, status, reason, is_withdrawn, caveat, payload_json, inputs, refused_by);
            CREATE OR REPLACE VIEW claims AS SELECT * EXCLUDE (record_json, evidence_tier) FROM _internal_claims;
            CREATE VIEW assessed_scope AS SELECT *, 0.75 AS measured_coverage_fraction,
                ['limited scope'] AS assay_limits FROM claims;
            CREATE VIEW clinical_findings AS FROM claims WHERE status='value';
            CREATE VIEW uncertain_items AS FROM claims WHERE status<>'value';
            CREATE TABLE carrier_answers AS SELECT gene, row_kind, 'rule_judgment_unsigned' AS evidence_tier FROM (VALUES
                ('HFE','listing'),('HFE','listing'),('HFE','coverage_gap'),('HFE','method_limit'),
                ('HFE2','other')) t(gene,row_kind);
            CREATE TABLE marker_judgments AS SELECT 'CUR:opaque' entry_id, 'HFE' gene, 'approved' status,
                'rule_judgment_unsigned' AS evidence_tier;
            CREATE TABLE allele_model_contacts AS SELECT 'chr6:26092913:G:A' allele_key, 'homozygous_alt' zygosity,
                'chr6' contig, 26092684 start0, 26092960 end0, 'HFE' gene, 'derived_lookup' AS evidence_tier;
            CREATE TABLE k_cds_models AS SELECT 'HFE' gene, 'ENST1.2' transcript_id, 'knowledge_reference' AS evidence_tier;
            CREATE TABLE callable_spans AS SELECT contig, start0, end0, callable, 'donor_observation' AS evidence_tier FROM (VALUES
                ('chr6',99,100,true),('chr6',100,101,false),('chr6',104,105,true),
                ('chr6',26092684,26092912,true)) t(contig,start0,end0,callable);
            CREATE TABLE read_depth AS SELECT 'chr6' contig, 99 start0, 104 end0, 20 fragments,
                'donor_observation' AS evidence_tier;
            CREATE TABLE caller_repeats AS SELECT 'FXS_FMR1' locus_id, 'chr6' contig, 99 start0,
                100 end0, 'failed' refusal, 'donor_observation' AS evidence_tier;
            CREATE TABLE caller_paralogs AS SELECT 'smn1' region, ['SMN1','SMN2'] genes,
                'chr6:99-100,chr7:300-400' span, 0 region_depth, 'failed_for_coverage' refusal,
                'donor_observation' AS evidence_tier;
            CREATE TABLE k_clinvar AS SELECT allele_key, gene_info, 'knowledge_reference' AS evidence_tier FROM (VALUES
                ('chr6:103:A:G','HFE:1'), ('chr19:41:AT:A','LDLR:1|LDLR-AS1:2')) t(allele_key,gene_info);
            CREATE TABLE record_alleles AS SELECT 'chr6:103:A:G' allele_key, '0/1' original_gt, 32 depth,
                'donor_observation' AS evidence_tier;
            CREATE TABLE coverage_gaps AS SELECT 'chr6' contig, 102 start0, 103 end0, 'HFE' gene,
                'uncovered' status, [{'original_gt':'0/1'}] AS variants, 'derived_lookup' AS evidence_tier;
            CREATE TABLE caller_sawfish AS SELECT 'chr19:41:AT:A' clinvar_key, 'DEL' svtype,
                'donor_observation' AS evidence_tier;
            CREATE TABLE medication_genetic_evidence AS SELECT 'Clopidogrel' medicine,
                'CYP2C19' required_gene, 'conflict' genetic_status, 'conflicting_methods' blocker_reason,
                'check both' limitations, 1.5 activity_score, 'uncertain' recommendation,
                'rule_judgment_unsigned' AS evidence_tier;
            CREATE TABLE k_gtex_eqtl AS SELECT 'HFE' gene_name, 'knowledge_reference' AS evidence_tier;
            CREATE TABLE k_esm_cambrian_6b AS SELECT 'CYP2C19' gene, 'knowledge_reference' AS evidence_tier;
            CREATE TABLE caller_pgx_guidance AS SELECT chemical, gene, listed, 'donor_observation' AS evidence_tier FROM (VALUES
                ('clopidogrel','CYP2C19',NULL), ('other','CYP2C19',true)) t(chemical,gene,listed);
            CREATE VIEW gtex_eqtl AS SELECT gene_name FROM k_gtex_eqtl;
            CREATE TABLE caller_starphase_pgx AS SELECT 'CYP2C19' gene, ['*2/*2'] allele_pairs,
                2 compared_changes, NULL::INTEGER places, 'unverified' caveat, 'donor_observation' AS evidence_tier;
        """)
        db.execute("COPY claims TO ? (FORMAT PARQUET)", [str(root / "claims.parquet")])
        db.execute("""
            COPY (SELECT 'HFE' gene_symbol, 'chr6' contig, 100 pos, 'refused' status, 'low' reason,
                'research limit' trap, 'unsealed' layer) TO ? (FORMAT PARQUET)
        """, [str(root / "research.parquet")])
    objects["v6/" + DB] = (folder / DB).read_bytes()
    objects["v6/shards/claims.parquet"] = (root / "claims.parquet").read_bytes()
    assets = {entry["path"]: data for entry, data in report(root)}
    assets["unsealed/manifest.json"] = b"{}"
    assets["unsealed/research.parquet"] = (root / "research.parquet").read_bytes()
    index = json.loads(assets["agent_index.json"])
    index["context"]["unavailable"] = {"caller_hla": {"status": "not_computed", "reason": "pack_not_delivered"}}
    index["tables"]["research"] = {"sha256": sha(assets["unsealed/research.parquet"])}
    index["files"]["unsealed/manifest.json"] = sha(assets["unsealed/manifest.json"])
    assets["agent_index.json"] = encode(index)
    bind_report(assets)
    package(client, (objects, manifest, target), 1, extra=[_plain(k, v) for k, v in assets.items()])
    sync(client)


@pytest.fixture
def release(seed_root, tmp_path):
    # A query writes its cursor into the store. Each test therefore reads its own clone.
    root = tmp_path / "release"
    root.mkdir()
    return clone(once(seed_root, "dossier", _build_release), make_fake_genome_sync(root), "results")


def test_single_all_sources_readonly(release):
    root = release.destination
    before = files(root)
    with DonorView(root, ASSAY) as view:
        assert view.query("""
            SELECT a.status, d.depth, u.trap FROM genome.main.claims a, genome.main.observations d,
                memory.unsealed.research u WHERE a.claim_id='controls.marker/CUR:opaque'
        """) == [{"status": "refused", "depth": 12, "trap": "research limit"}]
        assert view.query("SELECT database_name FROM duckdb_databases() WHERE readonly ORDER BY 1") == [
            {"database_name": name} for name in ("genome", "memory")]
        assert view.query("SELECT current_setting('enable_external_access') AS ext") == [{"ext": False}]
        for sql in ("INSERT INTO genome.main.observations VALUES (1, 'donor_observation')", "DROP TABLE memory.unsealed.research",
                    "DROP MACRO gene_dossier", "FROM read_parquet('x.parquet')", "SELECT 1; SELECT 2"):
            with pytest.raises(QueryRefused):
                view.query(sql)
        rows = view.query("FROM gene_dossier('hFe')")
        inventory, = view.query("FROM unavailable_sources()")
        assert json.loads(inventory["evidence"])["caller_hla"]["reason"] == "pack_not_delivered"
        assert {r["source_table"] for r in rows} == {
            "claims", "carrier_answers", "caller_sawfish", "research", "coverage_gaps"}
        assert not any(r["status"] == "approved" for r in rows)
        assert view.query("FROM genome.main.gtex_eqtl") == [{"gene_name": "HFE"}]
        assert sorted(json.loads(r["evidence"])["row_kind"] for r in rows if r["source_table"] == "carrier_answers") == [
            "coverage_gap", "listing", "method_limit"]
        assert any(r["claim_id"] == "controls.marker/CUR:opaque" and r["reason"] == "unassessed_base" for r in rows)
        assert any(r["caveat"] == "Limited scope." and r["status"] == "uncovered" for r in rows)
        assert any(r["claim_id"] == "acmg/carrier/digest/condition" and r["reason"] == "phase_open" for r in rows)
        assert not any(r["source_table"] == "_internal_claims" for r in rows)
        assert any(r["layer"] == "unsealed" and r["trap_warning"] == "research limit" for r in rows)
        assert "0/1" not in str(rows)
        assert view.query("FROM genome.main.record_alleles")[0]["original_gt"] == "0/1"
        assert any(r["source_table"] == "caller_sawfish" for r in view.query("FROM gene_dossier('LDLR')"))
        assert any("2+0" in (r["trap_warning"] or "") for r in view.query("FROM gene_dossier('SMN2')"))
    assert files(root) == before


def test_medication_follows_refused_dependencies_without_other_drugs(release):
    with DonorView(release.destination, ASSAY) as view:
        rows = view.query("FROM medication_dossier(?)", [" PiDoG "])
        assert rows[0]["claim_id"] == "pgx_polypharmacy/clopidogrel"
        assert [r["source_table"] for r in rows] == ["claims"] * 4 + [
            "medication_genetic_evidence", "caller_pgx_guidance", "caller_starphase_pgx"]
        assert json.loads(rows[5]["evidence"])["listed"] is None
        assert {r["claim_id"] for r in rows if r["claim_id"]} == {
            "pgx_diplotype/CYP2C19", "pgx_polypharmacy/clopidogrel", "pgx_private_lof/CYP2C19",
            "pgx_phenotype/CYP2C19"}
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
        unknown, = view.query("FROM medication_dossier('Plavix')")
        assert unknown["status"] == "missing" and unknown["reason"] == "No drug name matches. Try the generic name."
        assert view.query("SELECT reason FROM gene_dossier('UNKNOWN') WHERE status='missing'") == [
            {"reason": "No matching evidence."}]
        assert view.query("SELECT claim_id FROM gene_dossier('CYP2C19') WHERE claim_id LIKE 'acmg/%'") == [
            {"claim_id": "acmg/PP3/digest"}]


def test_medication_returns_signed_gene_results_even_when_the_drug_is_unresolved(release):
    with DonorView(release.destination, ASSAY) as view:
        def values(drug):
            rows = view.query("FROM medication_dossier(?)", [drug])
            assert not any((r["claim_id"] or "").startswith("acmg/") or
                           r["source_table"] == "k_esm_cambrian_6b" for r in rows)
            return {r["claim_id"]: json.loads(json.loads(r["evidence"])["payload_json"])
                    for r in rows if r["layer"] == "answers" and r["status"] == "value"}

        assert values("abacavir") == {"cpic_hla/HLA-B": {
            "answers": [{"drugs": ["abacavir"], "result": "*57:01 positive"}]}}
        assert values("codeine") == {
            "pgx_phenotype/CYP2D6": {"phenotype": "Poor Metabolizer"},
            "resolution_fiber/CYP2D6": {"possible_interpretations": [{"diplotype": "*4/*5"}, {"diplotype": "*3/*6"}]},
        }
        assert values("clopidogrel")["pgx_phenotype/CYP2C19"]["phenotype"] == "Poor Metabolizer"
        assert values("gentamicin") == {"pgx_mito/MT-RNR1": {"m.1555A>G": "carried"}}


def test_model_contact_matches_variant_not_exon(release):
    with DonorView(release.destination, ASSAY) as view:
        clean = view.query("FROM coverage_at('chr6',26092900,26092900)")
        assert any(r["coverage_state"] == "covered_ref" for r in clean)
        assert not any(r["source_table"] in ("allele_model_contacts", "context.unavailable") for r in clean)
        assert "homozygous_alt" not in str(clean) and "mimic homozygosity" not in str(clean)
        hit, = view.query("FROM coverage_at('chr6',26092913,26092913) WHERE source_table='allele_model_contacts'")
        assert (hit["start0"], hit["end0"]) == (26092912, 26092913)
        assert json.loads(hit["evidence"])["zygosity"] == "homozygous_alt"
        assert "mimic homozygosity" in hit["trap_warning"]


def test_gene_dossier_prioritizes_calls_and_summarizes_disjoint_spans():
    with duckdb.connect() as db:
        db.execute("""
            ATTACH ':memory:' AS sr;
            CREATE SCHEMA memory.sr_unsealed;
            CREATE TABLE sr.claims AS SELECT 'gene/HFE' claim_id, 'value' status;
            CREATE TABLE sr.caller_repeats AS SELECT 'HFE' gene;
            CREATE TABLE memory.sr_unsealed.research AS SELECT 'HFE' gene;
            CREATE TABLE sr.k_cds_models AS SELECT 'chr6' contig, 100 start0, 200 end0, 'HFE' gene;
            CREATE TABLE sr.callable_spans AS FROM (VALUES
                ('chr6',100,110,true), ('chr6',190,200,true), ('chr6',200,300,true)
            ) t(contig,start0,end0,callable);
            CREATE TABLE sr.base_dispositions AS SELECT 'HFE' gene;
            CREATE VIEW sr.sites AS FROM sr.base_dispositions;
            CREATE VIEW sr.base_sites AS FROM sr.base_dispositions;
            CREATE VIEW sr.dispositions AS FROM sr.base_dispositions;
            CREATE VIEW sr.observed_alleles AS FROM sr.base_dispositions;
        """)
        install(db, {"sr": ("sr", "sr_unsealed", frozenset({"claims"}))})
        rows = db.execute("SELECT source_table,start0,end0,evidence FROM gene_dossier('HFE')").fetchall()
        assert [row[0] for row in rows] == [
            "claims", "caller_repeats", "research", "base_dispositions", "callable_spans"]
        assert rows[-1][1:3] == (None, None)
        assert json.loads(rows[-1][-1]) == {"spans": 2}
        assert db.execute("FROM unavailable_sources()").fetchall() == []


def test_coverage_boundaries_gaps_and_withdrawal(release):
    with DonorView(release.destination, ASSAY) as view:
        rows = view.query("FROM coverage_at(?,?,?) WHERE layer<>'inventory'", ["chr6", 100, 104])
        assert {r["source_table"] for r in rows} >= {"caller_paralogs", "caller_repeats", "read_depth", "research"}
        research, = [r for r in rows if r["source_table"] == "research"]
        assert (research["start0"], research["end0"]) == (99, 100)
        assert not view.query("FROM coverage_at('chr6',101,101) WHERE source_table='research'")
        states = {(r["start0"], r["coverage_state"]) for r in rows}
        calls = [r for r in rows if (r["claim_id"] or "").startswith("site_call/")]
        assert len(calls) == 3 and {r["source_table"] for r in calls} == {"claims"}
        by_start = {r["start0"]: r["evidence"] for r in calls}
        finding = json.loads(by_start[103])
        assert finding["also_in"] == ["assessed_scope", "clinical_findings"]
        assert finding["measured_coverage_fraction"] == 0.75 and finding["assay_limits"] == ["limited scope"]
        assert json.loads(by_start[101])["also_in"] == ["assessed_scope", "uncertain_items"]
        assert by_start[102] is None
        assert {(99, "covered_ref"), (100, "uncovered"), (101, "refused"),
                (102, "withdrawn"), (103, "covered_ref")} <= states
        assert [r["source_table"] for r in rows if r["status"] == "unplaced"] == ["caller_sawfish"]
        assert all(r["start0"] < 104 and r["end0"] > 99 for r in rows if r["status"] != "unplaced")
        assert "0/1" not in str(rows)
        assert any(r["source_table"] == "coverage_gaps" and r["evidence"] is None for r in rows)
        assert any("Withdrawn" in (r["trap_warning"] or "") for r in rows)
        assert not any(r["source_table"] == "caller_repeats" for r in view.query("FROM coverage_at('chr6',101,101)"))
        assert any(r["source_table"] == "caller_paralogs" and r["refusal"] == "failed_for_coverage"
                   for r in view.query("FROM coverage_at('chr7',301,301)"))
        gaps = view.query("""FROM coverage_at('chr6',91,99) WHERE layer<>'inventory'
                             AND status IS DISTINCT FROM 'unplaced' ORDER BY start0""")
        assert [(r["coverage_state"], r["start0"], r["end0"]) for r in gaps] == [
            ("blind", 90, 92), ("uncovered", 92, 94), ("missing", 94, 99)]
        for start, end in [(0, 1), (2, 1), (None, 1), (1, 1.5)]:
            with pytest.raises(QueryRefused):
                view.query("FROM coverage_at('chr6', ?, ?)", [start, end])


@pytest.mark.parametrize("macro", ["_dossier('HFE')", "_coverage('chr6',99,100)"])
def test_helper_caveat_when_projection_omits_claims(release, macro):
    with Reader(release.destination, ASSAY) as view:
        rows = view.query(f"SELECT evidence FROM {macro} WHERE source_table='research'")
        assert rows and any("standard caveat columns" in c["caveat"] for c in rows.freshness["caveats"])


@pytest.fixture
def structural():
    with duckdb.connect() as db:
        db.execute("""
            ATTACH ':memory:' AS genome;
            CREATE TABLE genome.claims AS FROM (VALUES
                ('site_call/chr1:5000:A:G','refused','withdrawn',true),
                ('sv/retired','refused','withdrawn',true)
            ) t(claim_id,status,reason,is_withdrawn);
            CREATE TABLE genome.callable_spans AS SELECT 'chr1' contig,1500 start0,2500 end0,true callable;
            CREATE TABLE genome.gvcf_blocks (contig VARCHAR, raw_start0 BIGINT, raw_end0 BIGINT, original_gt VARCHAR);
            CREATE TABLE genome.k_cds_models AS SELECT 'chr1' contig,1900 start0,2100 end0,'HFE' gene,'T' transcript_id;
            CREATE TABLE genome.caller_sv (
                contig VARCHAR, start0 BIGINT, end0 BIGINT, vcf_pos1 BIGINT, vcf_end1 BIGINT, svtype VARCHAR,
                mate_contig VARCHAR, mate_pos1 BIGINT, caller VARCHAR, caller_status VARCHAR DEFAULT 'recorded',
                gt_indices VARCHAR DEFAULT '0/1', signed_rule_reason VARCHAR, result_id VARCHAR
            );
        """)
        install(db, {"single": ("genome", "unsealed", frozenset({"claims"}))})
        yield db


@pytest.mark.parametrize("kind,end", [("INS", 2002), ("BND", 2001), ("TRA", 2001)])
def test_structural_call_surfaces_under_callable_gene(structural, kind, end):
    db = structural
    if kind == "INS":
        db.execute("""INSERT INTO genome.caller_sv (contig,start0,end0,vcf_pos1,vcf_end1,svtype,caller,signed_rule_reason)
                      VALUES ('chr1',NULL,NULL,2001,2002,'INS','dysgu','empty_alt')""")
    else:
        db.execute("""INSERT INTO genome.caller_sv (contig,start0,end0,vcf_pos1,vcf_end1,svtype,mate_contig,mate_pos1)
                      VALUES ('chr9',99,100,100,9000,?,'chr1',2001)""", [kind])
        assert db.execute("SELECT start0,end0 FROM coverage_at('chr9',100,100) WHERE source_table='caller_sv'").fetchall() == [(99, 100)]
        assert not db.execute("FROM coverage_at('chr9',101,101) WHERE source_table='caller_sv'").fetchall()
    for query in ("coverage_at('chr1',2001,2001)", "gene_dossier('HFE')"):
        assert db.execute(f"FROM {query} WHERE coverage_state='covered_ref'").fetchall()
        assert db.execute(f"""
            SELECT contig,start0,end0,status,evidence->>'gt_indices',evidence->>'svtype',evidence->>'signed_rule_reason'
            FROM {query} WHERE source_table='caller_sv'
        """).fetchall() == [("chr1", 2000, end, "recorded", "0/1", kind, "empty_alt" if kind == "INS" else None)]
    assert not db.execute(f"FROM coverage_at('chr1',{end+1},{end+1}) WHERE source_table='caller_sv'").fetchall()


def test_structural_offsets_unplaced_and_explicit_withdrawal(structural):
    db = structural
    db.execute("""INSERT INTO genome.caller_sv (contig,start0,end0,vcf_pos1,vcf_end1,svtype,result_id) VALUES
        ('chr1',NULL,NULL,2002,2004,'CNV',NULL), ('chr1',2000,NULL,1997,2003,'DEL',NULL),
        ('chr1',NULL,NULL,2001,9000,'BND',NULL), ('chr1',NULL,NULL,NULL,NULL,'INS',NULL),
        ('chr1',1999,2005,1999,2006,'DEL','sv/retired')""")
    for query in ("coverage_at('chr1',2001,2001)", "gene_dossier('HFE')"):
        rows = db.execute(f"""SELECT start0,end0,status,coverage_state,evidence IS NULL
            FROM {query} WHERE source_table='caller_sv' ORDER BY start0,end0""").fetchall()
        assert rows[:4] == [(1999, 2005, "recorded", "withdrawn", True),
                            (2000, 2001, "recorded", None, False), (2000, 2003, "recorded", None, False),
                            (2000, 2004, "recorded", None, False)]
        assert len(rows) == 5 and rows[-1][:3] == (None, None, "unplaced")
    for query in ("coverage_at('chr2',1,1)", "gene_dossier('ABSENT')"):
        assert db.execute(f"SELECT status FROM {query} ORDER BY 1").fetchall() == [("missing",), ("unplaced",)]


def test_reference_block_mask_depends_on_the_queried_interval(structural):
    structural.execute("INSERT INTO genome.gvcf_blocks VALUES ('chr1',1000,9000,'0/0')")
    sql = """SELECT coverage_state, evidence->>'original_gt' FROM coverage_at('chr1',?,?)
             WHERE source_table='gvcf_blocks'"""
    assert structural.execute(sql, [2001, 2001]).fetchall() == [(None, "0/0")]
    assert structural.execute(sql, [2001, 5000]).fetchall() == [(None, "0/0")]
    assert structural.execute(sql, [2001, 5001]).fetchall() == [("withdrawn", None)]
    assert structural.execute(sql, [5001, 5001]).fetchall() == [("withdrawn", None)]


def test_withdrawn_snv_does_not_withdraw_a_spanning_deletion(structural):
    db = structural
    db.execute("""
        INSERT INTO genome.caller_sv (contig,start0,end0,svtype) VALUES ('chr1',1000,900000,'DEL');
        INSERT INTO genome.callable_spans VALUES ('chr1',1000,900000,true);
    """)
    assert db.execute("""SELECT source_table,coverage_state,evidence->>'gt_indices'
        FROM coverage_at('chr1',700001,700001) ORDER BY 1""").fetchall() == [
            ("callable_spans", "covered_ref", None), ("caller_sv", None, "0/1")]
    assert db.execute("""SELECT source_table,evidence IS NULL FROM coverage_at('chr1',5001,5001)
        WHERE coverage_state='withdrawn' ORDER BY 1""").fetchall() == [("callable_spans", True), ("claims", True)]
    assert db.execute("SELECT evidence->>'gt_indices' FROM gene_dossier('HFE') WHERE source_table='caller_sv'").fetchall() == [("0/1",)]


def test_unsealed_is_rechecked(release, fake_genome_sync):
    import shutil

    from genome_sync.activation import rebind

    root = fake_genome_sync.destination
    shutil.copytree(release.destination, root, copy_function=clone_file)
    rebind(root)
    with DonorView(root, ASSAY) as view:
        damage(next(root.rglob("research.parquet")))
        with pytest.raises(Refused, match="SHA-256"):
            view.query("FROM gene_dossier('HFE')")


def test_dual_macros_follow_sv_keys_and_show_both_sides_of_a_conflict():
    with duckdb.connect() as db:
        sources = {}
        for arm in ("sr", "hifi"):
            sources[arm] = (arm, arm + "_unsealed", frozenset({"claims"}))
            db.execute(f"""
                ATTACH ':memory:' AS {arm};
                CREATE SCHEMA memory.{arm}_unsealed;
                CREATE TABLE memory.{arm}_unsealed.regulatory AS SELECT 'LDLR' gene, '{arm} trap' trap;
                CREATE TABLE {arm}.claims AS FROM (VALUES
                    ('pgx_diplotype/CYP2C19', 'value', '{arm} panel', []),
                    ('cpic_hla/HLA-B', 'value', '{arm} typing', []),
                    ('pgx_polypharmacy/abacavir', 'uncovered', NULL, ['pgx_diplotype/HLA-B']),
                    ('pgx_polypharmacy/clopidogrel', 'refused', NULL, ['pgx_diplotype/CYP2C19'])
                ) t(claim_id, status, caveat, refused_by);
            """)
        db.execute("""
            CREATE TABLE hifi.k_clinvar AS SELECT 'chr19:10:AT:A' allele_key, 'LDLR:1|LDLR-AS1:2' gene_info;
            CREATE TABLE hifi.caller_sawfish AS SELECT 'chr19:10:AT:A' clinvar_key, 'del' evidence_key;
            CREATE TABLE sr.caller_sv_genes AS SELECT 'LDLR' gene, 'sr-del' sv_evidence_key;
            CREATE TABLE sr.caller_sv_pairs AS SELECT 'sr-del' delly_evidence_key;
            SET enable_external_access=false;
            SET lock_configuration=true;
        """)
        install(db, sources)
        assert db.execute("""
            SELECT source_table, count(*) FROM gene_dossier('LDLR') GROUP BY 1 ORDER BY 1
        """).fetchall() == [("caller_sawfish", 1), ("caller_sv_genes", 1), ("caller_sv_pairs", 1),
                           ("regulatory", 2)]
        assert db.execute("""
            SELECT assay, sr_caveat, hifi_caveat, trap_warning FROM medication_dossier('clopidogrel')
            WHERE caveat IS NOT NULL ORDER BY assay
        """).fetchall() == [("hifi", None, "hifi panel", "hifi panel"), ("sr", "sr panel", None, "sr panel")]
        assert db.execute("""
            SELECT assay, status, trap_warning FROM medication_dossier('abacavir')
            WHERE claim_id = 'cpic_hla/HLA-B' ORDER BY assay
        """).fetchall() == [("hifi", "value", "hifi typing"), ("sr", "value", "sr typing")]


def test_unsealed_larger_than_memory_and_spill_is_readable(tmp_path, monkeypatch):
    from genome_sync import reader

    path = tmp_path / "large.parquet"
    with duckdb.connect() as writer:
        writer.execute("""COPY (SELECT i AS a, hash(i) AS b, 'HFE' gene FROM range(8000000) r(i))
                          TO ? (FORMAT PARQUET)""", [str(path)])
    monkeypatch.setitem(reader._CONFIG, "memory_limit", "60MB")
    monkeypatch.setattr(reader, "MAX_TEMP_DIRECTORY_SIZE", "40MB")
    manifest = {"sample_id": "sample", "e_kernel": {"install": {"journal_sha256": "j", "withdrawal_epoch": 1}}}
    with _session_db(tmp_path, [("unsealed", {"large": path}, manifest)]) as db:
        assert db.execute("SELECT b=hash(a) FROM memory.unsealed.large WHERE a=7999999").fetchall() == [(True,)]


def test_unsealed_rejects_other_journal(tmp_path):
    with duckdb.connect() as db:
        path = tmp_path / "table.parquet"
        db.execute("COPY (SELECT 'old' journal_sha256) TO ? (FORMAT PARQUET)", [str(path)])
        manifest = {"sample_id": "sample", "e_kernel": {"install": {"journal_sha256": "new", "withdrawal_epoch": 1}}}
        with pytest.raises(Refused, match="unsealed provenance mismatch"):
            load_unsealed(db, "unsealed", {"evidence": path}, manifest)
