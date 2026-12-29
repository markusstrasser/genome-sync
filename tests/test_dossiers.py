"""Exercise dossier ordering and labels against native and sparse DuckDB schemas."""

import json

import duckdb
import pytest

from genome_sync.dossiers import install
from genome_sync.reader import _CONFIG


@pytest.fixture
def db():
    with duckdb.connect(config=_CONFIG) as conn:
        conn.execute("""
            ATTACH ':memory:' AS answers;
            ATTACH ':memory:' AS donor;
            CREATE TABLE answers.claims (
                claim_id VARCHAR, status VARCHAR, reason VARCHAR, is_withdrawn BOOLEAN, payload_json VARCHAR,
                inputs VARCHAR[] DEFAULT []
            );
        """)
        yield conn


def single(db):
    install(db, {"single": ("answers", "donor", "unsealed")})


def test_large_gene_starts_with_the_screen_and_keeps_criteria_and_controls(db):
    db.execute("""
        INSERT INTO answers.claims VALUES
          ('acmg/sf.truncating_only/TTN','refused','qualification_unresolved',false,NULL,
           ['controls.fingerprint/sample','controls.sample_qc/sample']),
          ('controls.fingerprint/sample','value',NULL,false,'1',[]),
          ('controls.sample_qc/sample','value',NULL,false,'1',[]),
          ('acmg/criteria/opaque','value',NULL,false,'{"gene":"TTN"}',[]),
          ('scope_coverage/TTN|cds_splice|SR','value',NULL,false,'{"counts":[109422,103321,0,6101]}',[]);
        INSERT INTO answers.claims SELECT 'acmg/BA1/' || i, 'value', NULL, false,
            json_object('gene','TTN','detail',repeat('x',2000)), [] FROM range(32) r(i);
        CREATE TABLE donor.carrier_answers AS FROM (VALUES
            ('TTN','method_limit'), ('TTN','listing')) t(gene,row_kind)
    """)
    single(db)
    result = db.execute("FROM gene_dossier('TTN')")
    rows = [dict(zip([c[0] for c in result.description], row)) for row in result.fetchall()]
    data = json.dumps(rows).encode()
    assert len(data) > 57_600 and b"acmg/sf.truncating_only/TTN" in data[:1024]
    assert json.loads(rows[0]["evidence"])["row_kind"] == "method_limit"
    ids = [row["claim_id"] for row in rows]
    assert ids[1:4] == ["acmg/sf.truncating_only/TTN", "scope_coverage/TTN|cds_splice|SR", None]
    assert len(ids[4:]) == 35 and all(key.startswith(("acmg/BA1/", "acmg/criteria/", "controls.")) for key in ids[4:])


def test_combined_screens_precede_site_and_structural_comparisons(db):
    db.execute("""
        ATTACH ':memory:' AS hifi_answers;
        ATTACH ':memory:' AS combined;
        INSERT INTO answers.claims VALUES
            ('acmg/sf.truncating_only/TTN','refused','qualification_unresolved',false,NULL,[]),
            ('sv_str_roh.dark_paralogs/TTN','value',NULL,false,'2',[]);
        INSERT INTO answers.claims SELECT 'site_call/chr2:' || i || ':A:C', 'value', NULL, false, '0', [] FROM range(40) r(i);
        CREATE TABLE hifi_answers.claims AS FROM answers.claims;
        CREATE TABLE donor.k_clinvar AS SELECT 'TTN' gene, 'chr2:' || (i+1) || ':A:C' allele_key FROM range(40) r(i);
        CREATE TABLE combined.answers AS SELECT claim_id question, 7 case_number, claim_id sr_claim, claim_id hifi_claim
            FROM answers.claims UNION ALL SELECT 'acmg/carrier/TTN/condition', 2, NULL, NULL;
        CREATE TABLE combined.sv_comparison AS SELECT 'TTN' gene, 'DEL' svtype, 'chr2' contig, 5 start0, 9 end0,
            'only long reads' status FROM range(1)
    """)
    install(db, {"sr": ("answers", "donor", "unsealed"), "hifi": ("hifi_answers", "hifi", "hifi_unsealed")})
    rows = db.sql("""SELECT assay, source_table, coalesce(claim_id, evidence->>'question')
                     FROM gene_dossier('TTN') WHERE source_table<>'key_positions'""").fetchall()
    screen, copies = "acmg/sf.truncating_only/TTN", "sv_str_roh.dark_paralogs/TTN"
    assert rows[:7] == [
        ("combined", "answers", screen), ("combined", "answers", "acmg/carrier/TTN/condition"),
        ("combined", "answers", copies), ("hifi", "claims", screen), ("sr", "claims", screen),
        ("hifi", "claims", copies), ("sr", "claims", copies)]
    assert [r[:2] for r in rows[7:48]] == [("combined", "answers")] * 40 + [("combined", "sv_comparison")]
    assert [r[:2] for r in rows[48:]] == [("hifi", "claims")] * 40 + [("sr", "claims")] * 40


def test_rows_without_a_claim_keep_one_order(db):
    db.execute("""CREATE TABLE donor.splice_leads AS
        SELECT 'SYN' gene, 'refused' status, format('{:05d}', i) lead FROM range(5000) r(i) ORDER BY hash(i)""")
    single(db)
    leads = [row[0] for row in db.sql("SELECT evidence->>'lead' FROM gene_dossier('SYN')").fetchall()]
    assert leads == [f"{i:05d}" for i in range(5000)]


def test_coverage_words_respect_counts_and_withdrawals(db):
    db.execute("""
        INSERT INTO answers.claims VALUES
          ('scope_coverage/PMS2|cds_splice|SR','value',NULL,false,'{"counts":[2645,532,3,2110]}',[]),
          ('scope_coverage/HIDDEN|cds_splice|SR','refused','withdrawn',true,'{"counts":[10,9,0,1]}',[]),
          ('scope_coverage/EMPTY|cds_splice|SR','refused','no_assessed_territory',false,NULL,[])
    """)
    single(db)
    (reason, raw), = db.execute("SELECT reason, evidence FROM gene_dossier('PMS2')").fetchall()
    assert reason == "532 of 2,645 coding and splice bases read (20%), 2,110 unread, 3 blind"
    assert json.loads(json.loads(raw)["payload_json"])["counts"] == [2645, 532, 3, 2110]
    assert db.sql("SELECT reason, evidence FROM gene_dossier('HIDDEN')").fetchall() == [("withdrawn", None)]
    assert db.sql("SELECT reason FROM gene_dossier('EMPTY')").fetchall() == [("no_assessed_territory",)]


def test_positions_link_exact_alleles_and_live_calls_for_both_dossiers(db):
    db.execute("""
        CREATE TABLE donor.k_pgx_positions AS FROM (VALUES
            ('SYN1','chr7:11:G:A'), ('SYN1','chr7:12:T:G'), ('SYN1','chr7:13:C:A'),
            ('SYN1','chr7:14:A:C'), ('SYN2','chr7:15:A:T')) t(gene,allele_key);
        CREATE TABLE donor.marker_lookup AS FROM (VALUES
            ('SYN1',NULL,'chr7:11:G:A','rs11'), ('SYN1',NULL,'chr7:12:T:G','rs12'),
            (NULL,'MARK:rs13','chr7:13:C:A','rs13')) t(defining_gene,curated_locus,allele_key,rsid);
        CREATE TABLE donor.caller_pgx_sites AS SELECT 'SYN1' gene, 'chr7:12:T:G' defining_key,
            'rs12' rsid, ['*42'] defining_alleles;
        INSERT INTO answers.claims VALUES
          ('pgx_polypharmacy/testdrug','refused','dependency_refused',false,NULL,['pgx_diplotype/SYN1']),
          ('pgx_diplotype/SYN1','uncovered','site_uncovered',false,NULL,['site_call/SR/chr7:10:G:A']),
          ('site_call/SR/chr7:10:G:A','value',NULL,false,'0',[]),
          ('site_call/chr7:11:T:G','refused','depth',false,NULL,[]),
          ('site_call/chr7:12:C:A','value',NULL,false,'1',[]),
          ('site_call/chr7:13:A:G','value',NULL,false,'1',[]),
          ('site_call/chr7:13:A:C','value',NULL,true,'2',[])
    """)
    single(db)
    for macro in ("gene_dossier('SYN1')", "medication_dossier('testdrug')"):
        rows = db.sql(f"SELECT source_table, status, reason, evidence FROM {macro}").fetchall()
        assert rows[0][:2] == ("key_positions", "partly_read")
        assert sum(r[0] == "key_positions" for r in rows) == 1
        assert json.loads(rows[0][3]) == {"gene": "SYN1", "read": 2, "not_read": 2}
        assert "NOT READ: *42 (rs12), chr7:14:A:C." in rows[0][2]
        assert "Read: rs11." in rows[0][2] and "Read: chr7:13:C:A." in rows[0][2]
    assert db.sql("SELECT reason FROM gene_dossier('MARK') WHERE source_table='key_positions'").fetchall() == [
        ("Read: rs13.",)]


def test_combined_gaps_use_signed_status_and_keep_position_summaries_separate(db):
    db.execute("""
        ATTACH ':memory:' AS hifi_answers;
        ATTACH ':memory:' AS combined;
        INSERT INTO answers.claims VALUES
            ('pgx_diplotype/SYN','uncovered','site_uncovered',false,NULL,['site_call/chr1:4:A:C']),
            ('site_call/chr1:4:A:C','value',NULL,false,'0',[]),
            ('gene/SYN','value',NULL,false,'1',[]);
        CREATE TABLE hifi_answers.claims AS SELECT * REPLACE (
            IF(claim_id='gene/SYN','value','refused') AS status) FROM answers.claims;
        CREATE TABLE combined.answers AS FROM (VALUES
            ('pgx_diplotype/SYN',7,'pgx_diplotype/SYN','pgx_diplotype/SYN',['sr/site_uncovered','hifi/refused']),
            ('gene/SYN',7,'gene/SYN','gene/SYN',['sr/called','hifi/called']),
            ('other/SYN',7,NULL,NULL,['sr/unread','hifi/unread'])
        ) t(question,case_number,sr_claim,hifi_claim,because)
    """)
    install(db, {"sr": ("answers", "donor", "unsealed"), "hifi": ("hifi_answers", "hifi", "hifi_unsealed")})
    rows = db.sql("SELECT layer, evidence->>'question', trap_warning, assay, status FROM gene_dossier('SYN')").fetchall()
    assert [r[0] for r in rows[:5]] == ["combined"] * 3 + ["summary"] * 2
    warnings = {r[1]: r[2] for r in rows[:3]}
    assert warnings["pgx_diplotype/SYN"] == warnings["other/SYN"] == (
        "Neither assay answered this question. It is a gap and not a negative.")
    assert "Agreement is not independent confirmation" in warnings["gene/SYN"]
    assert {r[3]: r[4] for r in rows[3:5]} == {"sr": "read", "hifi": "unread"}


@pytest.mark.parametrize("supplied", [True, False])
def test_optional_lab_modifiers_are_unsigned_and_gene_specific(db, supplied):
    if supplied:
        db.execute("""
            CREATE TABLE donor.lab_range_modifiers AS SELECT 'unsealed' layer, false signed, gene, allele_key,
                 'observed' status, NULL::VARCHAR reason, ['HbA1c'] lab_analytes, 'lab caveat' caveat
            FROM (VALUES ('G6PD','chrX:154536002:C:T'), ('UGT1A1','chr2:233760498:G:A'), ('HBB','chr11:5227002:T:A'),
                         ('FUT2','chr19:48703417:G:A'), ('HBA1,HBA2',NULL)) t(gene,allele_key);
            CREATE TABLE donor.lpa_kiv2_splice_modifiers AS SELECT 'splice' variant_id, 'unresolved' status,
                 '{"gene":"LPA","signed":false}'::JSON result_json
        """)
    single(db)
    for gene in ("G6PD", "UGT1A1", "HBB", "FUT2", "HBA1", "HBA2", "LPA"):
        rows = db.execute("SELECT layer, source_table, status, caveat FROM gene_dossier(?)", [gene]).fetchall()
        if not supplied:
            assert rows == [("reader", None, "missing", None)]
        elif gene == "LPA":
            assert rows == [("catalog", "lpa_kiv2_splice_modifiers", "unresolved", None)]
        else:
            assert rows == [("catalog", "lab_range_modifiers", "observed", "lab caveat")]
