"""Exercise paired lookups with independent catalog scopes and conflicting rows."""

import duckdb
import pytest

from genome_sync.paired_context import install_views


@pytest.fixture
def catalogs():
    with duckdb.connect() as db:
        db.execute("""
            ATTACH ':memory:' AS sr;
            ATTACH ':memory:' AS hifi;
            ATTACH ':memory:' AS hifi_answers;
            SET enable_external_access=false;
            SET lock_configuration=true;
            CREATE TABLE hifi_answers.claims AS FROM (VALUES
                ('site_call/chr1:9:A:C', 'site_call', 'Copy count not settled.')
            ) t(claim_id, rule_class, caveat);
            CREATE TABLE hifi.base_dispositions AS FROM (VALUES
                ('chr1:10:A:C', 'heterozygous', 'carried'),
                ('chr1:11:G:C', 'homozygous_alt', 'carried'),
                ('chr1:12:T:A', NULL, 'refused')
            ) t(allele_key, zygosity, call_state);
            CREATE VIEW hifi.observed_alleles AS
                SELECT allele_key, zygosity FROM main.base_dispositions WHERE call_state='carried';
            CREATE TABLE sr.observed_alleles AS SELECT 'chr1:10:A:G' allele_key, 'homozygous_alt' zygosity;
            CREATE TABLE sr.k_allele_annotations AS FROM (VALUES
                ('chr1:10:A:C', 'A', 'a.1', 'intron_variant', '.', '.'),
                ('chr1:10:A:C', 'B', 'b.2', 'intron_variant', '.', '.'),
                ('chr1:10:A:G', 'wrong_alt', 'c.1', 'intron_variant', '.', '.'),
                ('chr1:12:T:A', 'withdrawn', 'd.1', 'intron_variant', '.', '.')
            ) t(allele_key, gene, transcript_id, vep_terms, csq_terms, protein_change);
            CREATE TABLE sr.k_dbsnp156 AS
                SELECT 'rs1' rsid, 'G,T,C' alts, 'chr1:10:A:G,masked,chr1:10:A:C' allele_keys;
        """)
        yield db


def test_exact_hi_fi_key_keeps_unknowns_and_excludes_withdrawals(catalogs):
    install_views(catalogs)
    assert catalogs.execute("""
        SELECT allele_key, hifi_zygosity, has_reference_row, gene, transcript_id
        FROM hifi_allele_context ORDER BY allele_key, gene
    """).fetchall() == [
        ("chr1:10:A:C", "heterozygous", True, "A", "a.1"),
        ("chr1:10:A:C", "heterozygous", True, "B", "b.2"),
        ("chr1:11:G:C", "homozygous_alt", False, None, None),
    ]
    assert catalogs.execute("""
        SELECT DISTINCT allele_key, hifi_caveat FROM hifi_allele_context ORDER BY allele_key
    """).fetchall() == [
        ("chr1:10:A:C", "Copy count not settled."),
        ("chr1:11:G:C", "No signed copy count. Not checked for duplicated sequence."),
    ]
    assert catalogs.execute("""
        SELECT layer, reference_table, source_order, source_alt, rsid
        FROM hifi_markers WHERE has_reference_row
    """).fetchall() == [("unsealed", "sr.main.k_dbsnp156", 3, "C", "rs1")]
    assert catalogs.execute("""
        SELECT view_name FROM duckdb_views() WHERE temporary AND view_name LIKE 'hifi_%' ORDER BY 1
    """).fetchall() == [("hifi_allele_context",), ("hifi_markers",)]


def test_native_pack_is_never_patched_with_other_releases(catalogs):
    catalogs.execute("""
        CREATE TABLE hifi.k_dbsnp156 AS SELECT 'rs2' rsid, 'C' alts, 'chr1:11:G:C' allele_keys
    """)
    install_views(catalogs)
    assert catalogs.execute("""
        SELECT reference_table, has_reference_row, rsid FROM hifi_markers ORDER BY allele_key
    """).fetchall() == [
        ("hifi.main.k_dbsnp156", False, None),
        ("hifi.main.k_dbsnp156", True, "rs2"),
    ]


def test_independent_sources_preserve_refusals_and_limits(catalogs):
    catalogs.execute("""
        CREATE TABLE sr.k_scores AS FROM (VALUES
            ('chr1:10:A:C', 'A', 'a', 'value', NULL, '0.25', 'record', 'row', 'a:1'),
            ('chr1:10:A:C', 'A', 'b', 'refused', 'conflict', 'bad', 'hidden', 'row', 'b:2')
        ) t(allele_key, gene, source, status, refusal, score, detail, evidence_kind, evidence_key);
        CREATE TABLE sr.k_gnomad AS
            SELECT 'chr1:10:A:C' allele_key, 'exomes' dataset, 'FAIL' AS filter, 1 ac_grpmax, 0 an_grpmax,
                   'group' grpmax, NULL fafmax_faf95_max;
        CREATE TABLE sr.k_clinvar AS
            SELECT 'chr1:10:A:C' allele_key, 7 variation_id, '.' clinical_significance, '.' review_status,
                   0 stars, 'yes' AS conflict, '.' condition_ids, '.' condition_names, '.' gene_info,
                   '.' molecular_consequence;
    """)
    install_views(catalogs)
    assert catalogs.execute("""
        SELECT status, reason, score, detail, evidence_key FROM hifi_allele_scores
        WHERE has_reference_row ORDER BY source
    """).fetchall() == [
        ("value", None, 0.25, "record", "a:1"),
        ("refused", "conflict", None, None, "b:2"),
    ]
    assert catalogs.execute("""
        SELECT filter, an_grpmax FROM hifi_population_context WHERE has_reference_row
    """).fetchall() == [("FAIL", 0)]
    assert catalogs.execute("""
        SELECT variation_id, clinical_significance, conflict FROM hifi_variant_reports WHERE has_reference_row
    """).fetchall() == [(7, ".", "yes")]


def test_direct_public_contacts_precede_partial_sr_slice(catalogs):
    catalogs.execute("""
        CREATE TABLE hifi.public_gnomad AS SELECT 'chr1:10:A:C' allele_key,
            'genomes' dataset, 'PASS' AS filter, 1 ac_grpmax, 2 an_grpmax,
            'group' grpmax, NULL fafmax_faf95_max;
        CREATE TABLE sr.k_gnomad AS
            SELECT * REPLACE ('chr1:11:G:C' AS allele_key) FROM hifi.public_gnomad;
    """)
    install_views(catalogs)
    assert catalogs.execute("""
        SELECT allele_key, reference_table, has_reference_row
        FROM hifi_population_context ORDER BY allele_key
    """).fetchall() == [
        ("chr1:10:A:C", "hifi.main.public_gnomad", True),
        ("chr1:11:G:C", "hifi.main.public_gnomad", False),
    ]
