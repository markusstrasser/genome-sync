"""Signed claims stay independent of this unsealed comparison of repeat definitions."""

import duckdb
import pytest

from genome_sync.paired_repeats import install

INFO = "TRID=HD_HTT;END=3074969;MOTIFS=CAG,CCG;STRUC=<TR>"
SPANS = "0(0-51)_0(54-57)_1(57-60)_1(63-84),0(0-72)_0(75-78)_1(78-81)_1(84-105)"
SAMPLE = f"1|2:87,108:84-93,103-119:17,26:18_8,25_8:{SPANS}:0.965517,0.972222"


@pytest.fixture
def pair():
    with duckdb.connect(config={"threads": 1}) as db:
        db.execute("""
            ATTACH ':memory:' AS sr;
            CREATE TABLE sr.main.caller_repeats (
                evidence_key VARCHAR, locus_id VARCHAR, component INTEGER, motif VARCHAR,
                contig VARCHAR, start0 BIGINT, end0 BIGINT, motifs VARCHAR[], repeat_estimate INTEGER[],
                status VARCHAR, reason VARCHAR
            );
            INSERT INTO sr.main.caller_repeats VALUES
              ('eh:1','HD_HTT',1,'CAG','chr4',3074876,3074969,['CAG','CCG'],[17,24],'refused','overlapping_call'),
              ('eh:2','HD_HTT',2,'CCG','chr4',3074876,3074969,['CAG','CCG'],[7,7],'refused','overlapping_call');
            CREATE TEMP TABLE pair_identity AS SELECT 'same_donor' AS verdict;
            CREATE TEMP TABLE hifi_lab_sources AS SELECT 'repeats' AS track, 'chr4' AS contig,
                3074876 AS start0, 3074969 AS end0, 'recorded' AS status, 'lab.vcf.gz' AS source,
                'source' AS source_sha256, 'index' AS index_sha256,
                'plan' AS lab_plan_sha256, 'manifest' AS manifest_sha256;
            CREATE TEMP TABLE hifi_lab_records (
                track VARCHAR, contig VARCHAR, start0 BIGINT, end0 BIGINT, fields VARCHAR[]
            );
            SET enable_external_access=false;
            SET lock_configuration=true
        """)
        yield db


def record(db, *, info=INFO, pos="3074876", site=".", fmt="GT:AL:ALLR:SD:MC:MS:AP", sample=SAMPLE):
    fields = ["chr4", pos, ".", "A" * 94, ".", ".", site, info, fmt, sample]
    db.execute("INSERT INTO hifi_lab_records SELECT track,contig,start0,end0,? FROM hifi_lab_sources", [fields])


def test_interrupted_htt_keeps_native_allele_order_counts_filters_and_refusal(pair):
    pair.execute("INSERT INTO hifi_lab_sources SELECT * REPLACE (3074800 AS start0) FROM hifi_lab_sources")
    record(pair, info=INFO.replace("HD_HTT", "adjacent"))
    record(pair)
    install(pair)
    assert pair.execute("""
        SELECT component, repeat_estimate, status, reason, window_start0, match_status, trgt_records,
               trgt_filter, trgt_gt, trgt_mc, trgt_ms, trgt_sd, trgt_ap, trgt_al, trgt_allr, trgt_format_status,
               trgt_source_sha256, trgt_index_sha256, trgt_lab_plan_sha256, trgt_manifest_sha256
        FROM pair_repeats ORDER BY component
    """).fetchall() == [
        (i, counts, "refused", "overlapping_call", 3074876, "exact", 1, ".", "1|2", "18_8,25_8", SPANS,
         "17,26", "0.965517,0.972222", "87,108", "84-93,103-119", "recorded", "source", "index", "plan", "manifest")
        for i, counts in ((1, [17, 24]), (2, [7, 7]))
    ]
    pair.execute("UPDATE pair_identity SET verdict='unverified'")
    assert pair.execute("FROM pair_repeats").fetchall() == []


@pytest.mark.parametrize("changes,expected", [
    (dict(info=INFO.replace("HD_HTT", "HD_HTT2")), "no_matching_id"),
    (dict(info=INFO.replace("CAG,CCG", "CCG,CAG")), "motif_mismatch"),
    (dict(info=INFO.replace("CAG,CCG", "CAG")), "motif_mismatch"),
    (dict(info=INFO.replace("3074969", "3074970")), "span_mismatch"),
    (dict(pos="3074877"), "span_mismatch"),
    (dict(info=INFO.replace("END=3074969;", "")), "missing_definition"),
    (dict(info=INFO.replace("MOTIFS=CAG,CCG;", "")), "missing_definition"),
    (dict(info=INFO+";TRID=HD_HTT"), "ambiguous"),
    (dict(info=INFO+";END=3074970"), "ambiguous"),
    (dict(info=INFO+";MOTIFS=CCG,CAG"), "ambiguous"),
    (None, "ambiguous"),
])
def test_overlaps_never_rescue_conflicting_locus_definitions(pair, changes, expected):
    if changes is None:
        record(pair)
    record(pair, **(changes or {}))
    install(pair)
    assert pair.execute("SELECT match_status,trgt_mc,trgt_gt FROM pair_repeats").fetchall() == [
        (expected, None, None)] * 2


def test_cpeo_polg_same_name_different_boundaries_and_repeated_motif(pair):
    pair.execute("""
        UPDATE sr.main.caller_repeats SET locus_id='CPEO_POLG', contig='chr15', start0=89333579, end0=89333629,
            motifs=['GCT','GTT','GCT'], motif='GCT', component=if(component=1, 1, 3);
        UPDATE hifi_lab_sources SET contig='chr15', start0=89333579, end0=89333629;
        INSERT INTO hifi_lab_records VALUES ('repeats', 'chr15', 89333579, 89333629,
            ['chr15','89333588','.','A','.','.','.','TRID=CPEO_POLG;END=89333629;MOTIFS=GCT','GT:MC','0/0:3,3'])
    """)
    install(pair)
    assert pair.execute("""
        SELECT match_status,trgt_pos,trgt_motifs,trgt_mc FROM pair_repeats
    """).fetchall() == [("span_mismatch", "89333588", ["GCT"], None)] * 2


def test_keep_unrequested_unbound_and_missing_separate(pair):
    pair.execute("UPDATE sr.main.caller_repeats SET contig=NULL, motifs=NULL WHERE component=1")
    pair.execute("UPDATE hifi_lab_sources SET start0=3074877")
    install(pair)
    assert pair.execute("SELECT match_status FROM pair_repeats ORDER BY component").fetchall() == [
        ("unbound_catalog",), ("window_not_requested",)]
    for status in ("not_supplied", "no_overlap", "contig_not_indexed"):
        pair.execute("UPDATE hifi_lab_sources SET start0=3074876, status=?", [status])
        assert pair.execute("SELECT match_status,trgt_mc,trgt_records FROM pair_repeats WHERE component=2").fetchone() == (
            status, None, 0 if status == "no_overlap" else None)


@pytest.mark.parametrize("fmt,sample,status,mc", [
    ("MC:GT", "3_2,5_3:./.", "partial", "3_2,5_3"),
    ("GT:AL:ALLR:SD:MC:MS:AP", SAMPLE.replace(SPANS, "0(0-51),."), "partial", "18_8,25_8"),
    ("GT:AL:ALLR:SD:MC:MS:AP:AM", SAMPLE + ":.", "recorded", "18_8,25_8"),
    ("GT:AL:ALLR:SD:MC:MS:AP:AM", SAMPLE + ":0.19,0.31", "recorded", "18_8,25_8"),
    ("GT:MC:MC", "0/0:3_2:5_3", "malformed", None),
    ("GT:MC", "0/0:3_2:5_3", "malformed", None),
])
def test_filter_and_format_are_independent_of_locus_match(pair, fmt, sample, status, mc):
    record(pair, site="LowDepth", fmt=fmt, sample=sample)
    install(pair)
    assert "trgt_am" not in pair.table("pair_repeats").columns
    assert pair.execute("""
        SELECT match_status,trgt_filter,trgt_format_status,trgt_mc FROM pair_repeats
    """).fetchall() == [("exact", "LowDepth", status, mc)] * 2
