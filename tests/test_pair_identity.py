"""Quantitative controls on the fixed panel, including admission and non-call semantics."""

import duckdb
import pytest

from genome_sync import pair_identity
from genome_sync.storage import Refused, sha


@pytest.fixture
def arms():
    with duckdb.connect(config={"threads": 1}) as db:
        pair_identity._panel(db)
        manifests = {}
        for arm in ("sr", "hifi"):
            platform = "illumina_sr" if arm == "sr" else "pacbio_hifi"
            manifests[arm] = {"assays": {arm: {"platform": platform, "calls_sha256": sha(arm.encode())}}}
            db.execute(f"""
                ATTACH ':memory:' AS {arm};
                CREATE TABLE {arm}.record_alleles AS
                    SELECT allele_key, contig, row_number() OVER (ORDER BY allele_key) record_ordinal,
                           pos0 AS raw_start0, pos0+1 AS raw_end0, ref AS raw_ref,
                           alt||',<*>' AS original_alts, 1 AS alt_index, 2 AS copies_expected,
                           true AS called, NULL::VARCHAR AS reason, 'PASS' AS filter,
                           NULL::VARCHAR AS sample_ft, 30 AS gq, 12 AS depth,
                           1 AS alt_count, '1|0' AS original_gt
                    FROM pair_panel WHERE pos0%2=0;
                UPDATE {arm}.record_alleles SET original_gt='1/1', alt_count=2 WHERE record_ordinal%3=0;
                CREATE TABLE {arm}.callable_spans AS
                    SELECT contig, pos0 AS start0, pos0+1 AS end0,
                           '{arm.upper()}' AS modality, true AS callable
                    FROM pair_panel WHERE pos0%2=1;
                CREATE TABLE {arm}.base_dispositions AS
                    SELECT allele_key, 'carried' AS call_state, false AS event_member,
                           NULL::VARCHAR AS unsettled_reason FROM {arm}.record_alleles;
            """)
        db.execute("DROP TABLE pair_windows; DROP TABLE pair_panel; SET enable_external_access=false")
        db.execute("SET lock_configuration=true")
        yield db, manifests


def test_real_panel_keeps_every_missing_marker_and_counts_both_kinds_of_disagreement(arms):
    db, manifests = arms
    db.execute("""
        UPDATE hifi.record_alleles SET gq=29 WHERE record_ordinal=1;
        UPDATE hifi.record_alleles SET depth=11 WHERE record_ordinal=2;
        UPDATE hifi.record_alleles SET original_alts='T,A,<*>' WHERE record_ordinal=3;
        UPDATE hifi.record_alleles SET original_gt='1|.' WHERE record_ordinal=4;
        UPDATE hifi.record_alleles SET filter='LowQual' WHERE record_ordinal=5;
        UPDATE hifi.base_dispositions SET call_state='refused' WHERE allele_key IN
            (SELECT allele_key FROM hifi.record_alleles WHERE record_ordinal=6);
        UPDATE hifi.base_dispositions SET event_member=true WHERE allele_key IN
            (SELECT allele_key FROM hifi.record_alleles WHERE record_ordinal=7);
        INSERT INTO hifi.record_alleles FROM hifi.record_alleles WHERE record_ordinal=8;
        UPDATE hifi.record_alleles SET original_gt='1/1', alt_count=2 WHERE record_ordinal=11;
        INSERT INTO hifi.callable_spans
            SELECT contig, raw_start0, raw_end0, 'HIFI', true FROM hifi.record_alleles WHERE record_ordinal=10;
        DELETE FROM hifi.record_alleles WHERE record_ordinal=10;
    """)
    pair_identity.verify_pair(db, manifests)
    assert db.execute("""
        SELECT verdict, sites, discordant, chromosomes, layer, accuracy FROM pair_identity
    """).fetchall() == [("same_donor", 1286, 2, 22, "unsealed", "unmeasured")]
    assert db.execute("""
        SELECT count(*), countif(concordant IS NULL), countif(hifi_dose=0 AND sr_dose=1)
        FROM pair_sites
    """).fetchall() == [(1294, 8, 1)]
    assert db.execute("SELECT count(*) FROM pair_sites WHERE sr_dose=0 AND hifi_dose=0").fetchone()[0] > 300


@pytest.mark.parametrize("defect,reason", [
    ("UPDATE hifi.record_alleles SET original_gt='1/1',alt_count=2", "discordant"),
    ("DELETE FROM hifi.record_alleles", "insufficient"),
    ("DELETE FROM hifi.callable_spans; DELETE FROM hifi.record_alleles WHERE contig!='chr6'", "insufficient"),
    ("UPDATE hifi.record_alleles SET called=false", "insufficient"),
    ("UPDATE hifi.record_alleles SET sample_ft='LowQual'", "insufficient"),
    ("DELETE FROM hifi.callable_spans; DELETE FROM sr.callable_spans", "insufficient"),
    (
        (
            "UPDATE hifi.record_alleles SET original_gt='1|0',alt_count=1;"
            "UPDATE sr.record_alleles SET original_gt='1|0',alt_count=1"
        ),
        "insufficient",
    ),
    (
        (
            "DELETE FROM hifi.callable_spans WHERE start0%10!=1;"
            "DELETE FROM sr.record_alleles WHERE record_ordinal%4=0;"
            "DELETE FROM hifi.record_alleles WHERE record_ordinal%4=1"
        ),
        "insufficient",
    ),
    ("DROP TABLE sr.record_alleles", "incomplete"),
])
def test_incompatible_and_underpowered_pairs_never_open(arms, defect, reason):
    db, manifests = arms
    db.execute(defect)
    with pytest.raises(Refused, match=reason):
        pair_identity.verify_pair(db, manifests)
    assert "pair_identity" not in {row[0] for row in db.execute("SHOW TABLES").fetchall()}


def test_bad_panel_is_fatal(arms, monkeypatch):
    monkeypatch.setattr(pair_identity, "PANEL_SHA256", "0" * 64)
    with pytest.raises(Refused, match="panel mismatch"):
        pair_identity.verify_pair(*arms)
