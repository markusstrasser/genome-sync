"""Compare independently admitted calls on a fixed public GRCh38 panel.

Only the exploratory paired session depends on this test. A match cannot
authenticate an alignment, change signed calls or grant another permission.
"""

from collections import Counter
from dataclasses import asdict
from pathlib import Path

import duckdb

from .pair_model import evaluate
from .storage import Refused, encode, require, sha

PANEL_SHA256 = "35e20c36bf54c2c3195488d5267a8213bd8c75b60ff4add5f176d9bf3f767e4f"


def _panel(db):
    raw = Path(__file__).with_name("pair_panel.tsv").read_bytes()
    require(sha(raw) == PANEL_SHA256, "fingerprint panel mismatch")
    db.execute("""
        CREATE TEMP TABLE pair_panel AS
        SELECT split_part(row, chr(9), 1) AS allele_key,
               split_part(allele_key, ':', 1) AS contig,
               split_part(allele_key, ':', 2)::BIGINT - 1 AS pos0,
               split_part(allele_key, ':', 3) AS ref,
               split_part(allele_key, ':', 4) AS alt,
               split_part(row, chr(9), 2)::DOUBLE AS alt_frequency
        FROM unnest(?) t(row)
    """, [raw.decode().splitlines()])
    # Prefilter large span scans by the few windows containing the fixed panel.
    db.execute("""
        CREATE TEMP TABLE pair_windows AS
        SELECT contig, min(pos0) lo, max(pos0) hi FROM pair_panel
        GROUP BY contig, pos0 // 1000000
    """)


def _calls(db, arm):
    # Only a positive, unoccupied, callable interval supplies zero. The ingest
    # subtracts raw and normalized footprints, masks and withdrawn references.
    # Require a unique, biallelic PASS SNV with the audited disposition for ALT.
    db.execute(f"""
        CREATE TEMP TABLE {arm}_fingerprint AS
        WITH spans AS MATERIALIZED (
            SELECT s.contig, start0, end0 FROM {arm}.main.callable_spans s
            SEMI JOIN pair_windows w ON s.contig=w.contig AND start0<=hi AND end0>lo
            WHERE s.modality='{arm.upper()}' AND s.callable
        ), records AS MATERIALIZED (
            SELECT r.* FROM {arm}.main.record_alleles r
            SEMI JOIN pair_windows w ON r.contig=w.contig AND raw_start0<=hi AND raw_end0>lo
        ), hits AS (
            SELECT p.allele_key, p.contig, r.record_ordinal,
                   CASE WHEN r.allele_key=p.allele_key AND r.raw_start0=p.pos0 AND r.raw_end0=p.pos0+1
                           AND r.raw_ref=p.ref AND r.original_alts IN (p.alt, p.alt||',<*>', p.alt||',<NON_REF>')
                           AND r.alt_index=1 AND r.copies_expected=2 AND r.called AND r.reason IS NULL
                           AND r.filter='PASS' AND coalesce(r.sample_ft,'.') IN ('.','PASS')
                           AND r.gq>=30 AND r.depth>=12
                           AND ((r.alt_count=1 AND r.original_gt IN ('0/1','1/0','0|1','1|0'))
                             OR (r.alt_count=2 AND r.original_gt IN ('1/1','1|1')))
                        THEN r.alt_count END AS dose
            FROM pair_panel p JOIN records r
              ON r.contig=p.contig AND r.raw_start0<=p.pos0 AND r.raw_end0>p.pos0
            UNION ALL
            SELECT p.allele_key, p.contig, -1-s.start0, 0
            FROM pair_panel p JOIN spans s
              ON s.contig=p.contig AND s.start0<=p.pos0 AND s.end0>p.pos0
        ), unique_calls AS (
            SELECT * FROM hits
            QUALIFY count(*) OVER (PARTITION BY allele_key)=1
                AND count(*) OVER (PARTITION BY contig, record_ordinal)=1
        )
        SELECT allele_key, dose FROM unique_calls
        WHERE dose=0 OR (dose>0 AND allele_key IN (
            SELECT allele_key FROM {arm}.main.base_dispositions
            WHERE call_state='carried' AND event_member IS FALSE AND unsettled_reason IS NULL
        ))
    """)


def verify_pair(db, manifests):
    """Run after authentication and before accepting any user SQL."""
    sources = [manifests[arm]["assay_bindings"][arm.upper()]["calls_sha256"] for arm in ("sr", "hifi")]
    require(sources[0] != sources[1], "duplicate callset")
    try:
        _panel(db)
        for arm in ("sr", "hifi"):
            _calls(db, arm)
        db.execute("""
            CREATE TEMP TABLE pair_sites AS
            SELECT p.allele_key, p.contig, p.pos0+1 AS pos1, p.alt_frequency,
                   s.dose AS sr_dose, h.dose AS hifi_dose, s.dose=h.dose AS concordant
            FROM pair_panel p LEFT JOIN sr_fingerprint s USING (allele_key)
            LEFT JOIN hifi_fingerprint h USING (allele_key)
        """)
        rows = db.execute("""
            SELECT contig, pos1, alt_frequency, sr_dose, hifi_dose FROM pair_sites
            WHERE concordant IS NOT NULL ORDER BY contig, pos1
        """).fetchall()
    except duckdb.Error:
        raise Refused("incomplete fingerprint evidence") from None
    # Missingness must not turn a fixed panel into a shared-ALT intersection.
    # Two unrelated variant-only samples can agree at every retained heterozygote.
    attempted = db.execute("SELECT count(*) FROM pair_sites").fetchone()[0]
    counts = Counter(left for _, _, _, left, right in rows if left == right)
    evidence = "pair_identity/" + sha(encode([PANEL_SHA256, manifests, rows]))
    match = evaluate(rows, "panel", evidence)
    require(match.verdict != "discordant", "discordant SR and HiFi fingerprints")
    require(match.verdict == "same_donor" and 2 * match.sites > attempted
            and all(counts[dose] >= 10 for dose in (0, 1, 2)),
            "insufficient SR and HiFi fingerprint evidence")
    data = dict(asdict(match), panel_sites=attempted, concordant_ref=counts[0],
                concordant_het=counts[1], concordant_alt=counts[2], panel_sha256=PANEL_SHA256, sr_calls_sha256=sources[0],
                hifi_calls_sha256=sources[1], layer="unsealed", accuracy="unmeasured")
    db.execute("CREATE TEMP TABLE pair_identity AS SELECT unnest(?)", [data])
    for name in ("pair_panel", "pair_windows", "sr_fingerprint", "hifi_fingerprint"):
        db.execute(f"DROP TABLE {name}")
