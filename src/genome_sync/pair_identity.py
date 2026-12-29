"""Compare independently admitted calls on a fixed public GRCh38 panel across N assays.

Only the exploratory multi-assay session depends on this test. A match cannot
authenticate an alignment, change signed calls or grant another permission.
"""

from collections import Counter
from dataclasses import asdict
from itertools import combinations
from pathlib import Path

import duckdb

from .journal import LEGACY_KIND_TO_PLATFORM
from .pair_model import evaluate
from .storage import Refused, encode, require, sha

PANEL_SHA256 = "35e20c36bf54c2c3195488d5267a8213bd8c75b60ff4add5f176d9bf3f767e4f"
_PLATFORM_TO_LEGACY = {platform: kind for kind, platform in LEGACY_KIND_TO_PLATFORM.items()}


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


def _table_assay_filter(db, alias, table, assay_id, platform, row_alias):
    cols = {
        name
        for name, in db.execute(
            "SELECT column_name FROM information_schema.columns "
            "WHERE table_catalog = ? AND table_schema = 'main' AND table_name = ?",
            [alias, table],
        ).fetchall()
    }
    if "assay_id" in cols:
        return f"{row_alias}.assay_id = ?", [assay_id]
    if "modality" in cols:
        legacy = _PLATFORM_TO_LEGACY.get(platform, platform)
        return f"{row_alias}.modality IN (?, ?, ?)", [platform, legacy, assay_id]
    return "true", []


def _calls(db, alias, assay_id, platform):
    # Only a positive, unoccupied, callable interval supplies zero. The ingest
    # subtracts raw and normalized footprints, masks and withdrawn references.
    # Require a unique, biallelic PASS SNV with the audited disposition for ALT.
    span_cond, span_params = _table_assay_filter(db, alias, "callable_spans", assay_id, platform, "s")
    rec_cond, rec_params = _table_assay_filter(db, alias, "record_alleles", assay_id, platform, "r")
    disp_cond, disp_params = _table_assay_filter(db, alias, "base_dispositions", assay_id, platform, "b")
    db.execute(f"""
        CREATE TEMP TABLE {alias}_fingerprint AS
        WITH spans AS MATERIALIZED (
            SELECT s.contig, start0, end0 FROM {alias}.main.callable_spans s
            SEMI JOIN pair_windows w ON s.contig=w.contig AND start0<=hi AND end0>lo
            WHERE {span_cond} AND s.callable
        ), records AS MATERIALIZED (
            SELECT r.* FROM {alias}.main.record_alleles r
            SEMI JOIN pair_windows w ON r.contig=w.contig AND raw_start0<=hi AND raw_end0>lo
            WHERE {rec_cond}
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
            SELECT b.allele_key FROM {alias}.main.base_dispositions b
            WHERE {disp_cond} AND b.call_state='carried' AND b.event_member IS FALSE AND b.unsettled_reason IS NULL
        ))
    """, [*span_params, *rec_params, *disp_params])


def _binding_for(manifest, alias, assay_id=None):
    assays = manifest["assays"]
    if assay_id is not None and assay_id in assays:
        return assay_id, assays[assay_id]
    if alias in assays:
        return alias, assays[alias]
    require(len(assays) == 1, f"ambiguous assay binding for {alias}")
    return next(iter(assays.items()))


def verify_pair(db, manifests, aliases=None):
    """Run after authentication and before accepting any user SQL across all attached assays."""
    require(len(manifests) >= 2, "multi-assay fingerprint check requires at least two assays")
    ordered = list(manifests)
    bindings = {
        alias: _binding_for(manifests[alias], alias, None if aliases is None else aliases.get(alias))
        for alias in ordered
    }
    calls_shas = [binding["calls_sha256"] for _, binding in bindings.values()]
    require(len(set(calls_shas)) == len(calls_shas), "duplicate callset")
    pair_rows = []
    temp_tables = ["pair_panel", "pair_windows"]
    try:
        _panel(db)
        for alias in ordered:
            aid, binding = bindings[alias]
            _calls(db, alias, aid, binding["platform"])
            temp_tables.append(f"{alias}_fingerprint")
        attempted = db.execute("SELECT count(*) FROM pair_panel").fetchone()[0]
        is_sr_hifi = set(ordered) == {"sr", "hifi"}
        for left, right in combinations(ordered, 2):
            left_id, left_binding = bindings[left]
            right_id, right_binding = bindings[right]
            if is_sr_hifi and (left, right) in (("sr", "hifi"), ("hifi", "sr")):
                sr_col, hifi_col = ("l.dose", "r.dose") if left == "sr" else ("r.dose", "l.dose")
                db.execute(f"""
                    CREATE TEMP TABLE pair_sites AS
                    SELECT p.allele_key, p.contig, p.pos0+1 AS pos1, p.alt_frequency,
                           {sr_col} AS sr_dose, {hifi_col} AS hifi_dose,
                           l.dose AS left_dose, r.dose AS right_dose, l.dose=r.dose AS concordant
                    FROM pair_panel p LEFT JOIN {left}_fingerprint l USING (allele_key)
                    LEFT JOIN {right}_fingerprint r USING (allele_key)
                """)
                rows = db.execute("""
                    SELECT contig, pos1, alt_frequency, left_dose, right_dose FROM pair_sites
                    WHERE concordant IS NOT NULL ORDER BY contig, pos1
                """).fetchall()
            else:
                rows = db.execute(f"""
                    SELECT p.contig, p.pos0+1 AS pos1, p.alt_frequency, l.dose, r.dose
                    FROM pair_panel p LEFT JOIN {left}_fingerprint l USING (allele_key)
                    LEFT JOIN {right}_fingerprint r USING (allele_key)
                    WHERE l.dose IS NOT NULL AND r.dose IS NOT NULL ORDER BY p.contig, pos1
                """).fetchall()
            counts = Counter(a for _, _, _, a, b in rows if a == b)
            evidence = "pair_identity/" + sha(encode([PANEL_SHA256, left_id, right_id, manifests, rows]))
            match = evaluate(rows, "panel", evidence)
            require(match.verdict != "discordant", f"discordant fingerprints between {left_id} and {right_id}")
            require(
                match.verdict == "same_donor" and 2 * match.sites > attempted
                and all(counts[dose] >= 10 for dose in (0, 1, 2)),
                f"insufficient fingerprint evidence between {left_id} and {right_id}",
            )
            data = dict(
                asdict(match),
                left_assay=left_id,
                right_assay=right_id,
                panel_sites=attempted,
                concordant_ref=counts[0],
                concordant_het=counts[1],
                concordant_alt=counts[2],
                panel_sha256=PANEL_SHA256,
                left_calls_sha256=left_binding["calls_sha256"],
                right_calls_sha256=right_binding["calls_sha256"],
                layer="unsealed",
                accuracy="unmeasured",
            )
            if is_sr_hifi:
                data["sr_calls_sha256"] = bindings["sr"][1]["calls_sha256"]
                data["hifi_calls_sha256"] = bindings["hifi"][1]["calls_sha256"]
            pair_rows.append(data)
        if len(pair_rows) == 1:
            db.execute("CREATE TEMP TABLE pair_identity AS SELECT unnest(?)", [pair_rows[0]])
        else:
            db.execute("CREATE TEMP TABLE pair_identity AS SELECT unnest(?, recursive:=true)", [pair_rows])
    except duckdb.Error:
        raise Refused("incomplete fingerprint evidence") from None
    finally:
        existing = {
            row[0]
            for row in db.execute(
                "SELECT table_name FROM information_schema.tables WHERE table_catalog = 'temp'"
            ).fetchall()
        }
        for name in temp_tables:
            if name in existing:
                db.execute(f"DROP TABLE {name}")
