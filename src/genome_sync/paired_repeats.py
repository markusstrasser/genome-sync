"""Compare locus definitions, preserving each caller's native measurements.

TRGT POS is the VCF padding base, numerically equal to the repeat's start0.
MC counts include interrupted runs. Neither MC nor allele order establishes
an ExpansionHunter component count or a phase relationship across assays.
"""


def install(db, sr_alias="sr"):
    """Offer the projection when the multi-assay reader has both repeat sources."""
    columns = {name for name, in db.execute(
        "SELECT column_name FROM information_schema.columns "
        "WHERE table_catalog=? AND table_schema='main' AND table_name='caller_repeats'",
        [sr_alias],
    ).fetchall()}
    if not {"contig", "start0", "end0", "motifs"} <= columns:
        return
    # Use the tightest enclosing window once. Two overlapping window requests
    # must not look like duplicate records within the provider's VCF.
    db.execute(f"""
        CREATE TEMP VIEW pair_repeats AS
        WITH windows AS (
            SELECT s.*, w.start0 AS window_start0, w.end0 AS window_end0,
                   w.status AS trgt_status, w.source AS trgt_source, w.source_sha256 AS trgt_source_sha256,
                   w.index_sha256 AS trgt_index_sha256, w.lab_plan_sha256 AS trgt_lab_plan_sha256,
                   w.manifest_sha256 AS trgt_manifest_sha256
            FROM {sr_alias}.main.caller_repeats s
            LEFT JOIN hifi_lab_sources w ON w.track='repeats' AND s.contig=w.contig
                AND w.start0<=s.start0 AND w.end0>=s.end0
            WHERE (SELECT coalesce(bool_and(verdict='same_donor'), false) FROM pair_identity)
            QUALIFY row_number() OVER (PARTITION BY s.evidence_key ORDER BY w.end0-w.start0, w.start0)=1
        ), candidates AS (
            SELECT w.evidence_key, count(*) AS n, CASE WHEN count(*)=1 THEN first(r.fields) END AS f
            FROM windows w JOIN hifi_lab_records r ON r.track='repeats' AND r.contig=w.contig
                AND r.start0=w.window_start0 AND r.end0=w.window_end0
                AND list_contains(string_split(r.fields[8], ';'), 'TRID=' || w.locus_id)
            GROUP BY w.evidence_key
        ), parsed AS (
            SELECT w.*, CASE WHEN w.trgt_status IN ('recorded','no_overlap') THEN coalesce(c.n, 0) END AS trgt_records,
                   f[1] AS chrom, f[2] AS trgt_pos,
                   f[7] AS trgt_filter, regexp_extract_all(f[8], '(^|;)TRID=([^;]*)', 2) AS ids,
                   regexp_extract_all(f[8], '(^|;)END=([^;]*)', 2) AS ends,
                   regexp_extract_all(f[8], '(^|;)MOTIFS=([^;]*)', 2) AS units,
                   string_split(f[9], ':') AS names, string_split(f[10], ':') AS vals
            FROM windows w LEFT JOIN candidates c USING (evidence_key)
        ), compared AS (
            SELECT * EXCLUDE (chrom, ids, ends, units, names, vals),
                   CASE WHEN len(ends)=1 THEN ends[1] END AS trgt_end,
                   CASE WHEN len(units)=1 THEN string_split(units[1], ',') END AS trgt_motifs,
                   CASE WHEN contig IS NULL OR motifs[component] IS DISTINCT FROM motif THEN 'unbound_catalog'
                        WHEN trgt_status IS NULL THEN 'window_not_requested'
                        WHEN trgt_status!='recorded' THEN trgt_status
                        WHEN trgt_records=0 THEN 'no_matching_id'
                        WHEN trgt_records>1 OR len(ids)>1 OR len(ends)>1 OR len(units)>1 THEN 'ambiguous'
                        WHEN trgt_end IS NULL OR trgt_end IN ('', '.') OR trgt_pos IS NULL OR trgt_pos IN ('', '.')
                             OR trgt_motifs IS NULL OR list_has_any(trgt_motifs, ['', '.']) THEN 'missing_definition'
                        WHEN chrom IS DISTINCT FROM contig OR trgt_pos IS DISTINCT FROM start0::VARCHAR
                             OR trgt_end IS DISTINCT FROM end0::VARCHAR THEN 'span_mismatch'
                        WHEN trgt_motifs IS DISTINCT FROM motifs THEN 'motif_mismatch'
                        ELSE 'exact' END AS match_status,
                   CASE WHEN match_status='exact' AND len(names)=len(vals) AND len(names)=list_unique(names)
                        THEN map(names, vals) END AS data
            FROM parsed
        )
        SELECT * EXCLUDE (data), data['GT'] AS trgt_gt, data['MC'] AS trgt_mc, data['MS'] AS trgt_ms,
               data['SD'] AS trgt_sd, data['AP'] AS trgt_ap, data['AL'] AS trgt_al, data['ALLR'] AS trgt_allr,
               CASE WHEN match_status!='exact' THEN NULL
                    WHEN data IS NULL THEN 'malformed'
                    WHEN len(list_filter([trgt_gt, trgt_mc, trgt_ms, trgt_sd, trgt_ap, trgt_al, trgt_allr],
                        lambda v: v IS NULL OR regexp_matches(v, '(^|[,/_|])[.]?([,/_|]|$)'))) > 0 THEN 'partial'
                    ELSE 'recorded' END AS trgt_format_status
        FROM compared
    """)
