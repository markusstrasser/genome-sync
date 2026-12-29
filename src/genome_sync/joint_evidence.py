"""Read-only N-assay comparisons of current signed observations from unified genome.duckdb."""

from .journal import LEGACY_KIND_TO_PLATFORM

_PLATFORM_TO_LEGACY = {platform: kind for kind, platform in LEGACY_KIND_TO_PLATFORM.items()}


def _literal(value: str) -> str:
    return "'" + value.replace("'", "''") + "'"


def _withdrawn_expr(withdrawn_keys) -> str:
    if not withdrawn_keys:
        return "false"
    items = ", ".join(_literal(key) for key in sorted(withdrawn_keys))
    return f"split_part(claim_id, '/', -1) IN ({items})"


def _assay_sites(alias: str, assay_id: str, platform: str | None = None, withdrawn_keys=()) -> str:
    legacy = _PLATFORM_TO_LEGACY.get(platform or "", "")
    prefixes = ["'site_call/' || locus", f"'site_call/{assay_id}/' || locus"]
    if legacy:
        prefixes.append(f"'site_call/{legacy}/' || locus")
    ledger_wd = _withdrawn_expr(withdrawn_keys)
    return f"""
        SELECT {_literal(assay_id)} AS assay_id, split_part(claim_id, '/', -1) AS locus,
               claim_id,
               CASE WHEN ({ledger_wd}) THEN 'refused' ELSE status END AS status,
               CASE WHEN ({ledger_wd}) THEN coalesce(reason, 'withdrawn') ELSE reason END AS reason,
               refused_by,
               (is_withdrawn OR ({ledger_wd})) AS is_withdrawn,
               evidence_kind, evidence_key,
               CASE WHEN status='value' AND NOT is_withdrawn AND NOT ({ledger_wd})
                         AND payload_json IN ('0','1','2')
                    THEN payload_json::INTEGER END AS copies,
               caveat
        FROM {alias}.main.claims
        WHERE rule_class='site_call' AND ({" OR ".join(f"claim_id={p}" for p in prefixes)})
    """


def _sites(arm: str, assay_id: str | None = None, withdrawn_keys=()) -> str:
    aid = assay_id or arm
    legacy = arm.upper()
    ledger_wd = _withdrawn_expr(withdrawn_keys)
    return f"""
        SELECT split_part(claim_id, '/', -1) AS locus, claim_id AS {arm}_claim_id,
               CASE WHEN ({ledger_wd}) THEN 'refused' ELSE status END AS {arm}_status,
               CASE WHEN ({ledger_wd}) THEN coalesce(reason, 'withdrawn') ELSE reason END AS {arm}_reason,
               refused_by AS {arm}_refused_by,
               (is_withdrawn OR ({ledger_wd})) AS {arm}_is_withdrawn,
               evidence_kind AS {arm}_evidence_kind,
               evidence_key AS {arm}_evidence_key,
               CASE WHEN status='value' AND NOT is_withdrawn AND NOT ({ledger_wd})
                         AND payload_json IN ('0','1','2')
                    THEN payload_json::INTEGER END AS {arm}_copies,
               caveat AS {arm}_caveat
        FROM {arm}.main.claims
        WHERE rule_class='site_call' AND (claim_id='site_call/' || locus
              OR claim_id='site_call/{legacy}/' || locus
              OR claim_id={_literal(f"site_call/{aid}/")} || locus)
    """


def _scopes(arm: str, assay_id: str | None = None) -> str:
    aid = assay_id or arm
    legacy = arm.upper()
    return f"""
        SELECT url_decode(split_part(split_part(claim_id, '/', 2), '|', 1)) AS gene,
               '{legacy}' AS assay, claim_id, status, reason, refused_by,
               is_withdrawn, evidence_key, evidence_kind,
               CASE WHEN status='value' AND NOT is_withdrawn THEN payload_json::JSON END AS payload
        FROM {arm}.main.claims
        WHERE rule_class='scope_coverage' AND starts_with(claim_id,'scope_coverage/')
              AND (ends_with(claim_id,'|cds_splice|{legacy}')
                   OR ends_with(claim_id,{_literal(f"|cds_splice|{aid}")}))
    """


def _screens(arm: str, assay_id: str | None = None) -> str:
    return f"""
        SELECT gene, s.claim_id AS {arm}_claim_id, s.rule_version AS {arm}_rule_version,
               s.status AS {arm}_status, s.reason AS {arm}_reason, s.inputs AS {arm}_inputs,
               s.refused_by AS {arm}_refused_by, s.is_withdrawn AS {arm}_is_withdrawn,
               s.evidence_kind AS {arm}_evidence_kind, s.evidence_key AS {arm}_evidence_key,
               CASE WHEN s.status='value' AND NOT s.is_withdrawn
                    THEN json_extract_string(s.payload_json, '$.result') END AS {arm}_result,
               c.claim_id AS {arm}_scope_id, c.status AS {arm}_scope_status,
               c.reason AS {arm}_scope_reason, c.refused_by AS {arm}_scope_refused_by,
               c.is_withdrawn AS {arm}_scope_is_withdrawn, c.evidence_kind AS {arm}_scope_evidence_kind,
               c.evidence_key AS {arm}_scope_evidence_key
        FROM (
            SELECT url_decode(split_part(claim_id,'/',3)) AS gene, claim_id, rule_version, status, reason, inputs, refused_by,
                   is_withdrawn, evidence_kind, evidence_key, payload_json
            FROM {arm}.main.claims WHERE starts_with(claim_id,'acmg/sf.')
        ) s FULL JOIN ({_scopes(arm, assay_id)}) c USING (gene)
    """


def install_joint_views(db, aliases=None, platforms=None, *, withdrawn_sites=None):
    """Compare immutable snapshots across any N attached assays (and legacy sr/hifi pair views when named sr+hifi)."""
    alias_map = aliases or {"sr": "sr", "hifi": "hifi"}
    plat_map = platforms or {}
    wd_map = withdrawn_sites or {}
    unions = "\nUNION ALL\n".join(
        _assay_sites(alias, aid, plat_map.get(alias), wd_map.get(aid, ()))
        for alias, aid in alias_map.items()
    )
    db.execute(f"""
        CREATE TEMP VIEW assay_site_calls AS
        WITH calls AS (
            SELECT *, string_split(locus, ':') AS parts FROM ({unions})
        )
        SELECT 'unsealed' AS layer, parts[1] AS contig, parts[2]::BIGINT AS start0,
               concat_ws(':', contig, start0+1, parts[3], parts[4]) AS allele_key,
               * EXCLUDE (locus, parts)
        FROM calls
        WHERE (SELECT coalesce(bool_and(verdict='same_donor'), false) FROM pair_identity)
    """)
    db.execute("""
        CREATE TEMP VIEW site_call_conflicts AS
        SELECT 'unsealed' AS layer, contig, start0, allele_key,
               count(DISTINCT assay_id) AS assay_count,
               count(DISTINCT copies) FILTER (WHERE copies IS NOT NULL) AS distinct_copies,
               list(struct_pack(assay_id, claim_id, status, copies, reason, is_withdrawn, caveat)
                    ORDER BY assay_id) AS calls
        FROM assay_site_calls
        GROUP BY contig, start0, allele_key
        HAVING count(DISTINCT copies) FILTER (WHERE copies IS NOT NULL) > 1
    """)

    if not ({"sr", "hifi"} <= alias_map.keys()):
        return

    sr_id, hifi_id = alias_map["sr"], alias_map["hifi"]
    db.execute(f"""
        CREATE TEMP VIEW pair_site_calls AS
        WITH calls AS (
            SELECT *, string_split(locus, ':') AS parts
            FROM ({_sites('sr', sr_id, wd_map.get(sr_id, ()))})
            FULL JOIN ({_sites('hifi', hifi_id, wd_map.get(hifi_id, ()))}) USING (locus)
        )
        SELECT 'unsealed' AS layer, parts[1] AS contig, parts[2]::BIGINT AS start0,
               concat_ws(':', contig, start0+1, parts[3], parts[4]) AS allele_key,
               * EXCLUDE (locus, parts), sr_copies <> hifi_copies AS dosage_disagrees
        FROM calls WHERE (SELECT coalesce(bool_and(verdict='same_donor'), false) FROM pair_identity)
    """)

    db.execute(f"""
        CREATE TEMP VIEW pair_scope_intervals AS
        WITH scopes AS (
            {_scopes('sr', sr_id)} UNION ALL {_scopes('hifi', hifi_id)}
        ), spans AS (
            SELECT gene, assay, claim_id, (payload->'counts')::BIGINT[] AS counts,
                   unnest((payload->'intervals')::VARCHAR[][]) AS span
            FROM scopes
            WHERE (assay = 'SR' AND (payload->>'assay') IN ('SR', {_literal(sr_id)}))
               OR (assay = 'HIFI' AND (payload->>'assay') IN ('HIFI', {_literal(hifi_id)}))
        ), positions AS (
            SELECT *, span[1] AS contig, span[2]::BIGINT AS lo, span[3]::BIGINT AS hi,
                   span[4] AS state, hi-lo AS n,
                   lag(hi, 1, 0) OVER (PARTITION BY gene, assay, contig ORDER BY lo) AS prev_end
            FROM spans
        ), valid AS (
            SELECT gene, assay, claim_id, counts[1] AS target, contig, lo, hi, state
            FROM positions
            WINDOW w AS (PARTITION BY gene, assay)
            QUALIFY bool_and((len(span)=4 AND contig<>'' AND lo>=prev_end AND hi>lo
                              AND state IN ('callable','blind','uncovered')) IS TRUE) OVER w
                AND counts=[sum(n) OVER w, sum(if(state='callable',n,0)) OVER w,
                            sum(if(state='blind',n,0)) OVER w, sum(if(state='uncovered',n,0)) OVER w]
        )
        SELECT 'unsealed' AS layer, gene, contig, greatest(s.lo,h.lo) AS start0,
               least(s.hi,h.hi) AS end0, s.state AS sr_state, h.state AS hifi_state,
               s.claim_id AS sr_scope_id, h.claim_id AS hifi_scope_id
        FROM valid s JOIN valid h USING (gene, contig, target)
        WHERE s.assay='SR' AND h.assay='HIFI' AND s.lo<h.hi AND h.lo<s.hi
              AND (SELECT coalesce(bool_and(verdict='same_donor'), false) FROM pair_identity)
        QUALIFY sum(end0-start0) OVER (PARTITION BY gene)=target
    """)

    db.execute(f"""
        CREATE TEMP VIEW pair_screens AS
        WITH lengths AS (
            SELECT gene, end0-start0 AS n, sr_state, hifi_state,
                   sr_state='callable' AS s, hifi_state='callable' AS h
            FROM pair_scope_intervals
        ), coverage AS (
            SELECT gene, sum(n) AS target, sum(if(s AND h,n,0)) AS both_callable,
                   sum(if(s AND NOT h,n,0)) AS sr_only, sum(if(h AND NOT s,n,0)) AS hifi_only,
                   sum(if(NOT s AND NOT h,n,0)) AS neither_callable,
                   sum(if(sr_state='blind',n,0)) AS sr_blind, sum(if(hifi_state='blind',n,0)) AS hifi_blind
            FROM lengths GROUP BY gene
        )
        SELECT 'unsealed' AS layer, *,
               CASE WHEN sr_scope_id IS NULL OR hifi_scope_id IS NULL THEN 'missing_scope'
                    WHEN sr_scope_is_withdrawn OR hifi_scope_is_withdrawn THEN 'withdrawn_scope'
                    WHEN sr_scope_status<>'value' OR hifi_scope_status<>'value' THEN 'unavailable_scope'
                    WHEN target IS NULL THEN 'invalid_or_different_targets' END AS coverage_reason
        FROM ({_screens('sr', sr_id)}) FULL JOIN ({_screens('hifi', hifi_id)}) USING (gene)
        LEFT JOIN coverage USING (gene)
        WHERE (SELECT coalesce(bool_and(verdict='same_donor'), false) FROM pair_identity)
    """)
