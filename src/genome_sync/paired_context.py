"""Unsigned GRCh38 lookups inside an already verified multi-assay reader."""

# Keep the projections independent. Joining transcripts to models, assertions
# and datasets would multiply rows and could assign a score to the wrong gene.
_LOOKUPS = {
    "hifi_allele_context": (
        "k_allele_annotations",
        "r.gene, r.transcript_id, r.vep_terms, r.csq_terms, r.protein_change",
    ),
    "hifi_allele_scores": (
        "k_scores",
        """
        r.gene, r.source, r.status, r.refusal AS reason,
        CASE WHEN r.status='value' THEN r.score::DOUBLE END AS score,
        CASE WHEN r.status='value' THEN r.detail END AS detail,
        r.evidence_kind, r.evidence_key
        """,
    ),
    "hifi_variant_reports": (
        "k_clinvar",
        """
        r.variation_id, r.clinical_significance, r.review_status, r.stars, r.conflict,
        r.condition_ids, r.condition_names, r.gene_info, r.molecular_consequence
        """,
    ),
    "hifi_population_context": (
        "k_gnomad",
        "r.dataset, r.filter, r.ac_grpmax, r.an_grpmax, r.grpmax, r.fafmax_faf95_max",
    ),
    "hifi_markers": ("k_dbsnp156", "r.rsid, r.source_order, r.source_alt"),
}

# Claims count from zero, catalog alleles from one.
_LOCUS = """concat_ws(':', split_part(h.allele_key, ':', 1), split_part(h.allele_key, ':', 2)::BIGINT - 1,
                              split_part(h.allele_key, ':', 3), split_part(h.allele_key, ':', 4))"""


def _literal(value: str) -> str:
    return "'" + value.replace("'", "''") + "'"


def _allele_keys_from_sites(site_keys) -> list[str]:
    result = []
    for key in sorted(site_keys):
        contig, pos0, ref, alt = key.split(":")
        result.append(f"{contig}:{int(pos0) + 1}:{ref}:{alt}")
    return result


def install_views(db, aliases=None, platforms=None, *, hifi_alias=None, withdrawn_sites=None):
    """Use only standalone carried HiFi observations after withdrawal filtering (single genome.duckdb per assay)."""
    alias_map = aliases or {"sr": "sr", "hifi": "hifi"}
    plat_map = platforms or {}
    if hifi_alias is not None:
        if hifi_alias not in alias_map:
            return
        selected_hifi = hifi_alias
    elif "hifi" in alias_map:
        selected_hifi = "hifi"
    else:
        hifi_candidates = [alias for alias, plat in plat_map.items() if plat == "pacbio_hifi"]
        # Never choose an arbitrary HiFi assay by argument order when 2+ HiFi assays are open.
        if len(hifi_candidates) != 1:
            return
        selected_hifi = hifi_candidates[0]
    hifi_id = alias_map[selected_hifi]
    attached = list(alias_map)
    placeholders = ", ".join("?" for _ in attached)
    tables = set(db.execute(
        f"SELECT table_catalog, table_name FROM information_schema.tables "
        f"WHERE table_catalog IN ({placeholders}) AND table_schema='main'",
        attached,
    ).fetchall())
    if (selected_hifi, "observed_alleles") not in tables:
        return
    wd_alleles = _allele_keys_from_sites((withdrawn_sites or {}).get(hifi_id, ()))
    wd_filter = (
        f"WHERE h.allele_key NOT IN ({', '.join(_literal(k) for k in wd_alleles)})"
        if wd_alleles
        else ""
    )
    claim_cols = {
        name
        for name, in db.execute(
            "SELECT column_name FROM information_schema.columns "
            "WHERE table_catalog = ? AND table_schema = 'main' AND table_name = 'claims'",
            [selected_hifi],
        ).fetchall()
    }
    not_withdrawn_claim = " AND NOT coalesce(c.is_withdrawn, false)" if "is_withdrawn" in claim_cols else ""
    other_sorted = sorted((a for a in attached if a != selected_hifi), key=lambda a: alias_map[a])
    search_order = [selected_hifi, *other_sorted]
    for view, (pack, fields) in _LOOKUPS.items():
        # Choose a whole pack. A hole in one release never borrows from another.
        sources = (pack,)
        if pack in {"k_clinvar", "k_gnomad"}:
            sources += ("public_" + pack.removeprefix("k_"),)
        reference = next((f"{arm}.main.{source}" for arm in search_order
                          for source in sources if (arm, source) in tables), None)
        if reference is None:
            continue
        rows = reference
        if pack == "k_dbsnp156":
            # Expand in lockstep before matching so masked slots keep their place.
            rows = f"""(
                SELECT rsid, unnest(string_split(allele_keys, ',')) AS allele_key,
                       unnest(string_split(alts, ',')) AS source_alt,
                       generate_subscripts(string_split(allele_keys, ','), 1) AS source_order
                FROM {reference}
            )"""
        db.execute(f"""
            CREATE TEMP VIEW {view} AS
            SELECT 'unsealed' AS layer, h.allele_key, h.zygosity AS hifi_zygosity,
                   CASE WHEN c.claim_id IS NULL THEN 'No signed copy count. Not checked for duplicated sequence.'
                        ELSE c.caveat END AS hifi_caveat,
                   '{reference}' AS reference_table, r.allele_key IS NOT NULL AS has_reference_row,
                   {fields}
            FROM {selected_hifi}.main.observed_alleles h
            LEFT JOIN {rows} r ON h.allele_key = r.allele_key
            LEFT JOIN {selected_hifi}.main.claims c ON c.rule_class = 'site_call' AND c.claim_id IN (
                'site_call/' || {_LOCUS}, 'site_call/HIFI/' || {_LOCUS},
                {_literal(f"site_call/{hifi_id}/")} || {_LOCUS}){not_withdrawn_claim}
            {wd_filter}
        """)
