"""Unsigned GRCh38 lookups inside an already verified paired reader."""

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


def install_views(db):
    """Use only standalone carried HiFi observations after withdrawal filtering."""
    tables = set(db.execute("""
        SELECT table_catalog, table_name FROM information_schema.tables
        WHERE table_catalog IN ('sr', 'hifi') AND table_schema='main'
    """).fetchall())
    if ("hifi", "observed_alleles") not in tables:
        return
    for view, (pack, fields) in _LOOKUPS.items():
        # Choose a whole pack. A hole in one release never borrows from another.
        sources = (pack,)
        if pack in {"k_clinvar", "k_gnomad"}:
            sources += ("public_" + pack.removeprefix("k_"),)
        reference = next((f"{arm}.main.{source}" for arm in ("hifi", "sr")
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
            FROM hifi.main.observed_alleles h
            LEFT JOIN {rows} r ON h.allele_key = r.allele_key
            LEFT JOIN hifi_answers.main.claims c ON c.rule_class = 'site_call' AND c.claim_id IN (
                'site_call/' || {_LOCUS}, 'site_call/HIFI/' || {_LOCUS})
        """)
