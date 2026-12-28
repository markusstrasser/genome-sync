"""Session-local table macros over verified, heterogeneous release schemas.

Match each source independently. A many-to-many join between allele annotations,
assay calls and drug sources would multiply observations and lose orphan refusals.
"""

from dataclasses import dataclass

from .storage import encode, require


def _ident(name):
    return '"' + name.replace('"', '""') + '"'


def _literal(value):
    return "'" + value.replace("'", "''") + "'"


def load_unsealed(db, schema, files, manifest):
    """Read only private, inventory-pinned Parquets before external access is locked."""
    if not files:
        return
    db.execute(f"CREATE SCHEMA memory.{schema}")
    install = manifest["e_kernel"]["install"]
    expected = {"sample_id": manifest["sample_id"], "journal_sha256": install["journal_sha256"],
                "withdrawal_epoch": install["withdrawal_epoch"], "layer": "unsealed"}
    for name, path in files.items():
        table = f"memory.{schema}.{_ident(name)}"
        db.execute(f"CREATE TABLE {table} AS FROM read_parquet(?, hive_partitioning=false)", [str(path)])
        columns = {row[0] for row in db.execute(f"DESCRIBE {table}").fetchall()}
        for key, value in expected.items():
            if key in columns:
                require(not db.execute(f"SELECT EXISTS(FROM {table} WHERE {key} IS DISTINCT FROM ?)",
                                       [value]).fetchone()[0], "unsealed provenance mismatch")


# Column names used in the engine's evidence guide and native caller projections.
_GENES = (
    "gene", "gene_name", "gene_symbol", "target_gene", "source_symbol", "defining_gene",
    "gene_a", "gene_b", "first_gene", "second_gene", "required_gene", "required_genes", "genes", "named_genes",
    "declared_genes", "gene_info", "locus", "locus_id", "curated_locus", "region",
    "nearest_transcript", "donor_hit_gene_list", "signed_gene_claim_id", "result_id",
)
_DRUGS = ("medicine", "medication", "drug", "drug_name", "chemical", "medication_name")
_PGX = ("pgx_diplotype", "pgx_phenotype", "resolution_fiber", "pgx_private_lof", "cpic_hla", "pgx_mito")
_SV = ("caller_sv", "caller_sawfish", "sv_comparison")


@dataclass
class _Source:
    arm: str
    catalog: str
    schema: str
    table: str
    columns: dict[str, str]
    layer: str

    @property
    def relation(self):
        return f"{self.catalog}.{self.schema}.{_ident(self.table)}"

    def col(self, *names, default="NULL"):
        return next((f'r.{_ident(n)}' for n in names if n in self.columns), default)

    def deps(self):
        fields = [self.col(k) for k in ("inputs", "refused_by") if self.columns.get(k) == "VARCHAR[]"]
        if not fields:
            return "[]::VARCHAR[]"
        return f"list_concat({', '.join(fields)})"

    def genes(self):
        """Resolve whole symbols, including lists, compound locus IDs and null-payload claims."""
        parts = []
        for key in _GENES:
            if key not in self.columns:
                continue
            field = self.col(key)
            if self.columns[key].endswith("[]"):
                field = f"array_to_string({field}, '|')"
            if key == "gene_info":
                field = f"regexp_replace({field}, ':[0-9]+', '', 'g')"
            if key == "signed_gene_claim_id":
                field = f"split_part({field}, '/', 2)"
            parts.append(field)
        if self.table in ("gene_lookup", "gene_names", "caller_methylation") and "name" in self.columns:
            parts.append("r.name")
        if self.layer in ("answers", "combined"):
            for key in ("claim_id", "question", "sr_claim", "hifi_claim"):
                if key in self.columns:
                    parts.append(f"url_decode(split_part({self.col(key)}, '/', 2))")
                    parts.append(f"url_decode(split_part({self.col(key)}, '/', 3))")
            if "payload_json" in self.columns:
                parts.append("json_extract_string(try_cast(r.payload_json AS JSON), '$.gene')")
                parts.append("""array_to_string(try_cast(json_extract(try_cast(r.payload_json AS JSON),
                              '$.genes') AS VARCHAR[]), '|')""")
            if "inputs" in self.columns or "refused_by" in self.columns:
                parts.append(f"""array_to_string(list_transform(list_filter({self.deps()},
                    lambda d: split_part(d, '/', 1) IN {_PGX}), lambda d: split_part(d, '/', 2)), '|')""")
        if not parts:
            return None
        return f"regexp_split_to_array(upper(concat_ws('|', {', '.join(parts)})), '[,|:/_+; ]+')"

    def drug(self):
        parts = [self.col(n) for n in _DRUGS if n in self.columns]
        if self.layer in ("answers", "combined"):
            field = self.col("claim_id", "question")
            parts.append(f"IF(starts_with({field}, 'pgx_polypharmacy/'), url_decode(split_part({field}, '/', 2)), NULL)")
        if "condition_names" in self.columns and "clinical_significance" in self.columns:
            parts.append("IF(contains(r.clinical_significance, 'drug_response'), r.condition_names, NULL)")
        if not parts:
            return None
        return f"contains(lower(concat_ws('|', {', '.join(parts)})), _drug)"

    def coords(self):
        """Return zero-based half-open source coordinates. Never infer a genotype from depth."""
        chrom = self.col("contig", "chrom", "chromosome")
        if self.table in _SV:
            # EVIDENCE.md uses the literal VCF bounds only where the compiler
            # couldn't place the allele (including carried Dysgu empty_alt).
            kind = self.col("svtype")
            start = f"coalesce({self.col('start0')}, {self.col('vcf_pos1')}::BIGINT - IF({kind}='CNV',2,1))"
            end = f"coalesce({self.col('end0')}, {self.col('vcf_end1')})"
            return chrom, start, f"IF({kind} IN ('BND','TRA'), {start}+1, {end})"
        if chrom != "NULL":
            for lo, hi in (("start0", "end0"), ("raw_start0", "raw_end0"), ("event_start0", "event_end0")):
                if {lo, hi} <= self.columns.keys():
                    return chrom, self.col(lo), self.col(hi)
            if "pos0" in self.columns:
                return chrom, "r.pos0", "r.pos0 + 1"
            pos = self.col("pos1", "vcf_pos1", "pos", "start1", "start_pos")
            if pos != "NULL":
                end = self.col("end1", "vcf_end1", "sv_end1", "end_pos")
                ref = self.col("ref", "vcf_ref")
                last = f"{pos} + coalesce(length({ref}), 1) - 1"
                return chrom, f"{pos} - 1", f"coalesce({end}, {last})"
        if self.columns.get("span") == "VARCHAR":
            return ("split_part(segment, ':', 1)",
                    "try_cast(split_part(split_part(segment, ':', 2), '-', 1) AS BIGINT)",
                    "try_cast(split_part(segment, '-', -1) AS BIGINT)")
        if "allele_key" in self.columns:
            return _allele("r.allele_key", 1)
        if self.layer in ("answers", "combined"):
            field = self.col("claim_id", "question")
            return _allele(f"IF(starts_with({field}, 'site_call/'), split_part({field}, '/', -1), NULL)", 0)
        return None

    def warnings(self):
        notes = [self.col(k) for k in ("trap", "trap_warning", "warning", "caveat", "limits", "limitations")
                 if k in self.columns]
        if self.table == "caller_starphase_pgx":
            notes.append("'StarPhase can miss gaps. A pair needs confirmation before any medication change.'")
            if "compared_changes" in self.columns:
                notes.append("IF(r.compared_changes < 8, 'StarPhase identity unverified (fewer than 8 changes).', NULL)")
            if "places" in self.columns:
                notes.append("IF(r.places IS NULL, 'Gaps were not counted.', NULL)")
        if self.table == "caller_paralogs":
            notes.append("'Family counts cannot establish individual gene copies or phase.'")
            if "region" in self.columns:
                notes.append("""CASE lower(r.region)
                    WHEN 'smn1' THEN 'Two SMN1 copies can be in cis (2+0). Copy counts miss sequence changes.'
                    WHEN 'hba' THEN 'A homology haplotype alone does not establish a fusion.' END""")
            if {"region_depth", "span"} <= self.columns.keys():
                notes.append("""IF(starts_with(r.span,'chrY:') AND r.region_depth=0,
                    'Check karyotype. Zero Y depth is expected in XX and cannot establish deletion.', NULL)""")
        if "zygosity" in self.columns:
            notes.append("""IF(r.zygosity='homozygous_alt',
                'Loss of the other copy can mimic homozygosity.', NULL)""")
        if "case_number" in self.columns:
            notes.append("""CASE r.case_number WHEN 3 THEN 'Assays differ. Do not choose a winner.'
                ELSE 'Read both claim statuses. Agreement is not independent confirmation.' END""")
        if not notes:
            return "NULL::VARCHAR"
        return f"nullif(concat_ws(' ', {', '.join(notes)}), '')"

    def structural_match(self, coords, coverage):
        """Project one matching endpoint per row. The JSON retains both originals."""
        chrom, start, end = coords
        placed = f"(nullif({chrom},'') IS NOT NULL AND ({start})>=0 AND ({end})>({start}))"
        match = f"({placed} AND {_overlap(coords, coverage)})"
        if {"mate_contig", "mate_pos1"} <= self.columns.keys():
            mate = ("r.mate_contig", "r.mate_pos1::BIGINT-1", "r.mate_pos1")
            valid = "(nullif(r.mate_contig,'') IS NOT NULL AND r.mate_pos1>0)"
            at_mate = f"({valid} AND {_overlap(mate, coverage)})"
            use_mate = f"({at_mate} OR ({valid} AND {placed} IS NOT TRUE))"
            coords = tuple(f"IF({use_mate}, {b}, {a})" for a, b in zip(coords, mate, strict=True))
            placed = f"({placed} OR {valid})"
            match += f" OR {at_mate}"
        return coords, match, f"{placed} IS NOT TRUE"

    def select(self, predicate="", *, scope=False, coverage=False):
        coords = self.coords()
        table = self.relation + " r"
        status = self.col("status", "genetic_status", "call_state", "caller_status", "judgment", "state")
        reason = self.col("reason", "blocker_reason", "site_reason", "refusal", "unsettled_reason")
        unplaced = "false"
        if self.table in _SV:
            coords, match, unplaced = self.structural_match(coords, coverage)
            predicate = " OR ".join(filter(None, (predicate, match, unplaced)))
        elif coverage:
            predicate = _overlap(coords, True)
        if self.columns.get("span") == "VARCHAR":
            # A single Paraphase observation can span several chromosomes.
            # Retain rows without a location for the gene dossier.
            table += " LEFT JOIN unnest(string_split(r.span, ',')) AS parts(segment) ON true"
        state = self.col("coverage_state")
        if scope:
            table += """, unnest(try_cast(json_extract(try_cast(r.payload_json AS JSON),
                         '$.intervals') AS VARCHAR[][])) AS intervals(span)"""
            coords = "span[1]", "span[2]::BIGINT", "span[3]::BIGINT"
            state = "span[4]"
        elif "callable" in self.columns:
            yes = "covered_ref" if self.table == "callable_spans" else "callable"
            state = f"CASE r.callable WHEN true THEN '{yes}' WHEN false THEN 'uncovered' END"
        elif self.layer == "answers" and {"claim_id", "payload_json", "status"} <= self.columns.keys():
            state = """CASE WHEN starts_with(r.claim_id, 'site_call/') AND r.status='value'
                        THEN CASE r.payload_json WHEN '0' THEN 'covered_ref'
                             WHEN '1' THEN 'carried' WHEN '2' THEN 'carried' END END"""
        chrom, start, end = coords or ("NULL", "NULL", "NULL")
        claim = self.col("claim_id")
        caveat = self.col("caveat")
        # A gap row can itself contain raw variants. Include nested genotypes
        # and unsealed caller data in the same withdrawal check as raw calls.
        call = (self.table in ("callable_spans", "answers", "site_facts")
                or bool({"genotype", "gt", "gt_indices", "zygosity", "original_gt", "alt_dose"} & self.columns.keys())
                or any("original_gt" in kind for kind in self.columns.values()))
        return f"""
            SELECT '{self.arm}' AS assay, '{self.layer}' AS layer,
                   '{self.schema if self.catalog == 'memory' else self.catalog}' AS source_db,
                   {_literal(self.table)} AS source_table, {claim}::VARCHAR AS claim_id,
                   {status}::VARCHAR AS status, {reason}::VARCHAR AS reason,
                   {self.col("refusal")}::VARCHAR AS refusal,
                   {unplaced} AS unplaced, {call} AS contains_call,
                   coalesce({claim}::VARCHAR, {self.col('result_id')}::VARCHAR) AS withdrawal_id,
                   {self.col('is_withdrawn')}::BOOLEAN AS is_withdrawn, {caveat}::VARCHAR AS caveat,
                   {self.warnings()} AS trap_warning, {chrom}::VARCHAR AS contig,
                   ({start})::BIGINT AS start0, ({end})::BIGINT AS end0,
                   ({state})::VARCHAR AS coverage_state,
                   to_json(struct_pack(*COLUMNS(r.*))) AS evidence
            FROM {table} WHERE {predicate}"""


def _allele(key, origin):
    start = f"(try_cast(split_part({key}, ':', 2) AS BIGINT) - {origin})"
    return f"split_part({key}, ':', 1)", start, f"{start} + length(split_part({key}, ':', 3))"


def _overlap(coords, coverage):
    chrom, start, end = coords
    if coverage:
        return f"({chrom}=_chrom AND ({start})<_hi AND ({end})>_lo)"
    return f"EXISTS (FROM models m WHERE m.contig={chrom} AND m.lo<({end}) AND m.hi>({start}))"


def _inventory(db, sources):
    groups = {("combined", "main"): ("combined", "combined")}
    for arm, (answers, donor, unsealed) in sources.items():
        groups[answers, "main"] = arm, "answers"
        groups[donor, "main"] = arm, "catalog"
        groups["memory", unsealed] = arm, "unsealed"
    tables = {}
    for catalog, schema, name, column, kind in db.execute("""
        SELECT table_catalog, table_schema, table_name, column_name, data_type
        FROM information_schema.columns ORDER BY 1, 2, 3, ordinal_position
    """).fetchall():
        if (catalog, schema) not in groups:
            continue
        arm, layer = groups[catalog, schema]
        # Internal records supply identity keys only. Return the public
        # projections with their current refusals, withdrawals and caveats.
        if layer == "answers" and name.startswith("_") and name != "_internal_claims":
            continue
        tables.setdefault((catalog, schema, name), _Source(arm, catalog, schema, name, {}, layer)).columns[column] = kind
    return list(tables.values())


def _union(parts):
    return "\nUNION ALL\n".join(parts)


def _by_gene(source):
    terms = source.genes()
    if terms:
        match = f"list_has_any({terms}, (SELECT list(symbol) FROM targets))"
        # Apply the same boundary to dependency traversal and final rows.
        # A shared gene does not make a different medicine part of this query.
        if any(key in source.columns for key in _DRUGS):
            return f"(_drug IS NULL AND {match})"
        if source.layer in ("answers", "combined"):
            key = source.col("claim_id", "question")
            return f"((_drug IS NULL OR NOT starts_with({key}, 'pgx_polypharmacy/')) AND {match})"
        return match


def _links(tables):
    """Build small sets of navigation keys. Do not deduplicate the evidence rows."""
    genes = ["SELECT _gene AS symbol"]
    alleles = ["SELECT NULL::VARCHAR AS allele_key WHERE false"]
    models = ["SELECT NULL::VARCHAR AS contig, NULL::BIGINT AS lo, NULL::BIGINT AS hi WHERE false"]
    transcripts = ["SELECT NULL::VARCHAR AS transcript_id WHERE false"]
    claims = ["SELECT NULL::VARCHAR AS arm, NULL::VARCHAR AS id WHERE false"]
    sv = ["SELECT NULL::VARCHAR AS id WHERE false"]
    for t in tables:
        cols, rel = t.columns.keys(), t.relation
        if t.table in ("gene_lookup", "gene_names") and {"name", "gene"} <= cols:
            unique = "AND r.name_owners=1" if "name_owners" in cols else ""
            genes.append(f"SELECT upper(r.gene) FROM {rel} r WHERE upper(r.name)=_gene {unique}")
        if t.table == "_internal_claims":
            # A refused acmg/carrier or acmg/cascade ID contains only an
            # allele digest and condition. Match its exact signed transcript.
            if {"claim_id", "record_json"} <= cols:
                claims.append(f"""SELECT '{t.arm}', claim_id FROM {rel}
                    WHERE starts_with(claim_id, 'acmg/') AND concat(
                        record_json->>'$.identity.transcript.accession', '.',
                        record_json->>'$.identity.transcript.version') IN (FROM transcripts)""")
            continue
        drug = t.drug()
        match = _by_gene(t)
        if drug and match and t.table not in ("assessed_scope", "clinical_findings", "uncertain_items", "blind_loci"):
            genes.append(f"SELECT unnest({t.genes()}) FROM {rel} r WHERE {drug}")
        if t.table in ("k_clinvar", "k_allele_annotations", "k_pgx_positions", "qualifications",
                       "clinvar_records", "marker_lookup") and "allele_key" in cols and match:
            alleles.append(f"SELECT r.allele_key FROM {rel} r WHERE {match}")
        if t.table == "k_cds_models" and {"contig", "start0", "end0"} <= cols and match:
            models.append(f"SELECT r.contig, r.start0, r.end0 FROM {rel} r WHERE {match}")
        if t.table == "k_cds_models" and "transcript_id" in cols and match:
            transcripts.append(f"SELECT r.transcript_id FROM {rel} r WHERE {match}")
        if t.table == "marker_judgments" and "entry_id" in cols and match:
            claims.append(f"SELECT '{t.arm}', 'controls.marker/' || r.entry_id FROM {rel} r WHERE {match}")
        if t.table == "criterion_index" and {"claim_id", "allele_key"} <= cols:
            claims.append(f"SELECT '{t.arm}', claim_id FROM {rel} WHERE allele_key IN (FROM alleles)")
        if t.table == "claims" and ("inputs" in cols or "refused_by" in cols):
            claims.append(f"""SELECT '{t.arm}', unnest({t.deps()}) FROM {rel} r
                              WHERE {match} OR {drug}""")
        if t.table == "caller_sv_genes" and "sv_evidence_key" in cols and match:
            sv.append(f"SELECT r.sv_evidence_key FROM {rel} r WHERE {match}")
        if t.table in ("caller_sawfish", "caller_sv") and {"evidence_key", "clinvar_key"} <= cols:
            sv.append(f"SELECT evidence_key FROM {rel} WHERE clinvar_key IN (FROM alleles)")
    return f"""
        targets AS MATERIALIZED (SELECT DISTINCT symbol FROM ({_union(genes)}) WHERE symbol <> ''),
        alleles AS MATERIALIZED ({_union(alleles)}),
        models AS MATERIALIZED ({_union(models)}),
        transcripts AS MATERIALIZED ({_union(transcripts)}),
        linked AS MATERIALIZED ({_union(claims)}),
        structural AS MATERIALIZED ({_union(sv)})"""


def _dossier_filter(t):
    parts = []
    drug, gene = t.drug(), _by_gene(t)
    if drug:
        parts.append(drug)
    if gene:
        parts.append(gene)
    if "claim_id" in t.columns:
        parts.append(f"r.claim_id IN (SELECT id FROM linked WHERE arm='{t.arm}')")
    if t.layer == "combined":
        for arm in ("sr", "hifi"):
            if arm + "_claim" in t.columns:
                parts.append(f"r.{arm}_claim IN (SELECT id FROM linked WHERE arm='{arm}')")
        if "question" in t.columns:
            parts.append("r.question IN (SELECT id FROM linked)")
    if t.layer in ("answers", "combined"):
        field = t.col("claim_id", "question")
        key = f"split_part({field}, '/', -1)"
        parts.append(f"""(starts_with({field}, 'site_call/') AND
            concat_ws(':', split_part({key}, ':', 1), try_cast(split_part({key}, ':', 2) AS BIGINT)+1,
                split_part({key}, ':', 3), split_part({key}, ':', 4)) IN (FROM alleles))""")
    if not gene and "allele_key" in t.columns:
        parts.append("r.allele_key IN (FROM alleles)")
    if "clinvar_key" in t.columns:
        parts.append("r.clinvar_key IN (FROM alleles)")
    if t.table in ("caller_sawfish", "caller_sv") and "evidence_key" in t.columns:
        parts.append("r.evidence_key IN (FROM structural)")
    for key in ("lr_key", "delly_evidence_key", "dysgu_evidence_key"):
        if key in t.columns:
            parts.append(f"r.{key} IN (FROM structural)")
    if t.columns.get("sr_keys") == "VARCHAR[]":
        parts.append("list_has_any(r.sr_keys, (SELECT list(id) FROM structural))")
    if t.table in ("callable_spans", "read_depth", "k_tandem_repeats", "k_segdups", "k_low_mappability") and t.coords():
        parts.append(_overlap(t.coords(), False))
    return " OR ".join(parts)


def _withdrawals(tables):
    spans = ["""SELECT NULL::VARCHAR AS arm, NULL::VARCHAR AS withdrawn_id, NULL::VARCHAR AS withdrawn_chrom,
                       NULL::BIGINT AS lo, NULL::BIGINT AS hi WHERE false"""]
    for t in tables:
        if t.layer == "answers" and t.table == "claims" and "is_withdrawn" in t.columns:
            predicate = "r.is_withdrawn"
        elif t.table == "withdrawn_claims" and t.coords():
            predicate = "true"
        else:
            continue
        chrom, start, end = t.coords()
        spans.append(f"SELECT '{t.arm}', {t.col('claim_id')}, {chrom}, {start}, {end} FROM {t.relation} r WHERE {predicate}")
    return _union(spans)


def _result(tables, selects, *, coverage=False):
    # Raw record_alleles can retain a withdrawn genotype even after the signed
    # claim was refused. Keep its provenance and location, never quote that value.
    # A spanning SV is a distinct claim. For callable spans only the part
    # queried can attest to reference coverage. Keep nested raw calls masked.
    in_query = "AND (source_table<>'callable_spans' OR (w.lo<_hi AND w.hi>_lo))" if coverage else ""
    return f"""
        withdrawals AS MATERIALIZED ({_withdrawals(tables)}),
        matched AS MATERIALIZED ({_union(selects)}),
        evidence_rows AS MATERIALIZED (
            SELECT * EXCLUDE (coverage_state, evidence, trap_warning, held, contains_call, withdrawal_id, unplaced)
                   REPLACE (IF(unplaced, 'unplaced', status) AS status,
                            IF(unplaced, 'No usable structural coordinates. Overlap unknown.', reason) AS reason),
                   CASE WHEN held THEN 'withdrawn'
                        WHEN status IN ('refused','uncovered','withdrawn','carried') THEN status
                        WHEN refusal IS NOT NULL THEN 'refused'
                        ELSE coverage_state END AS coverage_state,
                   CASE WHEN held THEN concat_ws(' ', trap_warning,
                         'Withdrawn. Do not use the original call.') ELSE trap_warning END AS trap_warning,
                   IF(held, NULL, evidence) AS evidence,
                   IF(assay='sr' AND layer='answers', caveat, NULL) AS sr_caveat,
                   IF(assay='hifi' AND layer='answers', caveat, NULL) AS hifi_caveat
            FROM (
                SELECT *, is_withdrawn IS TRUE OR reason IN ('withdrawn','uncorrected_revision','class_revoked')
                       OR status='withdrawn' OR EXISTS (
                           FROM withdrawals w WHERE (w.arm=assay OR assay='combined') AND (
                               w.withdrawn_id=withdrawal_id OR
                               (contains_call AND source_table NOT IN {_SV} AND w.withdrawn_chrom=contig
                                AND w.lo<end0 AND w.hi>start0 {in_query}))) AS held
                FROM matched
            )
        )"""


def _coverage(tables, arms):
    selects = []
    for t in tables:
        if t.coords():
            selects.append(t.select(coverage=True))
        if t.layer == "answers" and t.table == "claims" and "payload_json" in t.columns:
            selects.append(t.select("""starts_with(r.claim_id, 'scope_coverage/') AND span[1]=_chrom
                AND span[2]::BIGINT<_hi AND span[3]::BIGINT>_lo""", scope=True))
    # Complement the union of explicit state intervals per assay. Depth,
    # annotations and repeat observations alone cannot close a coverage gap.
    return f"""
        WITH {_result(tables, selects, coverage=True)},
        spans AS (
            SELECT assay, greatest(start0, _lo) AS lo, least(end0, _hi) AS hi
            FROM evidence_rows WHERE coverage_state IS NOT NULL AND end0>start0 AND status IS DISTINCT FROM 'unplaced'
            UNION ALL SELECT assay, _hi, _hi FROM ({arms})
        ), gaps AS (
            SELECT assay, coalesce(max(hi) OVER (
                PARTITION BY assay ORDER BY lo, hi ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING
            ), _lo) AS start0, lo AS end0 FROM spans
        )
        FROM evidence_rows
        UNION ALL BY NAME
        SELECT assay, 'reader' AS layer, _chrom AS contig, start0, end0,
               'missing' AS coverage_state, 'missing' AS status,
               'No explicit coverage state for this interval.' AS reason
        FROM gaps WHERE start0<end0"""


def install(db, sources, contexts=None, *, catalog_error=None):
    """Bind the available schema once. All three queries use the locked connection."""
    tables = _inventory(db, sources)
    # Preserve the producer's reasons for missing optional tables, including
    # the difference between an unavailable input and an empty measurement.
    availability = ""
    for arm, context in (contexts or {}).items():
        if isinstance(context, dict) and context.get("unavailable"):
            if not availability:
                db.execute("CREATE TEMP TABLE _unavailable(assay VARCHAR, evidence JSON)")
                availability = """
                    UNION ALL BY NAME
                    SELECT assay, 'inventory' AS layer, 'agent_index' AS source_db,
                           'context.unavailable' AS source_table, evidence FROM temp.main._unavailable"""
            db.execute("INSERT INTO temp.main._unavailable VALUES (?, ?)",
                       [arm, encode(context["unavailable"]).decode()])
    if catalog_error:
        availability += f"""
            UNION ALL BY NAME
            SELECT 'single' AS assay, 'reader' AS layer, 'donor' AS source_db,
                   'unavailable' AS status, {_literal(catalog_error)} AS reason"""
    arms = _union([f"SELECT '{arm}' AS assay" for arm in sources])
    public = [t for t in tables if t.table != "_internal_claims"]
    selects = [t.select(pred) for t in public if (pred := _dossier_filter(t)) or t.table in _SV]
    db.execute(f"""
        CREATE TEMP MACRO _dossier(_gene, _drug) AS TABLE
        WITH {_links(tables)}, {_result(public, selects)}
        FROM evidence_rows
        UNION ALL BY NAME
        SELECT assay, 'reader' AS layer, 'missing' AS status, 'No matching evidence.' AS reason
        FROM ({arms}) ANTI JOIN (FROM evidence_rows WHERE status IS DISTINCT FROM 'unplaced') USING (assay)
        {availability}
    """)
    # DuckDB resolves parameters even inside stored views. Bare chrom and
    # gene_name collide with columns in site_facts and gtex_eqtl.
    db.execute("""
        CREATE TEMP MACRO gene_dossier(q_gene_name) AS TABLE
            FROM _dossier(nullif(upper(trim(q_gene_name)), ''), NULL);
        CREATE TEMP MACRO medication_dossier(q_drug_name) AS TABLE
            FROM _dossier(NULL, nullif(lower(trim(q_drug_name)), ''));
    """)
    db.execute(f"CREATE TEMP MACRO _coverage(_chrom, _lo, _hi) AS TABLE {_coverage(public, arms)} {availability}")
    db.execute("""
        CREATE TEMP MACRO coverage_at(q_chrom, q_start, q_end) AS TABLE
            FROM _coverage(trim(q_chrom), IF(trim(q_chrom)<>'' AND q_start>=1 AND q_end>=q_start
                           AND q_start=trunc(q_start) AND q_end=trunc(q_end),
                           q_start::BIGINT - 1, error('expected a contig and a 1-based closed interval')),
                           q_end::BIGINT)
    """)
