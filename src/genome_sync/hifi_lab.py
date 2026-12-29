"""Unsigned provider observations from an installed HiFi lab plan."""

from __future__ import annotations

import gzip
import io
import re
from dataclasses import dataclass
from pathlib import Path
from tempfile import TemporaryDirectory

from .storage import (
    Refused,
    canonical,
    check,
    decode,
    encode,
    exists,
    hexdigest,
    integer,
    private_copy,
    read,
    regular,
    require,
    sha,
)

_CPG = {"methylation": "Total", "methylation_hap1": "hap1", "methylation_hap2": "hap2"}
_TRACKS = {
    "small_variants": "small_variants.phased.vcf.gz",
    "structural_variants": "structural_variants.phased.vcf.gz",
    "repeats": "trgt.sorted.vcf.gz",
    "methylation": "cpg_pileup.combined.bed.gz",
    "methylation_hap1": "cpg_pileup.hap1.bed.gz",
    "methylation_hap2": "cpg_pileup.hap2.bed.gz",
}
# FORMAT/AM only. The reverse-strand fix concerns BAM MC, not VCF motif counts.
# https://github.com/PacificBiosciences/trgt/releases/tag/v6.0.0-rc1
_TRGT_AM_LIMITS = {
    "5.0.0": "reverse_strand_clipping", "5.0.0-e9acee0": "reverse_strand_clipping",
    "5.1.0": "reverse_strand_clipping", "5.1.0-ec66463": "reverse_strand_clipping",
    "6.0.0-rc1": "evaluation_only", "6.0.0-rc1-9b5406d": "evaluation_only",
}
_GENES = {
    "pbstarphase": ("pbstarphase.json", "gene_details"),
    "paraphase": ("paraphase.json", None),
    "pharmcat_match": ("pharmcat.match.json", "results"),
    "pharmcat_phenotype": ("pharmcat.phenotype.json", "geneReports"),
}
_TABLES = {
    "hiphase_blocks": ("hiphase.blocks.tsv",
                       "source_block_index sample_name phase_block_id chrom start end num_variants"),
    "hiphase_stats": (
        "hiphase.stats.tsv",
        (
            "sample_name chromosome num_variants num_heterozygous num_phased num_unphased "
            "num_het_snv num_phased_snv num_blocks num_singletons variants_per_block_median "
            "variants_per_block_mean variants_per_block_min variants_per_block_max variants_per_block_sum "
            "basepairs_per_block_median basepairs_per_block_mean basepairs_per_block_min "
            "basepairs_per_block_max basepairs_per_block_sum block_ng50"
        ),
    ),
    "methbat_profile": (
        "methbat.profile.tsv",
        (
            "chrom start end cpg_label summary_label compare_label background_category "
            "category_pop_count category_pop_freq asm_fishers_pvalue mean_hap1_methyl mean_hap2_methyl "
            "mean_meth_delta mean_abs_meth_delta_zscore mean_combined_methyl mean_combined_methyl_delta "
            "mean_combined_methyl_zscore num_phased_cpgs num_partial_cpgs num_unphased_cpgs "
            "median_total_coverage median_hap1_coverage median_hap2_coverage"
        ),
    ),
    "trgt_dropouts": ("trgt.dropouts.txt",
                      "chrom start end trid expected_ploidy hap1_count hap2_count unphased_count fail_read_count dropout"),
    "bcftools_roh": ("bcftools_roh.bed", "#chr start end qual"),
    "copy_number": ("structural_variants.copynum.bedgraph", None),  # Headerless bedGraph.
    "mitorsaw": ("mitorsaw.vcf.gz", "#CHROM POS ID REF ALT QUAL FILTER INFO FORMAT"),
    "mosdepth": ("mosdepth.summary.txt", "chrom length bases mean min max"),
}


@dataclass(frozen=True)
class LabAssessment:
    status: str
    reason: str | None = None
    pins: dict | None = None
    checked: list | None = None
    reads_rel: str | None = None
    has_ref: bool = False


def _safe_lab_rel(rel: str) -> bool:
    try:
        return canonical(rel) == rel and bool(re.fullmatch(r"[A-Za-z0-9._/-]+", rel))
    except Refused:
        return False


def _hifi_binding(manifest, assay_id=None):
    hifi_assays = {
        aid: binding
        for aid, binding in manifest["assays"].items()
        if binding["platform"] == "pacbio_hifi"
    }
    if assay_id is not None:
        require(assay_id in hifi_assays, "not a HiFi assay")
        return assay_id, hifi_assays[assay_id]
    require(len(hifi_assays) == 1, "HiFi assay ID required")
    return next(iter(hifi_assays.items()))


def assess_lab(
    root,
    descriptor,
    manifest,
    claims,
    *,
    assay_id: str | None = None,
    verify_calls: bool = False,
    require_present: bool = False,
) -> LabAssessment:
    """Shared HiFi lab eligibility check for both the reader and START_HERE.md."""
    name, binding = _hifi_binding(manifest, assay_id)
    prefix = f"labs/{name}/"
    files = descriptor.get("files", {})
    has_files = any(k.startswith(prefix) for k in files)
    incomplete = any(
        k.startswith(prefix)
        for group in ("unavailable_files", "omitted_files")
        for k in descriptor.get(group, ())
    )
    if not require_present and not has_files and not incomplete:
        return LabAssessment("absent")
    if claims["entries"] or claims["corrections"]:
        return LabAssessment("withdrawal_review", reason="raw HiFi files require withdrawal review")
    if incomplete:
        return LabAssessment("incomplete", reason="incomplete HiFi lab install")
    try:
        pins = {}
        for path, item in files.items():
            if path.startswith(prefix):
                require(item["proof"] == "activated_plan_sha256_verified", "unverified lab file")
                pins[canonical(path[len(prefix):])] = (
                    root / path,
                    hexdigest(item["sha256"]),
                    integer(item["size"]),
                )
        require({"lab_manifest.json", "_COMPLETE.json"} <= pins.keys(), "HiFi lab inventory unavailable")
        plan_file, marker_file = pins.pop("lab_manifest.json"), pins.pop("_COMPLETE.json")
        plan = decode(read(*plan_file[:2]))
        marker = decode(read(*marker_file[:2]))
        require(
            plan["schema_version"] == "donor-lab-plan/v1"
            and plan["mode"] == "lab"
            and plan["disposition"] == "publish"
            and plan["donor_id"] == manifest["donor_id"]
            and plan["assay_id"] == name
            and marker["schema_version"] == "donor-lab-completion/v1"
            and marker["sink"] == "b2"
            and marker["plan_sha256"] == plan_file[1]
            and marker["sample_id"] == plan["sample_id"] == manifest["sample_id"],
            "wrong HiFi lab plan",
        )
        require(
            len(pins) == len(plan["objects"]) == plan["selected_object_count"] == marker["object_count"]
            and sum(p[2] for p in pins.values()) == plan["selected_bytes"] == marker["selected_bytes"]
            and {k: p[1:] for k, p in pins.items()}
            == {o["relative_path"]: (o["sha256"], integer(o["bytes"])) for o in plan["objects"]},
            "HiFi lab inventory changed",
        )
    except Refused as exc:
        return LabAssessment("invalid", reason=str(exc))
    except (OSError, KeyError, TypeError, ValueError):
        return LabAssessment("invalid", reason="wrong HiFi lab plan")

    calls = [p for k, p in pins.items() if k.endswith(".g.vcf.gz")]
    calls_match = len(calls) == 1 and calls[0][1] == binding["calls_sha256"]
    if calls_match:
        if verify_calls:
            try:
                check(*calls[0])
            except (Refused, OSError) as exc:
                return LabAssessment("invalid", reason=str(exc))
        elif not exists(calls[0][0]):
            return LabAssessment("invalid", reason="HiFi lab inventory unavailable")
        return LabAssessment("provider", pins=pins, checked=[plan_file, marker_file, calls[0]])

    reads_rel = None
    has_ref = False
    for rel in sorted(pins):
        if not _safe_lab_rel(rel) or not exists(root / (prefix + rel)):
            continue
        if rel == "reference.txt":
            has_ref = True
        elif reads_rel is None and rel.endswith((".cram", ".bam")):
            reads_rel = rel
    if reads_rel is not None:
        return LabAssessment("reads", reason="HiFi lab callset mismatch", reads_rel=reads_rel, has_ref=has_ref)
    return LabAssessment("callset_mismatch", reason="HiFi lab callset mismatch")


def _inventory(root, descriptor, pin, assay_id=None):
    result = assess_lab(
        root,
        descriptor,
        pin.manifest,
        pin.claims,
        assay_id=assay_id or getattr(pin, "assay_id", None),
        verify_calls=True,
        require_present=True,
    )
    require(
        result.status == "provider" and result.pins is not None and result.checked is not None,
        result.reason or "HiFi lab inventory unavailable",
    )
    return result.pins, result.checked


def _windows(windows, max_rows):
    result = []
    for contig, lo, hi in windows:
        require(isinstance(contig, str) and contig.isprintable() and contig and integer(lo) < integer(hi)
                and len(result) < max_rows // len(_TRACKS), "invalid HiFi window")
        result.append((contig, lo, hi))
    require(result and len(set(result)) == len(result), "empty or duplicate HiFi windows")
    return result


def _find(pins, suffix, sample, calls, kind):
    names = [key for key in pins if key == suffix or key.endswith("." + suffix)]
    require(len(names) <= 1, "ambiguous HiFi track")
    if not names:
        return None
    path = pins[names[0]][0]
    if path.name != suffix:
        label = path.name.removesuffix("." + suffix)
        stem = calls.name.removesuffix(".g.vcf.gz")
        require(label in (sample, stem, stem.removesuffix(".small_variants")), f"different HiFi {kind} file sample")
    return names[0]


def install(db, root, descriptor, pin, windows, max_rows, max_bytes, *, genes=False, tables=False, assay_id=None):
    """Capture immutable inputs. Recheck original paths on both sides of every SELECT."""
    try:
        if windows is not None:
            windows = _windows(windows, max_rows)
        pins, checked = _inventory(root, descriptor, pin, assay_id=assay_id)
        if genes:
            max_rows, max_bytes = _genes(db, root, pin, pins, checked, max_rows, max_bytes)
        if tables:
            max_rows, max_bytes = _tables(db, root, pin, pins, checked, max_rows, max_bytes)
        if windows:
            _regional(db, root, pin, pins, checked, windows, max_rows, max_bytes)
        return checked, windows
    except Refused:
        raise
    except ImportError:
        raise Refused("HiFi regional reads require pysam") from None
    except Exception:  # noqa: BLE001 — fail closed without leaking pysam/parser internals.
        raise Refused("invalid HiFi windows or lab data") from None


def _token(key):
    require(isinstance(key, str) and key.isprintable() and key and key == key.strip(), "invalid HiFi gene key")
    return key.replace("~", "~0").replace("/", "~1")


def _entries(track, rows):
    # Preserve every occurrence, including duplicate matcher hits and separate guideline reports.
    if track == "pharmcat_match":
        require(isinstance(rows, list), "invalid PharmCAT results")
        for i, item in enumerate(rows):
            _token(item["gene"])
            yield item["gene"], None, f"/results/{i}", item
    elif track == "pharmcat_phenotype":
        for source, reports in rows.items():
            for gene, item in reports.items():
                require(item["geneSymbol"] == gene and item["phenotypeSource"] == source,
                        "inconsistent PharmCAT report")
                yield gene, source, f"/geneReports/{_token(source)}/{_token(gene)}", item
    else:
        for gene, item in rows.items():
            if track == "pbstarphase":
                require("diplotypes" in item, "invalid StarPhase record")
                yield gene, None, f"/gene_details/{_token(gene)}", item
            else:
                require("phase_region" in item, "invalid Paraphase record")
                yield gene, None, f"/{_token(gene)}", item


def _capture(item, checked, remaining, kind):
    path, digest, size = item
    require(size <= remaining, "HiFi lab byte limit exceeded")
    with regular(path) as stream:
        raw = stream.read(size + 1)
    require(len(raw) == size and sha(raw) == digest, f"HiFi {kind} file SHA-256 or size mismatch")
    if path.suffix == ".gz":
        with gzip.GzipFile(fileobj=io.BytesIO(raw)) as stream:
            raw = stream.read(remaining + 1)
        require(len(raw) <= remaining, "HiFi lab byte limit exceeded")
    checked.append(item)
    return raw, remaining - max(size, len(raw))


def _genes(db, root, pin, pins, checked, max_rows, remaining):
    sample = pin.manifest["sample_id"]
    sources, records = [], []
    for track, (suffix, field) in _GENES.items():
        name = _find(pins, suffix, sample, checked[2][0], "gene")
        if not name:
            sources.append({
                "track": track,
                "source": None,
                "source_sha256": None,
                "metadata": None,
                "status": "not_supplied",
                "row_count": None,
            })
            continue
        path, digest, _ = pins[name]
        raw, remaining = _capture(pins[name], checked, remaining, "gene")
        document = decode(raw)
        rows = document.pop(field) if field else document
        if field:
            for section in (document, document.get("metadata", {})):
                require(all(section.get(key, sample) == sample for key in ("sample_id", "sampleId")),
                        "different HiFi gene sample")
        metadata = encode(document, wire=True).decode() if field else None
        count = 0
        for gene, group, pointer, item in _entries(track, rows):
            require(isinstance(item, dict), "invalid HiFi gene record")
            require(len(records) < max_rows, "HiFi lab result limit exceeded")
            records.append({
                "track": track,
                "gene": gene,
                "report_source": group,
                "json_pointer": pointer,
                "payload": encode(item, wire=True).decode(),
            })
            count += 1
        sources.append({
            "track": track,
            "source": path.relative_to(root).as_posix(),
            "source_sha256": digest,
            "metadata": metadata,
            "status": "recorded" if count else "empty",
            "row_count": count,
        })

    db.execute("""
        CREATE TEMP TABLE hifi_gene_sources AS
        SELECT 'unsealed' AS layer, ? AS sample_id, ? AS manifest_sha256, ? AS lab_plan_sha256, ? AS calls_sha256,
               unnest(?::STRUCT(track VARCHAR, source VARCHAR, source_sha256 VARCHAR, metadata JSON,
                                 status VARCHAR, row_count BIGINT)[], recursive:=true)
    """, [sample, pin.record["identity"]["manifest_sha256"], checked[0][1], checked[2][1], sources])
    db.execute("""
        CREATE TEMP TABLE hifi_gene_records AS
        WITH hits AS (
            SELECT unnest(?::STRUCT(track VARCHAR, gene VARCHAR, report_source VARCHAR,
                                     json_pointer VARCHAR, payload JSON)[], recursive:=true)
        )
        SELECT s.* EXCLUDE (metadata, row_count), h.* EXCLUDE (track)
        FROM hits h JOIN hifi_gene_sources s USING (track)
    """, [records])
    return max_rows - len(records), remaining


def _table_rows(raw, track, layout, sample, max_rows):
    # Preserve provider coordinates, uncalled values and blank trailing fields.
    lines = (line.removesuffix(b"\n").removesuffix(b"\r").decode() for line in io.BytesIO(raw))
    header, records = [], []
    width, sample_column = 4, None
    if layout:
        comment = {"methbat_profile": "#", "mitorsaw": "##"}.get(track)
        for line in lines:
            header.append(line)
            if comment and line.startswith(comment):
                continue
            # MethBat's region profiles and CpG island profiles name different units.
            if track == "methbat_profile" and "\tregion_label\t" in line:
                layout = layout.replace("cpg_label", "region_label").replace("_cpgs", "_sites")
            columns = layout.split()
            if track == "mitorsaw":
                columns.append(sample)
            require(line.split("\t") == columns, "unexpected HiFi table header or sample")
            width = len(columns)
            if "sample_name" in columns:
                sample_column = columns.index("sample_name")
            break
        else:
            raise Refused("missing HiFi table header")
    for line in lines:
        require(len(records) < max_rows, "HiFi lab result limit exceeded")
        require(line.count("\t") == width - 1 and not line.startswith("#") and (not header or line != header[-1]),
                "invalid HiFi table row")
        if track == "copy_number":
            chrom, start, end, _ = line.split("\t")
            require(chrom and 0 <= int(start) < int(end), "invalid HiFi bedGraph row")
        if sample_column is not None:
            require(line.split("\t")[sample_column] == sample, "different HiFi table sample")
        records.append(line)
    return header, records


def _tables(db, root, pin, pins, checked, max_rows, remaining):
    sample = pin.manifest["sample_id"]
    sources, records = [], []
    for track, (suffix, layout) in _TABLES.items():
        name = _find(pins, suffix, sample, checked[2][0], "table")
        if not name:
            sources.append({
                "track": track,
                "source": None,
                "source_sha256": None,
                "header": None,
                "status": "not_supplied",
                "row_count": None,
            })
            continue
        path, digest, _ = pins[name]
        raw, remaining = _capture(pins[name], checked, remaining, "table")
        header, lines = _table_rows(raw, track, layout, sample, max_rows)
        max_rows -= len(lines)
        records.append({"track": track, "lines": lines})
        sources.append({
            "track": track,
            "source": path.relative_to(root).as_posix(),
            "source_sha256": digest,
            "header": header,
            "status": "recorded" if lines else "empty",
            "row_count": len(lines),
        })
    db.execute("""
        CREATE TEMP TABLE hifi_table_sources AS
        SELECT 'unsealed' AS layer, ? AS sample_id, ? AS manifest_sha256, ? AS lab_plan_sha256, ? AS calls_sha256,
               unnest(?::STRUCT(track VARCHAR, source VARCHAR, source_sha256 VARCHAR, header VARCHAR[],
                                 status VARCHAR, row_count BIGINT)[], recursive:=true)
    """, [sample, pin.record["identity"]["manifest_sha256"], checked[0][1], checked[2][1], sources])
    db.execute("""
        CREATE TEMP TABLE hifi_table_records AS
        WITH files AS (
            SELECT unnest(?::STRUCT(track VARCHAR, lines VARCHAR[])[], recursive:=true)
        ), hits AS (
            SELECT track, generate_subscripts(lines, 1) AS record_ordinal,
                   string_split(unnest(lines), chr(9)) AS fields FROM files
        )
        SELECT s.* EXCLUDE (header, row_count), h.record_ordinal, h.fields
        FROM hits h JOIN hifi_table_sources s USING (track)
    """, [records])
    return max_rows, remaining


def _regional(db, root, pin, pins, checked, windows, max_rows, remaining):
    import pysam

    sample = pin.manifest["sample_id"]
    sources, records = [], []
    for track, suffix in _TRACKS.items():
        name = _find(pins, suffix, sample, checked[2][0], "regional")
        if not name:
            for contig, lo, hi in windows:
                sources.append({
                    "track": track,
                    "contig": contig,
                    "start0": lo,
                    "end0": hi,
                    "source": None,
                    "source_sha256": None,
                    "index_sha256": None,
                    "header": None,
                    "status": "not_supplied",
                    "row_count": None,
                })
            continue

        require(name + ".tbi" in pins, "missing HiFi index")
        data, index = pins[name], pins[name + ".tbi"]
        checked.extend((data, index))
        with TemporaryDirectory() as tmp:
            path = Path(tmp).resolve() / suffix
            private_copy(data[0], path, data[1])
            private_copy(index[0], path.with_name(suffix + ".tbi"), index[1])
            with pysam.TabixFile(str(path)) as tab:
                header = tab.header
                header_bytes = sum(len(line.encode()) for line in header)
                version = None
                if track == "repeats":
                    versions = [s.removeprefix("##trgtVersion=") for s in header if s.startswith("##trgtVersion=")]
                    if len(versions) == 1 and versions[0]:
                        version = versions[0]
                version_bytes = len(version.encode()) if version else 0
                labels = header[-1].split("\t")
                if suffix.endswith(".vcf.gz"):
                    require(labels[9:] == [sample], "different HiFi VCF sample")
                else:
                    require(labels[:6] == ["#chrom", "begin", "end", "mod_score", "type", "cov"],
                            "unexpected HiFi methylation layout")
                for contig, lo, hi in windows:
                    key = {"track": track, "contig": contig, "start0": lo, "end0": hi}
                    count = None
                    remaining -= header_bytes
                    require(remaining >= 0, "HiFi lab byte limit exceeded")
                    if contig in tab.contigs:
                        count = 0
                        for line in tab.fetch(contig, lo, hi):
                            remaining -= len(line.encode()) + version_bytes
                            require(len(records) < max_rows and remaining >= 0, "HiFi lab result limit exceeded")
                            fields = line.split("\t")
                            require(len(fields) == len(labels) and fields[0] == contig, "invalid HiFi record")
                            if track in _CPG:
                                require(fields[4] == _CPG[track], "wrong HiFi methylation track")
                            limit = None
                            if track == "repeats" and "AM" in fields[8].split(":"):
                                limit = _TRGT_AM_LIMITS.get(version, "unverified_version")
                            records.append(dict(**key, fields=fields, trgt_version=version, trgt_am_limit=limit))
                            count += 1
                    status = "contig_not_indexed" if count is None else "recorded" if count else "no_overlap"
                    sources.append(dict(**key, source=data[0].relative_to(root).as_posix(), source_sha256=data[1],
                                        index_sha256=index[1], header=header, status=status, row_count=count))

    db.execute("""
        CREATE TEMP TABLE hifi_lab_sources AS
        SELECT 'unsealed' AS layer, ? AS sample_id, ? AS manifest_sha256, ? AS lab_plan_sha256, ? AS calls_sha256,
               unnest(?::STRUCT(track VARCHAR, contig VARCHAR, start0 BIGINT, end0 BIGINT, source VARCHAR,
                                 source_sha256 VARCHAR, index_sha256 VARCHAR, header VARCHAR[],
                                 status VARCHAR, row_count BIGINT)[], recursive:=true)
    """, [sample, pin.record["identity"]["manifest_sha256"], checked[0][1], checked[2][1], sources])
    db.execute("""
        CREATE TEMP TABLE hifi_lab_records AS
        WITH hits AS (
            SELECT unnest(?::STRUCT(track VARCHAR, contig VARCHAR, start0 BIGINT,
                                     end0 BIGINT, fields VARCHAR[], trgt_version VARCHAR,
                                     trgt_am_limit VARCHAR)[], recursive:=true)
        )
        SELECT s.* EXCLUDE (header, row_count), h.fields, h.trgt_version, h.trgt_am_limit
        FROM hits h JOIN hifi_lab_sources s USING (track, contig, start0, end0)
    """, [records])
