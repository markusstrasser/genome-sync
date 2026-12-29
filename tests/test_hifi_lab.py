"""Provider observations use the existing leases and a real tabix inventory."""

import gzip
from pathlib import Path
from types import SimpleNamespace

import duckdb
import pysam
import pytest
import test_paired_reader as pairing
from conftest import _write_lab_snapshot, make_fake_genome_sync, once
from test_native_activation import ASSAY, SAMPLE
from test_paired_reader import LR, publish
from test_sync_integration import _run

from genome_sync import hifi_lab, storage
from genome_sync.reader import CATALOG, PairedReader, Reader
from genome_sync.storage import Refused, SnapshotStaleWithdrawn, sha

installed, paired = pairing.installed, pairing.paired
WINDOWS = [("chr1", 19, 20), ("chr1", 31, 32), ("chr2", 0, 1)]
PREFIX = f"labs/{LR}/"
REPEAT = PREFIX + "s.trgt.sorted.vcf.gz"
HAP1 = PREFIX + "s.cpg_pileup.hap1.bed.gz"
HAP2 = PREFIX + "s.cpg_pileup.hap2.bed.gz"
BLOCKS = PREFIX + "s.hiphase.blocks.tsv"
MITO = PREFIX + "s.mitorsaw.vcf.gz"


def _payloads(folder, sample=SAMPLE, *, trgt_versions=(), repeat_call="GT\t./.", haplotypes=("hap1", "hap2")):
    lab = folder / "data"
    lab.mkdir()
    for name, line in (
        ("small_variants.phased.vcf", "chr1\t20\t.\tA\tC\t.\tPASS\t.\tGT:PS\t1|0:12"),
        ("structural_variants.phased.vcf", "chr1\t9\td\tA\t<DEL>\t.\tPASS\tEND=30\tGT\t0/1"),
        ("trgt.sorted.vcf", "chr1\t15\t.\tA\t.\t.\t.\tEND=22\t" + repeat_call),
        ("cpg_pileup.combined.bed", "chr1\t19\t20\t0.0\tTotal\t8"),
        ("cpg_pileup.hap1.bed", f"chr1\t19\t20\t1.0\t{haplotypes[0]}\t5"),
        ("cpg_pileup.hap2.bed", f"chr1\t19\t20\t0.0\t{haplotypes[1]}\t3"),
    ):
        path = lab / f"s.{name}"
        header = ("#chrom\tbegin\tend\tmod_score\ttype\tcov" if name.endswith("bed") else
                  "#CHROM\tPOS\tID\tREF\tALT\tQUAL\tFILTER\tINFO\tFORMAT\t" + sample)
        if name == "trgt.sorted.vcf":
            header = "".join(f"##trgtVersion={v}\n" for v in trgt_versions) + header
        path.write_text(header + "\n" + line + "\n")
        pysam.tabix_index(str(path), preset=path.suffix[1:])
    (lab / "s.g.vcf.gz").write_bytes(b"other")
    return {PREFIX + p.name: p.read_bytes() for p in lab.iterdir()}


@pytest.fixture(scope="module")
def seed(seed_root):
    def build(root):
        client = make_fake_genome_sync(root)
        publish(client, root / "sr", ASSAY)
        publish(client, root / "hifi", LR)
        _write_lab_snapshot(Path(client.environment["FAKE_B2_ROOT"]), client.donor, _payloads(root), assay=LR)
        result = _run(client, "--dest", str(client.destination), "--yes", client.donor)
        assert result.returncode == 0, result.stdout + result.stderr

    return once(seed_root, "hifi", build)


def test_both_readers_preserve_fields_and_provenance(paired, monkeypatch):
    root = paired.destination
    assert "hifi_lab_sources" in (root / "START_HERE.md").read_text()
    assert "trgt_am_limit" in (root / "START_HERE.md").read_text()
    # The first successful query stores the change cursor. Repeated queries
    # against the same journal (including private lab snapshots) must not write.
    with Reader(root, LR) as first:
        assert first.query("SELECT 1").freshness["first_query"]
    monkeypatch.setattr(storage, "sync", lambda *_: pytest.fail("reader forced a durable write"))
    with Reader(root, LR, database=CATALOG, hifi_windows=WINDOWS) as lab:
        rows = lab.query("""
            SELECT track, fields[2] AS pos, fields[-1] AS value, (SELECT depth FROM observations) AS depth
            FROM hifi_lab_records WHERE layer='unsealed' ORDER BY track
        """)
        assert rows == [
            {"track": "methylation", "pos": "19", "value": "8", "depth": 21},
            {"track": "methylation_hap1", "pos": "19", "value": "5", "depth": 21},
            {"track": "methylation_hap2", "pos": "19", "value": "3", "depth": 21},
            {"track": "repeats", "pos": "15", "value": "./.", "depth": 21},
            {"track": "small_variants", "pos": "20", "value": "1|0:12", "depth": 21},
            {"track": "structural_variants", "pos": "9", "value": "0/1", "depth": 21},
        ]
        assert lab.query("""
            SELECT fields[5] AS label FROM hifi_lab_records WHERE track LIKE 'methylation%' ORDER BY track
        """) == [{"label": "Total"}, {"label": "hap1"}, {"label": "hap2"}]
        assert lab.query("""
            SELECT status, row_count FROM hifi_lab_sources WHERE track='repeats' ORDER BY contig, start0
        """) == [{"status": "recorded", "row_count": 1}, {"status": "no_overlap", "row_count": 0},
                 {"status": "contig_not_indexed", "row_count": None}]
    from genome_sync import paired_repeats
    install = paired_repeats.install

    def check_install(db):
        install(db)
        db.execute("CREATE TEMP VIEW verified_window AS SELECT verdict FROM pair_identity "
                   "WHERE EXISTS (SELECT 1 FROM hifi_lab_sources WHERE track='repeats')")

    monkeypatch.setattr(paired_repeats, "install", check_install)
    with PairedReader(root, sr=ASSAY, hifi=LR, hifi_windows=WINDOWS) as lab:
        assert lab.query("SELECT verdict FROM verified_window") == [{"verdict": "same_donor"}]
        row, = lab.query("""
            SELECT r.source, r.source_sha256, r.index_sha256, s.header[-1] AS labels, r.calls_sha256,
                   (SELECT depth FROM sr.main.observations) AS short_depth,
                   (SELECT checked FROM pair_identity) AS matched,
                   (SELECT depth FROM hifi.main.observations) AS long_depth
            FROM hifi_lab_records r JOIN hifi_lab_sources s USING (track,contig,start0,end0)
            WHERE r.track='repeats'
        """)
        assert row == {"source": REPEAT, "source_sha256": sha((root / REPEAT).read_bytes()),
                           "index_sha256": sha((root / (REPEAT + ".tbi")).read_bytes()),
                           "labels": "#CHROM\tPOS\tID\tREF\tALT\tQUAL\tFILTER\tINFO\tFORMAT\t" + SAMPLE,
                           "calls_sha256": sha(b"other"), "short_depth": 12, "long_depth": 21, "matched": True}


@pytest.mark.parametrize("versions,limit", [
    (("5.0.0-e9acee0",), "reverse_strand_clipping"),
    (("5.1.0-ec66463",), "reverse_strand_clipping"),
    (("5.1.0",), "reverse_strand_clipping"),
    (("6.0.0-rc1-9b5406d",), "evaluation_only"),
    (("5.1.0-local",), "unverified_version"),
    (("6.0.0",), "unverified_version"),
    (("5.1.0", "6.0.0-rc1"), "unverified_version"),
    ((), "unverified_version"),
])
def test_trgt_am_limit_is_scoped_to_the_raw_field(installed, tmp_path, versions, limit):
    call = "GT:AM:MC\t1|2:0.19,0.31:18_8,25_8"
    files = _payloads(tmp_path, trgt_versions=versions, repeat_call=call)
    _sync_lab(installed, files)
    with Reader(installed.destination, LR, database=CATALOG, hifi_windows=WINDOWS) as reader:
        row, = reader.query("""
            SELECT trgt_version, trgt_am_limit, fields[9] AS fmt, fields[10] AS raw, source_sha256
            FROM hifi_lab_records WHERE track='repeats'
        """)
        assert row == {"trgt_version": versions[0] if len(versions) == 1 else None, "trgt_am_limit": limit,
                           "fmt": call.split("\t")[0], "raw": call.split("\t")[1], "source_sha256": sha(files[REPEAT])}
        assert not reader.query("""FROM hifi_lab_records WHERE track!='repeats'
                                   AND (trgt_am_limit IS NOT NULL OR trgt_version IS NOT NULL)""")
    assert (installed.destination / REPEAT).read_bytes() == files[REPEAT]


def test_trgt_am_is_an_exact_format_key(paired, tmp_path):
    files = _payloads(tmp_path, trgt_versions=("5.0.0",), repeat_call="GT:MC:AMX\t1|2:18_8,25_8:0.2")
    _sync_lab(paired, files)
    with PairedReader(paired.destination, sr=ASSAY, hifi=LR, hifi_windows=WINDOWS) as reader:
        assert reader.query("SELECT trgt_version, trgt_am_limit FROM hifi_lab_records WHERE track='repeats'") == [
            {"trgt_version": "5.0.0", "trgt_am_limit": None}]


def test_track_not_supplied_and_no_overlaps_are_distinct(installed, tmp_path):
    root = installed.destination
    with Reader(root, LR, database=CATALOG) as normal:
        assert not normal.query("SELECT * FROM information_schema.tables WHERE table_name LIKE 'hifi_lab_%'")
    with pytest.raises(Refused, match="donor.duckdb"):
        Reader(root, LR, hifi_windows=WINDOWS)
    with pytest.raises(Refused, match="wrong primary assay"):
        Reader(root, ASSAY, database=CATALOG, hifi_windows=WINDOWS)
    lab = _payloads(tmp_path)
    lab.pop(REPEAT)
    lab.pop(REPEAT + ".tbi")
    for name in (HAP1, HAP2):
        lab.pop(name)
        lab.pop(name + ".tbi")
    _sync_lab(installed, lab)
    with Reader(root, LR, database=CATALOG, hifi_windows=WINDOWS[1:2]) as reader:
        assert not reader.query("FROM hifi_lab_records")
        assert reader.query("SELECT track, row_count FROM hifi_lab_sources WHERE status='not_supplied' ORDER BY track") == [
            {"track": "methylation_hap1", "row_count": None}, {"track": "methylation_hap2", "row_count": None},
            {"track": "repeats", "row_count": None}]
        assert reader.query("SELECT row_count FROM hifi_lab_sources WHERE track='methylation'") == [{"row_count": 0}]


def _sync_lab(client, payloads):
    _write_lab_snapshot(Path(client.environment["FAKE_B2_ROOT"]), client.donor, payloads, assay=LR)
    result = _run(client, "--dest", str(client.destination), "--only", "lab", "--yes", client.donor)
    assert result.returncode == 0, result.stdout + result.stderr


def _table_data():
    return {
        BLOCKS: ("source_block_index\tsample_name\tphase_block_id\tchrom\tstart\tend\tnum_variants\n"
                 f"2\t{SAMPLE}\t20\tchr1\t20\t20\t1\n5\t{SAMPLE}\t24\tchr1\t24\t30\t2\n").encode(),
        PREFIX + "s.trgt.dropouts.txt": (
            b"chrom\tstart\tend\ttrid\texpected_ploidy\thap1_count\thap2_count\tunphased_count\tfail_read_count\tdropout\n"
            b"chr1\t14\t22\tID=foo\t2\t0\t0\t3\t0\t\n"),
        PREFIX + "s.methbat.profile.tsv": (
            b"#methbat_version=test\nchrom\tstart\tend\tcpg_label\tsummary_label\tcompare_label\tbackground_category\t"
            b"category_pop_count\tcategory_pop_freq\tasm_fishers_pvalue\tmean_hap1_methyl\tmean_hap2_methyl\t"
            b"mean_meth_delta\tmean_abs_meth_delta_zscore\tmean_combined_methyl\tmean_combined_methyl_delta\t"
            b"mean_combined_methyl_zscore\tnum_phased_cpgs\tnum_partial_cpgs\tnum_unphased_cpgs\tmedian_total_coverage\t"
            b"median_hap1_coverage\tmedian_hap2_coverage\nchr1\t15\t23\tCpG_A\tMethylated\tInsufficientData\t\t\t\t"
            b"0.32\t0.15\t0.21\t0.06\t\t0.18\t\t\t15\t0\t0\t15\t6\t8\n"),
        PREFIX + "s.bcftools_roh.bed": b"#chr\tstart\tend\tqual\n",
        PREFIX + "s.structural_variants.copynum.bedgraph": b"chr1\t0\t12\t0\n",
        MITO: gzip.compress(("##fileformat=VCFv4.3\n#CHROM\tPOS\tID\tREF\tALT\tQUAL\tFILTER\tINFO\tFORMAT\t"
                            f"{SAMPLE}\nchrM\t42\t.\tA\tG\t.\t.\t.\tGT:DP\t1:300\n").encode()),
    }


def test_tables_preserve_every_field_and_file_state(paired, tmp_path):
    files = _table_data()
    _sync_lab(paired, _payloads(tmp_path) | files)
    root = paired.destination
    assert "hifi_table_sources" in (root / "START_HERE.md").read_text()
    with Reader(root, LR, database=CATALOG, hifi_tables=True) as lab:
        assert not lab.query("FROM information_schema.tables WHERE table_name LIKE 'hifi_lab_%'")
        assert lab.query("SELECT track, status, row_count FROM hifi_table_sources WHERE status!='recorded' ORDER BY track") == [
            {"track": "bcftools_roh", "status": "empty", "row_count": 0},
            {"track": "hiphase_stats", "status": "not_supplied", "row_count": None},
            {"track": "mosdepth", "status": "not_supplied", "row_count": None},
        ]
        sources = lab.query("FROM hifi_table_sources WHERE source IS NOT NULL")
        assert {s["source"] for s in sources} == files.keys()
        for s in sources:
            assert s["layer"] == "unsealed" and s["sample_id"] == SAMPLE and s["calls_sha256"] == sha(b"other")
            assert s["lab_plan_sha256"] == sha((root / PREFIX / "lab_manifest.json").read_bytes())
            raw = files[s["source"]]
            assert sha(raw) == s["source_sha256"]
            rows = lab.query("SELECT record_ordinal, fields FROM hifi_table_records "
                             "WHERE source_sha256=? ORDER BY record_ordinal", [s["source_sha256"]])
            assert [r["record_ordinal"] for r in rows] == list(range(1, s["row_count"] + 1))
            lines = s["header"] + ["\t".join(r["fields"]) for r in rows]
            assert ("\n".join(lines) + "\n").encode() == (gzip.decompress(raw) if s["source"] == MITO else raw)
    with PairedReader(root, sr=ASSAY, hifi=LR, hifi_windows=WINDOWS, hifi_tables=True, hifi_genes=True) as lab:
        assert lab.query("""
            SELECT r.fields[-1] AS dropout, m.fields[6] AS comparison, p.checked,
                   (SELECT count(*) FROM hifi_lab_records) AS hits
            FROM hifi_table_records r, hifi_table_records m, pair_identity p
            WHERE r.track='trgt_dropouts' AND m.track='methbat_profile'
        """) == [{"dropout": "", "comparison": "InsufficientData", "checked": True, "hits": 6}]
    with pytest.raises(Refused, match="donor.duckdb"):
        Reader(root, LR, hifi_tables=True)
    with pytest.raises(Refused, match="boolean"):
        PairedReader(root, sr=ASSAY, hifi=LR, hifi_tables="false")


def test_profile_preserves_each_units_header():
    data = _table_data()[PREFIX + "s.methbat.profile.tsv"]
    region = data.replace(b"cpg_label", b"region_label").replace(b"_cpgs", b"_sites")
    layout = hifi_lab._TABLES["methbat_profile"][1]
    header, rows = hifi_lab._table_rows(region, "methbat_profile", layout, SAMPLE, 1)
    assert ("\n".join(header + rows) + "\n").encode() == region
    with pytest.raises(Refused, match="header"):
        hifi_lab._table_rows(region.replace(b"_sites", b"_cpgs"), "methbat_profile", layout, SAMPLE, 1)


def test_selector_replaced_while_query_runs(installed, tmp_path):
    lab = _payloads(tmp_path)
    lab[PREFIX + "qc.txt"] = b"new"
    with Reader(installed.destination, LR, database=CATALOG, hifi_windows=WINDOWS) as reader:
        def advance(value):
            _sync_lab(installed, lab)
            return value

        reader._db.create_function("advance", advance, ["VARCHAR"], "VARCHAR", side_effects=True)
        with pytest.raises(SnapshotStaleWithdrawn):
            reader.query("SELECT error(advance(track)) FROM hifi_lab_records WHERE track='repeats'")


@pytest.mark.parametrize("track", [REPEAT, HAP1])
def test_changed_index_discards_return_value(paired, track):
    root = paired.destination
    with PairedReader(root, sr=ASSAY, hifi=LR, hifi_windows=WINDOWS) as reader:
        def change(value):
            path = root / (track + ".tbi")
            path.chmod(0o600)
            path.write_bytes(bytes(path.stat().st_size))
            return value

        reader._db.create_function("damage", change, ["VARCHAR"], "VARCHAR", side_effects=True)
        with pytest.raises(Refused, match="SHA-256"):
            reader.query("SELECT damage(track) FROM hifi_lab_records WHERE track='repeats'")


@pytest.mark.parametrize("defect,error", [
    ("calls", "callset mismatch"), ("index", "missing HiFi index"), ("sample", "VCF sample"),
    ("partial", "incomplete"), ("corrected", "withdrawal"), ("changed", "inventory changed"),
    ("duplicate", "ambiguous"), ("size", "limit exceeded"),
    ("gene_duplicate_key", "duplicate JSON key"), ("gene_label", "different HiFi gene"),
    ("gene_sample", "different HiFi gene"), ("gene_ambiguous", "ambiguous"),
    ("gene_conflict", "inconsistent PharmCAT"), ("gene_group", "inconsistent PharmCAT"),
    ("gene_key", "invalid HiFi gene key"), ("gene_byte_limit", "byte limit"),
    ("gene_row_limit", "result limit"), ("gene_mix_limit", "result limit"),
    ("gene_changed", "gene file SHA-256"), ("gene_corrected", "withdrawal"),
    ("hap_swapped", "wrong HiFi methylation"), ("hap_index", "missing HiFi index"),
    ("hap_label", "different HiFi regional"), ("table_sample", "different HiFi table"),
    ("table_vcf", "header or sample"), ("table_layout", "header"), ("table_short", "table row"),
    ("table_corrected", "withdrawal"), ("table_changed", "table file SHA-256"),
    ("table_duplicate", "ambiguous"), ("table_compressed", "byte limit"),
    ("table_byte_mix", "byte limit"), ("table_row_mix", "result limit"),
    ("table_bedgraph", "bedGraph"), ("table_missing", "missing HiFi table header"),
])
def test_wrong_lab_evidence(tmp_path, defect, error):
    files = _payloads(tmp_path, sample="another" if defect == "sample" else SAMPLE,
                      haplotypes=("hap2", "hap1") if defect == "hap_swapped" else ("hap1", "hap2"))
    if defect == "index":
        files.pop(REPEAT + ".tbi")
    if defect == "duplicate":
        files[PREFIX + "another.trgt.sorted.vcf.gz"] = files[REPEAT]
    if defect == "hap_index":
        files.pop(HAP1 + ".tbi")
    if defect == "hap_label":
        files[HAP1.replace("s.cpg", "other.cpg")] = files.pop(HAP1)
    tables = defect.startswith("table_")
    if tables:
        files.update(_table_data())
        if defect == "table_sample":
            files[BLOCKS] = files[BLOCKS].replace(SAMPLE.encode(), b"another")
        if defect == "table_vcf":
            files[MITO] = gzip.compress(gzip.decompress(files[MITO]).replace(SAMPLE.encode(), b"another"))
        if defect == "table_layout":
            files[BLOCKS] = files[BLOCKS].replace(b"sample_name", b"donor")
        if defect == "table_short":
            files[BLOCKS] = files[BLOCKS].replace(b"\t20\t20", b"\t20")
        if defect == "table_duplicate":
            files[PREFIX + "hiphase.blocks.tsv"] = files[BLOCKS]
        if defect == "table_bedgraph":
            files[PREFIX + "s.structural_variants.copynum.bedgraph"] = b"chr1\t14\t14\t2\n"
        if defect == "table_missing":
            files[BLOCKS] = b""
        if defect == "table_compressed":
            files[MITO] = gzip.compress(b"##" + b"X" * 10001 + b"\n" + gzip.decompress(files[MITO]))
    genes = defect.startswith("gene_") or defect in ("table_byte_mix", "table_row_mix")
    if genes:
        payload = _gene_data()
        if defect == "gene_key":
            payload["pharmcat.match.json"]["results"][0]["gene"] = ""
        if defect == "gene_sample":
            payload["pharmcat.match.json"]["metadata"]["sampleId"] = "other"
        if defect in ("gene_conflict", "gene_group"):
            key = "geneSymbol" if defect == "gene_conflict" else "phenotypeSource"
            payload["pharmcat.phenotype.json"]["geneReports"]["CPIC"]["A"][key] = "wrong"
        files.update({PREFIX + "s." + k: storage.encode(v) for k, v in payload.items()})
        star = PREFIX + "s.pbstarphase.json"
        if defect == "gene_duplicate_key":
            files[star] = b'{"gene_details":{"G":{},"G":{}}}'
        if defect == "gene_label":
            files[PREFIX + "other.pbstarphase.json"] = files.pop(star)
        if defect == "gene_ambiguous":
            files[PREFIX + "pbstarphase.json"] = files[star]
    _write_lab_snapshot(tmp_path, "tester", files, assay=LR)
    root = tmp_path / "tester"
    pins = {PREFIX + path.name: {"sha256": sha(path.read_bytes()), "size": path.stat().st_size,
                                   "proof": "activated_plan_sha256_verified"} for path in (root / PREFIX).iterdir()}
    descriptor = {"files": pins, "omitted_files": [REPEAT] if defect == "partial" else [], "unavailable_files": []}
    if defect == "changed":
        pins[REPEAT]["sha256"] = "0" * 64
    binding = {"assay_id": LR, "calls_sha256": sha(b"wrong" if defect == "calls" else b"other")}
    pin = SimpleNamespace(manifest={"sample_id": SAMPLE, "donor_id": "tester", "assay_bindings": {"HIFI": binding}},
                          record={"identity": {"manifest_sha256": "0" * 64}},
                          claims={"entries": {}, "corrections": {"x": {}} if defect.endswith("corrected") else {}})
    if defect == "gene_changed":
        (root / star).write_bytes(bytes(len(files[star])))
    if defect == "table_changed":
        (root / BLOCKS).write_bytes(bytes(len(files[BLOCKS])))
    budget = 2 if defect in ("size", "gene_byte_limit") else 10000
    if defect == "table_byte_mix":
        budget = sum(map(len, _table_data().values())) + 100
    limit = {"gene_row_limit": 5, "gene_mix_limit": 9, "table_row_mix": 10}.get(defect, 100)
    windows = WINDOWS[:1] if defect == "gene_mix_limit" else None if genes else WINDOWS
    with duckdb.connect() as db, pytest.raises(Refused, match=error):
        hifi_lab.install(db, root, descriptor, pin, windows, limit, budget, genes=genes, tables=tables)


@pytest.mark.parametrize("windows", [[], WINDOWS * 2, [("chr1", 0, 0)], [("chr1", -1, 1)], [("chr1", 1.5, 2)]])
def test_invalid_windows(windows):
    with pytest.raises(Refused):
        hifi_lab.install(None, None, None, None, windows, 100, 1000)


def _gene_data():
    return {
        "pbstarphase.json": {
            "pbstarphase_version": "2.0.0-provided",
            "database_metadata": {"cpic_version": "source"},
            "gene_details": {"CYP2D6": {"diplotypes": None, "no_call": True}},
        },
        "paraphase.json": {"smn1": {"phase_region": "region", "smn1_cn": 2, "read_details": {"r": "11"}}},
        "pharmcat.match.json": {
            "metadata": {"sampleId": SAMPLE},
            "results": [{"gene": "A", "warnings": ["limit"]}, {"gene": "A", "diplotypes": []}],
            "vcfWarnings": {"pos": ["reference substitution"]},
        },
        "pharmcat.phenotype.json": {"geneReports": {
            source: {"A": {"geneSymbol": "A", "phenotypeSource": source, "callSource": "OUTSIDE"}}
            for source in ("CPIC", "DPWG")
        }},
    }


def test_genes_include_raw_evidence_and_all_occurrences(paired, tmp_path):
    root = paired.destination
    _sync_lab(paired, _payloads(tmp_path) | {PREFIX + "s." + k: storage.encode(v) for k, v in _gene_data().items()})
    assert "hifi_gene_records" in (root / "START_HERE.md").read_text()
    with Reader(root, LR, database=CATALOG, hifi_genes=True) as lab:
        assert not lab.query("SELECT * FROM information_schema.tables WHERE table_name='hifi_lab_sources'")
        assert lab.query("SELECT track, row_count FROM hifi_gene_sources WHERE status='recorded' ORDER BY track") == [
            {"track": "paraphase", "row_count": 1}, {"track": "pbstarphase", "row_count": 1},
            {"track": "pharmcat_match", "row_count": 2}, {"track": "pharmcat_phenotype", "row_count": 2},
        ]
    with PairedReader(root, sr=ASSAY, hifi=LR, hifi_windows=WINDOWS, hifi_genes=True) as lab:
        rows = lab.query("""
            SELECT r.*, s.metadata, (SELECT count(*) FROM hifi_lab_records) AS hits,
                   (SELECT checked FROM pair_identity) AS matched
            FROM hifi_gene_records r JOIN hifi_gene_sources s USING (track)
            ORDER BY r.track, r.json_pointer
        """)
        assert [r["json_pointer"] for r in rows] == [
            "/smn1", "/gene_details/CYP2D6", "/results/0", "/results/1", "/geneReports/CPIC/A", "/geneReports/DPWG/A",
        ]
        assert [r["gene"] for r in rows] == ["smn1", "CYP2D6", "A", "A", "A", "A"]
        assert [r["report_source"] for r in rows][-2:] == ["CPIC", "DPWG"]
        for row in rows:
            assert row["matched"] and row["hits"] == 6 and row["layer"] == "unsealed" and row["sample_id"] == SAMPLE
            assert row["calls_sha256"] == sha(b"other")
            assert row["lab_plan_sha256"] == sha((root / PREFIX / "lab_manifest.json").read_bytes())
            raw = (root / row["source"]).read_bytes()
            assert sha(raw) == row["source_sha256"]
            value = storage.decode(raw)
            for part in row["json_pointer"].split("/")[1:]:
                value = value[int(part) if isinstance(value, list) else part]
            assert storage.decode(row["payload"]) == value
        assert storage.decode(rows[1]["metadata"])["pbstarphase_version"] == "2.0.0-provided"
        assert storage.decode(rows[2]["metadata"])["vcfWarnings"] == {"pos": ["reference substitution"]}


def test_gene_inventory_is_opt_in_and_distinguishes_missing_from_empty(paired, tmp_path):
    root = paired.destination
    files = _payloads(tmp_path) | {PREFIX + "s.pbstarphase.json": b'{"gene_details":{}}'}
    _sync_lab(paired, files)
    with Reader(root, LR, database=CATALOG, hifi_windows=WINDOWS) as windows:
        assert not windows.query("SELECT * FROM information_schema.tables WHERE table_name LIKE 'hifi_gene_%'")
    with Reader(root, LR, database=CATALOG, hifi_genes=True) as lab:
        assert lab.query("FROM hifi_gene_records") == []
        assert lab.query("SELECT status, row_count, count(*) n FROM hifi_gene_sources GROUP BY ALL ORDER BY status") == [
            {"status": "empty", "row_count": 0, "n": 1}, {"status": "not_supplied", "row_count": None, "n": 3}]
    with pytest.raises(Refused, match="donor.duckdb"):
        Reader(root, LR, hifi_genes=True)
    with pytest.raises(Refused, match="boolean"):
        PairedReader(root, sr=ASSAY, hifi=LR, hifi_genes="false")


@pytest.mark.parametrize("tables", [False, True])
def test_provider_change_during_select_discards_result(paired, tmp_path, tables):
    root = paired.destination
    name = BLOCKS if tables else PREFIX + "s.paraphase.json"
    data = _table_data() if tables else {name: storage.encode(_gene_data()["paraphase.json"])}
    _sync_lab(paired, _payloads(tmp_path) | data)
    with PairedReader(root, sr=ASSAY, hifi=LR, hifi_genes=not tables, hifi_tables=tables) as lab:
        def damage(value):
            path = root / name
            path.chmod(0o600)
            path.write_bytes(bytes(path.stat().st_size))
            return value

        lab._db.create_function("damage", damage, ["VARCHAR"], "VARCHAR", side_effects=True)
        with pytest.raises(Refused, match="SHA-256"):
            lab.query("SELECT damage(track) FROM hifi_table_records" if tables
                      else "SELECT damage(gene) FROM hifi_gene_records")


def test_reopen_after_lab_only_update(installed, tmp_path):
    sql = "SELECT trgt_version FROM hifi_lab_records WHERE track='repeats'"
    with Reader(installed.destination, LR, database=CATALOG, hifi_windows=WINDOWS) as reader:
        assert reader.query(sql) == [{"trgt_version": None}]
        _sync_lab(installed, _payloads(tmp_path, trgt_versions=("5.0.0",)))
        assert reader.query(sql) == [{"trgt_version": "5.0.0"}]


@pytest.mark.parametrize("payloads,expected_cmd,expect_ref", [
    (
        {PREFIX + "reads.bam": b"bam-data", PREFIX + "reads.bam.bai": b"bai-data"},
        f"samtools view {PREFIX}reads.bam chr19:53015153-53015153",
        False,
    ),
    (
        {
            PREFIX + "reads.cram": b"cram-data",
            PREFIX + "reads.cram.crai": b"crai-data",
            PREFIX + "reference.txt": b"GRCh38.fa\n",
        },
        f"samtools view -T /path/to/GRCh38.fa {PREFIX}reads.cram chr19:53015153-53015153",
        True,
    ),
    (
        {PREFIX + "reads.bam": b"bam-data", PREFIX + "s.g.vcf.gz": b"wrong-calls"},
        f"samtools view {PREFIX}reads.bam chr19:53015153-53015153",
        False,
    ),
], ids=["bam", "cram", "mismatched_gvcf"])
def test_reads_only_hifi_lab_guide_omits_failing_provider_commands(installed, payloads, expected_cmd, expect_ref):
    _sync_lab(installed, payloads)
    root = installed.destination
    guide = (root / "START_HERE.md").read_text()
    for forbidden in (
        "## Inspect HiFi lab records",
        "hifi_lab_sources",
        "hifi_lab_records",
        "hifi_gene_sources",
        "hifi_gene_records",
        "hifi_table_sources",
        "hifi_table_records",
        "hifi_windows",
        "hifi_genes",
        "hifi_tables",
        "pair_repeats",
        "<GRCh38.fa>",
    ):
        assert forbidden not in guide
    assert "## Inspect HiFi reads" in guide
    assert expected_cmd in guide
    assert "<" not in expected_cmd and ">" not in expected_cmd
    assert (f"{PREFIX}reference.txt" in guide) is expect_ref
    # Positive control: hifi_windows actually fails on this reads-only/mismatched HiFi lab section.
    with pytest.raises(Refused, match="callset mismatch"):
        Reader(root, LR, database=CATALOG, hifi_windows=WINDOWS)
